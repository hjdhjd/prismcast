/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.ts: HLS streaming request handlers for PrismCast.
 */
import { CAPTURE_SURFACE_REASON_LABELS, resolveChannelCaptureSurface } from "../config/captureSurface.ts";
import type { CreatePageWithCaptureResult, StreamSetupResult, TabReplacementHandlerFactory } from "./setup.ts";
import type { DeliveredSizeEvent, TabReplacementResult } from "./recovery.ts";
import type { FMP4SegmenterOptions, SegmenterContinuity } from "./fmp4Segmenter.ts";
import type { HLSState, SetupFailureStatus, SourceAttempt, StreamRegistryEntry } from "./registry.ts";
import { LOG, extractDomain, formatCaptureRate, formatError, formatMegabits, formatResolution, formatResolutionLabel, getAbortController, getAbortSignal, ownEntry,
  readTextField, registerAbortController, runWithStreamContext, startTimer, withEvaluateBound } from "../utils/index.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile } from "../types/index.ts";
import type { Request, Response } from "express";
import type { ResumeData, ResumePosition } from "./hlsResume.ts";
import { StreamSetupError, classifyTuneFailure, createPageWithCapture, generateStreamId, isBrowserRefusal, labelTuneSource, reestablishChannelManifest, setupStream,
  validateStreamUrl } from "./setup.ts";
import { applyNativeQualityRefresh, cancelPrerollTimer, claimPretunedStream, createHLSState, getAllStreams, getNextStreamId, getStream, getStreamCount,
  isCaptureIdentity, isEstablishedStream, makePendingCaptureIdentity, registerStream, updateLastAccess } from "./registry.ts";
import { buildProbeCacheStamp, clearProbeCache } from "../native/probe.ts";
import { captureCodecName, formatCaptureCodecLabel, getCaptureCodecString, getEffectiveCaptureCodec, resolveVideoBitrateMode } from "./codec.ts";
import { choosePrerollVariant, commitPrerollBoundary, drainPrerollEncodes, ensureLearnedPrerollVariants, generatePrerollPlaylist, hasAnyPrerollVariant,
  prerollKeyFor, prerollRevealLimit } from "./preroll.ts";
import { clearSourceFailure, noteStreamEstablished, recordSourceFailure, recordStreamLimit } from "../config/demotion.ts";
import { createInitialStreamStatus, emitStreamAdded } from "./statusEmitter.ts";
import { deleteResumeData, getResumePosition, logStreamResume, peekResumeData } from "./hlsResume.ts";
import { emitCurrentSystemStatus, isGracefulShutdown, isLoginModeActive, unregisterManagedPage } from "../browser/index.ts";
import { getAllChannels, getChannelLogo, isPredefinedChannelDisabled } from "../config/userChannels.ts";
import { getAudioPlaylist, getAudioSegment, getInitSegment, getNamedInitSegment, getPlaylist, getSegment, getVideoPlaylist,
  waitForPlaylist } from "./hlsSegments.ts";
import { getAuthDomainForChannel, getResolvedChannel, isChannelAvailableByService, readTuneWalk, resolveServiceTag, sourceNeedsLogin } from "../config/services.ts";
import { getChannelStreamId, isTerminationInitiated, setChannelStreamId, terminateStream } from "./lifecycle.ts";
import { getProviderBySlug, getProvidersForDomain } from "../browser/channelSelection.ts";
import { markChannelFailure, markChannelSuccess, raiseDeliveredSize, recordDeliveredSize } from "../config/health.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureCodec } from "./codec.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { ManifestInterceptionResult } from "../browser/manifestInterceptor.ts";
import type { Page } from "puppeteer-core";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import type { ServiceStreamReader } from "../config/demotion.ts";
import type { SourceAttemptStatus } from "./statusEmitter.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { attemptNativeStreaming } from "../native/index.ts";
import { createFMP4Segmenter } from "./fmp4Segmenter.ts";
import { createHash } from "node:crypto";
import { registerClient } from "./clients.ts";
import { snapshotStreamSettings } from "../config/streamSettings.ts";
import { suppressPageAudio } from "../browser/video.ts";
import { systemClock } from "homebridge-plugin-utils";
import { triggerShowNameUpdate } from "./showInfo.ts";

/* This module handles HLS (HTTP Live Streaming) output using fMP4 (fragmented MP4) segments. HLS mode captures the tab through the capture extension's
 * encoders (the stream's capture codec and AAC audio), whose samples the capture module muxes to fMP4 before the fMP4 segmenter cuts it. The stream
 * initialization flow has these phases:
 *
 * Phase 1 - Registration (synchronous, in the request handler):
 *   The client requests a playlist. If no stream exists and preroll is available, a pending registry entry is registered immediately with a deferred preroll timer.
 *   The entry decides the stream's capture surface and codec, and the preroll variant is chosen from them.
 *   The client receives a valid, playable playlist on the first request - no blocking wait for the real stream. If preroll is unavailable, the request blocks until
 *   stream setup completes (fallback path). The preroll loops until live content's first segment is ready, and a pretuned stream, which registers with none, is
 *   armed by the first request that joins it while it is still tuning.
 *
 * Phase 2 - Browser setup (async, fire-and-forget from the request handler):
 *   setupStream() creates the browser page, emulates the capture surface, acquires the capture and the session over its fragmented MP4, then navigates to the URL
 *   and initializes playback. This produces the StreamSetupResult with the capture session, page, profile, and monitor. A channel's tune walks its sources,
 *   running setupStream for each in turn until one plays, a one-stream service's source once more when its limit is PrismCast's own idle stream there, within a
 *   time limit from the stream's start, and the pending registry entry is filled in with the references the source that played produced.
 *
 * Phase 3 - Streaming pipeline (async, after browser setup):
 *   If the service's manifest is interceptable, native HLS streaming is attempted via startNativeProxy(). If native is viable, the capture pipeline is stopped and
 *   the proxy takes over. Otherwise, createCaptureSegmenter() creates the fMP4 segmenter and attaches it to the capture session, which pipes the capture's
 *   fragmented MP4 into it. When the first real playlist arrives (from either the segmenter or native proxy), the preroll timer is cancelled and the client
 *   receives live content on the next poll.
 *
 * Shared streams: If multiple clients request the same channel (or the same ad-hoc URL with the same profile, selector, clickToPlay, and clickSelector), they share
 * one stream. The first client triggers stream creation, and subsequent clients get the existing playlist and segments. A channel's clients share its stream only
 * when they ask for fallback alike, because a stream's tune either walks the channel's sources or tries its first source alone. Ad-hoc streams are identified by
 * a synthetic key ("play-<hash>") derived from the URL, profile, selector, clickToPlay, and clickSelector, allowing them to use the same channelToStreamId
 * deduplication mechanism as predefined channels.
 */

// Delay before seeding the preroll playlist in milliseconds. A stream whose first real playlist arrives before this timer fires never lists the placeholder, and a
// stream still waiting at the delay lists it then, so a client's request is answered before it times out, unless a relay that follows no placeholder disarmed the
// seed when it started.
const PREROLL_DELAY_MS = 9000;

// How long a playlist request waits for a playlist to exist, in milliseconds. It bounds the window between a pending entry's registration and the first playlist
// from either the preroll timer or the segmenter, so a setup that hangs without ever failing cannot hold a client request open indefinitely.
const PLAYLIST_WAIT_MS = 30000;

/**
 * Builds the onError/onStop callbacks for createFMP4Segmenter. The handlers observe a recording's end and decide nothing: the stop notes that the segmenter
 * stopped, and the error faults the capture session, which ends the stream with it so the session reads ended. The playback monitor's ladder answers a dead
 * recording once the segmenter is attached, with a tab replacement where the browser can start one and the circuit breaker where it cannot, and the setup answers
 * one that died before the attach. A termination the host started is already tearing the pipeline down, so the handlers stay silent through it. Every capture
 * segmenter is built with these, so no site's handlers can drift from another's.
 * @param streamId - The numeric stream id.
 * @param channelName - The channel name for log messages.
 * @param session - The capture session the segmenter is attached to, which a segmenter's error faults.
 * @param options - Optional logSuffix appended to the stop's log message, marking the post-tab-replacement scenario. Defaults to no suffix.
 * @returns onError and onStop callbacks ready to spread into createFMP4Segmenter options.
 */
function buildSegmenterEndHandlers(streamId: number, channelName: string, session: CaptureSession,
  options: { logSuffix?: string } = {}): { onError: (error: Error) => void; onStop: () => void } {

  const logSfx = options.logSuffix ? " " + options.logSuffix : "";

  return {

    onError: (error: Error): void => {

      if(isTerminationInitiated(streamId)) {

        return;
      }

      session.fault(error);
    },
    onStop: (): void => {

      if(isTerminationInitiated(streamId)) {

        return;
      }

      LOG.debug("streaming:segmenter", "The capture's segmenter stopped" + logSfx + " for %s, and the playback monitor answers the recording's end.", channelName);
    }
  };
}

// Channel Validation.

/**
 * One source a channel's tune may try: the channel as that source resolves it, with the canonical entry's identity inherited, and the source's key.
 */
export interface TuneSource {

  // The channel as the source resolves it, whose URL, selector and profile the source's tune reads.
  readonly channel: ResolvedChannel;

  // The source's key, which the tune's marks, its selector write and its learned size read.
  readonly key: string;
}

// The sources a channel's tune walks, in order, never empty, the first being the one the tune tries first.
export type TuneSources = readonly [TuneSource, ...TuneSource[]];

/**
 * Result of channel validation. On success, contains the sources the tune walks, in order, each resolved once here, and the channel's first source, the head of its
 * rank, which the tune's marks file the channel's record under. Each attempt's selector write and sign-in guidance read the source it tunes, the success mark the
 * source that played and a failed walk's mark the first source it tried, so a reorder while the tune runs moves none of them. On failure, contains the HTTP error
 * details. The body field carries a plain string (for text error responses) or an object (for JSON error responses), so callers can use typeof to pick res.send() vs
 * res.json().
 */
export type ValidateChannelResult =
  { firstSource: string; sources: TuneSources; valid: true } |
  { body: Record<string, string> | string; statusCode: number; valid: false };

// Login mode error body used by validateChannel(), handlePlayStream() and a walk login mode stopped, to ensure consistent response format.
const LOGIN_MODE_BODY: { readonly error: string; readonly message: string } = {

  error: "Login in progress",
  message: "Please finish logging in before starting new streams."
};

// The sentence a request whose fallback option holds any value but off is refused with, on a stream URL and on the playlist alike.
export const FALLBACK_OPTION_REFUSAL = "The fallback option's only valid value is off.";

/**
 * What a stream request asks of its tune beside its channel, read from the request's query.
 */
export interface TuneRequest {

  // Whether the request turns fallback off, under which the tune tries the head of the channel's rank alone and fails at once with that source's reason.
  readonly fallbackOff?: boolean;

  // The request's profile override, under which the tune tries the head of the rank alone, because a profile chosen for one source's site says nothing about
  // another's.
  readonly profileOverride?: string;
}

/**
 * Reads a request's fallback option, which takes one value, off, in any case. The option is read as every route reads a text field, so a value that is not text
 * reads as no option.
 * @param value - The request's fallback query field.
 * @returns True when the option is off, false when the request carries none or an empty one, and undefined for any other value, which the request is refused for.
 */
export function readFallbackOff(value: unknown): boolean | undefined {

  const text = readTextField(value).toLowerCase();

  if(text === "") {

    return false;
  }

  return (text === "off") ? true : undefined;
}

/**
 * Reads what a stream request asks of its tune, answering a fallback option that holds any value but off with a 400, so a client that asked for something no tune
 * does hears so rather than playing as if it had not asked.
 * @param req - Express request object.
 * @param res - Express response object, answered when the request is refused.
 * @returns The request's tune options, or undefined when the request was refused.
 */
export function readTuneRequest(req: Request, res: Response): TuneRequest | undefined {

  const fallbackOff = readFallbackOff(req.query["fallback"]);

  if(fallbackOff === undefined) {

    res.status(400).send(FALLBACK_OPTION_REFUSAL);

    return undefined;
  }

  return { fallbackOff, profileOverride: req.query["profile"] as string | undefined };
}

/**
 * Validates a channel name for streaming. Performs all fast, synchronous checks: disabled status, service resolution, channel lookup, service-list availability,
 * and login mode. Returns a discriminated union so callers can handle success and failure without coupling to Express response objects.
 *
 * This is extracted from ensureChannelStream() so it can be called by both HLS and MPEG-TS code paths without duplicating the validation logic.
 *
 * @param channelName - The channel key to validate.
 * @param tune - What the request asks of its tune. A profile override, or fallback turned off, tries the head of the channel's rank alone.
 * @returns Validation result with the sources the tune walks and the channel's first source on success, or error details on failure.
 */
export function validateChannel(channelName: string, { fallbackOff = false, profileOverride }: TuneRequest = {}): ValidateChannelResult {

  if(isPredefinedChannelDisabled(channelName)) {

    return { body: "Channel is disabled.", statusCode: 404, valid: false };
  }

  /* Read the sources the tune walks and the head of the rank they come from, once, so every attempt of the tune and every try of a pretune walks the one list and
   * every mark files the channel's record under the one first source. For a multi-service channel the walk is its effective order (e.g., "espn-disneyplus" first)
   * with every source that probably cannot play moved after the rest, cut to its head while no list is saved, and a variant key in the URL walks itself alone
   * while it is eligible and the head alone while it is not. For a single-service channel it is the canonical key unchanged, and a channel with nothing to walk
   * reads its own key, which the checks below refuse. A profile override, or fallback turned off, tries the head of the rank alone, even while it probably cannot
   * play.
   */
  const { first, walk } = readTuneWalk(channelName);
  const [ firstKey = channelName, ...laterKeys ] = (fallbackOff || profileOverride) ? [first] : walk;

  // Get the resolved channel with inheritance applied. For service variants, this merges the variant's properties with inherited properties from the canonical
  // entry (name, stationId).
  const channel = getResolvedChannel(firstKey);

  // Fall back to getAllChannels if the resolved channel doesn't exist (e.g., for ad-hoc streams or non-grouped channels), building that map only then. The name
  // comes from the request URL, so only an own entry of the map is a channel: an inherited name such as constructor answers none.
  const effectiveChannel = channel ?? ownEntry(getAllChannels(), channelName);

  // effectiveChannel may be undefined: getResolvedChannel can return undefined and the getAllChannels() fallback is also possibly-undefined under
  // noUncheckedIndexedAccess, so we guard before use.

  if(!effectiveChannel) {

    return { body: "Channel not found.", statusCode: 404, valid: false };
  }

  // Enforce the user's service list at the streaming boundary. A channel with no source a tune could try is structurally hidden from the M3U playlist (built from
  // getVisibleChannels), from the HDHomeRun lineup (iterates getAllChannels which filters through the same predicate), and from getAllChannels itself. Letting a stream
  // request through here would diverge from those views: capture a browser tab for a service the user explicitly excluded, increment recovery budget on that service, and
  // surface confusing logs for a channel the user cannot see. The predicate takes the canonical key (channelName here is the URL-supplied canonical, not the source it
  // resolves to) and is the single source of truth for service-list visibility - the same predicate already used by getVisibleChannels and the bulk-action allowlist
  // builders.
  if(!isChannelAvailableByService(channelName)) {

    return { body: "Channel not available.", statusCode: 404, valid: false };
  }

  // Block new stream requests while login mode is active. This prevents the browser from being disrupted during authentication.
  if(isLoginModeActive()) {

    return { body: LOGIN_MODE_BODY, statusCode: 503, valid: false };
  }

  // The map's own entry, answering in the first source's place, is the one source the tune tries. Otherwise the first source leads every later source that resolves.
  if(!channel) {

    return { firstSource: first, sources: [{ channel: effectiveChannel, key: channelName }], valid: true };
  }

  const later = laterKeys.flatMap((key) => {

    const resolved = getResolvedChannel(key);

    return resolved ? [{ channel: resolved, key }] : [];
  });

  return { firstSource: first, sources: [ { channel, key: firstKey }, ...later ], valid: true };
}

/**
 * Sends a validation error response to the client. Handles both plain text bodies (via res.send) and object bodies (via res.json).
 * @param validation - The failed validation result.
 * @param res - Express response object.
 */
export function sendValidationError(validation: { body: Record<string, string> | string; statusCode: number }, res: Response): void {

  if(typeof validation.body === "object") {

    res.status(validation.statusCode).json(validation.body);
  } else {

    res.status(validation.statusCode).send(validation.body);
  }
}

/**
 * Describes a stream setup failure as the status and message the client is answered with. A StreamSetupError carries its own status and user-facing text, which is
 * the meaning the setup path assigned to the failure; anything else is unexpected and the client learns nothing beyond a 500.
 * @param error - The error a setup path produced.
 * @returns The status and message this failure answers with.
 */
export function describeSetupFailure(error: unknown): SetupFailureStatus {

  if(error instanceof StreamSetupError) {

    return { statusCode: error.statusCode, userMessage: error.userMessage };
  }

  return { statusCode: 500, userMessage: "Internal server error." };
}

/**
 * Sends a described setup failure to the client. Every streaming route answers a setup failure through here, so one failure means one response shape no matter
 * which route the client arrived on.
 *
 * A 503 carries both back-off headers on every route: Channels DVR reads Retry-After and waits instead of retrying in a tight loop, and an HDHomeRun client reads
 * X-HDHomeRun-Error to tell a busy tuner apart from a broken one. A response whose headers are already flushed can carry no status at all, so it is ended and the
 * client sees the connection close.
 *
 * Logging stays with the callers: each route describes its own failure in its own words and at its own level.
 * @param failure - The described failure, from describeSetupFailure or from a literal the caller composed.
 * @param res - Express response object.
 */
export function sendSetupFailure(failure: SetupFailureStatus, res: Response): void {

  if(res.headersSent) {

    res.end();

    return;
  }

  if(failure.statusCode === 503) {

    res.setHeader("Retry-After", "10");
    res.setHeader("X-HDHomeRun-Error", "All Tuners In Use");
  }

  res.status(failure.statusCode).send(failure.userMessage);
}

// Capacity Reservation.

/**
 * Pure predicate for the concurrent-stream capacity decision. Returns true when a new stream may be admitted given the current active count and the configured
 * limit. Extracted as a standalone function so the boundary arithmetic is asserted by a unit test without driving a browser. The count passed in must be the count
 * BEFORE the new stream's pending entry is registered, so the new stream is naturally excluded from its own capacity check; admitting the final slot
 * (active === maxConcurrent - 1) returns true.
 * @param activeCount - Number of streams currently registered, excluding the stream being admitted.
 * @param maxConcurrent - The configured concurrent-stream limit.
 * @returns True if a slot is available for the new stream.
 */
export function hasStreamCapacity(activeCount: number, maxConcurrent: number): boolean {

  return activeCount < maxConcurrent;
}

/**
 * Reserves a concurrent-stream slot at the registration site - the single source of truth for the capacity decision across both the preroll path
 * (ensureChannelStream) and the blocking path (initializeStream). It evaluates capacity against the current registry count BEFORE the new stream's pending entry is
 * registered, so the new stream is excluded from its own check. setupStream never re-checks capacity; this registration-site reservation is the sole authority for
 * the decision, so at the boundary (one slot free) the registration-site gate admits the stream and no downstream check can double-count it against its own slot.
 * When the limit is reached, a single idle stream is reclaimed to free a slot; reservation succeeds when either a slot was already free or one was reclaimed.
 * @returns True if a slot was reserved (room existed or an idle stream was reclaimed), false if the limit is reached and no idle stream could be reclaimed.
 */
function reserveStreamSlot(): boolean {

  if(hasStreamCapacity(getStreamCount(), CONFIG.streaming.maxConcurrentStreams)) {

    return true;
  }

  // At capacity. Reclaim the longest-idle stream to make room; reservation succeeds only if one was actually freed.
  return reclaimIdleStream();
}

// Public Endpoint Handlers.

/**
 * Answers the stream a request for a channel joins. A request joins the channel's stream only when it asks for fallback as that stream's tune did, so a client that
 * turned fallback off never plays a source a walk fell back to and an ordinary client never waits on a tune that cannot fall back. A pretuned stream no client has
 * claimed was started by PrismCast ahead of a recording, so one whose tune walks gives way to a request that turned fallback off: the request takes it as its own
 * once its walk played the head of the channel's rank (its page set), which is the stream the request would start, and otherwise ends it to start its own, unless
 * validation refuses the request. Any other stream keeps its clients, a taken stream among them while its first playlist is not yet served, and the request is
 * answered as a busy tuner is, with the back-off headers that tell its client to retry.
 * @param channelName - The channel key from the request URL.
 * @param tune - What the request asks of its tune.
 * @param res - Express response object, answered when the request is refused.
 * @returns The stream the request joins, undefined when it starts one of its own, or null when it was refused.
 */
export function joinChannelStream(channelName: string, { fallbackOff = false }: TuneRequest, res: Response): Nullable<number> | undefined {

  const streamId = getChannelStreamId(channelName);
  const existing = (streamId === undefined) ? undefined : getStream(streamId);

  if(!existing || (existing.fallbackOff === fallbackOff)) {

    return streamId;
  }

  if(fallbackOff && existing.preTuned) {

    // A tune's setup returns its page once the walk has played a source, the source of its last attempt.
    if(existing.page && (existing.sourceAttempts.at(-1)?.key === readTuneWalk(channelName).first)) {

      existing.fallbackOff = true;

      return existing.id;
    }

    // A request validation refuses, in login mode above all, starts no tune, so the pretune stays for the request that can.
    const validation = validateChannel(channelName, { fallbackOff });

    if(!validation.valid) {

      sendValidationError(validation, res);

      return null;
    }

    terminateStream(existing.id, channelName, "replaced by a request with fallback off");
    void emitCurrentSystemStatus();

    return undefined;
  }

  sendSetupFailure({ statusCode: 503, userMessage: "This channel is already streaming with another fallback setting. Try again later." }, res);

  return null;
}

/**
 * Ensures a stream is running for a channel. If no stream exists, registers a pending stream with a preroll playlist (when available) and launches async setup. If a
 * stream already exists (either fully set up or pending), returns its ID immediately.
 *
 * The existing-stream check runs first so that ad-hoc streams (registered under synthetic keys like "play-a1b2c3d4") can be served without failing the
 * "Channel not found" check.
 *
 * For channels with multiple services (e.g., ESPN via ESPN.com or Disney+), the tune walks the channel's sources in order, starting with its first, until one
 * plays. The stream is registered under the canonical key (channelName) for deduplication, but each attempt uses its own source's URL and settings.
 *
 * @param channelName - The channel key (or synthetic ad-hoc key) to stream.
 * @param req - Express request object (for its tune options and client IP).
 * @param res - Express response object (for error responses).
 * @returns The stream ID if a stream is running or pending, or null if an error occurred.
 */
export async function ensureChannelStream(channelName: string, req: Request, res: Response): Promise<Nullable<number>> {

  const tune = readTuneRequest(req, res);

  if(!tune) {

    return null;
  }

  // Check for an existing stream first. This must happen before channel validation so that ad-hoc streams (registered under synthetic keys like "play-a1b2c3d4") can
  // be served by the standard HLS playlist handler without failing the "Channel not found" check. A stream in channelToStreamId was already validated when it was
  // started, so no re-validation is needed. A registered entry, pending or set up, always carries a real stream ID.
  const streamId = joinChannelStream(channelName, tune, res);

  if(streamId === null) {

    return null;
  }

  if(streamId !== undefined) {

    /* A pretuned stream registers with no preroll, because no client waits on it, so a recording that arrives while its tune is still running would wait on a
     * playlist with nothing to play. This request arms the placeholder then, from its own host, seeded at once, because a pretune still tuning when its recording
     * arrives is slow already. A stream whose setup has returned holds its page and arms nothing, and a stream already armed keeps its own placeholder.
     */
    const existing = getStream(streamId);

    if(existing?.preTuned && !existing.page && !existing.hls.prerollVariant) {

      armPreroll({ entry: existing, req, seed: "immediate" });
    }

    return streamId;
  }

  // No existing stream - validate the channel and start a new one. Channel validation is only needed for new streams because existing streams were already validated
  // at startup time.
  const validation = validateChannel(channelName, tune);

  if(!validation.valid) {

    sendValidationError(validation, res);

    return null;
  }

  // When any preroll variant is ready, register a pending stream immediately with a preroll playlist so the client gets a valid playlist on the first request. The
  // stream prefers the variant at the surface and in the codec its entry carries and takes the nearest ready variant when that one is not ready, which is why any
  // ready variant admits it. The full stream setup runs asynchronously. When no variant is ready (FFmpeg missing or failed), fall back to blocking initialization.
  if(hasAnyPrerollVariant()) {

    // Reserve a capacity slot before registering the pending entry. The pending entry occupies a registry slot the instant it is registered, so the capacity
    // decision must happen here - while the new stream is still excluded from the count - to avoid a later self-counting check rejecting it after the client has
    // already received a preroll playlist. reserveStreamSlot is the single source of truth for this decision and reclaims an idle stream when at the limit. On
    // failure we answer here, before any registration or preroll response, through the shared responder that writes the back-off headers for every route.
    if(!reserveStreamSlot()) {

      const refusal = "Maximum concurrent streams (" + String(CONFIG.streaming.maxConcurrentStreams) + ") reached. Try again later.";

      sendSetupFailure({ statusCode: 503, userMessage: refusal }, res);

      return null;
    }

    const clientAddress: Nullable<string> = req.ip ?? req.socket.remoteAddress ?? null;
    const { firstSource, sources } = validation;
    const pending = registerPendingStream({ channelName, clientAddress, fallbackOff: tune.fallbackOff, firstSource, req, sources });

    // Launch async setup. Errors are caught here to clean up the pending entry and prevent unhandled rejections. No starter waits on this setup, whose client is
    // fed the placeholder and polls, so the walk reads that client through the stamps its polls leave.
    void completeStreamSetup({ channelName, clientAddress, entry: pending, firstSource, profileOverride: tune.profileOverride, sources }).catch((error: unknown) => {

      handleSetupFailure(pending.id, channelName, error);
    });

    return pending.id;
  }

  // Fallback: no preroll available. Block until the stream is fully set up.
  return startHLSStream(channelName, { ...validation, ...tune }, req, res);
}

/**
 * Handles HLS playlist requests. If a stream exists (fully set up or pending with preroll), returns the playlist immediately. If no stream exists and the preroll is
 * available, registers a pending stream with a preroll playlist and returns it immediately while setup runs asynchronously. Falls back to blocking initialization when
 * the preroll is not available.
 *
 * Route: GET /hls/:name/stream.m3u8
 *
 * @param req - Express request object.
 * @param res - Express response object.
 */
export async function handleHLSPlaylist(req: Request, res: Response): Promise<void> {

  const channelName = (req.params as { name?: string }).name;

  if(!channelName) {

    res.status(400).send("Channel name is required.");

    return;
  }

  const clientAddress = req.ip ?? req.socket.remoteAddress ?? "unknown";

  const streamId = await ensureChannelStream(channelName, req, res);

  if(streamId === null) {

    return;
  }

  await sendPlaylistResponse(streamId, clientAddress, res);
}

/**
 * Handles HLS segment requests. Returns the requested segment from memory. Supports the fMP4 initialization segment (init.mp4), capture-mode media segments
 * (.m4s), native-mode media segments (.ts for an MPEG-TS source, .m4s for an fMP4 one) and the named initialization segments an fMP4 relay serves, and audio
 * segments for streams with separate audio renditions.
 *
 * Route: GET /hls/:name/:segment
 *
 * @param req - Express request object.
 * @param res - Express response object.
 */
export function handleHLSSegment(req: Request, res: Response): void {

  // The serve instant, read once at this request boundary and used for whichever access stamp the branch below writes.
  const now = systemClock.now();
  const channelName = (req.params as { name?: string }).name;
  const segmentName = (req.params as { segment?: string }).segment;

  if(!channelName || !segmentName) {

    res.status(400).send("Channel name and segment name are required.");

    return;
  }

  const streamId = getChannelStreamId(channelName);

  if(streamId === undefined) {

    res.status(404).send("Stream not found.");

    return;
  }

  // Handle init segment (init.mp4) separately from media segments (.m4s, .ts).
  if(segmentName === "init.mp4") {

    const initSegment = getInitSegment(streamId);

    if(!initSegment) {

      res.status(404).send("Init segment not found.");

      return;
    }

    updateLastAccess(streamId, now);
    sendSegment(initSegment, "init.mp4", res);

    return;
  }

  // Handle media segments (.m4s and .ts) and the named initialization segments a native fMP4 relay serves. Check the video and audio segment stores, then the
  // relay's per-track init store - a name the relay minted for an upstream #EXT-X-MAP reference resolves here rather than through the literal branch above,
  // which belongs to the capture path's single init slot.
  const segment = getSegment(streamId, segmentName) ?? getAudioSegment(streamId, segmentName) ?? getNamedInitSegment(streamId, segmentName);

  if(!segment) {

    res.status(404).send("Segment not found.");

    return;
  }

  updateLastAccess(streamId, now);
  sendSegment(segment, segmentName, res);
}

/**
 * Handles HLS variant playlist requests for streams with separate audio renditions. Serves video.m3u8 or audio.m3u8 depending on the requested playlist name.
 * Returns 404 for streams that don't have separate audio.
 *
 * Route: GET /hls/:name/video.m3u8 and GET /hls/:name/audio.m3u8
 *
 * @param req - Express request object.
 * @param res - Express response object.
 */
export function handleHLSVariantPlaylist(req: Request, res: Response): void {

  // The serve instant, read once at this request boundary.
  const now = systemClock.now();
  const channelName = (req.params as { name?: string }).name;

  // Extract the playlist filename from the URL path. The route is registered as two explicit paths (/video.m3u8 and /audio.m3u8) rather than a parameterized route,
  // so there is no :playlist param to read.
  const lastSlash = req.path.lastIndexOf("/");
  const playlistName = lastSlash >= 0 ? req.path.slice(lastSlash + 1) : undefined;

  if(!channelName || !playlistName) {

    res.status(400).send("Channel name and playlist name are required.");

    return;
  }

  const streamId = getChannelStreamId(channelName);

  if(streamId === undefined) {

    res.status(404).send("Stream not found.");

    return;
  }

  let playlist: string | undefined;

  if(playlistName === "video.m3u8") {

    playlist = getVideoPlaylist(streamId);
  } else if(playlistName === "audio.m3u8") {

    playlist = getAudioPlaylist(streamId);
  }

  if(!playlist) {

    res.status(404).send("Playlist not found.");

    return;
  }

  updateLastAccess(streamId, now);
  sendPlaylist(playlist, res);
}

// Ad-Hoc Streaming.

/**
 * Handles ad-hoc stream requests for arbitrary URLs. Generates a deterministic synthetic key from the URL, profile, selector, clickToPlay, and clickSelector, starts
 * a stream if none exists, and redirects to the standard HLS playlist path. This enables streaming URLs that are not predefined as channels.
 *
 * The synthetic key includes the profile, selector, clickToPlay, and clickSelector so that the same URL with different options produces separate streams. The
 * "play-" prefix prevents collisions with predefined channel names.
 *
 * Route: GET /play?url=<url>&profile=<name>&selector=<selector>&clickToPlay=<bool>&clickSelector=<selector>
 *
 * @param req - Express request object.
 * @param res - Express response object.
 */
export async function handlePlayStream(req: Request, res: Response): Promise<void> {

  const url = (req.query["url"] as string | undefined)?.trim();

  if(!url) {

    res.status(400).send("The url query parameter is required.");

    return;
  }

  const clickSelector = req.query["clickSelector"] as string | undefined;
  const clickToPlay = req.query["clickToPlay"] === "true";
  const profileOverride = req.query["profile"] as string | undefined;
  const selector = req.query["selector"] as string | undefined;

  // Generate a deterministic synthetic key from the trimmed URL, profile, selector, clickToPlay, and clickSelector. Including these ensures that the same URL with
  // different options produces separate streams. The newline delimiter is safe since URLs cannot contain literal newlines.
  const channelName = "play-" + createHash("sha256").update(
    url + "\n" + (profileOverride ?? "") + "\n" + (selector ?? "") + "\n" + (clickToPlay ? "1" : "") + "\n" + (clickSelector ?? "")
  ).digest("hex").slice(0, 8);

  // Check for an existing stream (either fully set up or pending). With pending stream registration, the stream ID is always a real ID.
  const streamId = getChannelStreamId(channelName);

  if(streamId !== undefined) {

    res.redirect(302, "/hls/" + channelName + "/stream.m3u8");

    return;
  }

  // Block new stream requests while login mode is active.
  if(isLoginModeActive()) {

    res.status(503).json(LOGIN_MODE_BODY);

    return;
  }

  /* Reject a URL that cannot work before anything is reserved on its behalf. initializeStream takes a concurrent-stream slot and registers a pending entry
   * before the deeper validation inside setupStream runs, so a URL destined to be refused would otherwise hold capacity a real stream could need, and would
   * reach the redirect probe that issues an outbound request on its behalf first. The placement is deliberate in both directions: ahead of initializeStream so
   * nothing is reserved, and behind the login-mode check so a URL submitted during login still answers 503 rather than 400. The same validator also runs inside
   * setupStream, which is where channel-based streams meet it; one shared rule called from each entry point, not a second copy of the rule.
   */
  const validation = validateStreamUrl(url);

  if(!validation.valid) {

    LOG.error("Invalid URL requested: %s - %s.", url, validation.reason ?? "Unknown error");
    res.status(400).send(validation.reason ?? "Invalid URL.");

    return;
  }

  // Capture client IP for Channels DVR API integration.
  const clientAddress: Nullable<string> = req.ip ?? req.socket.remoteAddress ?? null;

  // Start a new ad-hoc stream. initializeStream handles pending registration, capture setup, segmenter creation, and event emission.
  try {

    const newStreamId = await initializeStream({ channelName, channelSelector: selector, clickSelector, clickToPlay, clientAddress,
      clientWaiting: (): boolean => !req.destroyed, profileOverride, url });

    if(newStreamId === null) {

      res.status(500).send("Stream terminated during startup.");

      return;
    }
  } catch(error) {

    // A StreamSetupError is an expected refusal whose message is already meant for the client, so only an unexpected failure earns an error log here.
    if(!(error instanceof StreamSetupError)) {

      LOG.error("Unexpected error during ad-hoc stream setup: %s.", formatError(error));
    }

    sendSetupFailure(describeSetupFailure(error), res);

    return;
  }

  res.redirect(302, "/hls/" + channelName + "/stream.m3u8");
}

// Response Helpers.

/**
 * Sends the playlist for a stream. On both paths the playlist may not exist yet when this runs. On the preroll path it arrives when either the deferred timer fires
 * (seeding preroll) or the segmenter produces real content, whichever comes first. On the blocking fallback path (no FFmpeg / no preroll), setup returns once the
 * segmenter is attached or the native proxy has started, so the playlist arrives when the segmenter or proxy produces its first one. This function awaits the
 * playlistReady promise with a bounded wait that covers both windows and also a setup that hangs. A stream whose setup failed answers with that failure's status,
 * so the client learns the tune was refused; a stream terminated for any other reason, or a wait that timed out, answers 404.
 * @param streamId - The numeric stream ID.
 * @param clientAddress - Client address for tracking.
 * @param res - Express response object.
 */
async function sendPlaylistResponse(streamId: number, clientAddress: string, res: Response): Promise<void> {

  let playlist = getPlaylist(streamId);

  // The playlist may not be populated yet on either path: the deferred preroll timer may not have fired, and the segmenter or native proxy may not have produced
  // its first playlist. Wait for the playlistReady promise, which resolves when any source provides a playlist. The bound also covers a setup that hangs.
  if(!playlist) {

    /* The reference a failed setup's status is read through, taken before the wait rather than after it. A setup failure records its status on this entry and then
     * leaves the registry in the same synchronous run that wakes this wait, so a lookup on the far side would find nothing where the reference taken here still
     * reaches the entry object.
     */
    const waiting = getStream(streamId);

    // The request's arrival stamps the stream's access before it waits, so a client that keeps requesting a stream still setting up reads as a client to the
    // tune's walk, which tries another source only for a stream someone is waiting on. The first served playlist clears a pretune's flag below, and this stamp
    // does not, because a request still waiting has not joined the stream yet.
    updateLastAccess(streamId, systemClock.now());

    const ready = await waitForPlaylist(streamId, PLAYLIST_WAIT_MS);

    if(ready) {

      playlist = getPlaylist(streamId);
    }

    // A refused tune answers with the refusal's own status, which is what tells Channels DVR to back off - a 404 carries no back-off and invites an immediate
    // retry of a stream that is not coming.
    if(!playlist && waiting?.hls.setupFailure) {

      sendSetupFailure(waiting.hls.setupFailure, res);

      return;
    }
  }

  if(!playlist) {

    res.status(404).send("Stream not found.");

    return;
  }

  // The serve instant, so the stream's access stamp and the client's last-seen both carry the moment the response is served.
  const now = systemClock.now();

  updateLastAccess(streamId, now);
  registerClient(streamId, clientAddress, "hls", now);

  // When still serving preroll, regenerate the progressive playlist on each poll so the sliding window advances based on elapsed wall-clock time. This simulates a
  // live stream - the client sees new segments appear on each poll and keeps playing without stalling. Once real content arrives, hasRealPlaylist becomes true and
  // the segmenter's playlist takes over.
  const stream = getStream(streamId);

  if(stream && !stream.hls.hasRealPlaylist) {

    if(stream.hls.prerollBaseUrl && stream.hls.prerollVariant && (stream.hls.prerollStartTime !== null)) {

      playlist = generatePrerollPlaylist({ baseUrl: stream.hls.prerollBaseUrl, limit: prerollRevealLimit(stream.hls), now,
        prerollStartTime: stream.hls.prerollStartTime, resumePosition: stream.hls.resumePosition, variant: stream.hls.prerollVariant });
    }

    LOG.debug("streaming:preroll", "Serving preroll playlist for stream %d.", streamId);
  }

  if(stream) {

    claimPretunedStream(stream, clientAddress);
  }

  sendPlaylist(playlist, res);
}

/**
 * Sends a playlist string as an HLS response with appropriate headers.
 * @param playlist - The M3U8 playlist content.
 * @param res - Express response object.
 */
function sendPlaylist(playlist: string, res: Response): void {

  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Content-Type", "application/vnd.apple.mpegurl");
  res.send(playlist);
}

/**
 * Sends a segment buffer with appropriate Content-Type headers. MPEG-TS segments (.ts) get video/MP2T, fMP4 segments (.m4s and init.mp4) get video/mp4.
 * @param data - The segment data.
 * @param segmentName - The segment filename (used to determine Content-Type).
 * @param res - Express response object.
 */
function sendSegment(data: Buffer, segmentName: string, res: Response): void {

  const contentType = segmentName.endsWith(".ts") ? "video/MP2T" : "video/mp4";

  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Content-Type", contentType);
  res.send(data);
}

// Stream Lifecycle.

/**
 * Formats the native HLS quality string for the "Streaming..." log line. Combines codec, bandwidth (in the form formatMegabits gives a rate), and resolution (as
 * standard label like "1080p") into a compact suffix. Returns an empty string when no values are available, or a comma-prefixed string like
 * ", H264 12.1 Mbps 1080p" for inclusion in the log.
 *
 * Exported for unit-test coverage of the suffix, which startNativeProxy() composes for a native stream only behind a real browser.
 * @param bandwidth - Declared bandwidth in bits per second from the manifest. Zero when absent.
 * @param codec - Video codec label (e.g., "H264", "HEVC"), or null when absent.
 * @param resolution - Resolution string from the manifest (e.g., "1920x1080"), or null when absent.
 * @returns Formatted quality string for log output.
 */
export function formatNativeQuality(bandwidth: number, codec: Nullable<string>, resolution: Nullable<string>): string {

  const parts: string[] = [];

  if(codec) {

    parts.push(codec);
  }

  if(bandwidth > 0) {

    parts.push(formatMegabits(bandwidth));
  }

  if(resolution) {

    parts.push(formatResolutionLabel(resolution));
  }

  if(parts.length === 0) {

    return "";
  }

  return ", " + parts.join(" ");
}

/**
 * Formats the capture pipeline label for the "Streaming..." log line. The codec reads by its name, behind the hardware-acceleration glyph when the GPU encodes it
 * in hardware, composed by the codec module as the status page composes it. Beside it the bracket names the stream's video bitrate and the bitrate mode the
 * capture's encoder resolved, CBR for constant and VBR for variable, composed by formatCaptureRate as the status page's stream detail composes them. The label
 * names the surface the stream encodes at by the label the native quality suffix and the status page give a resolution, its raw dimensions where no standard
 * label fits, and puts the reason it has that size in the words the status page uses, so the log and the page read alike.
 *
 * Exported for unit-test coverage of the label, which completeStreamSetup() composes for a capture stream only behind a real browser.
 * @param options - The stream's capture decisions.
 * @param options.bitrate - The stream's video bitrate in bits a second.
 * @param options.bitrateMode - The bitrate mode the capture's encoder resolved.
 * @param options.codec - The capture codec the stream encodes in.
 * @param options.hardwareAccelerated - Whether the GPU encodes that codec in hardware.
 * @param options.surface - The capture surface the stream encodes at, with the reason it has that size.
 * @returns The label, such as "Capture [HEVC, 12 Mbps CBR] at 1080p (matched to the channel)".
 */
export function formatCapturePipelineLabel({ bitrate, bitrateMode, codec, hardwareAccelerated, surface }: { bitrate: number; bitrateMode: VideoBitrateMode;
  codec: CaptureCodec; hardwareAccelerated: boolean; surface: CaptureSurface; }): string {

  const codecLabel = formatCaptureCodecLabel(captureCodecName(codec), hardwareAccelerated);
  const rateLabel = formatCaptureRate(bitrate, bitrateMode);
  const sizeLabel = formatResolutionLabel(formatResolution(surface.width, surface.height));

  return "Capture [" + codecLabel + ", " + rateLabel + "] at " + sizeLabel + " (" + CAPTURE_SURFACE_REASON_LABELS[surface.reason] + ")";
}

/* The collaborators the tab replacement reaches the establishment boundary through, in the same shape createPageWithCapture and the health monitor take theirs,
 * and carried to every handler a stream's setup builds by the setup's own collaborators. Substituting them is what lets a test drive the real handler - the
 * pre-swap discard of a replacement whose recording ended, the swap's own ordering, a close-first release's bounded close, the URL a walk's attempt hands it -
 * without a Chrome to establish against.
 */
export interface TabReplacementDeps {

  // The clock a close-first release's bounded close arms on, so a close that never settles lapses its bound on the same timeline a test drives.
  readonly clock: Clock;
  readonly createPageWithCapture: typeof createPageWithCapture;
  readonly unregisterManagedPage: typeof unregisterManagedPage;
}

const defaultTabReplacementDeps: TabReplacementDeps = { clock: systemClock, createPageWithCapture, unregisterManagedPage };

/**
 * Options for spliceReplacementCapture. Every member the swap touches is passed in, pre-narrowed by the caller, so the function needs no registry lookup, no
 * mode test, and no cast of its own.
 */
interface SpliceReplacementCaptureOptions {

  // The freshly established page and capture pipeline that is about to become the stream.
  readonly captureResult: CreatePageWithCaptureResult;

  // The injected establishment collaborators, so the page release here goes through the same substitutable boundary the establishment above did.
  readonly deps: TabReplacementDeps;

  // The registry entry being re-pointed at the new pipeline. The new segmenter stores under its id, its end handlers close over its key, and it cuts at its
  // segment duration.
  readonly entry: StreamRegistryEntry;

  // The codec label read off the pre-swap capture identity. A replacement changes the page, never the codec decision, so this carries across unchanged.
  readonly oldCaptureCodec: Nullable<string>;

  // The page the stream has been running on, or null for a pending entry that never produced one.
  readonly oldPage: Nullable<Page>;

  // What a close-first replacement released before its tune, or null when the outgoing pipeline has kept running until this swap.
  readonly released: Nullable<ReleasedCapture>;
}

/**
 * What a close-first replacement released before its tune: the continuity it read off the outgoing segmenter just before disposing it, which the swap seeds the
 * new segmenter with, undefined when the stream had no capture session to read.
 */
interface ReleasedCapture {

  readonly continuity: SegmenterContinuity | undefined;
}

/**
 * Releases the pipeline and the page a stream is running on ahead of its replacement's tune, for a service that holds one stream: while the stream's tab is open
 * the service shows the fresh tab its limit screen, so that tab has to be gone first. It reads the outgoing segmenter's continuity, disposes the outgoing session so
 * chrome.tabCapture releases, unregisters the outgoing page and, while that page is open, awaits its close under the page-call bound on the deps' clock, in that
 * order. Nothing produces after the dispose, so the continuity read here is the stream's last.
 *
 * A page's close is awaited once. The dispose and the unregister are safe to repeat, a disposed session disposing as a no-op and an unregistered page
 * unregistering as one, and the handler keeps the pages whose close a release awaited, so the monitor's second attempt after a failed one repeats only the
 * dispose and the unregister and goes straight to its tune, whether the first close landed, lapsed its bound or rejected. A close that lapses its bound or
 * rejects is left to Chrome, still pending, so a close that lands late lands while the second attempt tunes, and the tune goes ahead, because a tab still holding
 * the service's stream fails that tune at its limit screen within a second rather than holding it. A failed attempt leaves the capture released and its page
 * closed or left to Chrome, so a round whose attempts each fail leaves the stream nothing to continue on, and the monitor's failed-replacement net ends it.
 * @param options - The release's options.
 * @param options.closesAwaited - The pages whose close a release of this stream's handler awaited, which this release adds its own close to.
 * @param options.deps - The injected establishment collaborators, whose page release and clock this goes through.
 * @param options.entry - The registry entry whose pipeline and page are released.
 * @returns The continuity read before the dispose.
 */
async function releaseOutgoingCapture({ closesAwaited, deps, entry }: { readonly closesAwaited: WeakSet<Page>; readonly deps: TabReplacementDeps;
  readonly entry: StreamRegistryEntry; }): Promise<ReleasedCapture> {

  const oldSession = (entry.identity.mode === "capture") ? entry.identity.captureSession : null;
  const continuity = oldSession?.segmenter?.getContinuitySnapshot();

  oldSession?.dispose();

  const oldPage = entry.page;

  if(oldPage) {

    deps.unregisterManagedPage(oldPage);

    if(!oldPage.isClosed() && !closesAwaited.has(oldPage)) {

      closesAwaited.add(oldPage);

      LOG.debug("recovery:tab", "Closing the outgoing page for stream %s ahead of its replacement.", entry.streamIdStr);

      try {

        await withEvaluateBound(async () => oldPage.close(), { clock: deps.clock });
      } catch(error) {

        LOG.debug("recovery:tab", "The outgoing page's close did not settle ahead of its replacement: %s.", formatError(error));
      }
    }
  }

  return { continuity };
}

/**
 * Swaps a freshly established capture pipeline in for the one a stream is running on. This is deliberately a plain, non-async function: everything below runs in
 * a single synchronous frame, so no tick, client request, monitor pass, or termination can interleave between the old pipeline's disposal and the new one's
 * installation. Two segmenters therefore never write one HLS state, the registry never holds two pipelines, and the monitor's post-replacement state reset -
 * which reads the registry's segmenter immediately after this returns - is reading the new pipeline by construction rather than by timing.
 *
 * Keeping it a separate function rather than a block inside the handler is what protects that: an await added here is a syntax error rather than a review catch.
 *
 * The continuity read lives here, at the swap, and not at the top of the replacement. On a page still open, the old segmenter keeps producing throughout the
 * seconds the replacement page spends navigating and tuning, so its segment index, track timestamps, session statistics, and segment history all advance across
 * that window - a read taken before the tune would seed the new segmenter with a stale sequence and rewind the playlist.
 * @param options - The entry, the fresh pipeline, the outgoing page, and the codec label carried forward.
 */
function spliceReplacementCapture(options: SpliceReplacementCaptureOptions): void {

  const { captureResult, deps, entry, oldCaptureCodec, oldPage, released } = options;

  /* Read the outgoing segmenter's continuity at the last possible instant, then tear its pipeline down. The CaptureSession destroys the capture stream first, then
   * stops the segmenter. On a page still open the stream must go before this swap's close below, so chrome.tabCapture releases and a later acquisition does not fail
   * with "Cannot capture a tab with an active stream". A renderer crash's close may already have taken the page, ahead of this dispose, and Chrome refuses no later
   * acquisition after one, so the order binds this swap's own close alone. The session is null on the capture-pending identity a native fallback arrives with, which is
   * why the read is guarded. A close-first replacement made this release before its tune, so the swap takes the continuity that release read and releases nothing.
   */
  const oldSession = (!released && (entry.identity.mode === "capture")) ? entry.identity.captureSession : null;
  const continuity = released ? released.continuity : oldSession?.segmenter?.getContinuitySnapshot();

  if(oldSession) {

    LOG.debug("recovery:tab", "Disposing the outgoing capture pipeline at the swap.");
    oldSession.dispose();
  }

  // Release the outgoing page. A page still open has been serving the stream up to this instant, so the close is what ends it.
  if(oldPage && !released) {

    deps.unregisterManagedPage(oldPage);

    if(!oldPage.isClosed()) {

      LOG.debug("recovery:tab", "Closing the outgoing page for stream %s.", entry.streamIdStr);

      oldPage.close().catch((error: unknown) => {

        LOG.debug("recovery:tab", "Page close error during tab replacement: %s.", formatError(error));
      });
    }
  }

  /* Build the new segmenter on the continuity just read, and mark its first segment with a discontinuity tag so clients flush decoder state. The tag is
   * suppressed automatically when the new init segment turns out byte-identical to the old one. The segmenter cuts at the stream's own segment duration, so the
   * playlist's target duration holds across the replacement. A native fallback whose relay stored no segment arrives with no outgoing segmenter and its
   * placeholder still looping, so its capture switches from the placeholder as the setup's capture would, numbering past the reveal, its resume data already
   * consumed by the native upgrade.
   */
  const newSegmenter = createFMP4Segmenter({

    ...buildSegmenterEndHandlers(entry.id, entry.info.storeKey, captureResult.captureSession, { logSuffix: "after tab replacement" }),
    pendingDiscontinuity: true,
    ...(entry.hls.prerollLooping ? decideCaptureSwitch(entry, null) : { ...(continuity ? { continuity } : {}), prerollVariant: null }),
    segmentDuration: entry.settings.segmentDuration,
    streamId: entry.id
  });

  // Wire the new segmenter into the new capture session (attachSegmenter pipes the session's capture output into it), then re-point the entry at the new
  // pipeline and page. The identity is a pure literal because this is a within-mode replacement of the whole value, not a refresh of part of one, and its
  // acceleration mark is the new capture's own resolved encoder.
  captureResult.captureSession.attachSegmenter(newSegmenter);

  entry.identity = { captureCodec: oldCaptureCodec, captureSession: captureResult.captureSession,
    hardwareAccelerated: captureResult.captureSession.encoder.hardware, mode: "capture" };
  entry.page = captureResult.page;
}

/**
 * Creates a tab replacement handler for recovery from unresponsive browser tabs. The replacement builds before it tears down:
 *
 * 1. Create a fresh page and acquire its capture, and tune it, while the existing pipeline keeps producing segments for the client
 * 2. If anything fails before the swap, discard the fresh page and capture and leave the existing pipeline untouched - a logged recovery miss, not a lost recording
 * 3. Otherwise swap in one synchronous frame: read the old segmenter's continuity, dispose the old pipeline, close the old page, splice the new one in
 * 4. Return the new page and context for the monitor to continue on
 *
 * Because nothing is disposed until the swap, the monitor's single retry re-reads continuity from the outgoing segmenter on its second attempt, and on a page still
 * open a stream whose replacement keeps failing keeps serving its recording while the circuit breaker counts. A page that already died, taken by a renderer crash's close
 * or a user's closed tab, has no recording left to serve: these steps run the same, with nothing producing through them, and a failure there loses the recording, so
 * the monitor's failed-replacement net ends the stream.
 *
 * The handler preserves existing HLS segments and marks a discontinuity so clients know the stream parameters may have changed. The cost of the overlap is a
 * second capture and encoder running for the length of the tune, which the CPU and GPU carry.
 *
 * A service that holds one stream cannot overlap: it shows the fresh tab its limit screen while the stream's tab is open. Its handler closes first instead,
 * releasing the outgoing pipeline and page through releaseOutgoingCapture before the fresh tab tunes, so the stream pays a gap for the length of the tune. A
 * failed attempt leaves the capture released and its page closed or left to Chrome, so the monitor's retry tunes at once, awaiting no second close, and a round
 * whose attempts each fail ends the stream through the monitor's failed-replacement net.
 *
 * Note: This handler is only invoked for capture-mode streams, plus the native fallback that has already declared a pending capture identity. Native-mode
 * streams bypass video element monitoring entirely, so evaluate timeouts that trigger tab replacement cannot occur on one.
 *
 * @param numericStreamId - The stream's numeric ID for registry lookups.
 * @param streamId - The stream's string ID for logging.
 * @param url - The URL to navigate to.
 * @param profile - The site profile for video handling.
 * @param options - How the handler replaces.
 * @param options.closeFirst - Whether the handler closes the stream's tab before the fresh one tunes, for a service that holds one stream.
 * @param options.deps - The injected establishment collaborators, which the stream's setup carries from its own. Threaded so a test drives the real handler - its
 *                       discard of a replacement whose recording ended, and the swap itself - against a substituted establishment rather than a live Chrome.
 * @returns A handler that performs the replacement and resolves to the new page and context, or to null when the stream is gone or the attempt was abandoned
 *          before the swap.
 */
export function createTabReplacementHandler(
  numericStreamId: number,
  streamId: string,
  url: string,
  profile: ResolvedSiteProfile,
  { closeFirst, deps }: { readonly closeFirst: boolean; readonly deps: TabReplacementDeps }
): () => Promise<Nullable<TabReplacementResult>> {

  // The pages whose close a close-first release awaited, kept for the handler's life, so the monitor's second attempt on a page whose first close lapsed its bound
  // or rejected waits on no second close. A page leaves the set when nothing else holds it.
  const closesAwaited = new WeakSet<Page>();

  return async (): Promise<Nullable<TabReplacementResult>> => {

    const tabElapsed = startTimer();

    /* Get the current stream entry and its termination signal, which the establishment carries so a stream terminated mid-replacement stops at its tune, its
     * verdict wait and its re-entries rather than tuning a page nobody will hold. The signal's controller is registered for the life of the stream and released by its
     * termination, so a stream without one has ended just as surely as a stream whose entry is gone.
     */
    const stream = getStream(numericStreamId);
    const signal = stream ? getAbortSignal(stream.streamIdStr) : undefined;

    if(!stream || !signal) {

      LOG.debug("recovery:tab", "Tab replacement requested but stream %s no longer exists.", streamId);

      return null;
    }

    /* The codec label the replacement carries forward, read now off the identity that is still serving the stream. The label names the entry's codec decision,
     * and the replacement captures in that same codec at the same surface, so the label stays true across the swap: the fresh capture result carries no codec of
     * its own. The acceleration is not carried, because the fresh capture resolves an encoder of its own, which the swap reads.
     */
    const oldCaptureCodec = isCaptureIdentity(stream) ? stream.identity.captureCodec : null;

    // A close-first replacement releases the stream's pipeline and page before its tune. A stream terminated while the close was awaited has left the registry, and
    // has nothing to replace.
    const released = closeFirst ? await releaseOutgoingCapture({ closesAwaited, deps, entry: stream }) : null;

    if(released && !getStream(numericStreamId)) {

      LOG.debug("recovery:tab", "The stream ended while its tab closed ahead of its replacement.");

      return null;
    }

    // Create the replacement page and acquire its capture, with the existing pipeline still producing throughout unless it was released above.
    let captureResult;

    try {

      captureResult = await deps.createPageWithCapture({

        bitrateMode: stream.bitrateMode,
        codecString: stream.codecString,
        profile,
        settings: stream.settings,
        signal,
        surface: stream.surface,
        tabReplacement: true,
        url
      });
    } catch(error) {

      // A stream terminated during its replacement ends the establishment through its signal, and the termination logs the stream's end itself, so the failure
      // is noted at debug rather than warned about as a failed replacement.
      if(signal.aborted) {

        LOG.debug("recovery:tab", "The stream ended during its tab replacement: %s.", formatError(error));

        return null;
      }

      LOG.warn("Could not establish a replacement capture for this stream: %s.", formatError(error));

      /* A limit screen the fresh tab meets is learned as the walk learns one. PrismCast holds the service's other established streams there, and the stream's own
       * stuck tab while it is still open, a slot the fresh tab could not take. A close-first round has closed that tab, and one that finds no other stream there
       * records no held-none mark, as the walk's own reclaim records none, because the slot the closed tab held may not have freed yet.
       */
      if(error instanceof StreamLimitError) {

        const domain = extractDomain(url);
        const held = countHeldStreams(domain, numericStreamId) + ((!closeFirst && (stream.page?.isClosed() === false)) ? 1 : 0);

        if((held > 0) || !closeFirst) {

          recordStreamLimit({ domain, held });
        }
      }

      return null;
    }

    LOG.debug("timing:tab", "New page with capture created. (+%sms)", tabElapsed());

    /* Re-check before committing. The awaited establishment above yields the event loop for the length of a tune, so two things can have happened meanwhile: the
     * stream can have terminated - in which case termination found exactly one pipeline in the registry, the old one, and disposed it - or the fresh recording
     * can have died, which its session reads as ended from the recording's own completion or the stream's error, neither of which waits on anything reading the
     * stream. Until the swap the fresh capture is not the stream yet, so its death must not reach the circuit breaker - the stream it would terminate is the one
     * still on the old page. Either way the fresh page and capture are discarded in the teardown order every other site uses (dispose the session first
     * so chrome.tabCapture releases cleanly, then unregister the managed page, then close it). A build-before-swap stream is left exactly as it was, while a
     * close-first one's capture was released before its tune, so a round with no attempt that swaps ends it through the monitor's failed-replacement net. Once
     * the swap has committed, the fresh capture IS the stream, and a death after the swap reaches the stream through the monitor's next tick, which reads the
     * session the entry now holds.
     */
    const entry = getStream(numericStreamId);

    if(!entry || captureResult.captureSession.ended) {

      if(entry) {

        LOG.warn("The replacement capture ended before it took over.");
      }

      captureResult.captureSession.dispose();
      deps.unregisterManagedPage(captureResult.page);

      if(!captureResult.page.isClosed()) {

        captureResult.page.close().catch((error: unknown) => {

          LOG.debug("recovery:tab", "Page close error during aborted tab replacement: %s.", formatError(error));
        });
      }

      LOG.debug("recovery:tab", "Abandoned the tab replacement for stream %s - discarded the fresh page and capture session.", streamId);

      return null;
    }

    spliceReplacementCapture({ captureResult, deps, entry, oldCaptureCodec, oldPage: entry.page, released });

    LOG.info("Tab replacement complete. New capture started with segment continuity.");

    LOG.debug("timing:tab", "Tab replacement complete. Total: %sms.", tabElapsed());

    return {

      context: captureResult.context,
      page: captureResult.page
    };
  };
}

/**
 * The options a delivered-size recorder is built with.
 */
interface DeliveredSizeRecorderOptions {

  // Asks for a source's fitted preroll variants. Production passes the learned-size ask under the running configuration.
  readonly ask: (sourceKey: string) => Promise<void>;

  // The auth domain the source resolved to for this stream.
  readonly domain: string;

  // The key of the source the stream tuned, which the records are kept under.
  readonly sourceKey: string;
}

/**
 * Creates the delivered-size recorder a channel stream's health monitor reports its first-minute observation to. A learned size opens a record for the source the
 * stream tuned and a raised one lifts that source's newest record, each under the source and the auth domain the caller read once for the stream, so a source
 * order changed mid-stream cannot file this source's size under another source, and a fallback that plays leaves the other sources' records standing. Each event
 * then asks for the source's fitted preroll variants, because the record can move the surface the next stream tuning it captures at and that stream should find
 * its variant ready. The ask is not awaited, since an encode never holds up the monitor's tick.
 *
 * A record or a raise is logged at info only when the store reports that it changed the source's learned size, naming the learned size it changed to. The line
 * follows the learned size because the capture surface reads it, so a stream that repeats or alternates below it changes nothing PrismCast does: its learned
 * event goes to the recovery:resolution debug category, and its raised event writes only its own debug line. Each line names a size by its standard label where
 * it has one, as the dashboard and the Streaming line do.
 *
 * Exported so the recording and the ask are unit-tested through an injected ask, as createTabReplacementHandler is through its injected establishment; the
 * production ask is the scheduler's.
 * @param options - The stream's source, its domain, and the ask.
 * @returns The recorder the monitor calls with each observation event.
 */
export function createDeliveredSizeRecorder({ ask, domain, sourceKey }: DeliveredSizeRecorderOptions): (event: DeliveredSizeEvent) => void {

  const labelOf = (size: PixelSize): string => formatResolutionLabel(formatResolution(size.width, size.height));

  // The line a record or a raise that changed the source's learned size writes, naming the learned size it changed to.
  const noteLearned = (learned: PixelSize): void => {

    LOG.info("Learned that this channel delivers %s.", labelOf(learned));
  };

  return (event: DeliveredSizeEvent): void => {

    const label = labelOf(event.size);

    switch(event.kind) {

      case "learned": {

        const learned = recordDeliveredSize(sourceKey, domain, event.size);

        if(learned) {

          noteLearned(learned);
        } else {

          LOG.debug("recovery:resolution", "The channel still delivers %s.", label);
        }

        break;
      }

      case "raised": {

        const learned = raiseDeliveredSize(sourceKey, domain, event.size);

        LOG.debug("recovery:resolution", "Raised the size %s delivers to %s.", sourceKey, label);

        if(learned) {

          noteLearned(learned);
        }

        break;
      }
    }

    void ask(sourceKey);
  };
}

// Stream Initialization.

/**
 * What a stream tunes: a channel's sources, in the order validateChannel read them, which the tune walks until one plays, beside the channel's first source, the head
 * of its rank, which the tune's marks file the channel's record under, or an ad-hoc URL, which has no channel identity and so no sources, no record and one attempt.
 */
type StreamTarget =
  { firstSource: string; sources: TuneSources; url?: undefined } |
  { firstSource?: undefined; sources?: undefined; url: string };

/**
 * Returns the URL a target's tune reaches first: its first source's, or the ad-hoc URL.
 * @param target - What the stream tunes.
 * @returns The URL.
 */
function firstTuneUrl(target: StreamTarget): string {

  return target.sources ? target.sources[0].channel.url : target.url;
}

/**
 * Options for initializing a stream.
 */
type InitializeStreamOptions = StreamTarget & TuneRequest & {

  // Channel selector for multi-channel sites (e.g., "E-_East" for usanetwork.com/live). Only used for ad-hoc streams; predefined channels get their selector from
  // the channel definition via getProfileForChannel.
  channelSelector?: string;

  // Key for channelToStreamId registration and cleanup. For predefined channels, this is the channel key (e.g., "nbc"). For ad-hoc streams, this is the synthetic
  // hash key (e.g., "play-a1b2c3d4"). This value is used consistently for circuit breaker callbacks, tab replacement, and terminateStream.
  channelName: string;

  // Client IP address for Channels DVR API integration.
  clientAddress: Nullable<string>;

  /* Whether the request that started the stream and blocks on its setup is still there to hear the answer, read live at each of the walk's boundaries because the
   * request can leave at any moment of a long walk. A route that blocks hands it; a setup no request blocks on, a pretune's and the placeholder path's, hands none,
   * and its client is read through the stream's stamps alone.
   */
  clientWaiting?: () => boolean;

  // Click selector for play button overlays on ad-hoc streams. When set, also enables clickToPlay behavior.
  clickSelector?: string;

  // Whether to click an element to start playback. When true without clickSelector, clicks the video element.
  clickToPlay?: boolean;

  // Whether this stream is being pretuned ahead of a scheduled recording. Pretuned streams are exempt from idle timeout until a real client connects.
  preTuned?: boolean;

  // When true, the requesting client is an MPEG-TS consumer (e.g., Plex via HDHomeRun). Channels with separate audio renditions (e.g., Google DAI on BET/VH1)
  // cannot be natively streamed to MPEG-TS clients because the independent video and audio MPEG-TS segments have incompatible PAT/PMT tables from ad splicing.
  // These channels fall back to capture mode for MPEG-TS clients but use native streaming for HLS clients (Channels DVR).
  mpegTsClient?: boolean;
};

/* The collaborators a stream's setup reaches the browser boundary, the native relay and time through, injected as a default parameter, with the collaborators each
 * attempt's tab replacement handler is built with. Substituting them is what lets a test drive the real registration, the walk over a channel's sources, its time
 * limit, the native attempt, the segmenter's attachment and the success mark without a Chrome to set up against or minutes to wait, and read the URL each attempt
 * hands its replacement and its native relay.
 */
export interface InitializeStreamDeps {

  // The native coordinator the attempt that played tries its intercepted manifest with.
  readonly attemptNativeStreaming: typeof attemptNativeStreaming;

  // The clock the walk reads its instants from and arms its time limit on.
  readonly clock: Clock;

  readonly setupStream: typeof setupStream;

  // The collaborators each attempt's tab replacement handler establishes and releases through.
  readonly tabReplacement: TabReplacementDeps;
}

const defaultInitializeStreamDeps: InitializeStreamDeps = { attemptNativeStreaming, clock: systemClock, setupStream, tabReplacement: defaultTabReplacementDeps };

/**
 * Initializes a new HLS stream. This is the blocking wrapper used by callers that must wait for setup to finish.
 * Registers a pending stream entry with the channel-to-stream mapping, then awaits the full async setup.
 *
 * For the non-blocking path used by HLS playlist requests, see registerPendingStream() + completeStreamSetup() called from ensureChannelStream().
 *
 * @param options - Stream initialization options.
 * @param deps - The injected setup collaborators and clock; defaults to defaultInitializeStreamDeps.
 * @returns The stream ID on success, or null if the stream was terminated during setup.
 * @throws StreamSetupError if setup fails, or Error for unexpected failures.
 */
export async function initializeStream(options: InitializeStreamOptions,
  deps: InitializeStreamDeps = defaultInitializeStreamDeps): Promise<Nullable<number>> {

  const { channelName, sources } = options;

  // Reserve a capacity slot before registering the pending entry. This is the same single-source-of-truth gate used by the preroll path, applied here so the
  // callers that must wait for setup to finish gate capacity at the registration site - while the new stream is still excluded from the count - rather than
  // relying on a downstream self-counting check that would double-count this stream against its own slot and spuriously reject the final slot. On failure we throw
  // the same StreamSetupError(503) the callers already handle, so their error responses and HDHomeRun headers come from the same refusal.
  if(!reserveStreamSlot()) {

    throw new StreamSetupError(
      "Concurrent stream limit reached.",
      503,
      "Maximum concurrent streams (" + String(CONFIG.streaming.maxConcurrentStreams) + ") reached. Try again later."
    );
  }

  // Allocate stream IDs. For predefined channels, use the channel name for the stream ID prefix. For ad-hoc streams, omit it so generateStreamId derives a prefix
  // from the URL (e.g., "foxsports-abc123"), which is more informative in logs.
  const numericStreamId = getNextStreamId();
  const streamIdStr = generateStreamId(sources ? channelName : undefined, firstTuneUrl(options));

  // Register a pending entry in the stream registry. This allows concurrent requests for the same channel to find the stream immediately.
  const entry = createPendingEntry({ ...options, hls: createHLSState(), numericStreamId, streamIdStr });

  try {

    return await completeStreamSetup({ ...options, entry }, deps);
  } catch(error) {

    // Skip logging - callers (startHLSStream, handlePlayStream, handleMpegTsStream) handle the re-thrown error with their own error responses and logging.
    handleSetupFailure(numericStreamId, channelName, error, false);

    throw error;
  }
}

// Pending Stream Registration.

/**
 * Options for registering a pending stream.
 */
interface RegisterPendingStreamOptions {

  // The channel key for registration and deduplication.
  readonly channelName: string;

  // Client IP address for Channels DVR API integration.
  readonly clientAddress: Nullable<string>;

  // Whether the request turned fallback off, which the entry carries for every request that would join it.
  readonly fallbackOff?: boolean;

  // The channel's first source, the head of its rank, which the tune's marks file the channel's record under.
  readonly firstSource: string;

  // Express request object for deriving the base URL.
  readonly req: Request;

  // The sources the tune walks, the first of which is the one whose learned size fits the stream's capture surface.
  readonly sources: TuneSources;
}

/**
 * Registers a pending stream entry in the registry with deferred preroll. This is the synchronous Phase 1 (registration) of the stream initialization the module
 * header describes, used by the HLS playlist handler. The pending entry has a real stream ID but no playlist yet - the response is held until either the preroll
 * timer fires (after PREROLL_DELAY_MS) or real content arrives from the segmenter/native proxy. A stream whose tune finishes before the timer skips preroll
 * entirely, and one still tuning gets preroll content after the delay, looping until live content's first segment is ready. Every registration arms the
 * placeholder, because how long a tune takes is known only once it ends, so the timer decides which streams play it, unless a relay that follows no placeholder
 * disarms the timer when it starts.
 *
 * The entry is created first and the preroll is armed after, its variant chosen from the surface and codec the entry carries, so the preroll a client plays and
 * the capture that follows it agree on the surface and the codec. A stream whose exact variant is not ready plays the nearest ready one and asks the scheduler
 * for nothing, so no encode starts beside a tune. Exported for unit-test coverage of that order: the function is synchronous and touches no browser, so its suite
 * drives it directly. Production callers reach it only through ensureChannelStream(), which admits a registration only while some variant is ready.
 * @param options - The channel's key, the client's address, whether the request turned fallback off, the channel's first source, the request, and the sources the
 *   tune walks.
 * @returns The registered pending entry, which carries the stream's ids, settings, surface and codec down to its setup.
 */
export function registerPendingStream(options: RegisterPendingStreamOptions): StreamRegistryEntry {

  const { channelName, clientAddress, fallbackOff, firstSource, req, sources } = options;
  const numericStreamId = getNextStreamId();
  const streamIdStr = generateStreamId(channelName, sources[0].channel.url);

  // Register the pending entry, which decides the stream's surface and codec, then arm the preroll from them. The registration and the arming run in one
  // synchronous frame, so no request can read the entry between them.
  const entry = createPendingEntry({ channelName, clientAddress, fallbackOff, firstSource, hls: createHLSState(), numericStreamId, preTuned: false, sources,
    streamIdStr });

  armPreroll({ entry, req, seed: "deferred" });

  return entry;
}

/**
 * Derives the server's external URL from a request, the base every absolute preroll segment URL is built on: the forwarded host when a proxy names one, the
 * request's own host otherwise, and the configured listener as the last resort.
 * @param req - The request a client made.
 * @returns The base URL (e.g., "http://192.168.1.100:5589").
 */
function requestBaseUrl(req: Request): string {

  const forwardedHost = req.get("x-forwarded-host");
  const host = forwardedHost ? (forwardedHost.split(",")[0] ?? "").trim() : req.get("host");

  return req.protocol + "://" + (host ?? (CONFIG.server.host + ":" + String(CONFIG.server.port)));
}

/**
 * Options for arming a stream's preroll.
 */
interface ArmPrerollOptions {

  // The stream's registry entry, whose surface, codec and settings choose the variant and whose HLS state is armed.
  readonly entry: StreamRegistryEntry;

  // The request whose host the preroll's absolute URLs are built on.
  readonly req: Request;

  // When the standalone preroll playlist is first seeded: after PREROLL_DELAY_MS for a stream registered by its first request, and at once for a pretuned stream a
  // request joins while it is still tuning, a tune that is slow already.
  readonly seed: "deferred" | "immediate";
}

/**
 * Arms a stream's preroll in one step: the resume position its playlists continue from, the base URL, the variant chosen from the entry's surface and codec, the
 * loop, and the seeding of the standalone playlist. A stream with no ready variant arms nothing and blocks its requests until setup completes.
 *
 * The base URL and the variant are set at once so the segmenter and native proxy can read them whether or not the seed has happened. They are structural
 * properties of the preroll system - they determine segment index offsets, the variant's URL paths, and composite playlist behavior - while the seed controls only
 * the client-facing timing. Decoupling these ensures correct behavior when setup completes before the timer fires: the segmenter or the native proxy is created
 * then, while the seed can still come before live content's first segment does. The resume position is read once, here, and the seed, the playlist regeneration
 * and the segmenter's creation all take it, so an entry whose TTL expires mid-tune cannot leave them disagreeing, and a resumed stream's preroll continues the prior
 * session's sequences.
 *
 * The loop runs from here until live content's first segment is ready, so the placeholder covers a tune and the wait after it however long they take. A deferred seed is
 * a one-shot on the system clock whose handle the single disarm point disposes, so cancelPrerollTimer() stops it once real content arrives or preroll state is otherwise
 * invalidated.
 * @param options - The entry, the request, and when to seed.
 */
function armPreroll({ entry, req, seed }: ArmPrerollOptions): void {

  const { hls } = entry;
  const variant = choosePrerollVariant(prerollKeyFor({ codec: entry.codec, settings: entry.settings, surface: entry.surface }));

  if(!variant) {

    return;
  }

  const baseUrl = requestBaseUrl(req);

  hls.resumePosition = getResumePosition(entry.info.storeKey, systemClock.now());
  hls.prerollBaseUrl = baseUrl;
  hls.prerollVariant = variant;
  hls.prerollLooping = true;

  // Record the preroll start time and seed the initial progressive playlist, waking every request parked on the entry. On subsequent polls, sendPlaylistResponse()
  // regenerates the playlist with an advancing window based on elapsed time from this start time, simulating a live stream. The reveal at the seed instant is the
  // initial window, and its limit is read then, because a deferred seed can fire after the switch to live was decided.
  const seedPlaylist = (): void => {

    const seededAt = systemClock.now();

    hls.prerollStartTime = seededAt;
    hls.playlist = generatePrerollPlaylist({ baseUrl, limit: prerollRevealLimit(hls), now: seededAt, prerollStartTime: seededAt, resumePosition: hls.resumePosition,
      variant });
    hls.signalPlaylistReady();
  };

  if(seed === "immediate") {

    seedPlaylist();

    return;
  }

  hls.prerollTimer = systemClock.schedule(seedPlaylist, PREROLL_DELAY_MS);
}

// Pending Entry Helpers.

/**
 * Options for creating a pending stream entry: what the stream tunes, a channel's sources or an ad-hoc URL, beside its registration facts. The first source's channel
 * names the stream, its learned size fits the capture surface and its URL is the entry's first.
 */
type CreatePendingEntryOptions = StreamTarget & {

  // Key for channelToStreamId registration.
  channelName: string;

  // Client IP address for Channels DVR API integration.
  clientAddress?: Nullable<string>;

  // Whether the request or the pretune that started the stream turned fallback off.
  fallbackOff?: boolean;

  // Pre-created HLS state, which the entry carries. A preroll registration stamps its preroll fields after the entry exists, because the variant is chosen from
  // the surface and codec the entry decides.
  hls: HLSState;

  // Pre-allocated numeric stream ID.
  numericStreamId: number;

  // Whether this stream is being pretuned ahead of a scheduled recording.
  preTuned?: boolean;

  // Pre-allocated string stream ID for logging.
  streamIdStr: string;
};

/**
 * Creates a pending stream entry in the registry, registers the stream's termination controller under its string id, and sets the channel-to-stream mapping.
 * The entry has null page, segmenter, and other browser-related fields that are filled in asynchronously by completeStreamSetup(), and no source attempt until
 * that setup begins one. This is the shared core of the non-blocking preroll path (registerPendingStream) and the blocking path (initializeStream).
 *
 * This is the one place a stream's settings are copied out of the running configuration, and the one place its capture codec, its bitrate mode and its capture
 * surface are decided. The entry carries each read-only for the stream's whole life, so a save, a newly learned size or a GPU change reaches the streams
 * registered after it and never one already running.
 *
 * Exported for unit-test coverage of the decision for a stream with no channel, an ad-hoc URL stream, which no exported registration path reaches without a
 * browser. Production callers reach this only through registerPendingStream() and initializeStream().
 * @param options - Pending entry options.
 * @returns The registered entry, the one carrier of the stream's ids, settings, surface, codec, bitrate mode, and start instant down to its setup.
 */
export function createPendingEntry(options: CreatePendingEntryOptions): StreamRegistryEntry {

  const { channelName, hls, numericStreamId, streamIdStr } = options;
  const first = options.sources?.[0];

  // The registration instant, read once so the one instant stamps both the access time and the entry's start.
  const now = systemClock.now();
  const settings = snapshotStreamSettings(CONFIG);

  /* The stream's capture surface is fitted beneath the preset its settings name to the size the source its tune reaches first has delivered, held to that
   * source's auth domain, and its codec is decided from the allowlist its settings carry. The surface and the codec read the stream's own copy, so a save
   * reaches the streams registered after it and never this one. An ad-hoc stream has no source to have learned a size for, so it captures at the preset.
   */
  const surface = resolveChannelCaptureSurface({ settings, sourceKey: first?.key ?? null });
  const codec = getEffectiveCaptureCodec(settings.captureCodecs);

  // The bitrate mode is the stream's saved mode where this machine holds it with the stream's codec and variable where it does not, decided here beside the codec
  // it depends on, so every capture the stream establishes asks for a mode its encoder holds and the acquired-capture warning is left to a genuine refusal.
  const bitrateMode = resolveVideoBitrateMode(settings.videoBitrateMode, codec);

  // The codec string names the codec's profile and the level the stream's surface, frame rate and bitrate derive, computed once here so every capture the stream
  // establishes, its tab replacements included, encodes at the one string.
  const codecString = getCaptureCodecString(codec, { bitrate: settings.videoBitsPerSecond, frameRate: settings.frameRate, height: surface.height,
    width: surface.width });

  const entry: StreamRegistryEntry = {

    bitrateMode,
    channelName: first?.channel.name ?? null,
    clientAddress: options.clientAddress ?? null,
    codec,
    codecString,
    fallbackOff: options.fallbackOff ?? false,
    firstSource: options.firstSource ?? null,
    hls,
    id: numericStreamId,
    identity: makePendingCaptureIdentity(),
    info: {

      lastPlaylistRequest: now,
      storeKey: channelName
    },
    monitor: null,
    mpegTsClientCount: 0,
    page: null,
    preTuned: options.preTuned ?? false,
    probeIdentity: null,
    settings,
    sourceAttempts: [],
    startTime: now,
    streamIdStr,
    surface,
    url: firstTuneUrl(options)
  };

  /* The stream's termination controller is registered here, beside the entry, for the stream's whole life, and terminateStream aborts and releases it. Its setup
   * is handed the signal and the evaluate calls inside read the controller through the stream context, so a termination at any moment of the setup reaches every
   * wait the setup is in, and a stream has one controller however many establishments its setup makes.
   */
  registerAbortController(streamIdStr, new AbortController());
  registerStream(entry);
  setChannelStreamId(channelName, numericStreamId);

  return entry;
}

/**
 * Handles stream setup failure by recording the failure's status on the pending entry, marking channel health, terminating the entry, and optionally logging the
 * error. The blocking path (initializeStream) skips logging because it re-throws for callers to handle. The non-blocking path (ensureChannelStream .catch) logs
 * because there is no outer handler. A failure that arrives after the stream's own termination is that termination's consequence and is only noted at debug.
 *
 * The channel's health is marked once, from the attempts the stream recorded, because each attempt's failure was read as it settled. A throw after a source played
 * marks that source, the tuned one, when the throw is a failure that marks. A walk no source played marks the source it tried first, the head of the channel's
 * rank unless that source probably could not play and moved to the end of the walk, when any of its attempts failed in a way that marks: a browser refusal or a
 * service's stream limit marks nothing, because the refusal is the browser's state and the limit a busy service, and neither says the channel failed, so a walk
 * whose every failure was one marks no channel. Which failures mark is read through classifyTuneFailure, the one reading of a tune's failure. An ad-hoc stream
 * records no attempt and marks nothing.
 *
 * A browser refusal (isBrowserRefusal) is noted at debug rather than warned about, because the browser's own alarm already told the operator once and a client
 * retries every few seconds for as long as the browser refuses. The entry's recorded status, the termination and the status emit stand for every failure, a
 * refusal included.
 *
 * Exported for unit-test coverage of the ordering the recorded status depends on. Production callers reach this only through the setup paths above, never directly.
 * @param numericStreamId - The pending entry's numeric stream ID.
 * @param channelName - The channel key for health tracking and termination.
 * @param error - The error that caused the failure, the walk's last.
 * @param logError - Whether to log the error. False when the caller will re-throw (blocking path), true when fire-and-forget (non-blocking path).
 */
export function handleSetupFailure(numericStreamId: number, channelName: string, error: unknown, logError = true): void {

  const entry = getStream(numericStreamId);

  /* An entry that is gone was terminated, the only way an entry leaves the registry, and a setup that fails after its stream's termination fails because of it:
   * the termination aborts the stream's signal, which ends the setup's waits and evaluates. The termination already logged the stream's end and woke every
   * waiting request, so this failure marks no channel against a tune that was never allowed to finish and logs no second termination.
   */
  if(!entry) {

    LOG.debug("streaming:setup", "Stream setup for %s ended with the stream's termination: %s.", channelName, formatError(error));

    return;
  }

  /* Record what this failure answers with before anything tears the entry down. terminateStream unregisters the entry in the same synchronous run in which it
   * wakes every request waiting on this stream, so a request that resumes afterward finds nothing in the registry to read - the status has to be on the entry
   * object by then. A waiting request holds its own reference to that object, taken before its wait, and reads the status through it.
   */
  entry.hls.setupFailure = describeSetupFailure(error);

  const refused = isBrowserRefusal(error);
  const [first] = entry.sourceAttempts;
  const played = entry.sourceAttempts.find(({ outcome }) => outcome?.kind === "played");
  const walkMarks = entry.sourceAttempts.some(({ outcome }) => (outcome !== null) && (outcome.kind !== "played") && outcome.marks);
  const marked = played ? (classifyTuneFailure(error).marks ? played.key : null) : (walkMarks ? first?.key : null);

  // Mark channel health as failed, under the channel's first source when the tune began, the head of its rank, which its entry carries, naming the source the
  // reading above settled on.
  if(first && marked) {

    markChannelFailure(channelName, { domain: getAuthDomainForChannel(marked), firstSource: entry.firstSource ?? first.key, source: marked });
  }

  // Clean up the pending entry.
  terminateStream(numericStreamId, channelName, "setup failed");
  void emitCurrentSystemStatus();

  // Only log when the error won't be caught and logged by an outer handler (non-blocking fire-and-forget path).
  if(logError) {

    if(error instanceof StreamSetupError) {

      // A refusal is noted at debug: the browser's own alarm told the operator once, and the client retries for as long as the browser refuses.
      if(refused) {

        LOG.debug("streaming:setup", "The browser refused the tune for %s: %s.", channelName, formatError(error.cause));
      } else {

        LOG.warn("Stream setup failed for %s: %s.", channelName, error.userMessage);
      }
    } else {

      LOG.error("Unexpected error during stream setup for %s: %s.", channelName, formatError(error));
    }
  }
}

// Async Stream Setup - Native and Capture Path Helpers.

/**
 * Result from attempting native streaming. Contains the fields needed by the caller to log quality info and emit status.
 */
interface NativeStreamingResult {

  codec: Nullable<string>;
  quality: string;
}

/**
 * Options for attempting the native upgrade.
 */
interface NativeProxyOptions {

  // The stream's registry entry, read for its key, its id, and its preroll state.
  readonly entry: StreamRegistryEntry;

  // Whether the client is an MPEG-TS consumer.
  readonly mpegTsClient?: boolean;

  // The stream setup result from setupStream().
  readonly setup: StreamSetupResult;

  // The URL the attempt that played tuned, which the native proxy and the manifest re-establishment use.
  readonly url: string;
}

/**
 * Attempts to upgrade the stream from capture to native HLS. Consumes the manifest interception already finalized by setupStream(), probes the manifest, creates a
 * native proxy, stops the capture pipeline, suppresses page audio, and updates the registry entry. Returns the codec and formatted quality string on success, or
 * null if native is not viable.
 * @param options - The stream's entry, its setup result, the requested URL, and whether the client is an MPEG-TS consumer.
 * @param deps - The setup collaborators, whose native coordinator the attempt runs.
 * @returns The native codec and quality info, or null if native streaming was not viable.
 */
async function startNativeProxy(options: NativeProxyOptions, deps: InitializeStreamDeps): Promise<Nullable<NativeStreamingResult>> {

  const { entry, mpegTsClient, setup, url } = options;
  const { id: numericStreamId, info: { storeKey: channelName } } = entry;

  if(!setup.manifestInterception) {

    return null;
  }

  // The manifest interception was finalized and verified during setupStream(). By the time we get here, setup.manifestInterception.promise has already resolved
  // (or is about to) with the URL setupStream verified. We just consume it.

  // The re-establishment capability closes over the stream's own tune facts here, in the layer that owns them: a token-refresh reload re-acquires its
  // manifest through the stream's real tune rather than a bare navigation. The page stays a parameter rather than a captured value because the callers
  // own the page reference - the monitor hands its own current page to every recovery action it drives.
  const reestablishManifest = (page: Page): Promise<Nullable<ManifestInterceptionResult>> => {

    return reestablishChannelManifest({ channelName: setup.channelName, page, profile: setup.profile, streamIdStr: setup.streamId, url });
  };

  const nativeResult = await deps.attemptNativeStreaming({

    channelName,
    interceptionPromise: setup.manifestInterception.promise,
    mpegTsClient,
    onError: (error) => {

      if(isTerminationInitiated(numericStreamId)) {

        return;
      }

      // Log the error and clear the probe cache. The proxy has already stopped itself (set errorThresholdReached + stopped). The monitor detects
      // hasErrored() on the next 2-second tick and triggers L3 fallback to capture mode, preserving the stream for the DVR client.
      LOG.warn("Native proxy error for %s: %s. Falling back to capture.", channelName, formatError(error));

      clearProbeCache(channelName);
    },
    onFeedApplied: (metadata) => {

      // The registry write stays in the streaming layer, exactly as the error report above does: native reports upward and the layer that owns the entry is the
      // layer that writes it. A refresh can land on a different rung of the service's ladder, so the status display reads the quality the stream is actually
      // serving rather than the one it tuned to. An entry that is already gone means the stream is terminating, which is nothing to record.
      const refreshed = getStream(numericStreamId);

      if(!refreshed) {

        return;
      }

      applyNativeQualityRefresh(refreshed, metadata);
    },
    page: setup.page,
    prerollVariant: entry.hls.prerollVariant,
    probeIdentity: setup.probeIdentity,
    reestablishManifest,
    streamId: numericStreamId,
    streamIdStr: setup.streamId,
    url
  });

  if(!nativeResult) {

    return null;
  }

  const currentStream = getStream(numericStreamId);

  if(!currentStream) {

    nativeResult.proxy.stop();

    return null;
  }

  // Dispose the capture pipeline - native streaming replaces it entirely. No segmenter has been attached yet (native is attempted before createCaptureSegmenter), so
  // disposal destroys the capture stream, which sends the recording's stop.
  setup.captureSession.dispose();

  // Consume the persisted capture-mode resume data for this channel. Resume data seeds an fMP4 segmenter's starting sequence and init segment for capture continuity
  // across restarts; createCaptureSegmenter consumes it on the capture path. On this native-upgrade path that segmenter is never created, so without this delete the
  // resume entry would linger until TTL and could be mis-applied to a later capture-mode stream for the same channel. Native streaming carries its own segment
  // sequencing (MPEG-TS or fMP4, per the source), so the capture resume state is obsolete the moment we commit to native.
  deleteResumeData(channelName);

  /* Update the registry entry to reflect native mode. A relay with muxed audio switches from the placeholder itself, at its first stored segment. A relay with
   * separate audio follows no placeholder, because the placeholder is muxed video and audio and cannot be split into separate renditions, so its master playlist
   * replaces the placeholder outright: a placeholder already seeded keeps looping until that playlist, whose arrival ends the loop. A relay of MPEG-TS segments
   * follows no placeholder seeded after it starts, because its segments cannot follow the placeholder's fMP4 initialization in one window. A relay that follows no
   * placeholder this way disarms the deferred seed, so a stream not yet seeded is never seeded and its waiting requests take the relay's first playlist.
   */
  currentStream.hls.hasAudio = nativeResult.hasAudio;

  if(nativeResult.hasAudio || (nativeResult.container === "ts")) {

    cancelPrerollTimer(currentStream.hls);
  }

  // The mode flip is one whole-identity replacement written as a pure literal, so the capture pipeline this stream no longer has cannot survive the transition.
  currentStream.identity = {

    captureCodec: nativeResult.codec,
    mode: "native",
    nativeBandwidth: nativeResult.bandwidth,
    nativeContainer: nativeResult.container,
    nativeProxy: nativeResult.proxy,
    nativeResolution: nativeResult.resolution,
    reestablishManifest
  };

  // The stream is native from here, and the preroll scheduler's settle gate waits only on capture streams, so an encode it held back for this one may start at once.
  drainPrerollEncodes();

  // Start the native proxy. Init readiness is conditional on the container. An MPEG-TS source carries its own PAT/PMT codec configuration in every segment and
  // has no separate init to wait for, so readiness is signaled here and MPEG-TS clients are released immediately rather than blocking on waitForInitSegment()
  // until it times out. An fMP4 source does have an init, and the store signals readiness when the video track's first one lands - video because the consumer
  // waiting on this signal is the remux path, which resolves the video init. The coordinator never returns a successful result without a container, so the
  // immediate signal here covers only an MPEG-TS source.
  nativeResult.proxy.start();

  if(nativeResult.container !== "fmp4") {

    currentStream.hls.signalInitSegmentReady();
  }

  // Suppress audio on the browser page. The page stays alive for token refresh but the video element's audio is not part of the native stream - without
  // suppression, it plays audibly on the local machine.
  await suppressPageAudio(setup.page);

  LOG.debug("native:coordinator", "Capture pipeline stopped for %s. Native proxy active.", channelName);

  return { codec: nativeResult.codec, quality: formatNativeQuality(nativeResult.bandwidth, nativeResult.codec, nativeResult.resolution) };
}

/**
 * What a resuming segmenter is told to continue from.
 */
export interface BuildResumeContinuityOptions {

  // How many preroll segments precede the real ones, or zero when no preroll window is in play.
  readonly prerollSegmentCount: number;

  // The position the registration read, which a preroll playlist has served from, or null when no resume entry was inside the TTL at registration.
  readonly registeredPosition: Nullable<ResumePosition>;

  // The prior session's state read back from disk at the segmenter's creation, or null when no resume entry is inside the TTL then.
  readonly resumeData: Nullable<ResumeData>;
}

/**
 * Derives what a segmenter continues from, which on a fresh stream is nothing at all. The position it continues from is the registration's when a preroll
 * precedes it, because the preroll playlist served from that position, and the creation's own peek otherwise, there being no preroll playlist to agree with. A
 * resume carries the prior session's timestamps and init version, and its init segment only when no preroll window precedes it - the preroll init differs from
 * the real one, so a byte match there would suppress a discontinuity the boundary genuinely needs. Session statistics are deliberately absent: a resume from disk
 * has none, and inventing an empty set would tell the segmenter a live prior session is continuing and count a tab replacement that never happened. The
 * starting index accounts for both the resume position and the preroll segment range whenever either contributes one.
 *
 * A resume also carries a segment history that lists no segment and holds the persisted discontinuity count as pruned, because every earlier marker is already
 * off the front of a window that starts empty. Behind a preroll the history also holds the marker the preroll playlist put on the preroll's first index, which is
 * the persisted index, because the preroll opens a new timeline there whether or not its playlist was served. A resume with neither a preroll nor a count above
 * zero carries no history.
 *
 * Each member is present only when this resume genuinely carries it, because the segmenter reads presence rather than value: an absent member and a member set
 * to an empty or zero stand-in mean different things to it.
 *
 * @param options - The resume record, the registered position, and the preroll accounting to derive from.
 * @returns The continuity the segmenter is constructed with.
 */
export function buildResumeContinuity(options: BuildResumeContinuityOptions): SegmenterContinuity {

  const { prerollSegmentCount, registeredPosition, resumeData } = options;

  // With a preroll, the position is the registration's, which the preroll playlist served, so the segmenter continues that playlist's sequences even when the entry
  // expired after the registration read it. Without one, it is the creation's own peek, there being no preroll playlist to agree with.
  const position = (prerollSegmentCount > 0) ? registeredPosition : resumeData;

  return {

    ...(resumeData ? {

      initialTrackTimestamps: resumeData.trackTimestamps,
      ...((prerollSegmentCount === 0) ? { previousInitSegment: resumeData.initSegment } : {}),
      startingInitVersion: resumeData.initVersion
    } : {}),

    // A resume carries the persisted count as pruned, every earlier marker already off the front of a window that starts empty. Behind a preroll it also lists the
    // marker its preroll playlist put on the preroll's first index, the preroll occupying the indices from the persisted index up to the starting index whether or
    // not its playlist was served. A resume with neither carries nothing a fresh segmenter's state lacks, so the member is absent then.
    ...((position && ((prerollSegmentCount > 0) || (position.discontinuityCount > 0))) ? {

      priorSegmentHistory: {

        discontinuityIndices: new Set<number>((prerollSegmentCount > 0) ? [position.segmentIndex] : []),
        prunedDiscontinuityCount: position.discontinuityCount,
        segmentDurations: new Map<number, number>(),
        segmentTimestamps: new Map<number, number>()
      }
    } : {}),

    ...(((position !== null) || (prerollSegmentCount > 0)) ? { startingSegmentIndex: (position?.segmentIndex ?? 0) + prerollSegmentCount } : {})
  };
}

/**
 * The members a capture segmenter takes from its stream's placeholder: the continuity it numbers from, the preroll its composite playlist lists, and whether its
 * first segment opens a new timeline.
 */
type CaptureSwitch = Pick<FMP4SegmenterOptions, "continuity" | "pendingDiscontinuity" | "prerollBaseUrl" | "prerollSegmentCount" | "prerollVariant">;

/**
 * Decides a stream's switch to live as a capture segmenter is created for it, and answers the members that segmenter is built with. The capture's first segment
 * is ready then, or within one keyframe interval of it, because the recording runs from before the tune's navigation and the capture stream holds its fragments
 * until the segmenter reads them, so a looping placeholder switches here, on the clock the reveal reads, before any reader of the boundary. The instant is read
 * fresh, because a native attempt can run between a tune's completion and its capture while the placeholder goes on revealing, and a boundary behind the reveal
 * would rewind what a client was already shown. A stream that armed no placeholder, or whose switch is decided, keeps the boundary it holds. A capture follows
 * the placeholder the same way wherever its segmenter is created: the setup's, and a native fallback's whose relay stored no segment, build through here.
 * @param entry - The stream's registry entry, read for its preroll state and its registered resume position.
 * @param resumeData - The prior session's state the segmenter's creation peeked, or null when none was inside the TTL or the stream consumed it.
 * @returns The segmenter's continuity, preroll and discontinuity members.
 */
function decideCaptureSwitch(entry: StreamRegistryEntry, resumeData: Nullable<ResumeData>): CaptureSwitch {

  const prerollSegmentCount = commitPrerollBoundary(entry.hls, systemClock.now());

  return {

    continuity: buildResumeContinuity({ prerollSegmentCount, registeredPosition: entry.hls.resumePosition, resumeData }),

    // A preroll in the segmenter's window, and the pending discontinuity at its boundary, which a resume needs too.
    ...((prerollSegmentCount > 0) ? { prerollBaseUrl: entry.hls.prerollBaseUrl, prerollSegmentCount, prerollVariant: entry.hls.prerollVariant } :
      { prerollVariant: null }),
    ...((resumeData || (prerollSegmentCount > 0)) ? { pendingDiscontinuity: true } : {})
  };
}

/**
 * Options for creating a capture stream's segmenter.
 *
 * Exported for unit-test coverage of createCaptureSegmenter(), whose suite builds these options the way completeStreamSetup() does.
 */
export interface CaptureSegmenterOptions {

  // The stream's registry entry, read for its key, its id, its preroll state, its registered resume position, and its settings.
  readonly entry: StreamRegistryEntry;

  // The instant the resume data's TTL is measured against.
  readonly now: number;

  // The stream setup result from setupStream().
  readonly setup: StreamSetupResult;
}

/**
 * Creates the fMP4 segmenter for capture mode streams. Reads resume data, creates the segmenter with preroll and resume configuration, and attaches it to the
 * capture session (which pipes the session's capture output into it). Resume data is consumed only after the segmenter is successfully attached to a non-disposed
 * session, ensuring it survives if the stream was terminated during setup or its recording ended before the attach.
 *
 * Exported for unit-test coverage of the end handlers it attaches and of the setup's answer to a recording that ended before the attach. Production callers reach
 * this only through completeStreamSetup().
 * @param options - The stream's entry, its setup result, and the instant the resume data's TTL is measured against.
 * @returns True if the segmenter was attached, false if the stream was terminated during setup (the session was already disposed) or is terminated here because
 *          its recording ended before the attach.
 */
export function createCaptureSegmenter(options: CaptureSegmenterOptions): boolean {

  const { entry, now, setup } = options;
  const { id: numericStreamId, info: { storeKey: channelName } } = entry;

  /* A recording that ended before its segmenter attached is the setup's to answer, because the monitor's ladder answers a dead recording only once the segmenter
   * is attached: a replacement started now would meet this setup's own attach on a session the swap disposed. So the stream terminates here, before the resume
   * peek, leaving the resume data for the channel's next stream. Nothing yields between this read and the attach below, so a recording that dies after it is
   * the monitor's, read on its next tick with the segmenter in place.
   */
  if(setup.captureSession.ended) {

    LOG.warn("The tab's recording ended before the stream could use it, so the stream cannot start.");

    terminateStream(numericStreamId, channelName, "recording ended during setup");
    void emitCurrentSystemStatus();

    return false;
  }

  // Peek at resume data from a previous shutdown without consuming it. The data is consumed (deleted) only after the segmenter is successfully created and
  // stored in the registry. This ensures resume data survives if segmenter creation fails - the next stream start retries with the same resume state instead
  // of losing it and causing an HLS sequence reset.
  const resumeData = peekResumeData(channelName, now);

  // Announce the resume once per resumed capture stream, before the segmenter is built, so a stream terminated mid-setup still reports the session it resumed.
  if(resumeData) {

    logStreamResume({ displayName: entry.channelName ?? entry.info.storeKey, resumeData });
  }

  // Create the fMP4 segmenter on the stream's switch to live, decided as it is created. When preroll is active, it includes preroll entries in its sliding window
  // via the compositor, and the pending discontinuity at the preroll-to-real boundary is always needed.
  const segmenter = createFMP4Segmenter({

    ...decideCaptureSwitch(entry, resumeData),
    ...buildSegmenterEndHandlers(numericStreamId, channelName, setup.captureSession),
    segmentDuration: entry.settings.segmentDuration,
    streamId: numericStreamId
  });

  // Attach the segmenter to the capture session. attachSegmenter pipes the session's capture output into the segmenter. If the stream was terminated mid-setup, the
  // session is already disposed and attachSegmenter stops the orphan segmenter instead of wiring it - the single home for that rare-race cleanup.
  setup.captureSession.attachSegmenter(segmenter);

  if(setup.captureSession.disposed) {

    // The stream was terminated during setup (rare race). attachSegmenter already stopped the orphan; leave the resume data intact so the next stream start for this
    // channel can retry with it rather than losing it to an HLS sequence reset.
    return false;
  }

  // The segmenter is created, piped, and owned by the session. Consume the resume data so it is not reused on a subsequent stream start for the same channel.
  if(resumeData) {

    deleteResumeData(channelName);
  }

  return true;
}

/**
 * Options for completing stream setup.
 */
type CompleteStreamSetupOptions = InitializeStreamOptions & {

  // The pending entry, registered before setup began. It carries the stream's ids, its settings, and its start instant.
  entry: StreamRegistryEntry;
};

/**
 * Options for filling a pending entry with what its setup produced.
 */
export interface FillPendingEntryOptions {

  // The instant setup completed, which starts the stream's idle clock.
  now: number;

  // What setup produced for the entry: the capture session, the health monitor, the page, the probe-cache identity and the URL.
  setup: Pick<StreamSetupResult, "captureSession" | "monitor" | "page" | "probeIdentity" | "url">;

  // The pending entry, still registered when setup completed.
  stream: StreamRegistryEntry;
}

/**
 * Fills a pending registry entry with what its setup produced and starts its idle clock at the completion instant. The page and the stamp are written in one
 * synchronous step, so no idle sweep reads the entry as established while its last access still holds an instant from before the setup completed.
 * @param options - The entry, what its setup produced, and the completion instant.
 */
export function fillPendingEntry({ now, setup, stream }: FillPendingEntryOptions): void {

  // Setup produced the capture pipeline the entry was registered without. The identity is still the pending capture shape at this point - the native upgrade runs
  // later in completeStreamSetup - so the write installs the pipeline and leaves the encoder facts to the completion write there.
  stream.identity = { ...makePendingCaptureIdentity(), captureSession: setup.captureSession };
  stream.monitor = setup.monitor;
  stream.page = setup.page;
  stream.probeIdentity = setup.probeIdentity;
  stream.url = setup.url;

  // The idle clock starts at completion. The entry's last access may still hold its registration instant, and nothing refreshes it until a playlist is served,
  // which a native stream's first proxy poll can hold off for seconds, so a setup that ran past the idle timeout would otherwise be reaped as it became
  // established.
  updateLastAccess(stream.id, now);
}

/**
 * One attempt of a tune's walk: the source it tries and everything read off that source for the attempt, so the attempt that plays carries its own source's facts
 * into every step after its setup and none of an earlier attempt's.
 */
interface TuneAttempt {

  // The channel as the attempt's source resolves it, or undefined for an ad-hoc stream.
  readonly channel: ResolvedChannel | undefined;

  // Whether the service the attempt tunes declares that an account holds one stream, which closes the attempt's tab replacement first and lets the walk end
  // PrismCast's own idle stream there at its limit.
  readonly holdsOneStream: boolean;

  // The recorder the attempt's health monitor reports delivered sizes to, or undefined for an ad-hoc stream, which has no records to keep.
  readonly onDeliveredSize: ((event: DeliveredSizeEvent) => void) | undefined;

  // The probe-cache identity the attempt resolves under.
  readonly probeIdentity: ProbeCacheIdentity;

  // The stream's record of the attempt, or null for an ad-hoc stream, which records none.
  readonly record: Nullable<SourceAttempt>;

  // The key of the source the attempt tries, or undefined for an ad-hoc stream.
  readonly sourceKey: string | undefined;

  // The instant the attempt began.
  readonly startedAt: number;

  // The factory the attempt's setup builds its tab replacement handler with.
  readonly tabReplacementFactory: TabReplacementHandlerFactory;

  // The auth domain, service tag and source the attempt's marks and delivered sizes are filed under, or null for an ad-hoc stream.
  readonly tuned: Nullable<{ readonly authDomain: string; readonly serviceTag: string; readonly sourceKey: string }>;

  // The URL the attempt tunes.
  readonly url: string;
}

/**
 * Begins one attempt of a tune's walk: reads everything the attempt needs off the source it tries, and records the attempt on the stream. Each fact is read
 * here, once per attempt, so a reorder or a removed source while the attempt runs moves none of them, and a later attempt reads its own source afresh.
 * @param options - The stream's setup options, its pending entry among them.
 * @param source - The source the attempt tries, or null for an ad-hoc stream's one attempt.
 * @param startedAt - The instant the attempt begins.
 * @param deps - The setup collaborators, whose tab replacement collaborators the attempt's factory builds its handler with.
 * @returns The attempt.
 */
function beginTuneAttempt(options: CompleteStreamSetupOptions, source: Nullable<TuneSource>, startedAt: number, deps: InitializeStreamDeps): TuneAttempt {

  const { channelName, channelSelector, entry, profileOverride } = options;
  const channel = source?.channel;
  const url = source ? source.channel.url : firstTuneUrl(options);

  /* The probe-cache identity, built here and handed onward as a value. This is the only frame that holds both halves of it on every entry path: the true
   * per-stream key (channelName is the route key for a predefined tune, the binding hash for an ad-hoc /play, the channel id for a pretune) and the binding
   * inputs the stamp is derived from, the attempt's own. Nothing downstream may build one - setupStream's own channelName is deliberately undefined for ad-hoc
   * streams, and a stamp assembled from a frame holding only part of the binding would silently describe a different stream than the one the attempt reaches.
   *
   * A channel's stamp reads the binding tunedBinding composes, the query override in place of the stored profile when one was supplied: an overridden tune reaches
   * a different stream than the stored profile would, so the stamp differs and an entry cached under the stored profile re-probes once under the override rather
   * than answering for a page it never described.
   */
  const binding = channel ? tunedBinding(channel, profileOverride) : { channelSelector, profile: profileOverride, url };
  const probeIdentity: ProbeCacheIdentity = {

    key: channelName,
    stamp: buildProbeCacheStamp({ channelSelector: binding.channelSelector, profile: binding.profile, url })
  };

  /* A service declaring that it holds one stream shows a fresh tab its limit screen while the stream's own tab is open, so the stream's tab replacement closes that
   * tab before it tunes, and the stream's monitor is told so, because such a replacement ends what a playing stream shows. A limit this attempt meets there is
   * often PrismCast's own stream, which the walk may end once to try the source again. The provider is the one the URL this attempt tunes names, read once here
   * for the stream's whole life should the attempt play.
   */
  const holdsOneStream = readDeclaredStreamLimit(extractDomain(url)) === 1;

  // Factory to create the tab replacement handler. Called by setupStream after resolving the profile, allowing the handler to be created with access to all context.
  const tabReplacementFactory: TabReplacementHandlerFactory = (_, streamId, profile) => {

    return createTabReplacementHandler(entry.id, streamId, url, profile, { closeFirst: holdsOneStream, deps: deps.tabReplacement });
  };

  /* A channel stream's auth domain, service tag and source, read together here off the source the attempt tries, for the stream's whole life should the attempt
   * play. The success mark is filed under the domain, every delivered size the stream's monitor records is filed under the source and its domain, and the mark's
   * tune check asks the tag's provider, so nothing written during setup moves them. The recorder asks for the source's fitted variants under the running
   * configuration, the settings the next stream tuning it will register with. An ad-hoc stream has no channel identity to file anything under, so it reads none
   * and its monitor is given no recorder.
   */
  const tuned = source ? { authDomain: extractDomain(source.channel.url), serviceTag: resolveServiceTag(source.channel), sourceKey: source.key } : null;
  const onDeliveredSize = tuned ? createDeliveredSizeRecorder({

    ask: async (key) => ensureLearnedPrerollVariants({ sourceKeys: [key] }),
    domain: tuned.authDomain,
    sourceKey: tuned.sourceKey
  }) : undefined;

  // The stream records the attempt as it begins, and the entry's URL is the attempt's from then on, so whatever reads the entry while setup runs, the session
  // renewal's provider gate among them, sees the source the tune is on. An ad-hoc stream has no source to record.
  const record: Nullable<SourceAttempt> = source ? { key: source.key, outcome: null, settledAt: null, startedAt } : null;

  if(record) {

    entry.sourceAttempts.push(record);
  }

  entry.url = url;

  return { channel, holdsOneStream, onDeliveredSize, probeIdentity, record, sourceKey: source?.key, startedAt, tabReplacementFactory, tuned, url };
}

/**
 * Composes the binding an attempt tunes a source under: the source's channel with the request's profile override in place. The attempt's probe-cache stamp is
 * built from it, and a recent failure is recorded and cleared under it, so the failure an override meets and the play an override gets each stand for the override
 * alone and leave the stored binding as it was.
 * @param channel - The channel the attempt's source resolves to.
 * @param profileOverride - The request's profile override, when it set one.
 * @returns The channel the attempt tunes.
 */
function tunedBinding(channel: ResolvedChannel, profileOverride?: string): ResolvedChannel {

  return { ...channel, profile: profileOverride ?? channel.profile };
}

/**
 * What a walk's boundary stops it for before another attempt: the stream ended or its stop signal fired, login mode began, PrismCast began shutting down, or the
 * stream has no client left to tune for.
 */
type WalkStop = "ended" | "loginMode" | "noClient" | "shutdown";

/**
 * Reads the boundaries a walk meets between attempts, in the order they are read. A stream that ended, whether its own termination or the walk's time limit
 * fired its stop signal, has nothing to tune for. Login mode and a shutdown each stop the walk at once, because a fresh tab would disturb the login or outlive the
 * process. And a stream with no client stops, by the client terms the idle sweep reads, with a starter that still blocks on the setup counted as a client: the
 * starter's own request is read live, so one that left during the attempt is heard here, while a hang-up never cuts the attempt that is running.
 * @param options - The stream's pending entry, its stop signal, the starter's predicate when a starter blocks on the setup, and the instant the read is made at.
 * @param options.clientWaiting - Whether the request that started the stream still waits on its setup, when one does.
 * @param options.entry - The stream's pending entry.
 * @param options.now - The instant the client terms are read at.
 * @param options.signal - The stream's stop signal.
 * @returns What stops the walk, or null when it goes on to its next attempt.
 */
function readWalkBoundary({ clientWaiting, entry, now, signal }: { readonly clientWaiting: (() => boolean) | undefined; readonly entry: StreamRegistryEntry;
  readonly now: number; readonly signal: AbortSignal; }): Nullable<WalkStop> {

  if(signal.aborted || !getStream(entry.id)) {

    return "ended";
  }

  if(isLoginModeActive()) {

    return "loginMode";
  }

  if(isGracefulShutdown()) {

    return "shutdown";
  }

  if(hasNoClient(entry, now) && !(clientWaiting?.() ?? false)) {

    return "noClient";
  }

  return null;
}

/**
 * Releases what a setup produced for a stream that is gone before it could take it: a stream terminated while its setup ran, or an attempt the walk's time limit
 * cut that returned after the limit.
 * @param setup - The orphaned setup.
 */
function releaseOrphanedSetup(setup: StreamSetupResult): void {

  setup.cleanup().catch((error: unknown) => {

    LOG.debug("streaming:setup", "Cleanup error for terminated pending stream: %s.", formatError(error));
  });
}

/**
 * Ends a walk its time limit cut: the cut attempt settles as a tune that did not start playing, and the attempt keeps a settle handler, because the walk stops
 * waiting on it while it unwinds on its own. A late failure is the limit's consequence and is noted at debug, and a late return's setup is released as a terminated
 * stream's is, since no step after setup ever runs for it. The limit's one line names a stream the limit ended. A stream another caller ended first has the end
 * line its ending wrote, so it takes no limit line, and its starter hears the limit's failure all the same.
 * @param options - The cut attempt, its pending setup, the stream's name for the line, the instant the limit was read at, and whether the limit ended the stream.
 * @param options.attempt - The attempt the limit cut.
 * @param options.displayName - The stream's name for the line.
 * @param options.now - The instant the cut attempt settles at.
 * @param options.reached - Whether the limit found the stream registered and ended it.
 * @param options.running - The cut attempt's setup, settled or not.
 * @returns The walk's own failure, which ends the stream as a failed walk ends, or answers the starter of a stream already gone.
 */
function abandonAtTimeLimit({ attempt, displayName, now, reached, running }: { readonly attempt: TuneAttempt; readonly displayName: string; readonly now: number;
  readonly reached: boolean; readonly running: Promise<StreamSetupResult>; }): StreamSetupError {

  const failure = new StreamSetupError("Stream setup time limit reached.", 500, "Failed to start stream.");

  if(attempt.record) {

    attempt.record.outcome = classifyTuneFailure(failure);
    attempt.record.settledAt = now;
  }

  void running.then(releaseOrphanedSetup, (error: unknown) => {

    LOG.debug("streaming:setup", "The tune the time limit cut for %s failed after the limit: %s.", displayName, formatError(error));
  });

  if(reached) {

    LOG.error("Stream setup time limit reached for %s (%s minutes) - terminating stream.", displayName, Math.round(SETUP_CEILING_MS / 60000));
  }

  return failure;
}

/**
 * The attempt of a walk that played, with what its setup produced.
 */
interface PlayedAttempt {

  // The attempt, whose source every step after setup reads.
  readonly attempt: TuneAttempt;

  // What the attempt's setup produced.
  readonly setup: StreamSetupResult;
}

/**
 * Walks a stream's sources until one plays: each attempt is a fresh first tune through setupStream with its own page, interceptor and verification, and only that
 * call sits in the attempt's try, so every step after setup returns is the winner's. An ad-hoc stream has one attempt.
 *
 * A failure is read through classifyTuneFailure, its attempt settled on the stream's record, and the boundaries read before the fallback warning and the next
 * attempt, so a walk a boundary stops writes no fallback line. The walk ends on a failure the reading stops on, the browser's or the capture system's, which the
 * next source would meet as well, on its last source, and at a boundary. It throws its last failure, so a waiting client hears that failure's status, and one
 * login mode stopped throws the answer a request hears while login mode is active. A limit or a sign-in wall moves the walk's later sources on that service
 * behind the rest, since each would meet it too.
 *
 * A one-stream service's limit screen is often PrismCast's own stream there, one a viewer who changed channels left and the idle sweep has not yet reached. So once
 * in a walk, an attempt that meets such a limit ends another stream on that service whose client has left, by the client terms over a window of the stream's own
 * target durations (NO_CLIENT_TARGET_DURATIONS), and the walk tries the same source again before falling back. The retry is no fallback, so it writes no
 * fallback line and lists no failed row, and the stream it ends is chosen before the boundaries are read and ended after them, so a walk a boundary stops ends
 * no other stream. Every other limit the walk meets is recorded with the streams PrismCast held on that service, so the next tunes try the service last while
 * PrismCast holds as many there.
 *
 * The walk is held to SETUP_CEILING_MS from the stream's start by a one-shot on the clock, armed as the walk begins, in the synchronous frame of the entry's
 * registration on every path. Each attempt's setup is raced against it, and its callback settles that race whether or not the stream is still registered, so a
 * step that takes no signal, a browser launch among them, cannot hold a client past it. For a stream still registered the callback first fires the stream's one
 * stop signal with no reason of its own, as a termination does, so the attempt in progress stops as at a stream's end rather than reading as a lapsed bound.
 * Once it has fired, the walk stops waiting on the attempt and throws the limit's failure whatever the attempt answered: a stream the limit ended ends as failed
 * under the limit's line, and a stream another caller ended first takes no line and no mark, its starter hearing the limit's failure at the limit. The one-shot
 * is disposed when setup returns, before any step after it, and on every other exit, so no timer outlives its walk.
 * @param options - The stream's setup options, its pending entry among them.
 * @param signal - The stream's stop signal.
 * @param deps - The setup collaborators and the clock.
 * @returns The attempt that played, with what its setup produced.
 * @throws The walk's last failure, a StreamSetupError for every failure setupStream shapes.
 */
async function walkTuneSources(options: CompleteStreamSetupOptions, signal: AbortSignal, deps: InitializeStreamDeps): Promise<PlayedAttempt> {

  const { channelName, channelSelector, clickSelector, clickToPlay, clientWaiting, entry, profileOverride } = options;
  const { bitrateMode, codecString, id: numericStreamId, settings, startTime, streamIdStr, surface } = entry;
  let tries: readonly Nullable<TuneSource>[] = options.sources ?? [null];
  const displayName = options.sources?.[0].channel.name ?? firstTuneUrl(options);

  // Whether the time limit has fired, which the walk reads before anything an attempt answered, whether it found the stream registered and ended it, which the
  // limit's line reads, and the promise each attempt's setup is raced against.
  const limit = { fired: false, reached: false, ...Promise.withResolvers<null>() };

  // The one-shot holds no process open, because a process on its way out has no client left to answer. It settles the race whether or not the stream is still
  // registered, so no starter waits past the limit on a step that takes no signal, and it fires the stop signal only for a stream still registered: a stream
  // that already ended has had its ending, so the limit marks nothing and writes no line for it.
  using limitTimer = deps.clock.schedule(() => {

    limit.fired = true;

    if(getStream(numericStreamId)) {

      limit.reached = true;
      getAbortController(streamIdStr)?.abort();
    }

    limit.resolve(null);
  }, SETUP_CEILING_MS, { unref: true });

  /* The monitor's termination callback - terminates this stream when its monitor gives it up, by the id the closure was built for, with the reason the monitor
   * names for the ending, which the stream's end line carries. Resolving the id through the channel index at fire time could reach a different stream: a channel
   * re-tuned while this callback was in flight is registered under the same name with a newer id, and the monitor's verdict belongs to the stream whose monitor
   * reached it. One closure serves the stream whichever attempt plays.
   *
   * The registry-presence guard is what makes a repeated or late invocation silent. terminateStream's own guard covers only a termination already underway - its
   * tracking entry is removed when that termination completes - so a late call (a monitor recovery step settling after the stream was already terminated
   * elsewhere) would otherwise log a second termination summary and re-emit the stream-removed event for a stream long gone.
   */
  const onCircuitBreak = (reason: string): void => {

    if(getStream(numericStreamId)) {

      terminateStream(numericStreamId, channelName, reason);
      void emitCurrentSystemStatus();
    }
  };

  // Capacity was reserved once at the registration site (reserveStreamSlot in ensureChannelStream for the preroll path, and in initializeStream for the blocking
  // path) before this stream's pending entry was registered, so every attempt runs on that one reservation. We deliberately do NOT re-check capacity or reclaim a
  // slot for it here: the pending entry is counted by then, so a count-based check would double-count this stream against its own slot and could evict a healthy
  // peer at the legitimate boundary. The same-service reclaim below answers a service's own limit, never PrismCast's capacity.

  // The rows of the attempts that failed, as the stream's status lists them ahead of the one that plays, the failure the walk ends on, and the domain of the
  // one-stream service the walk ended a stream on to try a source there again, which it does once, or null before it has.
  let settled: readonly SourceAttemptStatus[] = [];
  let failure: unknown;
  let reclaimedDomain: Nullable<string> = null;

  // The source each attempt tries, which advances only on a fallback, so a source a reclaim freed is tried again first.
  let index = 0;

  while(index < tries.length) {

    const source = tries[index] ?? null;
    const attempt = beginTuneAttempt(options, source, deps.clock.now(), deps);
    const { channel } = attempt;

    // Setup takes the entry's ids, so the health monitor and tab replacement handler reference the stream the registry holds, the entry's termination signal,
    // and the entry's settings, surface, codec and start instant, so the stream's captures and monitor read the values the stream registered with whichever
    // attempt plays. Pass channelName and the source's key only for a channel: setup writes a resolved selector back to that source's stored record, and an ad-hoc
    // stream has none.
    const running = deps.setupStream(
      {

        attemptStartedAt: attempt.startedAt,
        bitrateMode,
        channel,
        channelName: channel ? channelName : undefined,
        channelSelector: channel ? undefined : channelSelector,
        clickSelector: channel ? undefined : clickSelector,
        clickToPlay: channel ? undefined : clickToPlay,
        codecString,
        numericStreamId,
        onDeliveredSize: attempt.onDeliveredSize,
        onTabReplacementFactory: attempt.tabReplacementFactory,
        probeIdentity: attempt.probeIdentity,
        profileOverride,
        replacementClosesFirst: attempt.holdsOneStream,
        settings,
        settledAttempts: settled,
        signal,
        sourceKey: attempt.sourceKey,
        startTime,
        streamId: streamIdStr,
        surface,
        url: attempt.url
      },
      onCircuitBreak
    );

    let setup: Nullable<StreamSetupResult> = null;

    try {

      // eslint-disable-next-line no-await-in-loop -- each attempt starts only once the one before it failed, so the walk runs its attempts in order.
      setup = await Promise.race([ running, limit.promise ]);
    } catch(error) {

      failure = error;
    }

    // The limit is read before anything the attempt answered, because once it has fired the walk ends on the limit's failure however the attempt settled, so a
    // stream already gone never falls through to a reading of a failure from an attempt the walk stopped waiting on.
    if(limit.fired) {

      throw abandonAtTimeLimit({ attempt, displayName, now: deps.clock.now(), reached: limit.reached, running });
    }

    if(setup) {

      return { attempt, setup };
    }

    const reading = classifyTuneFailure(failure);
    const settledAt = deps.clock.now();

    if(attempt.record) {

      attempt.record.outcome = reading;
      attempt.record.settledAt = settledAt;
    }

    /* A source that failed for its own reason is tried last by the channel's tunes for a while, so the next tune starts on a source that can play. The failure is
     * the source's own only when it marks the channel and moves the walk on, so a browser refusal and a capture failure, which stop the walk, and a limit, which
     * marks nothing, record none. A stream that ended or a walk under login mode met the failure as its ending. A sign-in wall on a tracked source whose domain the
     * classification marked needs-login is already tried last for that reason, which clears at the login rather than in minutes, while a wall that marked nothing
     * is recorded like any failure. The failure stands under the binding the attempt tuned, the request's profile override in place.
     */
    if(source && (reading.kind === "next") && reading.marks && !signal.aborted && getStream(numericStreamId) && !isLoginModeActive() &&
      !((reading.reason === "signIn") && sourceNeedsLogin(source.key))) {

      recordSourceFailure({ channel: tunedBinding(source.channel, profileOverride), phrase: reading.phrase, sourceKey: source.key });
    }

    // The stream a limit on a one-stream service may end, read before the boundaries so the source it frees is the attempt that follows.
    const limitDomain = (reading.reason === "limit") ? extractDomain(attempt.url) : null;
    const idle = (source && (limitDomain !== null) && (reclaimedDomain === null) && attempt.holdsOneStream) ?
      findIdleServiceStream({ domain: limitDomain, now: settledAt }) : undefined;

    /* A limit the walk meets is learned, so the next tunes try that service last while PrismCast holds as many streams there: the memory stores how many streams
     * PrismCast held on it at the settle, the walk's own entry left out, or a held-none mark when it held none. A limit the walk answers by ending an idle stream
     * there teaches nothing, the retry being the reading, and after that reclaim a limit with none held on the same service records no mark, because the slot
     * the ended stream held may not have freed by then.
     */
    if((limitDomain !== null) && !idle) {

      const held = countHeldStreams(limitDomain, numericStreamId);

      if((held > 0) || (reclaimedDomain !== limitDomain)) {

        recordStreamLimit({ domain: limitDomain, held });
      }
    }

    if(!source || (reading.kind === "stop")) {

      break;
    }

    /* A limit and a sign-in wall are the service's, which every later source on the same domain would meet as well, so the walk moves those sources behind the
     * rest of its tries, in their own order, where they are still tried when nothing else plays. The move takes only the tries after this one, so a reclaim's
     * retry of this source still comes next, and it runs before the next source is read, so the fallback line names the source the walk tries.
     */
    if((limitDomain !== null) || (reading.reason === "signIn")) {

      const domain = extractDomain(attempt.url);
      const onDomain = (later: Nullable<TuneSource>): boolean => (later !== null) && (extractDomain(later.channel.url) === domain);
      const later = tries.slice(index + 1);

      tries = [ ...tries.slice(0, index + 1), ...later.filter((entry) => !onDomain(entry)), ...later.filter(onDomain) ];
    }

    const next = idle ? source : tries[index + 1];

    if(!next) {

      break;
    }

    const stop = readWalkBoundary({ clientWaiting, entry, now: settledAt, signal });

    if(stop) {

      LOG.debug("streaming:setup", "The tune for %s stops before its next attempt: %s.", displayName, stop);

      // A walk login mode stopped answers what a request hears while login mode is active.
      if(stop === "loginMode") {

        failure = new StreamSetupError("Login mode is active.", 503, LOGIN_MODE_BODY.message);
      }

      break;
    }

    const label = labelTuneSource(source.channel, source.key);

    if(idle) {

      LOG.debug("streaming:setup", "The tune for %s ends idle stream %s to try %s again.", displayName, idle.id, label);

      reclaimedDomain = extractDomain(idle.url);
      reclaimStream(idle);

      continue;
    }

    settled = [ ...settled, { label, phrase: reading.phrase, settledAt, startedAt: attempt.startedAt } ];

    LOG.warn("Falling back to %s for %s: %s %s.", labelTuneSource(next.channel, next.key), displayName, label, reading.phrase);

    index++;
  }

  throw failure;
}

/**
 * Completes the async portion of stream initialization. Walks the stream's sources until one plays, each attempt creating the browser page, emulating the capture
 * surface, acquiring the capture and its session, then navigating to its URL and initializing playback, then creates the segmenter and fills in the pending
 * registry entry with the attempt that played. If the pending entry was terminated during setup (e.g., idle timeout) before this function reaches it, it releases
 * the orphaned setup resources via setup.cleanup() and returns null. On a thrown error, it does not clean up the pending entry itself - callers reach
 * handleSetupFailure(), which terminates the pending entry via terminateStream().
 *
 * This covers Phases 2 and 3 (browser setup and the streaming pipeline) of the stream initialization the module header describes. For the non-blocking HLS path,
 * it runs as fire-and-forget via `void`. For the blocking path (initializeStream), it is awaited directly.
 *
 * Exported for unit-test coverage of the walk on the preroll path, which registerPendingStream registers and no exported setup path drives past registration.
 * Production callers reach it only through ensureChannelStream() and initializeStream().
 * @param options - Stream setup options including the pending entry.
 * @param deps - The injected setup collaborators and clock; defaults to defaultInitializeStreamDeps.
 * @returns The stream ID on success, or null if the stream was terminated during setup.
 * @throws StreamSetupError if setup fails, or Error for unexpected failures.
 */
export async function completeStreamSetup(options: CompleteStreamSetupOptions, deps: InitializeStreamDeps = defaultInitializeStreamDeps): Promise<Nullable<number>> {

  const { channelName, mpegTsClient } = options;
  const { bitrateMode, codec, id: numericStreamId, settings, streamIdStr, surface } = options.entry;

  // The stream's termination signal, whose controller the entry's registration registered for the life of the stream and its termination releases, so a stream
  // without one has ended before its setup began and has nothing to set up.
  const signal = getAbortSignal(streamIdStr);

  if(!signal) {

    return null;
  }

  const { attempt, setup } = await walkTuneSources(options, signal, deps);
  const { channel, tuned, url } = attempt;

  // The tune-complete instant, read once here so the resume data's TTL check and the tune-time line below measure against the same moment, and the instant the
  // attempt that played settles at.
  const now = deps.clock.now();

  if(attempt.record) {

    attempt.record.outcome = { kind: "played" };
    attempt.record.settledAt = now;
  }

  // Fill in the pending registry entry with the real browser state. The entry was registered in Phase 1 (registerPendingStream or initializeStream).
  const stream = getStream(numericStreamId);

  if(!stream) {

    // Stream was terminated during setup. Clean up setupStream resources.
    releaseOrphanedSetup(setup);

    return null;
  }

  fillPendingEntry({ now, setup, stream });

  // The stream holds a slot on its service from here, so the demotion memory reads that service's streams again: a count past a learned limit drops it, a held-none
  // mark clears, and a service this stream brings to its limit reads so for every channel's next tune.
  noteStreamEstablished(extractDomain(stream.url));

  // Continue within stream context for consistent logging.
  return runWithStreamContext(
    { channelName: channel?.name, streamId: setup.streamId, url: setup.url },
    async () => {

      // The deferred preroll timer is not cancelled here. It runs until the first real playlist arrives (cancelled in updatePlaylist() in hlsSegments.ts), because
      // setup can complete inside PREROLL_DELAY_MS with live content's first segment still to come after it: a native attempt's manifest probe and its relay's
      // first poll, or a capture segmenter's first segment. Cancelling it here would leave a client of such a tune with no playlist through that gap. A relay that
      // follows no placeholder seeded after it starts, one with separate audio or of MPEG-TS segments, disarms it in startNativeProxy() instead.

      // Attempt native streaming if a manifest interception handle is available. If native is viable, the capture pipeline is stopped and the proxy takes over.
      let nativeCodec: Nullable<string> = null;
      let nativeQuality = "";
      let streamingMode: "capture" | "native" = "capture";

      const nativeStreamResult = await startNativeProxy({ entry: options.entry, mpegTsClient, setup, url }, deps);

      // A stream ended while its relay started, across the page's audio suppression above all, is one whose termination already emitted its removal, so a status
      // added here would outlive the stream, and a Streaming line or a success mark would describe a stream that is gone. The setup answers as one whose stream
      // ended during its walk does. A capture stream ended here is read where its segmenter attaches below, the capture path's one home for that ending.
      if(nativeStreamResult && !getStream(numericStreamId)) {

        return null;
      }

      if(nativeStreamResult) {

        streamingMode = "native";
        nativeCodec = nativeStreamResult.codec;
        nativeQuality = nativeStreamResult.quality;
      }

      // If native streaming was not viable or not attempted, create the fMP4 segmenter for capture mode.
      if(streamingMode === "capture") {

        if(!createCaptureSegmenter({ entry: options.entry, now, setup })) {

          return null;
        }
      }

      /* The hardware mark, and the Streaming line's glyph and bitrate mode, read the encoder of the capture session the entry holds at this point. On the capture
       * path that session is the setup's, the one the segmenter above attached to, because a tab replacement waits for a stream's first attach before it can swap
       * the session, and nothing is awaited between the attach and these reads. An entry holding no capture session has no resolved encoder, so the label names
       * the mode the stream asks for there, the one its entry carries.
       */
      const currentEntry = getStream(numericStreamId);
      const resolvedEncoder = ((currentEntry !== undefined) && isCaptureIdentity(currentEntry)) ? (currentEntry.identity.captureSession?.encoder ?? null) : null;
      const captureHwAccel = (streamingMode === "capture") && (resolvedEncoder?.hardware ?? false);
      const pipelineLabel = (streamingMode === "native") ? ("native HLS" + nativeQuality) : formatCapturePipelineLabel({ bitrate: settings.videoBitsPerSecond,
        bitrateMode: resolvedEncoder?.bitrateMode ?? bitrateMode, codec, hardwareAccelerated: captureHwAccel, surface });
      const displayName = channel?.name ?? url;

      const tuneTime = ((now - options.entry.startTime) / 1000).toFixed(1);

      LOG.info("Streaming %s: %s, %s, %s. Tuned in %ss%s.", displayName, setup.serviceName, setup.profileName, pipelineLabel,
        tuneTime, setup.directTune ? " (direct)" : "");

      /* Mark channel health as successful, naming the source that played under its auth domain, read for its attempt. The record stands under the channel's first
       * source when the tune began, the head of its rank, which its entry carries, so a later first source reads none of it. Only for channels, the ones a source
       * was read for. Ad-hoc URL streams have no persistent channel identity. Domain auth is conditionally skipped when the provider module of the service read for
       * the attempt defines validateTune and the tuned channel does not prove paid access (e.g., Sling Freestream). The source that played has its recent failure
       * cleared beside the mark, under the binding it played on with the request's profile override in place, because it just proved that binding can play and a
       * failure stands only for the binding it failed on: a play under an override leaves the stored binding's failure standing.
       */
      if(channel && tuned) {

        const provider = getProviderBySlug(tuned.serviceTag);
        const markAuth = !provider?.validateTune || provider.validateTune(channel.channelSelector ?? channelName);

        markChannelSuccess(channelName, { domain: tuned.authDomain, firstSource: options.entry.firstSource ?? tuned.sourceKey, source: tuned.sourceKey }, markAuth);
        clearSourceFailure({ channel: tunedBinding(channel, options.profileOverride), sourceKey: tuned.sourceKey });
      }

      // Record the codec this stream settled on and the hardware mark read above off the capture session the entry holds, with no await between that read and
      // this write, then emit the stream added event for the dashboard. The registry write is capture-only: a native upgrade already wrote its manifest-derived
      // codec into the native identity, and hardware acceleration is a capture fact, so the mark already reads false on a native stream. The DTO carries the codec
      // and the mark whatever the mode, because the wire shape stays flat, and beside them a capture's video bitrate, the stream's own setting, and the mode its
      // encoder resolved, read off the same session, each null on a native stream, which encodes nothing locally.
      const streamCodec = (streamingMode === "native") ? nativeCodec : captureCodecName(codec);

      if(currentEntry && isCaptureIdentity(currentEntry)) {

        currentEntry.identity = { ...currentEntry.identity, captureCodec: streamCodec, hardwareAccelerated: captureHwAccel };
      }

      emitStreamAdded(createInitialStreamStatus({

        captureBitrate: (streamingMode === "capture") ? settings.videoBitsPerSecond : null,
        captureBitrateMode: (streamingMode === "capture") ? (resolvedEncoder?.bitrateMode ?? null) : null,
        captureCodec: streamCodec,
        channelName: channel?.name ?? null,
        hardwareAccelerated: captureHwAccel,
        logoUrl: getChannelLogo(channelName) ?? "",
        numericStreamId,
        serviceName: setup.serviceName,
        sourceAttempts: setup.sourceAttempts,
        startTime: options.entry.startTime,
        streamingMode,
        url: setup.url
      }));
      void emitCurrentSystemStatus();

      // Trigger show name lookup for the new stream.
      triggerShowNameUpdate();

      return numericStreamId;
    }
  );
}

// Channel Stream Startup.

/**
 * Starts a new HLS stream for a predefined channel using the blocking path. Used as a fallback when the preroll is not available (no FFmpeg). Delegates to
 * initializeStream() for the actual setup. Error responses are sent directly to the client, including HDHomeRun-specific headers for capacity errors, and a
 * stream that ends during its setup is answered as a stream terminated otherwise is, so no request is left open.
 *
 * @param channelName - The channel key (canonical key for stream registration and deduplication).
 * @param tune - What the request asks of its tune, beside what validation read: the sources the tune walks and the channel's first source.
 * @param req - Express request object (for client IP).
 * @param res - Express response object (for error responses).
 * @returns The stream ID if successful, null if an error occurred (error response already sent).
 */
async function startHLSStream(channelName: string, { fallbackOff, firstSource, profileOverride, sources }: TuneRequest & { readonly firstSource: string;
  readonly sources: TuneSources; }, req: Request, res: Response): Promise<Nullable<number>> {

  const clientAddress: Nullable<string> = req.ip ?? req.socket.remoteAddress ?? null;

  let streamId: Nullable<number>;

  try {

    streamId = await initializeStream({ channelName, clientAddress, clientWaiting: (): boolean => !req.destroyed, fallbackOff, firstSource, profileOverride, sources });
  } catch(error) {

    // A StreamSetupError is an expected refusal whose message is already meant for the client, so only an unexpected failure earns an error log here.
    if(!(error instanceof StreamSetupError)) {

      LOG.error("Unexpected error during HLS stream setup: %s.", formatError(error));
    }

    sendSetupFailure(describeSetupFailure(error), res);

    return null;
  }

  // A setup whose stream ended before it finished answers null with nothing sent, so the request hears the 404 sendPlaylistResponse gives a stream terminated
  // otherwise, and its client moves on rather than waiting on a response that never comes.
  if(streamId === null) {

    res.status(404).send("Stream not found.");
  }

  return streamId;
}

// Idle Detection.

/* How long a stream may spend setting up, measured from its registration. A tune's walk fires the stream's stop signal at it and ends the stream as failed, so no
 * client waits on a setup past it, and the idle sweep spares a stream still setting up inside it and reaps one past it, the backstop for a stream whose walk
 * could not end it. Setup's own bounds hold one establishment inside it at the default settings: the capture lock's turn wait and the acquisition's deadline, a
 * navigation timeout each, then the establishment budget past them (establishmentBudgetMs over the navigate step's retries and their backoff,
 * PLAYBACK_INIT_TIMEOUT, the interceptor's settle and its margin), with room for a second establishment a refused capture start or a direct URL's guide retry runs
 * and for the waits no bound states, a browser launch and the capture verdict among them. A walk spends it across its attempts, so a later source is tried only
 * with what an earlier one left, and settings that lengthen those bounds leave less of it to the sources after the first.
 */
const SETUP_CEILING_MS = 300000;

/* How many of a stream's target durations may pass with no playlist or segment request before a tune at a one-stream service's limit reads that stream's client
 * as gone. A playing client fetches each segment the stream cuts, one per target duration, and every playlist and segment request stamps the stream's access, so
 * this many without one is a client that left, well inside the idle window in which a channel change on a one-stream service meets that service's limit screen.
 */
const NO_CLIENT_TARGET_DURATIONS = 3;

/**
 * Answers whether a stream has no client by the terms every reader of a stream's clients shares: it is not pretuned, which has no client by design until one
 * joins it, no MPEG-TS client is connected to it, and no playlist or segment request has stamped its access within its window. The idle sweep reads it for the
 * streams it ends and a tune's walk before trying another source, each over the idle timeout, and a tune at a one-stream service's limit over a window of the
 * stream's own target durations, so every reader applies one rule.
 * @param stream - The stream.
 * @param now - The instant its window is measured against.
 * @param windowMs - How long the stream may go without a request before its client reads as gone. Defaults to the idle timeout.
 * @returns True when the stream has no client.
 */
function hasNoClient(stream: StreamRegistryEntry, now: number, windowMs = CONFIG.hls.idleTimeout): boolean {

  return !stream.preTuned && (stream.mpegTsClientCount === 0) && ((now - stream.info.lastPlaylistRequest) >= windowMs);
}

/**
 * Returns all streams that have no client by the shared client terms. Pretuned streams are excluded - they have no clients by design and the pretune module
 * manages their lifecycle via a safety timeout. A stream still in setup, its entry holding no page yet, is excluded until it has been setting up for
 * SETUP_CEILING_MS: its client is waiting on the setup rather than gone, so a stop during setup is always a real stop, and past the ceiling the sweep reaps it as
 * it reaps any idle stream. The result is sorted by last access time (oldest first) so callers can efficiently pick the longest-idle stream for reclamation.
 * @param now - The instant each stream's idle window is measured against.
 * @returns Idle streams sorted by last access time ascending (oldest first).
 */
function getIdleStreams(now: number): StreamRegistryEntry[] {

  return getAllStreams()
    .filter((stream) => hasNoClient(stream, now) && (isEstablishedStream(stream) || ((now - stream.startTime) >= SETUP_CEILING_MS)))
    .sort((a, b) => a.info.lastPlaylistRequest - b.info.lastPlaylistRequest);
}

/**
 * Finds a stream a tune at a one-stream service's limit may end to free that service: an established stream on the service's domain whose client has left, by the
 * client terms over NO_CLIENT_TARGET_DURATIONS of the stream's own target durations, a capture stream's segment duration and a native one's manifest target. A
 * pretuned stream and one with an MPEG-TS client keep their client by those terms, and a stream still setting up, the tune's own among them, holds no page yet.
 * @param options - The service's domain and the instant the client terms are read at.
 * @param options.domain - The domain of the URL the tune at the limit tried.
 * @param options.now - The instant each stream's window is measured against.
 * @returns The stream to end, or undefined when none qualifies.
 */
function findIdleServiceStream({ domain, now }: { readonly domain: string; readonly now: number }): StreamRegistryEntry | undefined {

  return getAllStreams().find((stream) => {

    const targetDurationSec = (stream.identity.mode === "native") ? stream.identity.nativeProxy.getTargetDuration() : stream.settings.segmentDuration;

    return holdsServiceSlot(stream, domain) && hasNoClient(stream, now, NO_CLIENT_TARGET_DURATIONS * targetDurationSec * 1000);
  });
}

/**
 * Reads whether a stream holds a slot on a domain's service: it is established, holding its page, and the URL its tune opened is on the domain. A stream still
 * setting up holds no page and so no slot. The reclaim's pick and the held count each read this one test, and the count reads none of the reclaim's client terms,
 * because a stream holds its slot whether or not its client has left.
 * @param stream - The stream.
 * @param domain - The service's domain.
 * @returns True when the stream holds a slot there.
 */
function holdsServiceSlot(stream: StreamRegistryEntry, domain: string): boolean {

  return isEstablishedStream(stream) && (extractDomain(stream.url) === domain);
}

/**
 * Reads the streams a domain's service declares an account plays at once: the declaration of the provider whose guide lives on the domain, the provider a tune
 * there reads its limit screen from. The tune attempt's close-first choice and the demotion memory's declared limit each read it.
 * @param domain - The service's domain.
 * @returns The declared limit, or undefined when the service declares none.
 */
function readDeclaredStreamLimit(domain: string): number | undefined {

  return getProvidersForDomain(domain)[0]?.streamLimit?.known;
}

/**
 * Counts the streams PrismCast holds a slot with on a domain's service. A count at validation leaves nothing out, a tune's own pending entry holding no slot, and
 * a count a limit hit records leaves out the stream that met it.
 * @param domain - The service's domain.
 * @param omitStreamId - The id of a stream the count leaves out, when one is given.
 * @returns How many streams hold a slot there.
 */
function countHeldStreams(domain: string, omitStreamId?: number): number {

  return getAllStreams().filter((stream) => (stream.id !== omitStreamId) && holdsServiceSlot(stream, domain)).length;
}

/**
 * The reader of the streams PrismCast holds on each service, which the composition root registers with the demotion memory, so a service holding as many streams
 * as it allows reads at its limit for every channel's next tune. Exported as one value so the suites that read a service at its limit register this same reader.
 */
export const serviceStreamReader: ServiceStreamReader = { declaredLimit: readDeclaredStreamLimit, heldCount: countHeldStreams };

/**
 * Checks for idle streams and terminates them. Called periodically by the idle detection interval.
 */
export function cleanupIdleStreams(): void {

  const idle = getIdleStreams(systemClock.now());

  for(const stream of idle) {

    terminateStream(stream.id, stream.info.storeKey, "no active clients");
  }

  // Emit system status once after all idle streams are terminated.
  if(idle.length > 0) {

    void emitCurrentSystemStatus();
  }
}

/**
 * Attempts to reclaim a single idle stream to free capacity for a new request. Terminates the stream that has been idle the longest. This is called when the
 * concurrent stream limit is reached, allowing channel-surfing users to get new streams without being rejected while abandoned streams linger. A stream still in
 * setup is passed over inside the setup ceiling as the sweep passes over it, because preempting a client that is waiting on its setup fails that client the
 * same way reaping it would.
 * @returns True if a stream was reclaimed, false if no idle streams exist.
 */
function reclaimIdleStream(): boolean {

  const idle = getIdleStreams(systemClock.now());

  if(idle.length === 0) {

    return false;
  }

  const oldest = idle[0];

  if(!oldest) {

    return false;
  }

  reclaimStream(oldest);

  return true;
}

/**
 * Ends a stream whose client has left so a new stream can take what it holds, a slot under the concurrent stream limit or a one-stream service's stream, with the
 * line and the end reason every reclaim states, and emits the system status that follows.
 * @param stream - The stream to end.
 */
function reclaimStream(stream: StreamRegistryEntry): void {

  LOG.info("Reclaiming idle stream %s (%s) to free capacity.", stream.id, stream.info.storeKey);

  terminateStream(stream.id, stream.info.storeKey, "reclaimed for new stream");
  void emitCurrentSystemStatus();
}
