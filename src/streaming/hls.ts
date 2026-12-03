/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.ts: HLS streaming request handlers for PrismCast.
 */
import type { CreatePageWithCaptureResult, StreamSetupResult, TabReplacementHandlerFactory, TuneFailureReading } from "./setup.ts";
import type { DeliveredSizeEvent, RecoveryMetrics, TabReplacementResult } from "./recovery.ts";
import type { FMP4SegmenterOptions, SegmenterContinuity } from "./fmp4Segmenter.ts";
import type { FixableEnding, MonitorCallbacks, StreamEndKind } from "./monitor.ts";
import type { HLSState, SetupFailureStatus, SourceAttempt, SourceAttemptOutcome, StreamRegistryEntry } from "./registry.ts";
import { LOG, extractDomain, formatCaptureRate, formatError, formatResolution, formatResolutionLabel, formatVariantQuality, getAbortController, getAbortSignal,
  ownEntry, readTextField, registerAbortController, runWithStreamContext, sendTextError, startTimer, streamPath, withEvaluateBound } from "../utils/index.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile, SignInSubject } from "../types/index.ts";
import type { Request, Response } from "express";
import type { ResumeData, ResumePosition } from "./hlsResume.ts";
import { SOURCE_FAILURE_PHRASES, STREAM_END_REASONS, isFixableEnding, releaseRelayState } from "./monitor.ts";
import { StreamSetupError, TIME_LIMIT_READING, TUNE_FAILURE_PHRASES, classifyTuneFailure, countCaptureWaiters, createPageWithCapture, generateStreamId,
  isBrowserRefusal, labelTuneSource, reestablishChannelManifest, setupStream, validateStreamUrl } from "./setup.ts";
import { applyNativeQualityRefresh, cancelPrerollTimer, claimPretunedStream, createHLSState, findPlayedAttempt, getAllStreams, getCaptureVideoRate, getNextStreamId,
  getStream, getStreamCount, isCaptureIdentity, isEstablishedStream, makePendingCaptureIdentity, registerStream, updateLastAccess } from "./registry.ts";
import { buildProbeCacheStamp, clearProbeCache } from "../native/probe.ts";
import { captureCodecName, getCaptureCodecString, getEffectiveCaptureCodec, resolveVideoBitrateMode } from "./codec.ts";
import { choosePrerollVariant, commitPrerollBoundary, drainPrerollEncodes, ensureLearnedPrerollVariants, generatePrerollPlaylist, hasAnyPrerollVariant,
  prerollKeyFor, prerollRevealLimit } from "./preroll.ts";
import { clearSourceFailure, noteStreamEnded, noteStreamEstablished, recordSourceFailure, recordStreamLimit } from "../config/demotion.ts";
import { createInitialStreamStatus, emitStreamAdded, emitStreamHealthChanged, getStreamStatus, projectSiteIcon, projectSourceAttempts,
  streamDurationAt } from "./statusEmitter.ts";
import { deleteResumeData, getResumePosition, logStreamResume, peekResumeData } from "./hlsResume.ts";
import { emitCurrentSystemStatus, getCaptureImpairment, isGracefulShutdown, isLoginModeActive, unregisterManagedPage } from "../browser/index.ts";
import { getAllChannels, isPredefinedChannelDisabled, resolveChannelLogo } from "../config/userChannels.ts";
import { getAudioPlaylist, getAudioSegment, getInitSegment, getNamedInitSegment, getPlaylist, getSegment, getVideoPlaylist,
  waitForPlaylist } from "./hlsSegments.ts";
import { getChannelStreamId, isTerminationInitiated, setChannelStreamId, terminateStream } from "./lifecycle.ts";
import { getProviderBySlug, getProviderForDomain } from "../browser/channelSelection.ts";
import { getResolvedChannel, getServiceMeta, getServiceTagForChannel, getSourceDomain, isChannelAvailableByService, isChannelWebsite, readTuneWalk,
  resolveServiceTag, resolveSignInSubject, resolveSourceIcon, sourceNeedsLogin } from "../config/services.ts";
import { getStreamClock, getStreamTimers } from "./streamClock.ts";
import { markSourceFailed, markSourcePlayed, raiseDeliveredSize, recordDeliveredFrameRate, recordDeliveredSize, recordSourceDelivery } from "../config/health.ts";
import { CAPTURE_SURFACE_REASON_LABELS } from "../config/captureSurface.shared.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureCodec } from "./codec.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { LinkReading } from "../browser/linkReading.ts";
import type { ManifestInterceptionResult } from "../browser/manifestInterceptor.ts";
import type { Page } from "puppeteer-core";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import type { ServiceStreamReader } from "../config/demotion.ts";
import type { SourceRead } from "../config/health.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { attemptNativeStreaming } from "../native/index.ts";
import { clearPendingRecovery } from "./recovery.ts";
import { createFMP4Segmenter } from "./fmp4Segmenter.ts";
import { createHash } from "node:crypto";
import { currentProfileName } from "../config/sites.ts";
import { formatCaptureCodecLabel } from "./codec.shared.ts";
import { readTuneLink } from "../browser/linkReading.ts";
import { registerClient } from "./clients.ts";
import { resolveChannelCaptureSurface } from "../config/captureSurface.ts";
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
 * Result of channel validation. On success, contains the sources the tune walks, in order, each resolved once here. Each attempt's selector write, sign-in
 * guidance and health result read the source it tunes, so a reorder while the tune runs moves none of them. On failure, contains the HTTP error details. The body
 * field carries a plain string (for text error responses) or an object (for JSON error responses), so callers can use typeof to pick a plain-text answer or a JSON
 * one.
 */
export type ValidateChannelResult =
  { sources: TuneSources; valid: true } |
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

// The former builtin profile names a stream request has named in this process, each warned about once.
const warnedFormerProfileNames = new Set<string>();

/**
 * Reads a stream request's profile override, as every request's text field reads, so a value that is not text reads as no override. A former builtin profile
 * name answers the current name of the builtin it names, warning once per name for the life of the process, so a saved stream URL keeps tuning the profile it
 * named, and the play key and the health binding read the current name. Every other name answers as it is, a current builtin name reaching that builtin.
 * @param value - The request's profile query field.
 * @returns The profile override, or undefined when the request names none.
 */
function readProfileOverride(value: unknown): string | undefined {

  const named = readTextField(value);

  if(named === "") {

    return undefined;
  }

  const current = currentProfileName(named);

  if((current !== named) && !warnedFormerProfileNames.has(named)) {

    warnedFormerProfileNames.add(named);

    LOG.warn("A stream URL names the former profile name '%s'. Update the URL to name '%s', because former profile names stop resolving in a future release.",
      named, current);
  }

  return current;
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

    sendTextError(res, 400, FALLBACK_OPTION_REFUSAL);

    return undefined;
  }

  return { fallbackOff, profileOverride: readProfileOverride(req.query["profile"]) };
}

/**
 * Validates a channel name for streaming. Performs all fast, synchronous checks: disabled status, service resolution, channel lookup, service-list availability,
 * and login mode. Returns a discriminated union so callers can handle success and failure without coupling to Express response objects.
 *
 * This is extracted from ensureChannelStream() so it can be called by both HLS and MPEG-TS code paths without duplicating the validation logic.
 *
 * @param channelName - The channel key to validate.
 * @param tune - What the request asks of its tune. A profile override, or fallback turned off, tries the head of the channel's rank alone.
 * @returns Validation result with the sources the tune walks on success, or error details on failure.
 */
export function validateChannel(channelName: string, { fallbackOff = false, profileOverride }: TuneRequest = {}): ValidateChannelResult {

  if(isPredefinedChannelDisabled(channelName)) {

    return { body: "Channel is disabled.", statusCode: 404, valid: false };
  }

  /* Read the sources the tune walks and the head of the rank they come from, once, so every attempt of the tune and every try of a pretune walks the one list. For
   * a multi-service channel the walk is its effective order (e.g., "espn-disneyplus" first) with every source that probably cannot play moved after the rest, cut
   * to its head while no list is saved, and a variant key in the URL walks itself alone while it is eligible and the head alone while it is not. For a
   * single-service channel it is the canonical key unchanged, and a channel with nothing to walk reads its own key, which the checks below refuse. A profile
   * override, or fallback turned off, tries the head of the rank alone, even while it probably cannot play.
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

    return { sources: [{ channel: effectiveChannel, key: channelName }], valid: true };
  }

  const later = laterKeys.flatMap((key) => {

    const resolved = getResolvedChannel(key);

    return resolved ? [{ channel: resolved, key }] : [];
  });

  return { sources: [ { channel, key: firstKey }, ...later ], valid: true };
}

/**
 * Sends a validation error response to the client: a string body as plain text through sendTextError, and an object body as JSON through res.json.
 * @param validation - The failed validation result.
 * @param res - Express response object.
 */
export function sendValidationError(validation: { body: Record<string, string> | string; statusCode: number }, res: Response): void {

  if(typeof validation.body === "object") {

    res.status(validation.statusCode).json(validation.body);
  } else {

    sendTextError(res, validation.statusCode, validation.body);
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

  sendTextError(res, failure.statusCode, failure.userMessage);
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
 * validation refuses the request. A pretune that gave up on the source it plays and waits on a failover walk is ended the same way, its termination ending the
 * walk, so the request's client never waits on a stopped stream for a source it would not play, while one whose source still plays as a walk tunes ahead of it,
 * or with a ready tab held beside it, is taken all the same, the walk ended or the tab released. Any other stream keeps its clients, a taken stream among them
 * while its first playlist is not yet served, and the request is answered as a busy tuner is, with the back-off headers that tell its client to retry.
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

    // A tune's setup returns its page once the walk has played a source, the source its last played record names, and a stream whose failover walk holds an
    // ending has given that source up. A walk tuning ahead of a source still playing, or a tab held beside it, is a fallback the request turned off, so the
    // takeover ends it.
    const { failover } = existing;
    const givenUp = (failover?.phase.kind === "tuning") && (failover.phase.ending !== null);

    if(existing.page && !givenUp && (findPlayedAttempt(existing)?.key === readTuneWalk(channelName).first)) {

      if(failover) {

        endFailoverPhase(failover);
      }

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
    const { sources } = validation;
    const pending = registerPendingStream({ channelName, clientAddress, fallbackOff: tune.fallbackOff, req, sources });

    // Launch async setup. Errors are caught here to clean up the pending entry and prevent unhandled rejections. No starter waits on this setup, whose client is
    // fed the placeholder and polls, so the walk reads that client through the stamps its polls leave.
    void completeStreamSetup({ channelName, clientAddress, entry: pending, profileOverride: tune.profileOverride, sources }).catch((error: unknown) => {

      handleSetupFailure(pending.id, channelName, error, { profileOverride: tune.profileOverride });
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

    sendTextError(res, 400, "Channel name is required.");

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

  // The serve instant's monotonic reading on the stream clock, read once at this request boundary and used for whichever access stamp the branch below writes.
  const now = getStreamClock().monotonic();
  const channelName = (req.params as { name?: string }).name;
  const segmentName = (req.params as { segment?: string }).segment;

  if(!channelName || !segmentName) {

    sendTextError(res, 400, "Channel name and segment name are required.");

    return;
  }

  const streamId = getChannelStreamId(channelName);

  if(streamId === undefined) {

    sendTextError(res, 404, "Stream not found.");

    return;
  }

  // Handle init segment (init.mp4) separately from media segments (.m4s, .ts).
  if(segmentName === "init.mp4") {

    const initSegment = getInitSegment(streamId);

    if(!initSegment) {

      sendTextError(res, 404, "Init segment not found.");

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

    sendTextError(res, 404, "Segment not found.");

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

  // The serve instant's monotonic reading on the stream clock, read once at this request boundary.
  const now = getStreamClock().monotonic();
  const channelName = (req.params as { name?: string }).name;

  // Extract the playlist filename from the URL path. The route is registered as two explicit paths (/video.m3u8 and /audio.m3u8) rather than a parameterized route,
  // so there is no :playlist param to read.
  const lastSlash = req.path.lastIndexOf("/");
  const playlistName = lastSlash >= 0 ? req.path.slice(lastSlash + 1) : undefined;

  if(!channelName || !playlistName) {

    sendTextError(res, 400, "Channel name and playlist name are required.");

    return;
  }

  const streamId = getChannelStreamId(channelName);

  if(streamId === undefined) {

    sendTextError(res, 404, "Stream not found.");

    return;
  }

  let playlist: string | undefined;

  if(playlistName === "video.m3u8") {

    playlist = getVideoPlaylist(streamId);
  } else if(playlistName === "audio.m3u8") {

    playlist = getAudioPlaylist(streamId);
  }

  if(!playlist) {

    sendTextError(res, 404, "Playlist not found.");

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

    sendTextError(res, 400, "The url query parameter is required.");

    return;
  }

  const clickSelector = req.query["clickSelector"] as string | undefined;
  const clickToPlay = req.query["clickToPlay"] === "true";
  const profileOverride = readProfileOverride(req.query["profile"]);
  const selector = req.query["selector"] as string | undefined;

  // Generate a deterministic synthetic key from the trimmed URL, profile, selector, clickToPlay, and clickSelector. Including these ensures that the same URL with
  // different options produces separate streams. The profile is the current name readProfileOverride answers, so a former builtin name and its current name share
  // one stream. The newline delimiter is safe since URLs cannot contain literal newlines.
  const channelName = "play-" + createHash("sha256").update(
    url + "\n" + (profileOverride ?? "") + "\n" + (selector ?? "") + "\n" + (clickToPlay ? "1" : "") + "\n" + (clickSelector ?? "")
  ).digest("hex").slice(0, 8);

  // Check for an existing stream (either fully set up or pending). With pending stream registration, the stream ID is always a real ID.
  const streamId = getChannelStreamId(channelName);

  if(streamId !== undefined) {

    res.redirect(302, streamPath("hls", channelName));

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
    sendTextError(res, 400, validation.reason ?? "Invalid URL.");

    return;
  }

  // Capture client IP for Channels DVR API integration.
  const clientAddress: Nullable<string> = req.ip ?? req.socket.remoteAddress ?? null;

  // Start a new ad-hoc stream. initializeStream handles pending registration, capture setup, segmenter creation, and event emission.
  try {

    const newStreamId = await initializeStream({ channelName, channelSelector: selector, clickSelector, clickToPlay, clientAddress,
      clientWaiting: (): boolean => !req.destroyed, profileOverride, url });

    if(newStreamId === null) {

      sendTextError(res, 500, "Stream terminated during startup.");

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

  res.redirect(302, streamPath("hls", channelName));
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
    updateLastAccess(streamId, getStreamClock().monotonic());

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

    sendTextError(res, 404, "Stream not found.");

    return;
  }

  // The serve instant's monotonic reading on the stream clock, so the stream's access stamp, the client's last-seen and the placeholder's reveal all read the
  // moment the response is served.
  const now = getStreamClock().monotonic();

  updateLastAccess(streamId, now);
  registerClient(streamId, clientAddress, "hls", now);

  // When still serving preroll, regenerate the progressive playlist on each poll so the sliding window advances with the time elapsed since its seed. This
  // simulates a live stream - the client sees new segments appear on each poll and keeps playing without stalling. Once real content arrives, hasRealPlaylist
  // becomes true and the segmenter's playlist takes over.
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
 * Formats the native HLS quality string for the "Streaming..." log line: the codec, then the variant's bandwidth and resolution label as formatVariantQuality
 * words them for the log and the stream detail alike, into a compact suffix. Returns an empty string when no values are available, or a comma-prefixed string
 * like ", H264 12.1 Mbps 1080p" for inclusion in the log.
 *
 * Exported for unit-test coverage of the suffix, which startNativeProxy() composes for a native stream only behind a real browser.
 * @param bandwidth - Declared bandwidth in bits per second from the manifest. Zero when absent.
 * @param codec - Video codec label (e.g., "H264", "HEVC"), or null when absent.
 * @param resolution - Resolution string from the manifest (e.g., "1920x1080"), or null when absent.
 * @returns Formatted quality string for log output.
 */
export function formatNativeQuality(bandwidth: number, codec: Nullable<string>, resolution: Nullable<string>): string {

  const parts = [ codec ?? "", formatVariantQuality({ bandwidth, resolution }) ].filter((part) => part.length > 0);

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
 * The note a tab replacement handler writes at every answer it gives, for the owner holding the attempt the handler serves. Each answer overwrites it, so it
 * describes the handler's last answer alone, and it lives as long as its attempt.
 */
interface ReplacementNote {

  // Whether the handler's last answer was the own-slot limit: a close-first round's limit screen with no other stream held on the service, which the closed
  // tab's own slot may still explain.
  ownSlotLimit: boolean;
}

/**
 * Options for spliceReplacementCapture. Every member the swap touches is passed in, pre-narrowed by the caller, so the function needs no registry lookup, no
 * mode test, and no cast of its own.
 */
interface SpliceReplacementCaptureOptions {

  // The freshly established page and capture pipeline that is about to become the stream: a replacement's establishment, or the setup of a source the stream
  // moves to.
  readonly captureResult: Pick<CreatePageWithCaptureResult, "captureSession" | "page">;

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
 * The handler serves one attempt of the stream's tune, the attempt that played its source, and stops with that attempt: a stream that moves to another source
 * aborts the attempt's signal, so a replacement in flight then discards what it built rather than splicing a source the stream left. Every answer it gives
 * overwrites the attempt's note, which says whether that answer was the own-slot limit, so the stream's owner can tell that answer from every other failure.
 *
 * A stream limit screen the fresh tab meets is learned and thrown, so the monitor ends its round on the limit with no retry, except a close-first round's limit
 * with no other stream held on the service, which answers null for the round's retry, the closed tab's own slot perhaps still held.
 *
 * @param numericStreamId - The stream's numeric ID for registry lookups.
 * @param streamId - The stream's string ID for logging.
 * @param url - The URL to navigate to.
 * @param profile - The site profile for video handling.
 * @param options - How the handler replaces.
 * @param options.closeFirst - Whether the handler closes the stream's tab before the fresh one tunes, for a service that holds one stream.
 * @param options.deps - The injected establishment collaborators, which the stream's setup carries from its own. Threaded so a test drives the real handler - its
 *                       discard of a replacement whose recording ended, and the swap itself - against a substituted establishment rather than a live Chrome.
 * @param options.note - The note of the attempt the handler serves, which each answer overwrites.
 * @param options.signal - The signal of the attempt the handler serves, aborted once the stream leaves the attempt's source.
 * @returns A handler that performs the replacement and resolves to the new page and context, or to null when the stream is gone, its attempt was aborted, or the
 *          attempt was abandoned before the swap, and rejects with a stream limit it learned.
 */
export function createTabReplacementHandler(
  numericStreamId: number,
  streamId: string,
  url: string,
  profile: ResolvedSiteProfile,
  { closeFirst, deps, note, signal: attemptSignal }: { readonly closeFirst: boolean; readonly deps: TabReplacementDeps; readonly note: ReplacementNote;
    readonly signal: AbortSignal; }
): () => Promise<Nullable<TabReplacementResult>> {

  // The pages whose close a close-first release awaited, kept for the handler's life, so the monitor's second attempt on a page whose first close lapsed its bound
  // or rejected waits on no second close. A page leaves the set when nothing else holds it.
  const closesAwaited = new WeakSet<Page>();

  // Each answer the handler gives, with the note written beside it: the own-slot limit's null writes it true and every other answer false, the learned limit the
  // handler throws among them.
  const answer = <T extends Nullable<StreamLimitError | TabReplacementResult>>(result: T, ownSlotLimit = false): T => {

    note.ownSlotLimit = ownSlotLimit;

    return result;
  };

  return async (): Promise<Nullable<TabReplacementResult>> => {

    const tabElapsed = startTimer();

    /* Get the current stream entry and its termination signal, composed with the attempt's, which the establishment carries so a stream terminated
     * mid-replacement, or one that moved off this attempt's source, stops at its tune, its verdict wait and its re-entries rather than tuning a page nobody will
     * hold. The stream signal's controller is registered for the life of the stream and released by its termination, so a stream without one has ended just as
     * surely as a stream whose entry is gone. The composed signal always exists, so the guard reads its aborted state, at entry and after every await below.
     */
    const stream = getStream(numericStreamId);
    const streamSignal = stream ? getAbortSignal(stream.streamIdStr) : undefined;

    if(!stream || !streamSignal || attemptSignal.aborted) {

      LOG.debug("recovery:tab", "Tab replacement requested but stream %s no longer exists.", streamId);

      return answer(null);
    }

    const signal = AbortSignal.any([ streamSignal, attemptSignal ]);

    /* The codec label the replacement carries forward, read now off the identity that is still serving the stream. The label names the entry's codec decision,
     * and the replacement captures in that same codec at the same surface, so the label stays true across the swap: the fresh capture result carries no codec of
     * its own. The acceleration is not carried, because the fresh capture resolves an encoder of its own, which the swap reads.
     */
    const oldCaptureCodec = isCaptureIdentity(stream) ? stream.identity.captureCodec : null;

    // A close-first replacement releases the stream's pipeline and page before its tune. A stream terminated while the close was awaited has left the registry, and
    // one that moved off this attempt's source meanwhile aborted it, so neither has anything to replace.
    const released = closeFirst ? await releaseOutgoingCapture({ closesAwaited, deps, entry: stream }) : null;

    if(released && (!getStream(numericStreamId) || signal.aborted)) {

      LOG.debug("recovery:tab", "The stream ended while its tab closed ahead of its replacement.");

      return answer(null);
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

      // A stream terminated during its replacement, or one that moved off this attempt's source, ends the establishment through its signal, and the termination
      // or the switch logs what happened itself, so the failure is noted at debug rather than warned about as a failed replacement.
      if(signal.aborted) {

        LOG.debug("recovery:tab", "The stream ended during its tab replacement: %s.", formatError(error));

        return answer(null);
      }

      LOG.warn("Could not establish a replacement capture for this stream: %s.", formatError(error));

      /* A limit screen the fresh tab meets is learned as the walk learns one. PrismCast holds the service's other established streams there, and the stream's own
       * stuck tab while it is still open, a slot the fresh tab could not take. The learned limit is thrown, so the monitor's round makes no retry against a screen
       * that stands until one of the account's streams ends. A close-first round has closed that tab, and one that finds no other stream there records no
       * held-none mark, as the walk's own reclaim records none, because the slot the closed tab held may not have freed yet, and answers null, so the round's
       * retry tries the slot again. That answer is the own-slot limit the attempt's note records.
       */
      if(error instanceof StreamLimitError) {

        const domain = extractDomain(url);
        const held = countHeldStreams(domain, numericStreamId) + ((!closeFirst && (stream.page?.isClosed() === false)) ? 1 : 0);

        if((held > 0) || !closeFirst) {

          recordStreamLimit({ domain, held });

          throw answer(error);
        }

        return answer(null, true);
      }

      return answer(null);
    }

    LOG.debug("timing:tab", "New page with capture created. (+%sms)", tabElapsed());

    /* Re-check before committing. The awaited establishment above yields the event loop for the length of a tune, so two things can have happened meanwhile: the
     * stream can have terminated - in which case termination found exactly one pipeline in the registry, the old one, and disposed it - or the fresh recording
     * can have died, which its session reads as ended from the recording's own completion or the stream's error, neither of which waits on anything reading the
     * stream. Until the swap the fresh capture is not the stream yet, so its death must not reach the circuit breaker - the source the breaker would give up on
     * is the one still playing on the old page. Either way the fresh page and capture are discarded in the teardown order every other site uses (dispose the
     * session first so chrome.tabCapture releases cleanly, then unregister the managed page, then close it). A build-before-swap stream is left exactly as it
     * was, while a close-first one's capture was released before its tune, so a round with no attempt that swaps ends it through the monitor's
     * failed-replacement net. Once the swap has committed, the fresh capture IS the stream, and a death after the swap reaches the stream through the monitor's
     * next tick, which reads the session the entry now holds. A stream that moved off this attempt's source meanwhile aborted it, and its fresh capture is
     * discarded the same way, because the stream plays another source.
     */
    const entry = getStream(numericStreamId);

    if(!entry || signal.aborted || captureResult.captureSession.ended) {

      if(entry && !signal.aborted) {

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

      return answer(null);
    }

    spliceReplacementCapture({ captureResult, deps, entry, oldCaptureCodec, oldPage: entry.page, released });

    LOG.info("Tab replacement complete. New capture started with segment continuity.");

    LOG.debug("timing:tab", "Tab replacement complete. Total: %sms.", tabElapsed());

    return answer({

      context: captureResult.context,
      page: captureResult.page
    });
  };
}

/**
 * The options a delivered-size recorder is built with.
 */
interface DeliveredSizeRecorderOptions {

  // Asks for a source's fitted preroll variants. Production passes the learned-size ask under the running configuration.
  readonly ask: (sourceKey: string) => Promise<void>;

  // The channel the stream tuned the source as, the request's profile override in place, whose binding the frame rate is recorded under.
  readonly channel: SourceRead["channel"];

  // The source's domain as the stream read it.
  readonly domain: string;

  // Reads the frame rate the stream's capture reports its page delivering, or null before the capture has reported one.
  readonly readFrameRate: () => Nullable<number>;

  // The key of the source the stream tuned, which the records are kept under.
  readonly sourceKey: string;
}

/**
 * Creates the delivered-size recorder a channel stream's health monitor reports its first-minute observation to. A learned size opens a record for the source the
 * stream tuned and a raised one lifts that source's newest record, each under the source and its domain the caller read once for the stream, so a source
 * order changed mid-stream cannot file this source's size under another source, and a fallback that plays leaves the other sources' records standing. A learned
 * size also records the frame rate the capture reports its page delivering into the source's capture delivery, the moment the first minute has measured what the
 * source delivers, under the binding the stream tuned; the health store keeps it only beside a capture's establishment, so a relay's declared rate stands. Each event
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
 * @param options - The stream's source, the channel it tuned the source as, its domain, the reader of its capture's frame rate, and the ask.
 * @returns The recorder the monitor calls with each observation event.
 */
export function createDeliveredSizeRecorder({ ask, channel, domain, readFrameRate, sourceKey }: DeliveredSizeRecorderOptions): (event: DeliveredSizeEvent) => void {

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
        const frameRate = readFrameRate();

        if(frameRate !== null) {

          recordDeliveredFrameRate(sourceKey, { channel, domain }, frameRate);
        }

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
 * What a stream tunes: a channel's sources, in the order validateChannel read them, which the tune walks until one plays, or an ad-hoc URL, which has no channel
 * identity and so no sources, no health results and one attempt.
 */
type StreamTarget =
  { sources: TuneSources; url?: undefined } |
  { sources?: undefined; url: string };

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
  // hash key (e.g., "play-a1b2c3d4"). This value is used consistently for the owner's answer to a monitor's ending, tab replacement, and terminateStream.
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

  /* Called once the stream's capacity slot is reserved and before its pending entry is registered or any setup begins, in the same synchronous frame as the
   * reservation. A route that commits its response before setup finishes, as the MPEG-TS route flushes its headers, commits it here: a refusal at the stream limit
   * comes before this call and still reaches the client as a status, and only a failure after it meets a response already committed.
   */
  onSlotReserved?: () => void;
};

/* The collaborators a stream's setup reaches the browser boundary, the native relay and time through, injected as a default parameter, with the collaborators each
 * attempt's tab replacement handler is built with. Substituting them is what lets a test drive the real registration, the walk over a channel's sources, its time
 * limit and head start, the native attempt, the segmenter's attachment, the success mark and a switch to another source mid-stream without a Chrome to set up
 * against or minutes to wait, and read the URL each attempt hands its replacement and its native relay.
 */
export interface InitializeStreamDeps {

  // The native coordinator the attempt that played tries its intercepted manifest with.
  readonly attemptNativeStreaming: typeof attemptNativeStreaming;

  // The clock the walk reads its instants from and arms its time limit and head start on, and a failover walk its ceiling.
  readonly clock: Clock;

  // The capture starts waiting for the capture lock, which the walk reads as a slow attempt's head start falls due, so it starts no second capture while others
  // queue for the lock.
  readonly countCaptureWaiters: typeof countCaptureWaiters;

  // The browser's capture impairment, which a stream's failover reads before it tunes another source, since a browser that can start no capture would refuse it.
  readonly getCaptureImpairment: typeof getCaptureImpairment;

  readonly setupStream: typeof setupStream;

  // The collaborators each attempt's tab replacement handler establishes and releases through.
  readonly tabReplacement: TabReplacementDeps;
}

const defaultInitializeStreamDeps: InitializeStreamDeps = { attemptNativeStreaming, clock: systemClock, countCaptureWaiters, getCaptureImpairment, setupStream,
  tabReplacement: defaultTabReplacementDeps };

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

  // The slot is held, so a caller that commits its response early does so here, with the limit's refusal behind it.
  options.onSlotReserved?.();

  // Allocate stream IDs. For predefined channels, use the channel name for the stream ID prefix. For ad-hoc streams, omit it so generateStreamId derives a prefix
  // from the URL (e.g., "foxsports-abc123"), which is more informative in logs.
  const numericStreamId = getNextStreamId();
  const streamIdStr = generateStreamId(sources ? channelName : undefined, firstTuneUrl(options));

  // Register a pending entry in the stream registry. This allows concurrent requests for the same channel to find the stream immediately.
  const entry = createPendingEntry({ ...options, clock: deps.clock, hls: createHLSState(), numericStreamId, streamIdStr });

  try {

    return await completeStreamSetup({ ...options, entry }, deps);
  } catch(error) {

    // Skip logging - callers (startHLSStream, handlePlayStream, handleMpegTsStream) handle the re-thrown error with their own error responses and logging.
    handleSetupFailure(numericStreamId, channelName, error, { logError: false, profileOverride: options.profileOverride });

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
 * @param options - The channel's key, the client's address, whether the request turned fallback off, the request, and the sources the tune walks.
 * @returns The registered pending entry, which carries the stream's ids, settings, surface and codec down to its setup.
 */
export function registerPendingStream(options: RegisterPendingStreamOptions): StreamRegistryEntry {

  const { channelName, clientAddress, fallbackOff, req, sources } = options;
  const numericStreamId = getNextStreamId();
  const streamIdStr = generateStreamId(channelName, sources[0].channel.url);

  // Register the pending entry, which decides the stream's surface and codec, then arm the preroll from them. The registration and the arming run in one
  // synchronous frame, so no request can read the entry between them.
  const entry = createPendingEntry({ channelName, clientAddress, clock: getStreamClock(), fallbackOff, hls: createHLSState(), numericStreamId, preTuned: false, sources,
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
 * a one-shot on the stream clock's timer registry whose handle the single disarm point disposes, so cancelPrerollTimer() stops it once real content arrives or preroll
 * state is otherwise invalidated. The seed's start is the stream clock's monotonic reading, which every poll's reveal and the switch to live read against, while the
 * resume position is read against the resume file's time of day.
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

    const seededAt = getStreamClock().monotonic();

    hls.prerollStartTime = seededAt;
    hls.playlist = generatePrerollPlaylist({ baseUrl, limit: prerollRevealLimit(hls), now: seededAt, prerollStartTime: seededAt, resumePosition: hls.resumePosition,
      variant });
    hls.signalPlaylistReady();
  };

  if(seed === "immediate") {

    seedPlaylist();

    return;
  }

  hls.prerollTimer = getStreamTimers().schedule(seedPlaylist, PREROLL_DELAY_MS);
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

  // The clock the entry's wall-clock start and its monotonic start are read from, the system clock when absent.
  clock?: Clock;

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
 * @param options.clock - The clock the entry's starts are read from, the system clock when absent.
 * @returns The registered entry, the one carrier of the stream's ids, settings, surface, codec, bitrate mode, and starts down to its setup.
 */
export function createPendingEntry({ clock = systemClock, ...options }: CreatePendingEntryOptions): StreamRegistryEntry {

  const { channelName, hls, numericStreamId, streamIdStr } = options;
  const first = options.sources?.[0];

  // The registration's two readings, back to back from the one clock: the time of day the entry's start reports, and the monotonic reading every running time,
  // the setup ceiling, the placeholder's settle and the access stamp count from.
  const now = clock.now();
  const startMonotonic = clock.monotonic();
  const settings = snapshotStreamSettings(CONFIG);

  /* The stream's capture surface is fitted beneath the preset its settings name to the size the source its tune reaches first has delivered, held to that
   * source's domain, and its codec is decided from the allowlist its settings carry. The surface and the codec read the stream's own copy, so a save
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
    failover: null,
    fallbackOff: options.fallbackOff ?? false,
    hls,
    id: numericStreamId,
    identity: makePendingCaptureIdentity(),
    info: {

      lastPlaylistRequest: startMonotonic,
      storeKey: channelName
    },
    monitor: null,
    mpegTsClientCount: 0,
    page: null,
    preTuned: options.preTuned ?? false,
    probeIdentity: null,
    settings,
    sourceAttempts: [],
    startMonotonic,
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
 * Handles stream setup failure by recording the failure's status on the pending entry, recording a result for a throw that followed a play, terminating the entry,
 * and optionally logging the error. The blocking path (initializeStream) skips logging because it re-throws for callers to handle. The non-blocking path
 * (ensureChannelStream .catch) logs because there is no outer handler. A failure that arrives after the stream's own termination is that termination's consequence
 * and is only noted at debug.
 *
 * Every attempt of the walk wrote its own result as it settled, so a walk no source played has nothing left to write. A throw after a source played, a step after
 * setup failing, is that source's failure, written as a failed result when it counts against the source and an excused one when it does not, read through
 * classifyTuneFailure, the one reading of a tune's failure, and recorded under the binding the source played on, the request's profile override in place. An
 * ad-hoc stream records no attempt and writes nothing.
 *
 * A browser refusal (isBrowserRefusal) is noted at debug rather than warned about, because the browser's own alarm already told the operator once and a client
 * retries every few seconds for as long as the browser refuses. The entry's recorded status, the termination and the status emit stand for every failure, a
 * refusal included.
 *
 * Exported for unit-test coverage of the ordering the recorded status depends on. Production callers reach this only through the setup paths above, never directly.
 * @param numericStreamId - The pending entry's numeric stream ID.
 * @param channelName - The channel key for health tracking and termination.
 * @param error - The error that caused the failure, the walk's last.
 * @param options - How the caller handles the failure and what its tune asked for.
 * @param options.logError - Whether to log the error. False when the caller will re-throw (blocking path), true when fire-and-forget (non-blocking path).
 * @param options.profileOverride - The tune's profile override, under whose binding a played source's result is recorded.
 */
export function handleSetupFailure(numericStreamId: number, channelName: string, error: unknown, { logError = true, profileOverride }: { readonly logError?: boolean;
  readonly profileOverride?: string; } = {}): void {

  const entry = getStream(numericStreamId);

  /* An entry that is gone was terminated, the only way an entry leaves the registry, and a setup that fails after its stream's termination fails because of it:
   * the termination aborts the stream's signal, which ends the setup's waits and evaluates. The termination already logged the stream's end and woke every
   * waiting request, so this failure records no result against a tune that was never allowed to finish and logs no second termination.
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
  const played = entry.sourceAttempts.find(({ outcome }) => outcome?.kind === "played");
  const channel = played ? getResolvedChannel(played.key) : undefined;

  // A throw after a play is the played source's failure, read under the binding it played on. A failure that does not count against the source is excused.
  if(played && channel) {

    markSourceFailed(channelName, { channel: tunedBinding(channel, profileOverride), domain: getSourceDomain(played.key), source: played.key },
      classifyTuneFailure(error).marks ? "failed" : "excused");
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
    nativeFrameRate: nativeResult.frameRate,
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

  const prerollSegmentCount = commitPrerollBoundary(entry.hls, getStreamClock().monotonic());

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

  // The monotonic reading at the instant setup completed, which starts the stream's idle window.
  now: number;

  // What setup produced for the entry: the capture session, the health monitor, the page, the probe-cache identity and the URL.
  setup: Pick<StreamSetupResult, "captureSession" | "monitor" | "page" | "probeIdentity" | "url">;

  // The pending entry, still registered when setup completed.
  stream: StreamRegistryEntry;
}

/**
 * Fills a pending registry entry with what its setup produced and starts its idle window at the completion instant. The page and the stamp are written in one
 * synchronous step, so no idle sweep reads the entry as established while its last access still holds an instant from before the setup completed.
 * @param options - The entry, what its setup produced, and the completion instant's monotonic reading.
 */
export function fillPendingEntry({ now, setup, stream }: FillPendingEntryOptions): void {

  // Setup produced the capture pipeline the entry was registered without. The identity is still the pending capture shape at this point - the native upgrade runs
  // later in completeStreamSetup - so the write installs the pipeline and leaves the encoder facts to the completion write there.
  stream.identity = { ...makePendingCaptureIdentity(), captureSession: setup.captureSession };
  stream.monitor = setup.monitor;
  stream.page = setup.page;
  stream.probeIdentity = setup.probeIdentity;
  stream.url = setup.url;

  // The idle window starts at completion. The entry's last access may still hold its registration instant, and nothing refreshes it until a playlist is served,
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

  // The attempt's own controller, which the stream's owner aborts once the stream leaves the attempt's source or stops awaiting the attempt, and a tune's walk
  // once it lets the attempt go, so its setup and every replacement its handler builds stop and discard.
  readonly controller: AbortController;

  // Whether the service the attempt tunes declares that an account holds one stream, which closes the attempt's tab replacement first and lets the walk end
  // PrismCast's own idle stream there at its limit.
  readonly holdsOneStream: boolean;

  // The note the attempt's replacement handler writes at every answer, which the owner holding the playing attempt reads at a switch.
  readonly note: ReplacementNote;

  // The recorder the attempt's health monitor reports delivered sizes to, or undefined for an ad-hoc stream, which has no records to keep.
  readonly onDeliveredSize: ((event: DeliveredSizeEvent) => void) | undefined;

  // The owner's answer to a limit screen the attempt's page navigation meets, read over the service the attempt tunes.
  readonly onStreamLimit: NonNullable<MonitorCallbacks["onStreamLimit"]>;

  // The probe-cache identity the attempt resolves under.
  readonly probeIdentity: ProbeCacheIdentity;

  // The stream's record of the attempt, or null for an ad-hoc stream, which records none.
  readonly record: Nullable<SourceAttempt>;

  // The attempt's signal, its walk's and its own controller's composed, which its setup reads, so the walk's end and the attempt's own abort each end its tune.
  readonly signal: AbortSignal;

  // The key of the source the attempt tries, or undefined for an ad-hoc stream.
  readonly sourceKey: string | undefined;

  // The factory the attempt's setup builds its tab replacement handler with.
  readonly tabReplacementFactory: TabReplacementHandlerFactory;

  // The domain of the source's URL and the source, which the attempt's result and delivered sizes are filed under, the sign-in subject its play verifies, its
  // service tag, and whether the source is on a channel website, whose play verifies its subject only on the site's own confirmed answer and whose failed tune
  // reads a site's TV provider link, or null for an ad-hoc stream.
  readonly tuned: Nullable<{ readonly channelWebsite: boolean; readonly domain: string; readonly serviceTag: string; readonly sourceKey: string;
    readonly subject: SignInSubject; }>;

  // The URL the attempt tunes.
  readonly url: string;
}

/**
 * How a walk begins an attempt: what begins it, and the walk's signal, which the attempt composes its own controller with.
 */
interface AttemptLaunch {

  /* What begins the attempt: a tune's walk trying its next source, which writes the attempt's URL to the entry as it begins; the head start a tune's walk begins
   * beside a slow attempt, which writes none, so only the attempt that plays reaches the entry; or a failover walk tuning a source in the background for a stream
   * that already plays another, which writes none before its switch and marks the attempt's record.
   */
  readonly kind: "failover" | "headStart" | "tune";

  // The walk's signal: the stream's for its tune's walk, and the stream's composed with the failover walk's controller for a failover candidate.
  readonly signal: AbortSignal;
}

/**
 * Begins one attempt of a tune's walk: reads everything the attempt needs off the source it tries, and records the attempt on the stream. Each fact is read
 * here, once per attempt, so a reorder or a removed source while the attempt runs moves none of them, and a later attempt reads its own source afresh.
 * @param options - The stream's setup options, its pending entry among them.
 * @param source - The source the attempt tries, or null for an ad-hoc stream's one attempt.
 * @param startMonotonic - The walk clock's monotonic reading as the attempt begins, which the attempt's duration is measured from.
 * @param deps - The setup collaborators, whose tab replacement collaborators the attempt's factory builds its handler with.
 * @param launch - How the walk begins the attempt.
 * @returns The attempt.
 */
function beginTuneAttempt(options: CompleteStreamSetupOptions, source: Nullable<TuneSource>, startMonotonic: number, deps: InitializeStreamDeps,
  launch: AttemptLaunch): TuneAttempt {

  const { channelName, channelSelector, entry, profileOverride } = options;
  const channel = source?.channel;
  const url = source ? source.channel.url : firstTuneUrl(options);

  // The attempt's own controller, composed with its walk's signal for its setup, and handed alone to its replacement handler, which composes it with the stream
  // signal it reads at each replacement. The note starts empty, as no handler has answered yet.
  const controller = new AbortController();
  const note: ReplacementNote = { ownSlotLimit: false };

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
  const holdsOneStream = readProviderStreamLimit(extractDomain(url)) === 1;

  // Factory to create the tab replacement handler. Called by setupStream after resolving the profile, allowing the handler to be created with access to all context.
  const tabReplacementFactory: TabReplacementHandlerFactory = (_, streamId, profile) => {

    return createTabReplacementHandler(entry.id, streamId, url, profile, { closeFirst: holdsOneStream, deps: deps.tabReplacement, note,
      signal: controller.signal });
  };

  // The attempt's monitor hands a limit screen its page navigation meets to the owner, which reads it over the service of the URL the navigation tunes.
  const onStreamLimit = (): boolean => answerNavigationLimit({ domain: extractDomain(url), streamId: entry.id });

  /* A channel stream's domain, sign-in subject, service tag and source, and whether isChannelWebsite reads the source as a channel website, read together here off the
   * source the attempt tries, for the stream's whole life should the attempt play. The play's result is filed under the source and its domain and verifies the subject,
   * every delivered size the stream's monitor records is filed under the source and its domain, the play of a source on a channel website verifies the subject only on
   * the site's own confirmed answer, and its tune check asks the tag's provider, so nothing written during setup moves them. The recorder asks for the source's
   * fitted variants under the running configuration, the settings the next stream tuning it will register with, and reads the frame rate off the capture session the
   * stream's entry holds when its first minute closes, the session of the attempt whose page the entry holds, since the monitor reports only then. An ad-hoc stream
   * has no channel identity to file anything under, so it reads none and its monitor is given no recorder.
   */
  const tuned = source ? { channelWebsite: isChannelWebsite(source.channel), domain: extractDomain(source.channel.url), serviceTag: resolveServiceTag(source.channel),
    sourceKey: source.key, subject: resolveSignInSubject(source.channel.url) } : null;
  const onDeliveredSize = (source && tuned) ? createDeliveredSizeRecorder({

    ask: async (key) => ensureLearnedPrerollVariants({ sourceKeys: [key] }),
    channel: tunedBinding(source.channel, profileOverride),
    domain: tuned.domain,
    readFrameRate: () => getCaptureVideoRate(entry)?.deliveredFps ?? null,
    sourceKey: tuned.sourceKey
  }) : undefined;

  /* The stream records the attempt as it begins, with the source's label, the URL it tunes, whether a failover walk began it and its icon, the domain and icon
   * the source's service display draws from, which the stream's status draws beside the label, and the entry's URL is a tune's attempt's from then on. A head
   * start writes no URL, because the attempt it races still tunes, and the setup that plays fills the entry with its own. Nor does a failover candidate, because
   * the stream still plays its source until the switch, which writes the candidate's. The registry's page reader, which the session renewal's provider gate and
   * the cookie carry's hold read, names a running attempt's page through its record, so each sees the source the attempt is on, and the stream's status lists the
   * attempt by the label once it settles. An ad-hoc stream has no source to record, and the reader names its page through the entry's URL.
   */
  const record: Nullable<SourceAttempt> = source ? { durationMs: null, failover: launch.kind === "failover",
    icon: resolveSourceIcon(source.key, getServiceMeta().get(getServiceTagForChannel(source.key))), key: source.key, label: labelTuneSource(source.channel, source.key),
    outcome: null, settledAt: null, startMonotonic, url } : null;

  if(record) {

    entry.sourceAttempts.push(record);
  }

  if(launch.kind === "tune") {

    entry.url = url;
  }

  return { channel, controller, holdsOneStream, note, onDeliveredSize, onStreamLimit, probeIdentity, record,
    signal: AbortSignal.any([ launch.signal, controller.signal ]), sourceKey: source?.key, tabReplacementFactory, tuned, url };
}

/**
 * Composes the binding an attempt tunes a source under: the source's channel with the request's profile override in place. The attempt's probe-cache stamp is
 * built from it, and a recent failure is recorded and cleared under it, so the failure an override meets and the play an override gets each stand for the override
 * alone and leave the stored binding's recent failure as it was. A result is recorded under it as well, so a result an override gets replaces the source's
 * results, and the stored binding reads none until a tune of its own.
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
 * @param options - The stream's pending entry, its stop signal, the starter's predicate when a starter blocks on the setup, and the reading the read is made at.
 * @param options.clientWaiting - Whether the request that started the stream still waits on its setup, when one does.
 * @param options.entry - The stream's pending entry.
 * @param options.now - The clock's monotonic reading the client terms are read at, on the timeline the stream's access stamps are written on.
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
 * Releases what a setup produced that no stream will take: the setup of a stream terminated while it ran, and of an attempt a walk stopped waiting on before it
 * returned, an attempt the walk's time limit cut and one the walk let go of among them.
 * @param setup - The orphaned setup.
 */
function releaseOrphanedSetup(setup: StreamSetupResult): void {

  setup.cleanup().catch((error: unknown) => {

    LOG.debug("streaming:setup", "Cleanup error for terminated pending stream: %s.", formatError(error));
  });
}

/**
 * Keeps a settle handler on the setup of an attempt a walk let go of before reading how it ended, since nobody waits on it: a late return is released as a
 * terminated stream's setup is, and a late failure is noted at debug.
 * @param options - The attempt's setup and the stream's name for the line.
 * @param options.displayName - The stream's name for the line.
 * @param options.running - The attempt's setup, settled or not.
 */
function releaseLetGoSetup({ displayName, running }: { readonly displayName: string; readonly running: Promise<StreamSetupResult> }): void {

  void running.then(releaseOrphanedSetup, (error: unknown) => {

    LOG.debug("streaming:setup", "The tune the walk let go of for %s failed later: %s.", displayName, formatError(error));
  });
}

/**
 * Settles one attempt's record, the one rule every settle writes by: how the attempt settled, the time of day it settled at, which the stream's status shows its
 * row at, and how long it took, the settle's monotonic reading less the record's monotonic start, so a step of the time of day while the attempt ran moves the
 * time its row shows and never its duration. Each caller hands both readings of one instant, read back to back from the walk's clock.
 * @param record - The attempt's record.
 * @param options - How the attempt settled and the two readings of its settle.
 * @param options.now - The time of day the attempt settles at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant.
 * @param options.outcome - How the attempt settled.
 */
function settleAttemptRecord(record: SourceAttempt, { now, nowMonotonic, outcome }: { readonly now: number; readonly nowMonotonic: number;
  readonly outcome: SourceAttemptOutcome; }): void {

  record.durationMs = nowMonotonic - record.startMonotonic;
  record.outcome = outcome;
  record.settledAt = now;
}

/**
 * Ends a walk its time limit cut: each cut attempt, a slow attempt and its head start alike, settles as a tune that did not start playing, and each keeps a settle
 * handler, because the walk stops waiting on it while it unwinds on its own. A late failure is the limit's consequence and is noted at debug, and a late return's
 * setup is released as a terminated stream's is, since no step after setup ever runs for it. The cut is the walk's rather than any source's, so each cut attempt
 * of a channel's tune records an excused result and none counts against its source. The limit's one line names a stream the limit ended, however many attempts
 * it cut. A stream another caller ended first has the end line its ending wrote, so it takes no limit line and records nothing, and its starter hears the limit's
 * failure all the same.
 * @param options - The cut attempts with their pending setups and sources, the stream's name for the line, the two readings of the instant the limit was read
 *   at, the stream's owner, and whether the limit ended the stream.
 * @param options.cut - Each attempt the limit cut, with its setup, settled or not, and its source.
 * @param options.displayName - The stream's name for the line.
 * @param options.now - The time of day the cut attempts settle at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant, which each cut attempt's duration is measured to.
 * @param options.owner - The stream's owner.
 * @param options.reached - Whether the limit found the stream registered and ended it.
 * @returns The walk's own failure, which ends the stream as a failed walk ends, or answers the starter of a stream already gone.
 */
function abandonAtTimeLimit({ cut, displayName, now, nowMonotonic, owner, reached }: { readonly cut: readonly Pick<LaunchedAttempt, "attempt" | "running" | "source">[];
  readonly displayName: string; readonly now: number; readonly nowMonotonic: number; readonly owner: SourceOwner; readonly reached: boolean; }): StreamSetupError {

  const failure = new StreamSetupError("Stream setup time limit reached.", 500, "Failed to start stream.");

  for(const { attempt, running, source } of cut) {

    if(attempt.record) {

      settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: TIME_LIMIT_READING });
    }

    if(source) {

      recordFailureAgainstSource({ attempt, midStream: false, owner, reading: TIME_LIMIT_READING, source });
    }

    void running.then(releaseOrphanedSetup, (error: unknown) => {

      LOG.debug("streaming:setup", "The tune the time limit cut for %s failed after the limit: %s.", displayName, formatError(error));
    });
  }

  if(reached) {

    LOG.error("Stream setup time limit reached for %s (%s minutes) - terminating stream.", displayName, Math.round(SETUP_CEILING_MS / 60000));
  }

  return failure;
}

/**
 * The attempt of a walk that played, with what its setup produced, beside the walk's order as it played and every source an attempt of it settled, so the stream's
 * failover takes the sources the walk never tried, in the walk's order.
 */
interface PlayedAttempt {

  // The attempt, whose source every step after setup reads.
  readonly attempt: TuneAttempt;

  // The walk's order as it played, a limit or a sign-in wall having moved a service's later sources behind the rest.
  readonly order: readonly Nullable<TuneSource>[];

  // What the attempt's setup produced.
  readonly setup: StreamSetupResult;

  // The source the attempt tried, or null for an ad-hoc stream's one attempt.
  readonly source: Nullable<TuneSource>;

  // Every source an attempt of the walk settled, failed or played.
  readonly tried: ReadonlySet<TuneSource>;
}

/**
 * A stream's failover while its walk runs: the walk's controller, which the stream's owner, its termination and the walk's ceiling abort, and the ending the stream
 * holds, its source given up, which an ending a monitor hands while the walk runs replaces, or null while the source the stream plays still runs and the walk tunes
 * the channel's next source ahead of it. Disposing the phase ends the walk unswitched, its candidate's tune aborted.
 */
interface TuningPhase extends Disposable {

  readonly controller: AbortController;
  ending: Nullable<FixableEnding>;
  readonly kind: "tuning";
}

/**
 * A stream's failover while it holds a ready tab of the channel's next source beside the source it plays, whose delivery window was open when the tab became ready:
 * the held candidate's attempt, source and setup, and the hold the playing monitor arms for it. Disposing the phase releases the held tab unswitched: the hold
 * disarms, the candidate's record drops, so its source stays in the order untried, and its setup's page, capture and monitor are released.
 */
interface HoldingPhase extends Disposable {

  // The held candidate's attempt, which a switch to the held tab makes the attempt the stream plays.
  readonly attempt: TuneAttempt;

  // The playing monitor's hold, armed for the held tab, which a frozen picture or a stopped sound answers.
  readonly hold: Disposable;

  readonly kind: "holding";

  // What the held candidate's setup produced, the held tab with its capture and monitor.
  readonly setup: StreamSetupResult;

  // The held candidate's source.
  readonly source: TuneSource;
}

// Where a stream's failover stands: idle while the stream plays its source, tuning while a failover walk runs, or holding a ready tab of the channel's next source.
type FailoverPhase = { readonly kind: "idle" } | HoldingPhase | TuningPhase;

/**
 * The source a stream plays, with the attempt that tuned it, whose controller a switch aborts and whose note it reads, and whether the source's profile captures
 * a static page.
 */
interface PlayingSource {

  // The attempt that tuned the source.
  readonly attempt: TuneAttempt;

  // The source the stream plays.
  readonly source: TuneSource;

  // Whether the source's profile captures a static page, whose monitor never judges its segments stale.
  readonly staticCapture: boolean;
}

/**
 * A stream's failover state: the sources it may move to, the source it plays, and where its failover stands. The order is frozen as the stream's setup completes,
 * the untried remainder of its tune's walk in that walk's order, so a list edited mid-stream never decides where a running stream moves, and a source leaves it once
 * an attempt of it settles, so no source is tried twice.
 */
export interface StreamFailover {

  // The sources the stream may still move to.
  order: readonly TuneSource[];

  // Where the stream's failover stands.
  phase: FailoverPhase;

  // The source the stream plays.
  playing: PlayingSource;
}

/**
 * The owner of a stream's sources, built once by the stream's tune walk and shared by every attempt any walk of the stream begins: the stream's setup options with
 * its pending entry, its name for the owner's lines, its stop signal, the setup collaborators, and the hand-offs every monitor of the stream reports its source
 * through.
 */
interface SourceOwner {

  // The setup collaborators and the clock.
  readonly deps: InitializeStreamDeps;

  // The stream's name for the owner's lines: the channel's name, or the URL of an ad-hoc stream.
  readonly displayName: string;

  // The hand-off every monitor of the stream gives up on its source through.
  readonly onSourceFailed: MonitorCallbacks["onSourceFailed"];

  // The hand-offs every monitor of the stream tells that the source it plays recovered, or that it struggles.
  readonly onSourceRecovered: NonNullable<MonitorCallbacks["onSourceRecovered"]>;
  readonly onSourceStruggling: NonNullable<MonitorCallbacks["onSourceStruggling"]>;

  // The stream's setup options, its pending entry among them.
  readonly options: CompleteStreamSetupOptions;

  // The stream's stop signal.
  readonly signal: AbortSignal;
}

/**
 * The limit a walk's attempts are raced against: whether it has fired, read live after each race, and the promise it settles.
 */
interface WalkLimit {

  readonly fired: boolean;
  readonly promise: Promise<null>;
}

/**
 * How one attempt of a walk ended: the walk's limit fired with its setup still running, the attempt's own signal was aborted and it settled nothing, its setup
 * failed and was settled with the walk's reading, or its setup returned. A failed attempt carries both readings of its settle, back to back from the walk's clock:
 * the time of day its record settles at, and the monotonic reading the walk's next boundary and a one-stream service's reclaim read the stream's clients against.
 */
type AttemptEnd =
  { readonly failure: unknown; readonly kind: "aborted" } |
  { readonly failure: unknown; readonly kind: "failed"; readonly reading: TuneFailureReading; readonly settledAt: number; readonly settledMonotonic: number } |
  { readonly kind: "limit"; readonly running: Promise<StreamSetupResult> } |
  { readonly kind: "played"; readonly setup: StreamSetupResult };

/**
 * How an attempt's setup answered its race against the walk's limit, before the walk reads it: what the setup produced, or the failure it rejected with, the
 * limit's own answer producing neither.
 */
interface AttemptAnswer {

  readonly failure: unknown;
  readonly setup: Nullable<StreamSetupResult>;
}

/**
 * An attempt a walk launched: the attempt and the source it tries, its setup, and that setup's answer to the walk's limit race, which only the walk reads, through
 * readAttemptEnd, so an attempt the walk stops attending before it reads the answer settles nothing however its setup answered.
 */
interface LaunchedAttempt {

  // The setup's answer to the race against the walk's limit. It never rejects.
  readonly answered: Promise<AttemptAnswer>;

  // The attempt.
  readonly attempt: TuneAttempt;

  // The attempt's setup, settled or not, through which a cut or abandoned attempt's late return is released.
  readonly running: Promise<StreamSetupResult>;

  // The source the attempt tries, or null for an ad-hoc stream's one attempt.
  readonly source: Nullable<TuneSource>;
}

/**
 * What wakes a tune's walk: an attempt it attends answered, or the head start of its own attempt lapsed.
 */
type WalkWake = { readonly answer: AttemptAnswer; readonly kind: "answered"; readonly launched: LaunchedAttempt } |
  { readonly kind: "lapsed"; readonly launched: LaunchedAttempt };

/**
 * Records a failure against the source an attempt tried, the one writer of the stores a failure reaches: the demotion memory's recent failure, which has the
 * channel's tunes try the source last for a while, and the source's results in the health store. A failure counts against the source when its reading marks,
 * the failure being the source's own, outside the sign-in exception and login mode: it records a recent failure and a failed result, or an ended result for a
 * play it ended mid-stream. A sign-in wall on a tracked source whose domain the classification marked needs-login is already tried last for that reason, which
 * clears at the login rather than in minutes, and a failure under login mode may be the login the source was showing, so neither counts. Any other failure of
 * a channel's tune before a play records an excused result alone, so the channel's health shows the tune failed on that source while no count of the source's
 * failures reads it, and a failover candidate's or a mid-stream ending's records nothing. A stream that ended met the failure as its ending, and a shutdown ends
 * every stream, so neither records anything. Each record stands under the binding the attempt tuned, the request's profile override in place.
 * @param options - The failure's options.
 * @param options.attempt - The attempt that failed, whose record tells a tune's attempt from a failover candidate's.
 * @param options.midStream - Whether the failure ended a play mid-stream rather than an attempt before its play.
 * @param options.owner - The stream's owner.
 * @param options.reading - The walk's reading of the failure.
 * @param options.source - The source the attempt tried.
 */
function recordFailureAgainstSource({ attempt, midStream, owner, reading, source }: { readonly attempt: Pick<TuneAttempt, "record">; readonly midStream: boolean;
  readonly owner: SourceOwner; readonly reading: TuneFailureReading; readonly source: TuneSource; }): void {

  const { channelName, entry, profileOverride } = owner.options;

  if(!getStream(entry.id) || isGracefulShutdown()) {

    return;
  }

  const tune = { channel: tunedBinding(source.channel, profileOverride), domain: extractDomain(source.channel.url), source: source.key };

  if(reading.marks && !isLoginModeActive() && !((reading.reason === "signIn") && sourceNeedsLogin(source.key))) {

    recordSourceFailure({ channel: tune.channel, phrase: reading.phrase, sourceKey: source.key });
    markSourceFailed(channelName, tune, midStream ? "ended" : "failed");

    return;
  }

  if(!midStream && (attempt.record?.failover === false) && (reading.marks || reading.excused)) {

    markSourceFailed(channelName, tune, "excused");
  }
}

/**
 * The reading of a fixable ending of the source a stream plays, which the stream's owner records against that source: the source stopped playing of its own
 * accord, so the failure counts against it, named by the ending's phrase under the key of a failure the phrase table does not name. Nothing walks on a mid-stream
 * ending, so its kind is the one a counted failure reads.
 * @param phrase - The phrase the ending is named by.
 * @returns The reading.
 */
function readEndingFailure(phrase: string): TuneFailureReading {

  return { excused: false, kind: "next", marks: true, phrase, reason: "unplayed" };
}

/**
 * Records a play against the source an attempt tuned, the one writer of a source's play, the attempt that played a tune's walk and the candidate a stream switches to
 * alike: a played result under the domain of the source's URL read for the attempt and the binding it played on, the request's profile override in place, so a play under
 * an override stands for the override alone, and the source's recent failure cleared under the same binding, because the play just proved that binding can play and a
 * failure stands only for the binding it failed on. The sign-in subject read for the attempt is verified unless the provider module of the service tag read for the
 * attempt defines validateTune and the tuned channel does not prove paid access (e.g., Sling Freestream), and for a source on a channel website only when the site's
 * own network answer during the tune confirmed its TV provider link. A play that verifies nothing still files its played result under the domain, writes no sign-in
 * state, and emits its event with no subject. An ad-hoc stream's attempt tunes no source and records nothing.
 * @param options - The play's options.
 * @param options.attempt - The attempt that played.
 * @param options.link - The latest reading of the site's own answers on its TV provider link that the attempt's tune read, read from the entry of the page the tune
 *   established, or null when that tune read none or no answer decided.
 * @param options.options - The stream's setup options, whose channel key and profile override the play is recorded under.
 */
function recordSourcePlay({ attempt: { channel, tuned }, link, options: { channelName, profileOverride } }: { readonly attempt: TuneAttempt;
  readonly link: Nullable<LinkReading>; readonly options: CompleteStreamSetupOptions; }): void {

  if(!channel || !tuned) {

    return;
  }

  const binding = tunedBinding(channel, profileOverride);
  const provider = getProviderBySlug(tuned.serviceTag);

  // A channel website plays previews to a viewer who is not signed in, so its play proves no login by itself, and verifies its subject only when the site's own
  // answer during the tune confirmed its TV provider link.
  const verifies = tuned.channelWebsite ? (link?.verdict === "confirmed") : (!provider?.validateTune || provider.validateTune(channel.channelSelector ?? channelName));

  markSourcePlayed(channelName, { channel: binding, domain: tuned.domain, source: tuned.sourceKey }, verifies ? tuned.subject : null);
  clearSourceFailure({ channel: binding, sourceKey: tuned.sourceKey });
}

/**
 * Reads a "WIDTHxHEIGHT" resolution, the form a manifest's RESOLUTION attribute and formatResolution share, as a pixel size.
 * @param resolution - The resolution, or null when none was declared.
 * @returns The size, or null when the resolution is absent or not of that form.
 */
function readResolutionSize(resolution: Nullable<string>): Nullable<PixelSize> {

  const match = /^(\d+)x(\d+)$/.exec(resolution ?? "");

  return match ? { height: Number(match[2]), width: Number(match[1]) } : null;
}

/**
 * Records how a tune's establishment delivers the source that played, in the source's health under its domain read for the attempt and the binding it
 * played on, the request's profile override in place: the mode the stream settled in, and for a relay the size, frame rate and bandwidth its manifest declares,
 * read off the native identity the relay wrote. A capture records its mode alone, because its size is the source's learned size and its frame rate the one its
 * first minute measures. Only a tune's establishment records a delivery: a switch always captures, so it records none, and a relay that falls back to capture
 * mid-stream leaves the mode its establishment recorded. An ad-hoc stream's attempt tunes no source and records nothing.
 * @param options - The establishment's options.
 * @param options.attempt - The attempt that played.
 * @param options.identity - The identity the settled mode left on the stream's entry.
 * @param options.options - The stream's setup options, whose profile override the delivery is recorded under.
 */
function recordEstablishedDelivery({ attempt: { channel, tuned }, identity, options: { profileOverride } }: { readonly attempt: TuneAttempt;
  readonly identity: StreamRegistryEntry["identity"]; readonly options: CompleteStreamSetupOptions; }): void {

  if(!channel || !tuned) {

    return;
  }

  recordSourceDelivery(tuned.sourceKey, { channel: tunedBinding(channel, profileOverride), domain: tuned.domain }, (identity.mode === "native") ?
    { bandwidth: identity.nativeBandwidth, frameRate: identity.nativeFrameRate, mode: "native", size: readResolutionSize(identity.nativeResolution) } :
    { mode: "capture" });
}

/**
 * Settles an attempt that did not play, the one failure path every walk's attempt takes: its failure is read through classifyTuneFailure, the attempt settled on
 * the stream's record, and the failure recorded against the source it tried as the counting rule reads it.
 * @param options - The settle's options.
 * @param options.attempt - The attempt that did not play.
 * @param options.failure - Its failure.
 * @param options.now - The time of day it settles at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant, which its duration is measured to.
 * @param options.owner - The stream's owner.
 * @param options.source - The source the failure is recorded against: the source the attempt tried, or null for a failure that counts against no source, an
 *   ad-hoc stream's one attempt and a failover candidate whose capture ended before the stream could take it.
 * @returns The walk's reading of the failure.
 */
function settleFailedAttempt({ attempt, failure, now, nowMonotonic, owner, source }: { readonly attempt: TuneAttempt; readonly failure: unknown;
  readonly now: number; readonly nowMonotonic: number; readonly owner: SourceOwner; readonly source: Nullable<TuneSource>; }): TuneFailureReading {

  const reading = classifyTuneFailure(failure);

  if(attempt.record) {

    settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: reading });
  }

  if(source) {

    recordFailureAgainstSource({ attempt, midStream: false, owner, reading, source });
  }

  return reading;
}

/**
 * Drops an attempt's record from the stream, for an attempt that lists no row: one the walk tries again at once, or one the owner or a tune's walk aborted or
 * released before it settled, whose source stays untried. A record already dropped, and the attempt of an ad-hoc stream, which records none, drop nothing.
 * @param entry - The stream's registry entry.
 * @param attempt - The attempt whose record drops.
 */
function dropAttemptRecord(entry: StreamRegistryEntry, attempt: TuneAttempt): void {

  const index = attempt.record ? entry.sourceAttempts.indexOf(attempt.record) : -1;

  if(index !== -1) {

    entry.sourceAttempts.splice(index, 1);
  }
}

/**
 * Launches one attempt of a walk, the attempt a tune's walk and a failover walk share rather than each keeping a copy: begins it, starts its setup with the
 * stream's owner hand-off, and races the setup against the walk's limit, returning at once so the walk holds the attempt while its setup runs. The walk reads how
 * the attempt ended through readAttemptEnd, which settles the attempt, so the attempt settles in the walk's frame and in the order the walk reads its attempts.
 * @param options - The attempt's options.
 * @param options.launch - How the walk begins the attempt.
 * @param options.limit - The walk's limit the setup is raced against.
 * @param options.metrics - The stream's recovery metrics, for a failover candidate's monitor to count into.
 * @param options.onCaptureAcquired - The hand-off the attempt's setup tells at each capture acquisition, which a tune's walk times the attempt's head start from.
 * @param options.owner - The stream's owner.
 * @param options.source - The source the attempt tries, or null for an ad-hoc stream's one attempt.
 * @returns The launched attempt.
 */
function launchTuneAttempt({ launch, limit, metrics, onCaptureAcquired, owner, source }: { readonly launch: AttemptLaunch; readonly limit: WalkLimit;
  readonly metrics?: RecoveryMetrics; readonly onCaptureAcquired?: () => void; readonly owner: SourceOwner;
  readonly source: Nullable<TuneSource>; }): LaunchedAttempt {

  const { deps, onSourceFailed, onSourceRecovered, onSourceStruggling, options } = owner;
  const { channelName, channelSelector, clickSelector, clickToPlay, entry, profileOverride } = options;
  const { bitrateMode, codecString, id: numericStreamId, settings, startMonotonic, startTime, streamIdStr, surface } = entry;
  const attempt = beginTuneAttempt(options, source, deps.clock.monotonic(), deps, launch);
  const { channel } = attempt;

  // A failed tune of a source on a channel website whose sign-in subject is a site reads its page for the site's TV provider link, each read off the attempt's
  // own source. A provider's source, a channel website on a provider's domain, whose subject is the provider's record, and an ad-hoc stream read none.
  const providerLinkWall = (attempt.tuned?.channelWebsite === true) && (attempt.tuned.subject.kind === "site");

  // Setup takes the entry's ids, so the health monitor and tab replacement handler reference the stream the registry holds, the attempt's signal, and the entry's
  // settings, surface, codec and starts, so the stream's captures and monitor read the values the stream registered with whichever attempt plays. Pass
  // channelName and the source's key only for a channel: setup writes a resolved selector back to that source's stored record, and an ad-hoc stream has none.
  const running = deps.setupStream(
    {

      bitrateMode,
      channel,
      channelName: channel ? channelName : undefined,
      channelSelector: channel ? undefined : channelSelector,
      clickSelector: channel ? undefined : clickSelector,
      clickToPlay: channel ? undefined : clickToPlay,
      codecString,
      metrics,
      numericStreamId,
      onCaptureAcquired,
      onDeliveredSize: attempt.onDeliveredSize,
      onSourceRecovered,
      onSourceStruggling,
      onStreamLimit: attempt.onStreamLimit,
      onTabReplacementFactory: attempt.tabReplacementFactory,
      probeIdentity: attempt.probeIdentity,
      profileOverride,
      providerLinkWall,
      replacementClosesFirst: attempt.holdsOneStream,
      settings,
      signal: attempt.signal,
      sourceKey: attempt.sourceKey,
      startMonotonic,
      startTime,
      streamId: streamIdStr,
      surface,
      url: attempt.url
    },
    onSourceFailed
  );

  const answered = Promise.race([ running, limit.promise ]).then((setup): AttemptAnswer => ({ failure: undefined, setup }),
    (failure: unknown): AttemptAnswer => ({ failure, setup: null }));

  return { answered, attempt, running, source };
}

/**
 * Reads how a launched attempt ended, from its setup's answer, and settles an attempt that failed. The limit is read first, because once it has fired the walk
 * ends on it however the attempt settled. The attempt's own signal is read next, before any reading of a failure, because an aborted tune rejects as a failure
 * classifyTuneFailure reads as a marking next: an attempt its walk or the stream's end aborted settles nothing, recording no recent failure, limit or result, and
 * leaves its source untried. Only then is a failure settled.
 * @param options - The reading's options.
 * @param options.answer - The setup's answer to the limit race.
 * @param options.launched - The launched attempt.
 * @param options.limit - The walk's limit.
 * @param options.owner - The stream's owner.
 * @returns How the attempt ended.
 */
function readAttemptEnd({ answer: { failure, setup }, launched: { attempt, running, source }, limit, owner }: { readonly answer: AttemptAnswer;
  readonly launched: LaunchedAttempt; readonly limit: WalkLimit; readonly owner: SourceOwner; }): AttemptEnd {

  if(limit.fired) {

    return { kind: "limit", running };
  }

  if(setup) {

    return { kind: "played", setup };
  }

  if(attempt.signal.aborted) {

    return { failure, kind: "aborted" };
  }

  const settledAt = owner.deps.clock.now();
  const settledMonotonic = owner.deps.clock.monotonic();

  return { failure, kind: "failed", reading: settleFailedAttempt({ attempt, failure, now: settledAt, nowMonotonic: settledMonotonic, owner, source }), settledAt,
    settledMonotonic };
}

/**
 * Lets go of an attempt a tune's walk stops attending before it reads how the attempt ended: the attempt of a head start's race the other outran, or one still
 * tuning beside an attempt whose failure or the stream's end stopped the walk. Its own controller aborts its tune, and its answer is never read, so it settles
 * nothing, recording no recent failure, limit or result. Its record drops, so its source stays untried and lists no row. It keeps a settle handler, because the walk
 * does not wait on it: a late return is released as a terminated stream's setup is, and a late failure is noted at debug.
 * @param options - The attempt, the stream and its name.
 * @param options.displayName - The stream's name for a late failure's debug line.
 * @param options.entry - The stream's registry entry.
 * @param options.launched - The attempt the walk lets go of.
 */
function abandonTuneAttempt({ displayName, entry, launched: { attempt, running } }: { readonly displayName: string; readonly entry: StreamRegistryEntry;
  readonly launched: LaunchedAttempt; }): void {

  attempt.controller.abort();
  dropAttemptRecord(entry, attempt);
  releaseLetGoSetup({ displayName, running });
}

/**
 * Learns a limit a walk's attempt met, so the next tunes try that service last while PrismCast holds as many streams there: the memory stores how many streams
 * PrismCast held on it at the settle, the walk's own stream left out, or a held-none mark when it held none. After the walk tried a source there again once
 * PrismCast's idle stream there was ended, a limit with none held records no mark, because the slot the ended stream held may not have freed by then.
 * @param options - The limit's service, the domain the walk tried a source again on, if any, and the walk's own stream.
 * @param options.domain - The domain of the URL the attempt at the limit tried.
 * @param options.reclaimedDomain - The domain of the one-stream service the walk tried a source again on once PrismCast's idle stream there was ended, or null
 *   when it tried none again.
 * @param options.streamId - The walk's own stream, which the held count leaves out.
 */
function learnStreamLimit({ domain, reclaimedDomain, streamId }: { readonly domain: string; readonly reclaimedDomain: Nullable<string>;
  readonly streamId: number; }): void {

  const held = countHeldStreams(domain, streamId);

  if((held > 0) || (reclaimedDomain !== domain)) {

    recordStreamLimit({ domain, held });
  }
}

/**
 * Answers a stream limit screen the tune of a stream's page navigation met, as the stream's owner. With the stream's peers held on the service, the stream's own
 * left out, the limit is another stream's slot, so it ends the source and is learned with that count, as a close-first round's limit is. With none held, the
 * stream's own unfreed session and another device's screen read alike, so the owner learns nothing and marks nothing, and the navigation fails as any other.
 * @param options - The limit's service and the stream.
 * @param options.domain - The domain of the URL the navigation tuned.
 * @param options.streamId - The stream, which the held count leaves out.
 * @returns True when the limit ends the source.
 */
function answerNavigationLimit({ domain, streamId }: { readonly domain: string; readonly streamId: number }): boolean {

  const held = countHeldStreams(domain, streamId);

  if(held === 0) {

    return false;
  }

  recordStreamLimit({ domain, held });

  return true;
}

/**
 * Moves the sources on a service behind the rest, each group in its own order. A limit and a sign-in wall are the service's, which every later source on that
 * service would meet as well, so a walk moves those sources behind the rest, where they are still tried when nothing else plays.
 * @param sources - The sources to order.
 * @param domain - The service's domain.
 * @returns The sources, those on the service last.
 */
function moveServiceBehind<T extends Nullable<TuneSource>>(sources: readonly T[], domain: string): T[] {

  const onDomain = (source: T): boolean => (source !== null) && (extractDomain(source.channel.url) === domain);

  return [ ...sources.filter((source) => !onDomain(source)), ...sources.filter(onDomain) ];
}

/**
 * Walks a stream's sources until one plays: each attempt is a fresh first tune through setupStream with its own page, interceptor and verification, run through the
 * attempt every walk shares, so every step after setup returns is the winner's. An ad-hoc stream has one attempt.
 *
 * A failure is read through classifyTuneFailure, its attempt settled on the stream's record, and the boundaries read before the fallback warning and the next
 * attempt, so a walk a boundary stops writes no fallback line. The walk ends on a failure the reading stops on, the browser's or the capture system's, which the
 * next source would meet as well, on its last source, and at a boundary, an attempt the stream's end aborted among them. It throws its last failure, so a
 * waiting client hears that failure's status, and one login mode stopped throws the answer a request hears while login mode is active. A limit or a sign-in wall
 * moves the walk's later sources on that service behind the rest, since each would meet it too.
 *
 * A one-stream service's limit screen is often PrismCast's own stream there, one a viewer who changed channels left and the idle sweep has not yet reached. So once
 * in a walk, an attempt that meets such a limit ends another stream on that service whose client has left, by the client terms over a window of the stream's own
 * target durations (NO_CLIENT_TARGET_DURATIONS), and the walk tries the same source again before falling back. The retry is no fallback, so it writes no
 * fallback line and lists no failed row, and the stream it ends is chosen before the boundaries are read and ended after them, so a walk a boundary stops ends
 * no other stream. A walk tries a source again only between attempts, so a limit an idle stream explains while another attempt still tunes beside the one that
 * met it holds the reclaim, learning nothing, until neither runs: the walk then reads the stream it held again, ending the service's idle stream and trying the
 * source again when one is still there, trying the source again with no stream to end when the held stream has ended, and learning the limit when the held
 * stream has its client back, while an attempt beside it that plays drops the reclaim with the walk and ends no stream. Every other limit the walk meets is
 * recorded with the streams PrismCast held on that service, so the next tunes try the service last while PrismCast holds as many there.
 *
 * An attempt that shows no video HEAD_START_DELAY_MS past its first capture acquisition gets a head start, timed by a one-shot its acquisition arms on the clock,
 * so a tune that waited for the capture lock is judged by how long it has held a capture. With no other capture waiting for the lock and the boundaries passing,
 * the walk tunes beside it the first source of its order no attempt has tried, on another service that declares more than one stream, since a second source on
 * the same service, or on a service holding one stream, would meet the slot the first holds. Whichever plays first wins, and the walk lets go of the other
 * unsettled: aborted through its own controller, its record dropped and a late return released, so its source stays untried and the stream's failover holds it.
 * A failure of one settles as any failure does, its fallback line naming the attempt still tuning, which the walk goes on with and which takes no head start of
 * its own. Once neither runs, the walk takes the reclaim held for a limit met beside the other, or resumes at the first source of its order no attempt has
 * tried, so the sources a head start passed over are still tried in order. A head start writes no URL to the entry, so only the attempt that plays reaches it.
 *
 * The walk is held to SETUP_CEILING_MS from the stream's start by a one-shot on the clock, armed as the walk begins, in the synchronous frame of the entry's
 * registration on every path. Each attempt's setup is raced against it, and its callback settles that race whether or not the stream is still registered, so a
 * step that takes no signal, a browser launch among them, cannot hold a client past it. For a stream still registered the callback first fires the stream's one
 * stop signal with no reason of its own, as a termination does, so the attempt in progress stops as at a stream's end rather than reading as a lapsed bound.
 * Once it has fired, the walk stops waiting on its attempts and throws the limit's failure whatever they answered, a head start and the attempt it races each
 * settling as that failure: a stream the limit ended ends as failed under the limit's one line, and a stream another caller ended first takes no line and no
 * mark, its starter hearing the limit's failure at the limit. The one-shot is disposed when setup returns, before any step after it, and on every other exit, and
 * a head start's one-shot at its attempt's settle and on every exit alike, so no timer outlives its walk.
 *
 * Every attempt is handed the stream's owner, built once here, whose hand-off each monitor of the stream gives up on its source through. The walk returns its
 * order and the sources it tried beside the attempt that played, so the stream's failover takes the rest.
 * @param options - The stream's setup options, its pending entry among them.
 * @param signal - The stream's stop signal.
 * @param deps - The setup collaborators and the clock.
 * @returns The attempt that played, with what its setup produced, the walk's order and the sources it tried.
 * @throws The walk's last failure, a StreamSetupError for every failure setupStream shapes.
 */
async function walkTuneSources(options: CompleteStreamSetupOptions, signal: AbortSignal, deps: InitializeStreamDeps): Promise<PlayedAttempt> {

  const { clientWaiting, entry } = options;
  const { id: numericStreamId, streamIdStr } = entry;
  let tries: readonly Nullable<TuneSource>[] = options.sources ?? [null];
  const displayName = options.sources?.[0].channel.name ?? firstTuneUrl(options);
  const tried = new Set<TuneSource>();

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

  /* The stream's owner, whose hand-offs every monitor of this stream reports its source through, the stream named by the id the owner was built for. Resolving
   * the id through the channel index at fire time could reach a different stream: a channel re-tuned while a hand-off was in flight is registered under the same
   * name with a newer id, and the monitor's verdict belongs to the stream whose monitor reached it. One owner serves the stream whichever attempt plays and
   * whichever source it later moves to.
   */
  const owner: SourceOwner = { deps, displayName, onSourceFailed: (ending): void => { answerSourceFailure(owner, ending); },
    onSourceRecovered: (): void => { answerSourceRecovered(owner); }, onSourceStruggling: (): void => { answerSourceStruggling(owner); }, options, signal };

  // Capacity was reserved once at the registration site (reserveStreamSlot in ensureChannelStream for the preroll path, and in initializeStream for the blocking
  // path) before this stream's pending entry was registered, so every attempt runs on that one reservation. We deliberately do NOT re-check capacity or reclaim a
  // slot for it here: the pending entry is counted by then, so a count-based check would double-count this stream against its own slot and could evict a healthy
  // peer at the legitimate boundary. The same-service reclaim below answers a service's own limit, never PrismCast's capacity.

  // The failure the walk ends on, and the domain of the one-stream service whose source the walk tried again once PrismCast's idle stream there was ended, by the
  // walk's reclaim or on its own, which it does once, or null before it has.
  let failure: unknown;
  let reclaimedDomain: Nullable<string> = null;

  /* The reclaim a limit calls for while another attempt still tunes beside the one that met it, held until neither runs: the attempt that met the limit, its
   * source, the service's domain and the id of the idle stream found there, or null while none is held. The walk takes it where it picks its next attempt, and
   * every other exit drops it with the walk.
   */
  let heldReclaim: Nullable<{ readonly attempt: TuneAttempt; readonly domain: string; readonly source: TuneSource; readonly streamId: number }> = null;

  // The attempts the walk attends, each until it reads how the attempt ended or lets the attempt go: its own attempt, and beside it the head start it may begin.
  const attending: LaunchedAttempt[] = [];

  /* The head start of the walk's own attempt: the attempt, the lapse the walk's wait reads, made as the attempt launches so the wait holds it before anything is
   * armed, and the one-shot the attempt's first capture acquisition arms, unreferenced as the limit is. It ends at the lapse, at the attempt's settle, or at the
   * walk's exit, whichever comes first, its one-shot disposed each time, so a tune that plays before the delay and an acquisition told after its attempt settled
   * leave none armed. A head start the lapse begins takes none of its own, and neither does the attempt left running when the other fails. The declaration is
   * widened past its null because the compiler cannot see the assignment made inside the launch's closure, and would otherwise read the wait's lapse as unreachable.
   */
  let headStart = null as Nullable<{ readonly lapse: PromiseWithResolvers<WalkWake>; readonly launched: LaunchedAttempt; timer: Nullable<Disposable> }>;

  const endHeadStart = (): void => {

    headStart?.timer?.[Symbol.dispose]();
    headStart = null;
  };

  // On every exit the head start ends and each attempt the walk still attends is let go: the attempt that played has left the attended list by then, so what is
  // left is the attempt it outran, or one tuning beside the attempt whose failure or the stream's end stopped the walk.
  using exit = new DisposableStack();

  exit.defer(() => {

    endHeadStart();

    for(const launched of attending.splice(0)) {

      abandonTuneAttempt({ displayName, entry, launched });
    }
  });

  // Launches the walk's own attempt of a source, attended with a head start of its own until its first capture acquisition arms the one-shot.
  const launchWalkAttempt = (source: Nullable<TuneSource>): void => {

    const launched = launchTuneAttempt({ launch: { kind: "tune", signal }, limit, onCaptureAcquired: (): void => {

      // Only the attempt's first acquisition arms the one-shot, and only while the head start is still this attempt's.
      if((headStart?.launched !== launched) || (headStart.timer !== null)) {

        return;
      }

      const { lapse } = headStart;

      headStart.timer = deps.clock.schedule(() => { lapse.resolve({ kind: "lapsed", launched }); }, HEAD_START_DELAY_MS, { unref: true });
    }, owner, source });

    attending.push(launched);
    headStart = { lapse: Promise.withResolvers<WalkWake>(), launched, timer: null };
  };

  launchWalkAttempt(tries[0] ?? null);

  for(;;) {

    // eslint-disable-next-line no-await-in-loop -- the walk wakes at each answer or lapse in turn, so it reads its attempts in the order they answer.
    const woke = await Promise.race([ ...attending.map(async (launched): Promise<WalkWake> => ({ answer: await launched.answered, kind: "answered", launched })),
      ...(headStart ? [headStart.lapse.promise] : []) ]);

    /* The head start's lapse, read once. The attempt, still running alone, takes the head start while no other capture waits for the lock and the walk's boundaries
     * pass, which they do not once the limit has stopped the stream: the first source of the order no attempt has tried, on a service other than the attempt's
     * that declares more than one stream, tunes beside it. With no such source, or with captures waiting, it takes none.
     */
    if(woke.kind === "lapsed") {

      endHeadStart();

      const runningDomain = extractDomain(woke.launched.attempt.url);
      const beside = tries.find((entry): entry is TuneSource => (entry !== null) && !tried.has(entry) && (extractDomain(entry.channel.url) !== runningDomain) &&
        (readProviderStreamLimit(extractDomain(entry.channel.url)) !== 1));

      if(beside && (deps.countCaptureWaiters() === 0) && !readWalkBoundary({ clientWaiting, entry, now: deps.clock.monotonic(), signal })) {

        attending.push(launchTuneAttempt({ launch: { kind: "headStart", signal }, limit, owner, source: beside }));
      }

      continue;
    }

    const { launched } = woke;
    const { attempt, source } = launched;
    const end = readAttemptEnd({ answer: woke.answer, launched, limit, owner });

    // The walk reads each attempt once, so the attempt leaves the attended list, and its head start ends with its settle.
    attending.splice(attending.indexOf(launched), 1);

    if(headStart?.launched === launched) {

      endHeadStart();
    }

    // Once the limit has fired the walk ends on the limit's failure, every attempt it cut settling as that failure however each answered, so a stream already gone
    // never falls through to a reading of a failure from an attempt the walk stopped waiting on.
    if(end.kind === "limit") {

      throw abandonAtTimeLimit({ cut: [ launched, ...attending.splice(0) ], displayName, now: deps.clock.now(), nowMonotonic: deps.clock.monotonic(), owner,
        reached: limit.reached });
    }

    // The first attempt to play wins, and the exit lets go of an attempt still tuning beside it.
    if(end.kind === "played") {

      if(source) {

        tried.add(source);
      }

      return { attempt, order: tries, setup: end.setup, source, tried };
    }

    failure = end.failure;

    // An attempt the stream's end aborted settled nothing, and the walk ends there as its boundary ends a walk whose stream ended, throwing the attempt's failure.
    if(end.kind === "aborted") {

      LOG.debug("streaming:setup", "The tune for %s stops before its next attempt: %s.", displayName, "ended");

      break;
    }

    const { reading, settledMonotonic } = end;

    if(source) {

      tried.add(source);
    }

    // The attempt still tuning beside the one that failed, which the walk goes on with.
    const [survivor] = attending;

    /* The stream a limit on a one-stream service may end, read at the settle and before the boundaries so the source it frees is the attempt that follows. A walk
     * tries a source again only between attempts, so a limit met while another attempt still tunes beside it holds the reclaim until neither runs, learning
     * nothing yet.
     */
    const limitDomain = (reading.reason === "limit") ? extractDomain(attempt.url) : null;
    const idle = (source && (limitDomain !== null) && (reclaimedDomain === null) && attempt.holdsOneStream) ?
      findIdleServiceStream({ domain: limitDomain, now: settledMonotonic }) : undefined;

    // A limit an idle stream there explains teaches nothing yet, the retry being its reading, and every other limit is learned at once.
    if((limitDomain !== null) && !idle) {

      learnStreamLimit({ domain: limitDomain, reclaimedDomain, streamId: numericStreamId });
    }

    if(!source) {

      break;
    }

    // The move takes only the tries after this one, so a reclaim's retry of this source still comes next, and it runs before the next source is read, so the
    // fallback line names the source the walk tries.
    if((limitDomain !== null) || (reading.reason === "signIn")) {

      const at = tries.indexOf(source);

      tries = [ ...tries.slice(0, at + 1), ...moveServiceBehind(tries.slice(at + 1), extractDomain(attempt.url)) ];
    }

    const label = labelTuneSource(source.channel, source.key);

    /* An attempt still tuning beside the one that failed is already the walk's next, so the walk goes on with it, naming it in the fallback line, and reads no
     * boundary, which stops only an attempt yet to begin. A failure the reading stops on ends a walk before its next attempt, which would meet it as well, and an
     * attempt already tuning is no attempt yet to begin, so the walk goes on with it there too: a head start the browser refuses leaves the slow attempt it races
     * to play on.
     */
    if(survivor?.source) {

      // A limit an idle stream explains holds its reclaim while the attempt beside it tunes, so the retry never races that attempt as a second capture and an
      // attempt beside it that plays ends no stream.
      if(idle) {

        heldReclaim = { attempt, domain: extractDomain(idle.url), source, streamId: idle.id };
      }

      LOG.warn("Falling back to %s for %s: %s %s.", labelTuneSource(survivor.source.channel, survivor.source.key), displayName, label, reading.phrase);

      continue;
    }

    if(reading.kind === "stop") {

      break;
    }

    /* With no attempt left running, the walk takes the reclaim this attempt's limit calls for, or the one held for a limit met beside it. A held one reads the
     * stream it held again by its id first, since that stream's client may have returned or the stream ended while the attempt beside it tuned. Registered or not,
     * with an idle stream on the service, itself or another, the walk ends that idle stream and tries the source again. Still registered with its client back,
     * the limit is learned as any other, that stream counted among those PrismCast holds there. Ended and gone from the registry, it has freed the slot the limit
     * met, so the walk tries the source again with no stream to end and learns nothing. With no reclaim to take, the walk resumes at the first source of its order
     * no attempt has tried, so the sources a head start passed over come in order.
     */
    let reclaim: Nullable<{ readonly attempt: TuneAttempt; readonly source: TuneSource; readonly stream: Nullable<StreamRegistryEntry> }> =
      idle ? { attempt, source, stream: idle } : null;

    if(heldReclaim) {

      const ended = !getStream(heldReclaim.streamId);
      const stream = findIdleServiceStream({ domain: heldReclaim.domain, now: settledMonotonic });

      if(ended || stream) {

        reclaim = { attempt: heldReclaim.attempt, source: heldReclaim.source, stream: stream ?? null };
      } else {

        learnStreamLimit({ domain: heldReclaim.domain, reclaimedDomain, streamId: numericStreamId });
      }

      heldReclaim = null;
    }

    const next = reclaim?.source ?? tries.find((entry): entry is TuneSource => (entry !== null) && !tried.has(entry));

    if(!next) {

      break;
    }

    const stop = readWalkBoundary({ clientWaiting, entry, now: settledMonotonic, signal });

    if(stop) {

      LOG.debug("streaming:setup", "The tune for %s stops before its next attempt: %s.", displayName, stop);

      // A walk login mode stopped answers what a request hears while login mode is active.
      if(stop === "loginMode") {

        failure = new StreamSetupError("Login mode is active.", 503, LOGIN_MODE_BODY.message);
      }

      break;
    }

    if(reclaim) {

      const { stream } = reclaim;
      const retried = labelTuneSource(reclaim.source.channel, reclaim.source.key);

      // The retry tries the reclaim's source again, so the stream's record drops the attempt it retries, and no failed row names a source the stream then plays.
      dropAttemptRecord(entry, reclaim.attempt);

      reclaimedDomain = extractDomain(reclaim.attempt.url);

      // A held stream that ended while the attempt beside it tuned has already freed its slot, so the retry ends a stream only when the reclaim holds one.
      if(stream) {

        LOG.debug("streaming:setup", "The tune for %s ends idle stream %s to try %s again.", displayName, stream.id, retried);
        reclaimStream(stream);
      } else {

        LOG.debug("streaming:setup", "The tune for %s tries %s again, PrismCast's idle stream there having ended.", displayName, retried);
      }

      launchWalkAttempt(reclaim.source);

      continue;
    }

    LOG.warn("Falling back to %s for %s: %s %s.", labelTuneSource(next.channel, next.key), displayName, label, reading.phrase);

    launchWalkAttempt(next);
  }

  throw failure;
}

/**
 * What stops a stream's failover: its fallback turned off, by its own request or a fallback-off request that took its pretune, a browser that can start no
 * capture, and every boundary a walk meets.
 */
type FailoverStop = WalkStop | "fallbackOff" | "impaired";

/**
 * Reads whether a stream may move to another source, the terms read at each failover decision and again in the switch's frame: fallback is on, the browser can
 * start a capture, and the boundaries a walk meets pass, the stream's clients read through its stamps alone, since no request blocks on a running stream.
 * @param owner - The stream's owner.
 * @param now - The clock's monotonic reading the client terms are read at, on the timeline the stream's access stamps are written on.
 * @returns What stops the failover, or null when the stream may move.
 */
function readFailoverStop({ deps, options: { entry }, signal }: SourceOwner, now: number): Nullable<FailoverStop> {

  if(entry.fallbackOff) {

    return "fallbackOff";
  }

  if(deps.getCaptureImpairment()) {

    return "impaired";
  }

  return readWalkBoundary({ clientWaiting: undefined, entry, now, signal });
}

/**
 * Finds the source a stream's failover tries next: the first of its order on a service other than the one the stream plays, which the failing service's limit, login
 * or outage would fail as well. A source passed over on that service stays in the order, so a later failover from another service may still try it.
 * @param failover - The stream's failover state.
 * @returns The next candidate, or undefined when none is left.
 */
function nextFailoverCandidate(failover: StreamFailover): TuneSource | undefined {

  const playingDomain = extractDomain(failover.playing.source.channel.url);

  return failover.order.find((source) => extractDomain(source.channel.url) !== playingDomain);
}

/**
 * Ends a stream no other source can take over, under the owner's line and the reason of the ending the stream holds, with the system status that follows. A stream
 * already gone has had its ending, so a late call writes nothing: terminateStream's own guard covers only a termination underway, and a second summary or a
 * second stream-removed event would describe a stream long gone.
 *
 * Before the stream ends, a fixable ending is recorded against the source the stream plays, as a switch records the source it leaves: the source stopped playing
 * of its own accord, so an ended result and a recent failure count against it. A limit screen is the service's, which the limit's own record answers, and a
 * browser that can start no capture ended the stream rather than the source, so neither counts. recordFailureAgainstSource's own terms answer a stream given up
 * because login mode or a shutdown stopped its failover, each recording nothing, and a stream that tunes no channel's source records nothing.
 * @param owner - The stream's owner.
 * @param ending - The ending the stream ends on.
 */
function endGivenUpStream(owner: SourceOwner, ending: StreamEndKind): void {

  const { deps, displayName, options: { channelName, entry, sources } } = owner;

  if(!getStream(entry.id)) {

    return;
  }

  if(isFixableEnding(ending) && (ending !== "streamLimit") && !deps.getCaptureImpairment()) {

    const record = findPlayedAttempt(entry);
    const source = entry.failover?.playing.source ?? sources?.find(({ key }) => key === record?.key);

    if(source) {

      recordFailureAgainstSource({ attempt: { record: record ?? null }, midStream: true, owner, reading: readEndingFailure(SOURCE_FAILURE_PHRASES[ending]), source });
    }
  }

  LOG.error("No other source can take over %s - terminating stream.", displayName);

  terminateStream(entry.id, channelName, STREAM_END_REASONS[ending]);
  void emitCurrentSystemStatus();
}

/**
 * Starts a stream's failover walk, the phase tuning, holding the ending the stream gave its source up on, or none while the source it plays still runs. The walk
 * runs detached, its promise voided with no catch: every await inside it is an attempt whose failure the shared attempt reads, so only a throw from its own
 * bookkeeping would reject, which the process's unhandled-rejection handler logs.
 * @param owner - The stream's owner.
 * @param failover - The stream's failover state.
 * @param ending - The ending the stream holds, or null when it holds none.
 */
function startFailoverWalk(owner: SourceOwner, failover: StreamFailover, ending: Nullable<FixableEnding>): void {

  const controller = new AbortController();
  const phase: TuningPhase = { controller, ending, kind: "tuning", [Symbol.dispose]: (): void => { controller.abort(); } };

  failover.phase = phase;
  void runFailoverWalk(owner, failover, phase);
}

/**
 * Ends what a stream's failover is doing short of a switch, returning it to idle: a running walk's tune is aborted and a held tab released, each candidate
 * settling nothing. The phase reads idle before its disposal runs, so nothing the disposal reaches finds the phase it ends.
 * @param failover - The stream's failover state.
 */
function endFailoverPhase(failover: StreamFailover): void {

  const { phase } = failover;

  if(phase.kind === "idle") {

    return;
  }

  failover.phase = { kind: "idle" };
  phase[Symbol.dispose]();
}

/**
 * Answers a monitor's word that the source the stream plays struggles, a stuck round having failed short of the round that gives the source up. A stream that may
 * move, with a candidate and no failover running, starts its failover walk holding no ending, so the channel's next source tunes in the background while the
 * source's next tab replacement runs, and whichever brings video first keeps the stream. A stream already gone, or one whose failover already runs, is left as it
 * is.
 * @param owner - The stream's owner.
 */
function answerSourceStruggling(owner: SourceOwner): void {

  const { entry } = owner.options;
  const { failover } = entry;

  if(!getStream(entry.id) || (failover?.phase.kind !== "idle") || readFailoverStop(owner, owner.deps.clock.monotonic()) || !nextFailoverCandidate(failover)) {

    return;
  }

  startFailoverWalk(owner, failover, null);
}

/**
 * Answers a monitor's word that the source the stream plays recovered, a delivery window having cleared its stuck-round tally: the source brought video back
 * first, so a walk tuning ahead of it is aborted and a tab held beside it released, each candidate settling nothing and staying in the order untried for a later
 * struggle. A walk holding an ending has given the source up, so no recovery of that source moves it.
 * @param owner - The stream's owner.
 */
function answerSourceRecovered({ options: { entry } }: SourceOwner): void {

  const { failover } = entry;

  if(!getStream(entry.id) || !failover || ((failover.phase.kind === "tuning") && (failover.phase.ending !== null))) {

    return;
  }

  endFailoverPhase(failover);
}

/**
 * Answers the ending a monitor of the stream handed, as the stream's owner. A fixable ending moves a stream holding a ready tab of the next source to that tab at
 * once, and joins a walk already running, whose ending it becomes, while on an idle stream that may move it holds the stream on that ending and starts the
 * failover walk. Every other ending, a fixable one on a stream with no source left or one that may not move among them, ends the stream under the owner's line,
 * its termination ending a running walk and releasing a held tab. A stream already gone has had its ending, so a late or repeated call does nothing.
 * @param owner - The stream's owner.
 * @param ending - The ending the monitor handed.
 */
function answerSourceFailure(owner: SourceOwner, ending: StreamEndKind): void {

  const { entry } = owner.options;
  const stream = getStream(entry.id);

  if(!stream) {

    return;
  }

  const { failover } = entry;

  if(failover && isFixableEnding(ending)) {

    switch(failover.phase.kind) {

      case "holding": {

        takeHeldTab({ ending, failover, held: failover.phase, owner, stream });

        return;
      }

      case "tuning": {

        failover.phase.ending = ending;

        return;
      }

      case "idle": {

        if(!readFailoverStop(owner, owner.deps.clock.monotonic()) && nextFailoverCandidate(failover)) {

          startFailoverWalk(owner, failover, ending);

          return;
        }

        break;
      }
    }
  }

  endGivenUpStream(owner, ending);
}

/**
 * Settles a candidate whose capture ended before the stream could take it: its setup is released, its record settles as a tune that did not start playing
 * through the one failure path every walk's attempt takes, and its source leaves the order as tried. The failure is the capture's ending rather than the
 * source's, so it is recorded against no source: no recent failure and no result.
 * @param options - The settle's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.failover - The stream's failover state.
 * @param options.now - The time of day the candidate settles at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant, which the candidate's duration is measured to.
 * @param options.owner - The stream's owner.
 * @param options.setup - What the candidate's setup produced.
 * @param options.source - The candidate's source.
 * @returns The walk's reading of the failure.
 */
function settleEndedCandidate({ attempt, failover, now, nowMonotonic, owner, setup, source }: { readonly attempt: TuneAttempt; readonly failover: StreamFailover;
  readonly now: number; readonly nowMonotonic: number; readonly owner: SourceOwner; readonly setup: StreamSetupResult;
  readonly source: TuneSource; }): TuneFailureReading {

  releaseOrphanedSetup(setup);

  failover.order = failover.order.filter((entry) => entry !== source);

  return settleFailedAttempt({ attempt, failure: new StreamSetupError("Stream error.", 500, "Failed to start stream."), now, nowMonotonic, owner, source: null });
}

/**
 * Closes the attempt of a failover walk that ended before its candidate could be switched to: the stream's end or its owner aborted the walk while the candidate
 * tuned. Every end it is handed is an attempt the stream's end or its owner reached, which settles nothing: its record drops and its source stays in the order
 * untried. A setup that returned anyway is released unswitched, and one the ceiling lapsed on after the owner ended the walk keeps a settle handler, since the
 * owner's end came first and nobody waits on its answer. The only path that settles a candidate at the ceiling is the walk's own limit arm. A failed end, which
 * would leave the order as tried, cannot reach here, because the stream's end and its owner's each abort the attempt's signal before the walk reads it.
 * @param options - The close's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.displayName - The stream's name for a late failure's debug line.
 * @param options.end - How the attempt ended.
 * @param options.entry - The stream's registry entry.
 * @param options.failover - The stream's failover state.
 * @param options.source - The candidate's source.
 */
function closeEndedWalkAttempt({ attempt, displayName, end, entry, failover, source }: { readonly attempt: TuneAttempt; readonly displayName: string;
  readonly end: AttemptEnd; readonly entry: StreamRegistryEntry; readonly failover: StreamFailover; readonly source: TuneSource; }): void {

  switch(end.kind) {

    case "aborted":
    case "limit":
    case "played": {

      dropAttemptRecord(entry, attempt);

      if(end.kind === "played") {

        releaseOrphanedSetup(end.setup);
      } else if(end.kind === "limit") {

        releaseLetGoSetup({ displayName, running: end.running });
      }

      break;
    }

    case "failed": {

      failover.order = failover.order.filter((candidate) => candidate !== source);

      break;
    }
  }
}

/**
 * Decides the race a candidate whose setup returned runs against the source the stream plays, whichever brings video first keeping the stream. A stream holding an
 * ending switches at once under that ending's phrase. With none held, the source's playing monitor having no delivery window open says the source's own capture
 * and its replacement have brought no video back, so the candidate came first and the stream switches under the race's phrase, its switch aborting a replacement
 * still in flight. A source capturing a static page switches alike whatever its window reads, because its ticks never read a window to its close. Otherwise the
 * source's video came first and the candidate is held beside the stream, its setup owned by the failover state and the playing monitor's hold armed for it, until
 * the window holds and the source recovers, the source gives up, its window freezes or its capture's sound stops, or the stream ends.
 * @param options - The race's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.candidate - The candidate's source.
 * @param options.failover - The stream's failover state.
 * @param options.owner - The stream's owner.
 * @param options.phase - The walk's phase.
 * @param options.setup - What the candidate's setup produced.
 * @param options.stream - The stream's registry entry.
 */
function raceCandidate({ attempt, candidate, failover, owner, phase, setup, stream }: { readonly attempt: TuneAttempt; readonly candidate: TuneSource;
  readonly failover: StreamFailover; readonly owner: SourceOwner; readonly phase: TuningPhase; readonly setup: StreamSetupResult;
  readonly stream: StreamRegistryEntry; }): void {

  const { monitor } = stream;

  if((phase.ending !== null) || failover.playing.staticCapture || (monitor?.deliveryWindowOpen() !== true)) {

    switchStreamSource({ attempt, candidate, ending: phase.ending, failover, owner, setup, stream });

    return;
  }

  // The hold's answer to a frozen picture or a stopped sound reads the phase as it stands when it fires, the hold it was armed for, since every path that ends
  // the hold disarms it first.
  const hold = monitor.holdReadyTab((): void => {

    if(failover.phase.kind === "holding") {

      takeHeldTab({ ending: null, failover, held: failover.phase, owner, stream });
    }
  });

  failover.phase = { attempt, hold, kind: "holding", setup, source: candidate, [Symbol.dispose]: (): void => {

    hold[Symbol.dispose]();
    dropAttemptRecord(stream, attempt);
    releaseOrphanedSetup(setup);
  } };
}

/**
 * Takes a stream to the ready tab its failover holds, at the playing source's fixable ending or at the hold's answer to a frozen picture or a stopped sound, the
 * race the held tab won, re-reading the stream's terms in the switch frame as a candidate's return reads them. A term failing there releases the tab, and a stream
 * holding an ending then ends under it while one holding none plays on. A held tab whose capture ended is released and settles as a tune that did not start
 * playing, and the walk resumes at the next candidate of the order, holding the ending when one came. Otherwise the stream switches to the held tab under the
 * ending's phrase, or the race's at the hold's answer.
 * @param options - The take's options.
 * @param options.ending - The ending the playing source gave up on, or null at the hold's answer.
 * @param options.failover - The stream's failover state.
 * @param options.held - The failover's holding phase.
 * @param options.owner - The stream's owner.
 * @param options.stream - The stream's registry entry.
 */
function takeHeldTab({ ending, failover, held, owner, stream }: { readonly ending: Nullable<FixableEnding>; readonly failover: StreamFailover;
  readonly held: HoldingPhase; readonly owner: SourceOwner; readonly stream: StreamRegistryEntry; }): void {

  // The take's two readings, back to back from the walk's clock: the time of day a held tab whose capture ended settles at, and the monotonic reading the stream's
  // clients are read against and that tab's duration is measured to.
  const now = owner.deps.clock.now();
  const nowMonotonic = owner.deps.clock.monotonic();

  // The playing monitor's hold is done with the held tab whichever way the take goes.
  held.hold[Symbol.dispose]();

  if(readFailoverStop(owner, nowMonotonic)) {

    endFailoverPhase(failover);

    if(ending !== null) {

      endGivenUpStream(owner, ending);
    }

    return;
  }

  failover.phase = { kind: "idle" };

  if(held.setup.captureSession.ended) {

    settleEndedCandidate({ attempt: held.attempt, failover, now, nowMonotonic, owner, setup: held.setup, source: held.source });
    startFailoverWalk(owner, failover, ending);

    return;
  }

  switchStreamSource({ attempt: held.attempt, candidate: held.source, ending, failover, owner, setup: held.setup, stream });
}

/**
 * Runs a stream's failover walk: tries the candidates of its failover order through the attempt every walk shares, each in the background beside the source the
 * stream plays, and races the first whose setup returns while the stream may still move against that source, which switches the stream or holds the candidate
 * beside it. A walk holding an ending switches at once, and one holding none tunes ahead of a source still running. A candidate tries its source as a tune's
 * attempt does, with the stream's recovery metrics for its monitor to count into, writing no URL to the entry, starting no relay and taking no head start, since
 * it already tunes beside the source the stream plays, and leaves the order once its attempt settles. A limit is learned and a limit or a sign-in wall moves the
 * order's later sources on that service behind the rest, as in a tune's walk, a failure the reading stops on ends the walk, and the stream's terms are read again
 * before each next candidate.
 *
 * The walk is held to SETUP_CEILING_MS from its start by a one-shot on the clock, unreferenced as the tune walk's limit is and disposed on every exit, on the walk's
 * own controller: its lapse aborts the running candidate, settles that candidate's record as the limit settles a cut attempt, under no line of its own and
 * recording no recent failure, releases its late return, and reads as no source found. A walk that finds no source ends the stream under the ending it holds, and
 * returns a stream holding none to idle, playing on. The stream's termination, a recovery of its source and a fallback-off takeover each end the walk, whose
 * aborted candidate settles nothing and lists no row, a candidate returning after it released, and a walk its owner ended leaves the phase to the owner. The
 * owner's end is read before the ceiling's, so a ceiling that lapses after the owner ended the walk, its candidate still unwinding, settles nothing for it.
 * @param owner - The stream's owner.
 * @param failover - The stream's failover state.
 * @param phase - The walk's phase, which the failover state holds while the walk runs.
 */
async function runFailoverWalk(owner: SourceOwner, failover: StreamFailover, phase: TuningPhase): Promise<void> {

  const { deps, displayName, options } = owner;
  const { entry } = options;
  const signal = AbortSignal.any([ owner.signal, phase.controller.signal ]);
  const ceiling = { fired: false, ...Promise.withResolvers<null>() };

  using ceilingTimer = deps.clock.schedule(() => {

    ceiling.fired = true;
    phase.controller.abort();
    ceiling.resolve(null);
  }, SETUP_CEILING_MS, { unref: true });

  for(;;) {

    const candidate = nextFailoverCandidate(failover);

    if(!candidate) {

      break;
    }

    const launched = launchTuneAttempt({ launch: { kind: "failover", signal }, limit: ceiling, metrics: entry.monitor?.getMetrics(), owner, source: candidate });
    const { attempt } = launched;

    // eslint-disable-next-line no-await-in-loop -- each candidate starts only once the one before it failed, so the walk runs its candidates in order.
    const end = readAttemptEnd({ answer: await launched.answered, launched, limit: ceiling, owner });

    // Short of the ceiling, the stream's end aborts a running walk, and so does its owner, at a recovery of its source or a fallback-off takeover, which leaves the
    // phase to that owner. The owner's end is read here, ahead of the ceiling's arm below, so a ceiling that lapsed after the owner ended the walk closes the
    // candidate as the owner's abort. In each case the walk goes no further, and the termination has had its ending.
    if((end.kind === "aborted") || (failover.phase !== phase)) {

      closeEndedWalkAttempt({ attempt, displayName, end, entry, failover, source: candidate });

      return;
    }

    if(end.kind === "limit") {

      failover.order = failover.order.filter((source) => source !== candidate);
      abandonAtTimeLimit({ cut: [launched], displayName, now: deps.clock.now(), nowMonotonic: deps.clock.monotonic(), owner, reached: false });

      break;
    }

    let reading: TuneFailureReading;
    let settledMonotonic: number;

    if(end.kind === "played") {

      const { setup } = end;
      const stream = getStream(entry.id);

      // A candidate that returns for a stream already gone is released.
      if(!stream) {

        releaseOrphanedSetup(setup);

        return;
      }

      // A candidate the stream may not move to is released unswitched, its source untried, and ends the walk: a stream holding an ending ends under it, and one
      // holding none plays on.
      if(readFailoverStop(owner, deps.clock.monotonic())) {

        dropAttemptRecord(entry, attempt);
        releaseOrphanedSetup(setup);

        break;
      }

      if(!setup.captureSession.ended) {

        raceCandidate({ attempt, candidate, failover, owner, phase, setup, stream });

        return;
      }

      // A candidate whose capture ended before the race is released and settles as a tune that did not start playing, and the walk goes on to the next. Its record
      // settles at the time of day and measures its duration to the monotonic reading taken beside it, which the stream's clients are read against, as a failed
      // attempt's end carries both.
      const settledAt = deps.clock.now();

      settledMonotonic = deps.clock.monotonic();
      reading = settleEndedCandidate({ attempt, failover, now: settledAt, nowMonotonic: settledMonotonic, owner, setup, source: candidate });
    } else {

      failover.order = failover.order.filter((source) => source !== candidate);
      ({ reading, settledMonotonic } = end);
    }

    const domain = extractDomain(attempt.url);

    if(reading.reason === "limit") {

      learnStreamLimit({ domain, reclaimedDomain: null, streamId: entry.id });
    }

    if((reading.reason === "limit") || (reading.reason === "signIn")) {

      failover.order = moveServiceBehind(failover.order, domain);
    }

    if(reading.kind === "stop") {

      break;
    }

    const stop = readFailoverStop(owner, settledMonotonic);

    if(stop === "ended") {

      return;
    }

    if(stop) {

      break;
    }
  }

  // The walk found no source, so the stream ends under the ending it holds, the latest a monitor handed while the walk ran, and one holding none plays on.
  failover.phase = { kind: "idle" };

  if(phase.ending !== null) {

    endGivenUpStream(owner, phase.ending);
  }
}

/**
 * Emits a switched stream's status at once: the status its last monitor reported, with its running time counted at the switch and every fact the switch moved
 * read afresh off the entry and the candidate's setup, so the stream's row shows the source it plays before the candidate's monitor first reports.
 * @param options - The switch's facts.
 * @param options.nowMonotonic - The switch's monotonic reading, from the clock the switch is handed, which the running time counts to.
 * @param options.setup - What the candidate's setup produced.
 * @param options.stream - The switched stream's registry entry.
 */
function emitSwitchedStatus({ nowMonotonic, setup, stream }: { readonly nowMonotonic: number; readonly setup: StreamSetupResult;
  readonly stream: StreamRegistryEntry; }): void {

  const status = getStreamStatus(stream.id);

  if(!status) {

    return;
  }

  const encoder = isCaptureIdentity(stream) ? (stream.identity.captureSession?.encoder ?? null) : null;

  emitStreamHealthChanged({ ...status, captureBitrate: stream.settings.videoBitsPerSecond, captureBitrateMode: encoder?.bitrateMode ?? null,
    captureCodec: stream.identity.captureCodec, duration: streamDurationAt(stream.startMonotonic, nowMonotonic), hardwareAccelerated: encoder?.hardware ?? false,
    nativeBandwidth: 0, nativeResolution: null, serviceName: setup.serviceName, siteIcon: projectSiteIcon(setup.url),
    sourceAttempts: projectSourceAttempts(stream.sourceAttempts), streamingMode: "capture", url: setup.url });
}

// The phrase that follows the label of a source the stream moves off when a tab of the channel's next source brought video first while the source's tab
// replacement ran, a held tab whose source froze or lost its sound among them: the source gave nothing up of its own, so no ending names how it stopped playing.
const RACE_WON_PHRASE = "stayed stuck after a tab replacement";

/**
 * Switches a stream to a candidate whose setup returned, in one synchronous frame, so no tick, request, replacement or termination interleaves: the outgoing
 * attempt's controller is aborted, so a replacement it has in flight stops and discards, the outgoing monitor is disposed, and the candidate's capture is spliced
 * in where the outgoing one stood, as a tab replacement splices, its numbering continuing from the outgoing segmenter, a close-first round's disposed session's
 * included, and its discontinuity tag written only on a changed init. An outgoing relay, whose capture fallback round gave the source up with no capture
 * session, takes the native fallback's whole release, which labels the candidate's capture with the entry's codec. The candidate's manifest interception is
 * disposed, since the switch starts no relay and is the setup result's last owner, and the candidate's monitor, page, URL and probe identity become the
 * stream's, its monitor starting its breaker, stuck tally, undelivered record, page-reload budget and sustained clock afresh while the recovery metrics carry
 * with any pending recovery cleared.
 *
 * The outgoing source's record settles as failed mid-stream with the ending's phrase, or the race's when the candidate brought video first with no ending held,
 * and the candidate's as played, its source leaving the order. The service the stream leaves reads one stream fewer and the candidate's one more, the source it
 * leaves is tried last by the channel's tunes for a while and counts an ended result unless it left at a limit screen, which the limit's own record answers, or
 * its round's last replacement answer was the own-slot limit, the closed tab's own slot perhaps all it met, and the candidate records its play, its recent
 * failure cleared, through the helper a tune's attempt that plays records through. The stream's owner records each result, never the monitor, and the switch
 * writes the one warning and emits the stream's and the system status once each.
 * @param options - The switch's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.candidate - The candidate's source.
 * @param options.ending - The ending the stream gave its source up on, or null when the candidate won the race against a source that gave nothing up.
 * @param options.failover - The stream's failover state.
 * @param options.owner - The stream's owner.
 * @param options.setup - What the candidate's setup produced.
 * @param options.stream - The stream's registry entry.
 */
function switchStreamSource({ attempt, candidate, ending, failover, owner, setup, stream }: { readonly attempt: TuneAttempt; readonly candidate: TuneSource;
  readonly ending: Nullable<FixableEnding>; readonly failover: StreamFailover; readonly owner: SourceOwner; readonly setup: StreamSetupResult;
  readonly stream: StreamRegistryEntry; }): void {

  const { deps, displayName } = owner;
  const { playing } = failover;

  // The switch's two readings, back to back from the walk's clock: the time of day both records settle at, and the monotonic reading their durations and the
  // switched status's running time are measured to.
  const now = deps.clock.now();
  const nowMonotonic = deps.clock.monotonic();
  const oldDomain = extractDomain(stream.url);

  // A limit screen takes the phrase a tune names a limit by, from the tune's phrase table, and every other ending the phrase the monitor names it by.
  const phrase = (ending === null) ? RACE_WON_PHRASE : ((ending === "streamLimit") ? TUNE_FAILURE_PHRASES.limit : SOURCE_FAILURE_PHRASES[ending]);

  // An outgoing identity holding no capture session is a relay whose capture fallback round gave the source up.
  const relayOrigin = !isCaptureIdentity(stream) || (stream.identity.captureSession === null);

  playing.attempt.controller.abort();
  stream.monitor?.dispose();

  spliceReplacementCapture({ captureResult: setup, deps: deps.tabReplacement, entry: stream, oldCaptureCodec: isCaptureIdentity(stream) ?
    stream.identity.captureCodec : null, oldPage: stream.page, released: null });

  if(relayOrigin) {

    releaseRelayState(stream);
  }

  setup.manifestInterception?.dispose();

  stream.monitor = setup.monitor;
  stream.probeIdentity = setup.probeIdentity;
  stream.url = setup.url;
  failover.order = failover.order.filter((source) => source !== candidate);
  failover.phase = { kind: "idle" };
  failover.playing = { attempt, source: candidate, staticCapture: setup.profile.staticCapture };

  clearPendingRecovery(setup.monitor.getMetrics());

  if(playing.attempt.record) {

    settleAttemptRecord(playing.attempt.record, { now, nowMonotonic, outcome: { kind: "failedMidStream", phrase } });
  }

  if(attempt.record) {

    settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: { kind: "played" } });
  }

  noteStreamEnded(oldDomain);
  noteStreamEstablished(extractDomain(stream.url));

  // A limit is the service's, which the limit's own record answers, so a source left at one, like one whose round met only its own slot, records no recent
  // failure and no ended result.
  if(!playing.attempt.note.ownSlotLimit && (ending !== "streamLimit")) {

    recordFailureAgainstSource({ attempt: playing.attempt, midStream: true, owner, reading: readEndingFailure(phrase), source: playing.source });
  }

  recordSourcePlay({ attempt, link: readTuneLink(setup.page), options: owner.options });

  LOG.warn("Switching to %s for %s mid-stream: %s %s.", labelTuneSource(candidate.channel, candidate.key), displayName,
    labelTuneSource(playing.source.channel, playing.source.key), phrase);

  emitSwitchedStatus({ nowMonotonic, setup, stream });
  void emitCurrentSystemStatus();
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

  const { attempt, order, setup, source, tried } = await walkTuneSources(options, signal, deps);
  const { channel, url } = attempt;

  // The tune-complete instant's two readings, back to back from the walk's clock. The time of day is the instant the attempt that played settles at and the one
  // the resume data's TTL is measured against, since the resume file carries a time of day. The monotonic reading ends the attempt's duration, starts the
  // stream's idle window and ends the tune-time line's figure, each read against a monotonic start.
  const now = deps.clock.now();
  const nowMonotonic = deps.clock.monotonic();

  if(attempt.record) {

    settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: { kind: "played" } });
  }

  // Fill in the pending registry entry with the real browser state. The entry was registered in Phase 1 (registerPendingStream or initializeStream).
  const stream = getStream(numericStreamId);

  if(!stream) {

    // Stream was terminated during setup. Clean up setupStream resources.
    releaseOrphanedSetup(setup);

    return null;
  }

  fillPendingEntry({ now: nowMonotonic, setup, stream });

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

      const tuneTime = ((nowMonotonic - options.entry.startMonotonic) / 1000).toFixed(1);

      LOG.info("Streaming %s: %s, %s, %s. Tuned in %ss%s.", displayName, setup.serviceName, setup.profileName, pipelineLabel,
        tuneTime, setup.directTune ? " (direct)" : "");

      // Record the play in the source's health and clear its recent failure, under the binding it played on, so a play under an override leaves the stored
      // binding's failure standing, and how the establishment delivers, read off the identity the settled mode left on the entry. Ad-hoc URL streams have no
      // persistent channel identity and record nothing.
      recordSourcePlay({ attempt, link: readTuneLink(setup.page), options });

      if(currentEntry) {

        recordEstablishedDelivery({ attempt, identity: currentEntry.identity, options });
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

      /* The stream's failover is frozen here, once nothing of its setup is left to run, so a source that stops playing before then ends the stream as a setup's
       * failure would, and none moves the stream while its setup still writes the entry: the sources the walk never tried, in its order, beside the source that
       * played. A stream with none of them, an ad-hoc stream, a single source and a tune with fallback off or a profile override among them, holds no failover.
       */
      const later = order.filter((entry): entry is TuneSource => (entry !== null) && !tried.has(entry));

      options.entry.failover = (source && (later.length > 0)) ? { order: later, phase: { kind: "idle" }, playing: { attempt, source,
        staticCapture: setup.profile.staticCapture } } : null;

      emitStreamAdded(createInitialStreamStatus({

        captureBitrate: (streamingMode === "capture") ? settings.videoBitsPerSecond : null,
        captureBitrateMode: (streamingMode === "capture") ? (resolvedEncoder?.bitrateMode ?? null) : null,
        captureCodec: streamCodec,
        channelName: channel?.name ?? null,
        duration: streamDurationAt(options.entry.startMonotonic, deps.clock.monotonic()),
        hardwareAccelerated: captureHwAccel,
        logoUrl: resolveChannelLogo(channelName) ?? "",
        numericStreamId,
        serviceName: setup.serviceName,
        sourceAttempts: projectSourceAttempts(options.entry.sourceAttempts),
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
 * @param tune - What the request asks of its tune, beside what validation read: the sources the tune walks.
 * @param req - Express request object (for client IP).
 * @param res - Express response object (for error responses).
 * @returns The stream ID if successful, null if an error occurred (error response already sent).
 */
async function startHLSStream(channelName: string, { fallbackOff, profileOverride, sources }: TuneRequest & { readonly sources: TuneSources }, req: Request,
  res: Response): Promise<Nullable<number>> {

  const clientAddress: Nullable<string> = req.ip ?? req.socket.remoteAddress ?? null;

  let streamId: Nullable<number>;

  try {

    streamId = await initializeStream({ channelName, clientAddress, clientWaiting: (): boolean => !req.destroyed, fallbackOff, profileOverride, sources });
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

    sendTextError(res, 404, "Stream not found.");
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

// How long a tune attempt may show no video past its capture's acquisition before the walk tunes the channel's next source beside it. A tune that will fail is
// judged at its video wait, so the head start begins past that verdict and races only an attempt still undecided, and almost every tune that plays has played by
// then, so it seldom spends a second capture on a tune about to play.
const HEAD_START_DELAY_MS = 17000;

/* How many of a stream's target durations may pass with no playlist or segment request before a tune at a one-stream service's limit reads that stream's client
 * as gone. A playing client fetches each segment the stream cuts, one per target duration, and every playlist and segment request stamps the stream's access, so
 * this many without one is a client that left, well inside the idle window in which a channel change on a one-stream service meets that service's limit screen.
 */
const NO_CLIENT_TARGET_DURATIONS = 3;

/**
 * Answers whether a stream has no client by the terms every reader of a stream's clients shares: it is not pretuned, which has no client by design until one
 * joins it, no MPEG-TS client is connected to it, and no playlist or segment request has stamped its access within its window. The idle sweep reads it for the
 * streams it ends and a tune's walk before trying another source, each over the idle timeout, and a tune at a one-stream service's limit over a window of the
 * stream's own target durations, so every reader applies one rule. The access stamp is a monotonic reading, so a step of the time of day neither reaps a watched
 * stream nor keeps an abandoned one.
 * @param stream - The stream.
 * @param now - The monotonic reading its window is measured against, on the timeline its access stamps are written on.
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
 * @param now - The monotonic reading each stream's idle window and setup ceiling are measured against.
 * @returns Idle streams sorted by last access time ascending (oldest first).
 */
function getIdleStreams(now: number): StreamRegistryEntry[] {

  return getAllStreams()
    .filter((stream) => hasNoClient(stream, now) && (isEstablishedStream(stream) || ((now - stream.startMonotonic) >= SETUP_CEILING_MS)))
    .sort((a, b) => a.info.lastPlaylistRequest - b.info.lastPlaylistRequest);
}

/**
 * Finds a stream a tune at a one-stream service's limit may end to free that service: an established stream on the service's domain whose client has left, by the
 * client terms over NO_CLIENT_TARGET_DURATIONS of the stream's own target durations, a capture stream's segment duration and a native one's manifest target. A
 * pretuned stream and one with an MPEG-TS client keep their client by those terms, and a stream still setting up, the tune's own among them, holds no page yet.
 * @param options - The service's domain and the reading the client terms are read at.
 * @param options.domain - The domain of the URL the tune at the limit tried.
 * @param options.now - The monotonic reading each stream's window is measured against.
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
 * there reads its limit screen from. The tune attempt's close-first choice and the head start's choice of a source read it here, and the demotion memory and
 * automatic ranking read it through the stream reader the composition root registers, which serviceStreamReader below carries.
 * @param domain - The service's domain.
 * @returns The declared limit, or undefined when the service declares none.
 */
function readProviderStreamLimit(domain: string): number | undefined {

  return getProviderForDomain(domain)?.streamLimit?.known;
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
export const serviceStreamReader: ServiceStreamReader = { declaredLimit: readProviderStreamLimit, heldCount: countHeldStreams };

/**
 * Checks for idle streams and terminates them. Called periodically by the idle detection interval.
 */
export function cleanupIdleStreams(): void {

  const idle = getIdleStreams(getStreamClock().monotonic());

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

  const idle = getIdleStreams(getStreamClock().monotonic());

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
