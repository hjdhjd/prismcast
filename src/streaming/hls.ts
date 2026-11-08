/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.ts: HLS streaming request handlers for PrismCast.
 */
import { CAPTURE_SURFACE_REASON_LABELS, resolveChannelCaptureSurface } from "../config/captureSurface.ts";
import type { CreatePageWithCaptureResult, StreamSetupResult, TabReplacementHandlerFactory } from "./setup.ts";
import type { DeliveredSizeEvent, TabReplacementResult } from "./recovery.ts";
import type { HLSState, SetupFailureStatus, StreamRegistryEntry } from "./registry.ts";
import { LOG, extractDomain, formatCaptureRate, formatError, formatMegabits, formatResolution, formatResolutionLabel, getAbortSignal, ownEntry, runWithStreamContext,
  startTimer } from "../utils/index.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile } from "../types/index.ts";
import type { Request, Response } from "express";
import type { ResumeData, ResumePosition } from "./hlsResume.ts";
import { StreamSetupError, createPageWithCapture, generateStreamId, isBrowserRefusal, reestablishChannelManifest, setupStream, validateStreamUrl } from "./setup.ts";
import { applyNativeQualityRefresh, cancelPrerollTimer, createHLSState, getAllStreams, getNextStreamId, getStream, getStreamCount, isCaptureIdentity,
  isEstablishedStream, makePendingCaptureIdentity, registerStream, updateLastAccess } from "./registry.ts";
import { buildProbeCacheStamp, clearProbeCache } from "../native/probe.ts";
import { captureCodecName, formatCaptureCodecLabel, getCaptureCodecString, getEffectiveCaptureCodec, resolveVideoBitrateMode } from "./codec.ts";
import { choosePrerollVariant, drainPrerollEncodes, ensureLearnedPrerollVariants, generatePrerollPlaylist, getPrerollSegmentCount, hasAnyPrerollVariant,
  prerollKeyFor } from "./preroll.ts";
import { createInitialStreamStatus, emitStreamAdded } from "./statusEmitter.ts";
import { deleteResumeData, getResumePosition, logStreamResume, peekResumeData } from "./hlsResume.ts";
import { emitCurrentSystemStatus, isLoginModeActive, unregisterManagedPage } from "../browser/index.ts";
import { getAllChannels, getChannelLogo, isPredefinedChannelDisabled } from "../config/userChannels.ts";
import { getAudioPlaylist, getAudioSegment, getInitSegment, getNamedInitSegment, getPlaylist, getSegment, getVideoPlaylist,
  waitForPlaylist } from "./hlsSegments.ts";
import { getChannelStreamId, isTerminationInitiated, setChannelStreamId, terminateStream } from "./lifecycle.ts";
import { getFirstSource, getResolvedChannel, isChannelAvailableByService, resolveChannelAuthDomain, resolveServiceTag } from "../config/services.ts";
import { markChannelFailure, markChannelSuccess, raiseDeliveredSize, recordDeliveredSize } from "../config/health.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureCodec } from "./codec.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import type { ManifestInterceptionResult } from "../browser/manifestInterceptor.ts";
import type { Page } from "puppeteer-core";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import type { SegmenterContinuity } from "./fmp4Segmenter.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { attemptNativeStreaming } from "../native/index.ts";
import { createFMP4Segmenter } from "./fmp4Segmenter.ts";
import { createHash } from "node:crypto";
import { getProviderBySlug } from "../browser/channelSelection.ts";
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
 *   stream setup completes (fallback path).
 *
 * Phase 2 - Browser setup (async, fire-and-forget from the request handler):
 *   setupStream() creates the browser page, emulates the capture surface, acquires the capture and the session over its fragmented MP4, then navigates to the URL
 *   and initializes playback. This produces the StreamSetupResult with the capture session, page, profile, and monitor. The pending registry entry is filled in
 *   with these references.
 *
 * Phase 3 - Streaming pipeline (async, after browser setup):
 *   If the service's manifest is interceptable, native HLS streaming is attempted via startNativeProxy(). If native is viable, the capture pipeline is stopped and
 *   the proxy takes over. Otherwise, createCaptureSegmenter() creates the fMP4 segmenter and attaches it to the capture session, which pipes the capture's
 *   fragmented MP4 into it. When the first real playlist arrives (from either the segmenter or native proxy), the preroll timer is cancelled and the client
 *   receives live content on the next poll.
 *
 * Shared streams: If multiple clients request the same channel (or the same ad-hoc URL with the same profile, selector, clickToPlay, and clickSelector), they share
 * one stream. The first client triggers stream creation, and subsequent clients get the existing playlist and segments. Ad-hoc streams are identified by a
 * synthetic key ("play-<hash>") derived from the URL, profile, selector, clickToPlay, and clickSelector, allowing them to use the same channelToStreamId
 * deduplication mechanism as predefined channels.
 */

// Delay before seeding the preroll playlist in milliseconds. If stream setup completes before this timer fires, the preroll is skipped and the client receives real
// content directly. This ensures fast-tuning services (native HLS at 2-3s, most capture services at 4-7s) never see preroll, while slow services (Xfinity/Cox at
// 13-15s) get preroll content after the delay to prevent HTTP timeouts.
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
 * Result of channel validation. On success, contains the resolved channel and the key of the source the tune reaches. The tune's marks and its selector write read that
 * source, so a reorder while it runs moves none of them, and a failed tune's marks and sign-in guidance read the channel's head. On failure, contains the HTTP error
 * details. The body field carries either a plain string (for text error responses) or an object (for JSON error responses), so callers can use typeof to pick res.send()
 * vs res.json().
 */
export type ValidateChannelResult =
  { channel: ResolvedChannel; sourceKey: string; valid: true } |
  { body: Record<string, string> | string; statusCode: number; valid: false };

// Login mode error body used by both validateChannel() and handlePlayStream() to ensure consistent response format.
const LOGIN_MODE_BODY: Record<string, string> = { error: "Login in progress", message: "Please finish logging in before starting new streams." };

/**
 * Validates a channel name for streaming. Performs all fast, synchronous checks: disabled status, service resolution, channel lookup, service-filter availability,
 * and login mode. Returns a discriminated union so callers can handle success and failure without coupling to Express response objects.
 *
 * This is extracted from ensureChannelStream() so it can be called by both HLS and MPEG-TS code paths without duplicating the validation logic.
 *
 * @param channelName - The channel key to validate.
 * @returns Validation result with channel data on success, or error details on failure.
 */
export function validateChannel(channelName: string): ValidateChannelResult {

  if(isPredefinedChannelDisabled(channelName)) {

    return { body: "Channel is disabled.", statusCode: 404, valid: false };
  }

  // Take the channel's first source. For multi-service channels, this is the head of its effective order (e.g., "espn-disneyplus"), and a variant key in the URL answers
  // itself. For single-service channels it is the canonical key unchanged.
  const firstSource = getFirstSource(channelName);

  // Get the resolved channel with inheritance applied. For service variants, this merges the variant's properties with inherited properties from the canonical
  // entry (name, stationId).
  const channel = getResolvedChannel(firstSource);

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
  // resolves to) and is the single source of truth for service-filter visibility - the same predicate already used by getVisibleChannels, the channel table renderer, and
  // the bulk-action allowlist builders.
  if(!isChannelAvailableByService(channelName)) {

    return { body: "Channel not available.", statusCode: 404, valid: false };
  }

  // Block new stream requests while login mode is active. This prevents the browser from being disrupted during authentication.
  if(isLoginModeActive()) {

    return { body: LOGIN_MODE_BODY, statusCode: 503, valid: false };
  }

  // The source the tune reaches is the first source when it resolved, and the key itself when the map's own entry answered in its place.
  return { channel: effectiveChannel, sourceKey: channel ? firstSource : channelName, valid: true };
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
 * Ensures a stream is running for a channel. If no stream exists, registers a pending stream with a preroll playlist (when available) and launches async setup. If a
 * stream already exists (either fully set up or pending), returns its ID immediately.
 *
 * The existing-stream check runs first so that ad-hoc streams (registered under synthetic keys like "play-a1b2c3d4") can be served without failing the
 * "Channel not found" check.
 *
 * For channels with multiple services (e.g., ESPN via ESPN.com or Disney+), the channel's first source is taken before looking up the channel definition.
 * The stream is registered under the canonical key (channelName) for deduplication, but uses that source's URL and settings.
 *
 * @param channelName - The channel key (or synthetic ad-hoc key) to stream.
 * @param req - Express request object (for profile override and client IP).
 * @param res - Express response object (for error responses).
 * @returns The stream ID if a stream is running or pending, or null if an error occurred.
 */
export async function ensureChannelStream(channelName: string, req: Request, res: Response): Promise<Nullable<number>> {

  // Check for an existing stream first. This must happen before channel validation so that ad-hoc streams (registered under synthetic keys like "play-a1b2c3d4") can
  // be served by the standard HLS playlist handler without failing the "Channel not found" check. A stream in channelToStreamId was already validated when it was
  // started, so no re-validation is needed. A registered entry, pending or set up, always carries a real stream ID.
  const streamId = getChannelStreamId(channelName);

  if(streamId !== undefined) {

    return streamId;
  }

  // No existing stream - validate the channel and start a new one. Channel validation is only needed for new streams because existing streams were already validated
  // at startup time.
  const validation = validateChannel(channelName);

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
    const pending = registerPendingStream({ channel: validation.channel, channelName, clientAddress, req });

    // Launch async setup. Errors are caught here to clean up the pending entry and prevent unhandled rejections.
    void completeStreamSetup({

      channel: validation.channel,
      channelName,
      clientAddress,
      entry: pending,
      profileOverride: req.query["profile"] as string | undefined,
      sourceKey: validation.sourceKey,
      url: validation.channel.url
    }).catch((error: unknown) => {

      handleSetupFailure(pending.id, channelName, validation.channel, error);
    });

    return pending.id;
  }

  // Fallback: no preroll available. Block until the stream is fully set up.
  return startHLSStream(channelName, validation.channel.url, req, res, validation.channel, validation.sourceKey);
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

    const newStreamId = await initializeStream({ channelName, channelSelector: selector, clickSelector, clickToPlay, clientAddress, profileOverride, url });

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

      playlist = generatePrerollPlaylist({ baseUrl: stream.hls.prerollBaseUrl, now, prerollStartTime: stream.hls.prerollStartTime,
        resumePosition: stream.hls.resumePosition, variant: stream.hls.prerollVariant });
    }

    LOG.debug("streaming:preroll", "Serving preroll playlist for stream %d.", streamId);
  }

  if(stream?.preTuned) {

    stream.preTuned = false;

    LOG.debug("streaming:pretune", "Cleared pretune flag for stream %d on first client connection from %s.", streamId, clientAddress);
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

/* The collaborators the tab replacement reaches the establishment boundary through, injected as a default parameter in the same shape createPageWithCapture and
 * the health monitor use for theirs. Substituting them is what lets a test drive the real handler - the pre-swap discard of a replacement whose recording ended,
 * the swap's own ordering - without a Chrome to establish against.
 */
export interface TabReplacementDeps {

  readonly createPageWithCapture: typeof createPageWithCapture;
  readonly unregisterManagedPage: typeof unregisterManagedPage;
}

const defaultTabReplacementDeps: TabReplacementDeps = { createPageWithCapture, unregisterManagedPage };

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

  const { captureResult, deps, entry, oldCaptureCodec, oldPage } = options;

  /* Read the outgoing segmenter's continuity at the last possible instant, then tear its pipeline down. The CaptureSession destroys the capture stream first, then
   * stops the segmenter. On a page still open the stream must go before this swap's close below, so chrome.tabCapture releases and a later acquisition does not fail
   * with "Cannot capture a tab with an active stream". A renderer crash's close may already have taken the page, ahead of this dispose, and Chrome refuses no later
   * acquisition after one, so the order binds this swap's own close alone. The session is null on the capture-pending identity a native fallback arrives with, which is
   * why the read is guarded.
   */
  const oldSession = (entry.identity.mode === "capture") ? entry.identity.captureSession : null;
  const continuity = oldSession?.segmenter?.getContinuitySnapshot();

  if(oldSession) {

    LOG.debug("recovery:tab", "Disposing the outgoing capture pipeline at the swap.");
    oldSession.dispose();
  }

  // Release the outgoing page. A page still open has been serving the stream up to this instant, so the close is what ends it.
  if(oldPage) {

    deps.unregisterManagedPage(oldPage);

    if(!oldPage.isClosed()) {

      LOG.debug("recovery:tab", "Closing the outgoing page for stream %s.", entry.streamIdStr);

      oldPage.close().catch((error: unknown) => {

        LOG.debug("recovery:tab", "Page close error during tab replacement: %s.", formatError(error));
      });
    }
  }

  // Build the new segmenter on the continuity just read, and mark its first segment with a discontinuity tag so clients flush decoder state. The tag is
  // suppressed automatically when the new init segment turns out byte-identical to the old one. The segmenter cuts at the stream's own segment duration, so the
  // playlist's target duration holds across the replacement.
  const newSegmenter = createFMP4Segmenter({

    ...buildSegmenterEndHandlers(entry.id, entry.info.storeKey, captureResult.captureSession, { logSuffix: "after tab replacement" }),
    ...(continuity ? { continuity } : {}),
    pendingDiscontinuity: true,
    prerollVariant: null,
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
 * Note: This handler is only invoked for capture-mode streams, plus the native fallback that has already declared a pending capture identity. Native-mode
 * streams bypass video element monitoring entirely, so evaluate timeouts that trigger tab replacement cannot occur on one.
 *
 * @param numericStreamId - The stream's numeric ID for registry lookups.
 * @param streamId - The stream's string ID for logging.
 * @param url - The URL to navigate to.
 * @param profile - The site profile for video handling.
 * @param deps - The injected establishment collaborators; defaults to defaultTabReplacementDeps. Threaded so a test drives the real handler - its discard of a
 *               replacement whose recording ended, and the swap itself - against a substituted establishment rather than a live Chrome.
 * @returns A handler that performs the replacement and resolves to the new page and context, or to null when the stream is gone or the attempt was abandoned
 *          before the swap.
 */
export function createTabReplacementHandler(
  numericStreamId: number,
  streamId: string,
  url: string,
  profile: ResolvedSiteProfile,
  deps: TabReplacementDeps = defaultTabReplacementDeps
): () => Promise<Nullable<TabReplacementResult>> {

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

    // Create the replacement page and acquire its capture, with the existing pipeline still producing throughout.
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

      return null;
    }

    LOG.debug("timing:tab", "New page with capture created. (+%sms)", tabElapsed());

    /* Re-check before committing. The awaited establishment above yields the event loop for the length of a tune, so two things can have happened meanwhile: the
     * stream can have terminated - in which case termination found exactly one pipeline in the registry, the old one, and disposed it - or the fresh recording
     * can have died, which its session reads as ended from the recording's own completion or the stream's error, neither of which waits on anything reading the
     * stream. Until the swap the fresh capture is not the stream yet, so its death must not reach the circuit breaker - the stream it would terminate is the one
     * still on the old page. Either way the fresh page and capture are discarded in the teardown order every other site uses (dispose the session first
     * so chrome.tabCapture releases cleanly, then unregister the managed page, then close it) and the stream is left exactly as it was. Once the swap has
     * committed, the fresh capture IS the stream, and a death after the swap reaches the stream through the monitor's next tick, which reads the session the
     * entry now holds.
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

    spliceReplacementCapture({ captureResult, deps, entry, oldCaptureCodec, oldPage: entry.page });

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

  // Asks for a channel's fitted preroll variants. Production passes the learned-size ask under the running configuration.
  readonly ask: (channelName: string) => Promise<void>;

  // The channel key the records are kept under.
  readonly channelName: string;

  // The auth domain the channel resolved to for this stream.
  readonly domain: string;
}

/**
 * Creates the delivered-size recorder a channel stream's health monitor reports its first-minute observation to. A learned size opens a record for the channel
 * and a raised one lifts the channel's newest record, each under the auth domain the caller read once for the stream, so a source order changed mid-stream
 * cannot file this source's size under another source's domain. Each event then asks for the channel's fitted preroll variants, because the record
 * can move the surface the channel's next stream captures at and that stream should find its variant ready. The ask is not awaited, since an encode never
 * holds up the monitor's tick.
 *
 * A record or a raise is logged at info only when the store reports that it changed the channel's learned size, naming the learned size it changed to. The line
 * follows the learned size because the capture surface reads it, so a stream that repeats or alternates below it changes nothing PrismCast does: its learned
 * event goes to the recovery:resolution debug category, and its raised event writes only its own debug line. Each line names a size by its standard label where
 * it has one, as the dashboard and the Streaming line do.
 *
 * Exported so the recording and the ask are unit-tested through an injected ask, as createTabReplacementHandler is through its injected establishment; the
 * production ask is the scheduler's.
 * @param options - The stream's channel, its domain, and the ask.
 * @returns The recorder the monitor calls with each observation event.
 */
export function createDeliveredSizeRecorder({ ask, channelName, domain }: DeliveredSizeRecorderOptions): (event: DeliveredSizeEvent) => void {

  const labelOf = (size: PixelSize): string => formatResolutionLabel(formatResolution(size.width, size.height));

  // The line a record or a raise that changed the channel's learned size writes, naming the learned size it changed to.
  const noteLearned = (learned: PixelSize): void => {

    LOG.info("Learned that this channel delivers %s.", labelOf(learned));
  };

  return (event: DeliveredSizeEvent): void => {

    const label = labelOf(event.size);

    switch(event.kind) {

      case "learned": {

        const learned = recordDeliveredSize(channelName, domain, event.size);

        if(learned) {

          noteLearned(learned);
        } else {

          LOG.debug("recovery:resolution", "The channel still delivers %s.", label);
        }

        break;
      }

      case "raised": {

        const learned = raiseDeliveredSize(channelName, domain, event.size);

        LOG.debug("recovery:resolution", "Raised the size %s delivers to %s.", channelName, label);

        if(learned) {

          noteLearned(learned);
        }

        break;
      }
    }

    void ask(channelName);
  };
}

// Stream Initialization.

/**
 * What a stream tunes: a channel and the source the tune reaches, taken together from validateChannel so the tune's marks and its selector write read that source, while
 * a failed tune's marks and sign-in guidance read the channel's head. An ad-hoc URL stream holds neither, because it has no channel identity.
 */
type StreamTarget =
  { channel: ResolvedChannel; sourceKey: string } |
  { channel?: undefined; sourceKey?: undefined };

/**
 * Options for initializing a stream.
 */
type InitializeStreamOptions = StreamTarget & {

  // Channel selector for multi-channel sites (e.g., "E-_East" for usanetwork.com/live). Only used for ad-hoc streams; predefined channels get their selector from
  // the channel definition via getProfileForChannel.
  channelSelector?: string;

  // Key for channelToStreamId registration and cleanup. For predefined channels, this is the channel key (e.g., "nbc"). For ad-hoc streams, this is the synthetic
  // hash key (e.g., "play-a1b2c3d4"). This value is used consistently for circuit breaker callbacks, tab replacement, and terminateStream.
  channelName: string;

  // Client IP address for Channels DVR API integration.
  clientAddress: Nullable<string>;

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

  // Profile name to override auto-detection, from query parameter.
  profileOverride?: string;

  // The URL to stream.
  url: string;
};

/* The collaborator a stream's setup reaches the browser boundary through, injected as a default parameter in the same shape the tab replacement uses for its own.
 * Substituting it is what lets a test drive the real registration, the segmenter's attachment and the success mark without a Chrome to set up against.
 */
export interface InitializeStreamDeps {

  readonly setupStream: typeof setupStream;
}

const defaultInitializeStreamDeps: InitializeStreamDeps = { setupStream };

/**
 * Initializes a new HLS stream. This is the blocking wrapper used by callers that must wait for setup to finish.
 * Registers a pending stream entry with the channel-to-stream mapping, then awaits the full async setup.
 *
 * For the non-blocking path used by HLS playlist requests, see registerPendingStream() + completeStreamSetup() called from ensureChannelStream().
 *
 * @param options - Stream initialization options.
 * @param deps - The injected setup collaborator; defaults to defaultInitializeStreamDeps.
 * @returns The stream ID on success, or null if the stream was terminated during setup.
 * @throws StreamSetupError if setup fails, or Error for unexpected failures.
 */
export async function initializeStream(options: InitializeStreamOptions,
  deps: InitializeStreamDeps = defaultInitializeStreamDeps): Promise<Nullable<number>> {

  const { channel, channelName, url } = options;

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
  const streamIdStr = generateStreamId(channel ? channelName : undefined, url);

  // Register a pending entry in the stream registry. This allows concurrent requests for the same channel to find the stream immediately.
  const entry = createPendingEntry({ ...options, hls: createHLSState(), numericStreamId, streamIdStr });

  try {

    return await completeStreamSetup({ ...options, entry }, deps);
  } catch(error) {

    // Skip logging - callers (startHLSStream, handlePlayStream, handleMpegTsStream) handle the re-thrown error with their own error responses and logging.
    handleSetupFailure(numericStreamId, channelName, channel, error, false);

    throw error;
  }
}

// Pending Stream Registration.

/**
 * Options for registering a pending stream.
 */
interface RegisterPendingStreamOptions {

  // The resolved channel definition.
  readonly channel: ResolvedChannel;

  // The channel key for registration and deduplication.
  readonly channelName: string;

  // Client IP address for Channels DVR API integration.
  readonly clientAddress: Nullable<string>;

  // Express request object for deriving the base URL.
  readonly req: Request;
}

/**
 * Registers a pending stream entry in the registry with deferred preroll. This is the synchronous Phase 1 (registration) of the stream initialization the module
 * header describes, used by the HLS playlist handler. The pending entry has a real stream ID but no playlist yet - the response is held until either the preroll
 * timer fires (after PREROLL_DELAY_MS) or real content arrives from the segmenter/native proxy. This ensures that fast-tuning streams (native, most capture
 * services) skip preroll entirely, while slow streams (Xfinity/Cox at 13-15s) get preroll content after the delay.
 *
 * The entry is created first and the preroll variant is chosen after, from the surface and codec the entry carries, so the preroll a client plays and the capture
 * that follows it agree on the surface and the codec. A stream whose exact variant is not ready plays the nearest ready one and asks the scheduler for nothing,
 * so no encode starts beside a tune. Exported for unit-test coverage of that order: the function is synchronous and touches no browser, so its suite drives it
 * directly. Production callers reach it only through ensureChannelStream(), which admits a registration only while some variant is ready.
 * @param options - The channel, its key, the client's address, and the request.
 * @returns The registered pending entry, which carries the stream's ids, settings, surface and codec down to its setup.
 */
export function registerPendingStream(options: RegisterPendingStreamOptions): StreamRegistryEntry {

  const { channel, channelName, clientAddress, req } = options;

  // The registration instant, read once at this composition point and used for the resume-position read and the preroll timer's arming.
  const now = systemClock.now();
  const numericStreamId = getNextStreamId();
  const streamIdStr = generateStreamId(channelName, channel.url);

  // Derive the base URL from the request for absolute preroll segment URLs.
  const protocol = req.protocol;
  const forwardedHost = req.get("x-forwarded-host");
  const host = forwardedHost ? (forwardedHost.split(",")[0] ?? "").trim() : req.get("host");
  const fallbackHost = CONFIG.server.host + ":" + String(CONFIG.server.port);
  const baseUrl = protocol + "://" + (host ?? fallbackHost);

  // Create HLS state with a deferred preroll timer - a one-shot on the system clock whose handle the single disarm point disposes. The timer fires after
  // PREROLL_DELAY_MS - if stream setup hasn't completed by then, preroll is seeded and the playlist response is unblocked. For resume streams, the preroll's
  // MEDIA-SEQUENCE is offset by the saved segment index so it continues from the prior session's sequence range. The timer is disarmed through
  // cancelPrerollTimer() once real content arrives or preroll state is otherwise invalidated, so it cannot fire against state that has moved on.
  const hls = createHLSState();

  // Read the resume position once at registration. The preroll timer, the playlist regeneration, and the segmenter's creation all take this one position, so an
  // entry whose TTL expires mid-tune cannot leave them disagreeing.
  hls.resumePosition = getResumePosition(channelName, now);

  // Register the pending entry, which decides the stream's surface and codec, then choose the preroll variant from them. The registration and the stamp below run
  // in one synchronous frame, so no request can read the entry between them.
  const entry = createPendingEntry({ channel, channelName, clientAddress, hls, numericStreamId, preTuned: false, streamIdStr, url: channel.url });
  const variant = choosePrerollVariant(prerollKeyFor({ codec: entry.codec, settings: entry.settings, surface: entry.surface }));

  if(variant) {

    // Set preroll metadata immediately at registration so the segmenter and native proxy can read it regardless of whether the deferred timer has fired. The segment
    // count, the variant key, and the base URL are structural properties of the preroll system - they determine segment index offsets, the variant's URL paths, and
    // composite playlist behavior. The timer controls only the client-facing timing (when the standalone preroll playlist begins serving). Decoupling these ensures
    // correct behavior for fast-tune/slow-proxy scenarios (e.g., Fox native at 5s tune but 15s proxy first poll) where setup completes before the timer fires.
    hls.prerollBaseUrl = baseUrl;
    hls.prerollVariant = variant;
    hls.prerollSegmentCount = getPrerollSegmentCount(variant);

    hls.prerollTimer = systemClock.schedule((): void => {

      // Record the preroll start time and seed the initial progressive playlist. On subsequent polls, sendPlaylistResponse() regenerates the playlist with an
      // advancing window based on elapsed time from this start time, simulating a live stream. The reveal at the fire instant is the initial window.
      const firedAt = systemClock.now();

      hls.prerollStartTime = firedAt;
      hls.playlist = generatePrerollPlaylist({ baseUrl, now: firedAt, prerollStartTime: firedAt, resumePosition: hls.resumePosition, variant });
      hls.signalPlaylistReady();
    }, PREROLL_DELAY_MS);
  }

  return entry;
}

// Pending Entry Helpers.

/**
 * Options for creating a pending stream entry.
 */
interface CreatePendingEntryOptions {

  // Resolved channel definition (with canonical-to-variant identity inheritance applied). Undefined for ad-hoc URL streams.
  channel?: ResolvedChannel;

  // Key for channelToStreamId registration.
  channelName: string;

  // Client IP address for Channels DVR API integration.
  clientAddress?: Nullable<string>;

  // Pre-created HLS state, which the entry carries. A preroll registration stamps its preroll fields after the entry exists, because the variant is chosen from
  // the surface and codec the entry decides.
  hls: HLSState;

  // Pre-allocated numeric stream ID.
  numericStreamId: number;

  // Whether this stream is being pretuned ahead of a scheduled recording.
  preTuned?: boolean;

  // Pre-allocated string stream ID for logging.
  streamIdStr: string;

  // The URL to stream.
  url: string;
}

/**
 * Creates a pending stream entry in the registry and sets the channel-to-stream mapping. The entry has null page, profile, segmenter, and other browser-related
 * fields that are filled in asynchronously by completeStreamSetup(). This is the shared core for both the non-blocking preroll path (registerPendingStream) and the
 * blocking path (initializeStream).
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

  const { channel, channelName, hls, numericStreamId, streamIdStr, url } = options;

  // The registration instant, read once so the one instant stamps both the access time and the entry's start.
  const now = systemClock.now();
  const settings = snapshotStreamSettings(CONFIG);

  /* The stream's capture surface is fitted beneath the preset its settings name to the size its channel has delivered, held to the auth domain the channel
   * resolves to at registration, and its codec is decided from the allowlist its settings carry. The surface and the codec read the stream's own copy, so a save
   * reaches the streams registered after it and never this one. An ad-hoc stream has no channel to have learned a size for, so it captures at the preset.
   */
  const surface = resolveChannelCaptureSurface({ channelKey: channel ? channelName : null, settings });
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
    channelName: channel?.name ?? null,
    clientAddress: options.clientAddress ?? null,
    codec,
    codecString,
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
    profile: null,
    settings,
    startTime: now,
    streamIdStr,
    surface,
    url
  };

  registerStream(entry);
  setChannelStreamId(channelName, numericStreamId);

  return entry;
}

/**
 * Handles stream setup failure by recording the failure's status on the pending entry, marking channel health, terminating the entry, and optionally logging the
 * error. The blocking path (initializeStream) skips logging because it re-throws for callers to handle. The non-blocking path (ensureChannelStream .catch) logs
 * because there is no outer handler. A failure that arrives after the stream's own termination is that termination's consequence and is only noted at debug.
 *
 * A browser refusal (isBrowserRefusal) is the exception in what it marks and what it logs: it marks no channel, because the refusal is the browser's state and the
 * channel did nothing, and it is noted at debug rather than warned about, because the browser's own alarm already told the operator once and a client retries every few
 * seconds for as long as the browser refuses. The entry's recorded status, the termination and the status emit stand for every failure, a refusal included.
 *
 * Exported for unit-test coverage of the ordering the recorded status depends on. Production callers reach this only through the setup paths above, never directly.
 * @param numericStreamId - The pending entry's numeric stream ID.
 * @param channelName - The channel key for health tracking and termination.
 * @param channel - The channel definition, or undefined for ad-hoc streams (no health tracking).
 * @param error - The error that caused the failure.
 * @param logError - Whether to log the error. False when the caller will re-throw (blocking path), true when fire-and-forget (non-blocking path).
 */
export function handleSetupFailure(numericStreamId: number, channelName: string, channel: ResolvedChannel | undefined, error: unknown, logError = true): void {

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

  // Mark channel health as failed. Only for predefined channels (channel is defined), since ad-hoc URL streams have no persistent channel identity, and never for
  // a browser refusal, which marks no channel because the channel did nothing.
  if(channel && !refused) {

    markChannelFailure(channelName, resolveChannelAuthDomain(channelName));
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

  // The URL the tune was asked for, as completeStreamSetup received it, which the native proxy and the manifest re-establishment use.
  readonly url: string;
}

/**
 * Attempts to upgrade the stream from capture to native HLS. Consumes the manifest interception already finalized by setupStream(), probes the manifest, creates a
 * native proxy, stops the capture pipeline, suppresses page audio, and updates the registry entry. Returns the codec and formatted quality string on success, or
 * null if native is not viable.
 * @param options - The stream's entry, its setup result, the requested URL, and whether the client is an MPEG-TS consumer.
 * @returns The native codec and quality info, or null if native streaming was not viable.
 */
async function startNativeProxy(options: NativeProxyOptions): Promise<Nullable<NativeStreamingResult>> {

  const { entry, mpegTsClient, setup, url } = options;
  const { id: numericStreamId, info: { storeKey: channelName } } = entry;

  if(!setup.manifestInterception) {

    return null;
  }

  // The manifest interception was finalized and verified during setupStream(). By the time we get here, setup.manifestInterception.promise has already resolved
  // (or is about to) with the URL setupStream verified. We just consume it.

  // Read the preroll segment count from the entry to pass to the native coordinator. This value is set at registration time (not in the timer callback), so it's
  // available regardless of whether the deferred preroll timer has fired. The proxy uses it for segment index offset. The base URL for composite playlists is read
  // dynamically from the stream's HLS state at playlist generation time.
  const nativePrerollSegmentCount = entry.hls.prerollSegmentCount;

  // The re-establishment capability closes over the stream's own tune facts here, in the layer that owns them: a token-refresh reload re-acquires its
  // manifest through the stream's real tune rather than a bare navigation. The page stays a parameter rather than a captured value because the callers
  // own the page reference - the monitor hands its own current page to every recovery action it drives.
  const reestablishManifest = (page: Page): Promise<Nullable<ManifestInterceptionResult>> => {

    return reestablishChannelManifest({ channelName: setup.channelName, page, profile: setup.profile, streamIdStr: setup.streamId, url });
  };

  const nativeResult = await attemptNativeStreaming({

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
    prerollSegmentCount: nativePrerollSegmentCount,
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

  // Update the registry entry to reflect native mode. For streams with separate audio, clear preroll state - preroll is muxed video+audio and can't be
  // split into separate renditions. For muxed-audio streams, preserve preroll state so the proxy can build composite playlists with preroll entries.
  //
  // The separate-audio path disarms the preroll timer alongside nulling the fields. The timer's callback closed over its own base-URL and variant-key copies at
  // registration, so nulling the fields silences only sendPlaylistResponse's per-poll regeneration, not the one-shot overwrite the callback would still perform when
  // it fires. Disarming here completes the invalidation. One residual is inherent to preroll-for-hasAudio: if the native tune already exceeded PREROLL_DELAY_MS the
  // timer has already fired, so the nulled fields freeze the already-written preroll playlist until the proxy's first real content arrives - bounded, not a stall.
  currentStream.hls.hasAudio = nativeResult.hasAudio;

  if(nativeResult.hasAudio) {

    cancelPrerollTimer(currentStream.hls);
    currentStream.hls.prerollBaseUrl = null;
    currentStream.hls.prerollSegmentCount = 0;
    currentStream.hls.prerollVariant = null;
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
  const prerollSegmentCount = entry.hls.prerollSegmentCount;

  // Announce the resume once per resumed capture stream, before the segmenter is built, so a stream terminated mid-setup still reports the session it resumed.
  if(resumeData) {

    logStreamResume({ displayName: entry.channelName ?? entry.info.storeKey, resumeData });
  }

  const continuity = buildResumeContinuity({ prerollSegmentCount, registeredPosition: entry.hls.resumePosition, resumeData });

  // Create the fMP4 segmenter. When preroll is active, it includes preroll entries in its sliding window via the compositor, and the pending discontinuity at the
  // preroll-to-real boundary is always needed.
  const segmenter = createFMP4Segmenter({

    continuity,

    ...((prerollSegmentCount > 0) ? {

      prerollBaseUrl: entry.hls.prerollBaseUrl,
      prerollSegmentCount,
      prerollVariant: entry.hls.prerollVariant
    } : { prerollVariant: null }),

    ...((resumeData || (prerollSegmentCount > 0)) ? { pendingDiscontinuity: true } : {}),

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

  // What setup produced for the entry: the capture session, the health monitor, the page, the probe-cache identity, the resolved profile and the URL.
  setup: Pick<StreamSetupResult, "captureSession" | "monitor" | "page" | "probeIdentity" | "profile" | "url">;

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
  stream.profile = setup.profile;
  stream.url = setup.url;

  // The idle clock starts at completion. The entry's last access may still hold its registration instant, and nothing refreshes it until a playlist is served,
  // which a native stream's first proxy poll can hold off for seconds, so a setup that ran past the idle timeout would otherwise be reaped as it became
  // established.
  updateLastAccess(stream.id, now);
}

/**
 * Completes the async portion of stream initialization. Creates the browser page, emulates the capture surface, acquires the capture and its session, then
 * navigates to the URL and initializes playback, creates the segmenter, and fills in the pending registry entry. If the pending entry was terminated during setup
 * (e.g., idle timeout) before this function reaches it, it releases the now-orphaned setup resources via setup.cleanup() and returns null. On a thrown error, it
 * does not clean up the pending entry itself - callers reach handleSetupFailure(), which terminates the pending entry via terminateStream().
 *
 * This covers Phases 2 and 3 (browser setup and the streaming pipeline) of the stream initialization the module header describes. For the non-blocking HLS path,
 * it runs as fire-and-forget via `void`. For the blocking path (initializeStream), it is awaited directly.
 *
 * @param options - Stream setup options including the pending entry.
 * @param deps - The injected setup collaborator; defaults to defaultInitializeStreamDeps.
 * @returns The stream ID on success, or null if the stream was terminated during setup.
 * @throws StreamSetupError if setup fails, or Error for unexpected failures.
 */
async function completeStreamSetup(options: CompleteStreamSetupOptions, deps: InitializeStreamDeps = defaultInitializeStreamDeps): Promise<Nullable<number>> {

  const { channel, channelName, channelSelector, clickSelector, clickToPlay, mpegTsClient, profileOverride, sourceKey, url } = options;
  const { bitrateMode, codec, codecString, id: numericStreamId, settings, streamIdStr, surface } = options.entry;

  /* Build the probe-cache identity once, here, and hand it onward as a value. This is the only frame that holds both halves of it on every entry path: the true
   * per-stream key (channelName is the route key for a predefined tune, the binding hash for an ad-hoc /play, the channel id for a pretune) and the binding
   * inputs the stamp is derived from. Nothing downstream may build one - setupStream's own channelName is deliberately undefined for ad-hoc streams, and a
   * stamp assembled from a frame holding only part of the binding would silently describe a different stream than the one the tune reaches.
   *
   * The effective profile is the query override when one was supplied, otherwise the stored profile: an overridden tune reaches a different stream than the
   * stored profile would, so the stamp differs and an entry cached under the stored profile re-probes once under the override rather than answering
   * for a page it never described.
   */
  const probeIdentity: ProbeCacheIdentity = {

    key: channelName,
    stamp: buildProbeCacheStamp(channel ? { channelSelector: channel.channelSelector, profile: profileOverride ?? channel.profile, url } :
      { channelSelector, profile: profileOverride, url })
  };

  /* The monitor's termination callback - terminates this stream when its monitor gives it up, by the id the closure was built for, with the reason the monitor
   * names for the ending, which the stream's end line carries. Resolving the id through the channel index at fire time could reach a different stream: a channel
   * re-tuned while this callback was in flight is registered under the same name with a newer id, and the monitor's verdict belongs to the stream whose monitor
   * reached it.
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

  // Factory to create the tab replacement handler. Called by setupStream after resolving the profile, allowing the handler to be created with access to all context.
  const tabReplacementFactory: TabReplacementHandlerFactory = (_, streamId, profile) => {

    return createTabReplacementHandler(numericStreamId, streamId, url, profile);
  };

  /* A channel stream's auth domain and service tag, read together here off the channel the tune reaches, for the stream's whole life. The success mark below and every
   * delivered size the stream's monitor records are filed under the domain, and the mark's tune check asks the tag's provider, so nothing written during setup moves
   * them, and a reorder or a removed source between pretune attempts moves neither. The recorder asks for the channel's fitted variants under the running configuration,
   * the settings the channel's next stream will register with. An ad-hoc stream has no channel identity to file anything under, so it reads neither and its monitor is
   * given no recorder.
   */
  const tuned = channel ? { authDomain: extractDomain(channel.url), serviceTag: resolveServiceTag(channel) } : null;
  const onDeliveredSize = tuned ? createDeliveredSizeRecorder({

    ask: async (name) => ensureLearnedPrerollVariants({ channelKeys: [name] }),
    channelName,
    domain: tuned.authDomain
  }) : undefined;

  // Capacity was already reserved at the registration site (reserveStreamSlot in ensureChannelStream for the preroll path, and in initializeStream for the blocking
  // path) before this stream's pending entry was registered, so the new stream is excluded from its own capacity check. We deliberately do NOT re-check or reclaim
  // here: the pending entry is now counted, so a count-based check would double-count this stream against its own slot and could evict a healthy peer at the
  // legitimate boundary. The registration-site reservation is the single source of truth for the capacity decision.

  // Setup takes the entry's ids, so the abort controller, health monitor, and tab replacement handler all reference the stream the registry holds, and the entry's
  // settings, surface, codec and start instant, so the stream's captures and monitor read the values the stream registered with. Pass channelName and the source's
  // key only for a channel: setup writes a resolved selector back to that source's stored record, and an ad-hoc stream has none.
  const setup = await deps.setupStream(
    {

      bitrateMode,
      channel,
      channelName: channel ? channelName : undefined,
      channelSelector: channel ? undefined : channelSelector,
      clickSelector: channel ? undefined : clickSelector,
      clickToPlay: channel ? undefined : clickToPlay,
      codecString,
      numericStreamId,
      onDeliveredSize,
      onTabReplacementFactory: tabReplacementFactory,
      probeIdentity,
      profileOverride,
      settings,
      sourceKey,
      startTime: options.entry.startTime,
      streamId: streamIdStr,
      surface,
      url
    },
    onCircuitBreak
  );

  // The tune-complete instant, read once here so the resume data's TTL check and the tune-time line below measure against the same moment.
  const now = systemClock.now();

  // Fill in the pending registry entry with the real browser state. The entry was registered in Phase 1 (registerPendingStream or initializeStream).
  const stream = getStream(numericStreamId);

  if(!stream) {

    // Stream was terminated during setup. Clean up setupStream resources.
    setup.cleanup().catch((error: unknown) => {

      LOG.debug("streaming:setup", "Cleanup error for terminated pending stream: %s.", formatError(error));
    });

    return null;
  }

  fillPendingEntry({ now, setup, stream });

  // Continue within stream context for consistent logging.
  return runWithStreamContext(
    { channelName: channel?.name, streamId: setup.streamId, url: setup.url },
    async () => {

      // The deferred preroll timer is NOT cancelled here. It continues running until the first real playlist arrives (cancelled in updatePlaylist() in
      // hlsSegments.ts). This is critical for native streams where the browser setup completes quickly but the native proxy's first poll cycle can take 10-15+
      // seconds. If we cancelled the timer at setup completion, the client would have no playlist during the proxy's first poll - the preroll timer fires after
      // PREROLL_DELAY_MS and provides content during that gap. For the capture path, the segmenter produces its first playlist within ~2 seconds of creation, so
      // the timer is cancelled almost immediately after setup anyway.

      // Attempt native streaming if a manifest interception handle is available. If native is viable, the capture pipeline is stopped and the proxy takes over.
      let nativeCodec: Nullable<string> = null;
      let nativeQuality = "";
      let streamingMode: "capture" | "native" = "capture";

      const nativeStreamResult = await startNativeProxy({ entry: options.entry, mpegTsClient, setup, url });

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

      /* The hardware mark, and the Streaming line's glyph and bitrate mode, read the encoder of the capture session the entry holds at this point rather than the
       * session setupStream handed back. The health monitor runs from setupStream onward, so a tab replacement can commit while the native attempt above is
       * awaited, and its fresh session's encoder is then the one the stream encodes with. An entry holding no capture session has no resolved encoder, so the
       * label names the mode the stream asks for there, the one its entry carries.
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

      // Mark channel health as successful, under the auth domain read for this stream above. Only for channels, the ones a domain was read for. Ad-hoc URL streams
      // have no persistent channel identity. Domain auth is conditionally skipped when the provider module of the service read for this stream above defines validateTune
      // and the tuned channel does not prove paid access (e.g., Sling Freestream).
      if(channel && tuned) {

        const provider = getProviderBySlug(tuned.serviceTag);
        const markAuth = !provider?.validateTune || provider.validateTune(channel.channelSelector ?? channelName);

        markChannelSuccess(channelName, tuned.authDomain, markAuth);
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
 * initializeStream() for the actual setup. Error responses are sent directly to the client, including HDHomeRun-specific headers for capacity errors.
 *
 * @param channelName - The channel key (canonical key for stream registration and deduplication).
 * @param url - The URL to stream (from the resolved service).
 * @param req - Express request object (for profile override and client IP).
 * @param res - Express response object (for error responses).
 * @param channel - The resolved channel definition (with inheritance applied for service variants).
 * @param sourceKey - The key of the source the tune reaches.
 * @returns The stream ID if successful, null if an error occurred (error response already sent).
 */
async function startHLSStream(channelName: string, url: string, req: Request, res: Response, channel: ResolvedChannel, sourceKey: string): Promise<Nullable<number>> {

  const profileOverride = req.query["profile"] as string | undefined;
  const clientAddress: Nullable<string> = req.ip ?? req.socket.remoteAddress ?? null;

  try {

    return await initializeStream({ channel, channelName, clientAddress, profileOverride, sourceKey, url });
  } catch(error) {

    // A StreamSetupError is an expected refusal whose message is already meant for the client, so only an unexpected failure earns an error log here.
    if(!(error instanceof StreamSetupError)) {

      LOG.error("Unexpected error during HLS stream setup: %s.", formatError(error));
    }

    sendSetupFailure(describeSetupFailure(error), res);

    return null;
  }
}

// Idle Detection.

/* How long the idle sweep leaves a stream that is still setting up alone, measured from its registration. Setup's own bounds hold one establishment: the
 * capture lock's turn wait and the acquisition's deadline, a navigation timeout each, then the establishment budget past them (establishmentBudgetMs over the
 * navigate step's retries and their backoff, PLAYBACK_INIT_TIMEOUT, the interceptor's settle and its margin). A refused capture start can run a second
 * establishment, and at the default settings the ceiling clears a setup that runs it, with room left for the waits no bound states, a browser launch and the
 * capture verdict among them. Settings that lengthen those bounds can carry a setup past the ceiling, where the sweep reaps it as it reaps any idle stream, so
 * the ceiling is the backstop that ends a setup that hangs rather than an exact bound on a healthy one.
 */
const SETUP_CEILING_MS = 300000;

/**
 * Returns all streams that have exceeded the idle timeout and have no active MPEG-TS clients. Pretuned streams are excluded - they have no clients by design and
 * the pretune module manages their lifecycle via a safety timeout. A stream still in setup, its entry holding no page yet, is excluded until it has been setting
 * up for SETUP_CEILING_MS: its client is waiting on the setup rather than gone, so a stop during setup is always a real stop, and past the ceiling the sweep
 * reaps it as it reaps any idle stream. The result is sorted by last access time (oldest first) so callers can efficiently pick the longest-idle stream for
 * reclamation.
 * @param now - The instant each stream's idle window is measured against.
 * @returns Idle streams sorted by last access time ascending (oldest first).
 */
function getIdleStreams(now: number): StreamRegistryEntry[] {

  return getAllStreams()
    .filter((stream) => !stream.preTuned && (stream.mpegTsClientCount === 0) && ((now - stream.info.lastPlaylistRequest) >= CONFIG.hls.idleTimeout) &&
      (isEstablishedStream(stream) || ((now - stream.startTime) >= SETUP_CEILING_MS)))
    .sort((a, b) => a.info.lastPlaylistRequest - b.info.lastPlaylistRequest);
}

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

  LOG.info("Reclaiming idle stream %s (%s) to free capacity.", oldest.id, oldest.info.storeKey);

  terminateStream(oldest.id, oldest.info.storeKey, "reclaimed for new stream");
  void emitCurrentSystemStatus();

  return true;
}
