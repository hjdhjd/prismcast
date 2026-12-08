/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.ts: HLS streaming request handlers for PrismCast.
 */

import { LOG, formatError, ownEntry, readTextField, sendTextError, streamPath } from "../../utils/index.ts";
import { LOGIN_MODE_BODY, describeSetupFailure, sendSetupFailure, sendValidationError } from "./refusals.ts";
import type { Nullable, ResolvedChannel } from "../../types/index.ts";
import type { Request, Response } from "express";
import { armPreroll, generatePrerollPlaylist, hasAnyPrerollVariant, prerollRevealLimit } from "../packaging/preroll.ts";
import { claimPretunedStream, findPlayedAttempt, getStream, updateLastAccess } from "../registry.ts";
import { getAudioPlaylist, getAudioSegment, getInitSegment, getNamedInitSegment, getPlaylist, getSegment, getVideoPlaylist, waitForPlaylist } from "../hlsSegments.ts";
import { getChannelStreamId, terminateStream } from "../lifecycle.ts";
import { getResolvedChannel, isChannelAvailableByService, readTuneWalk } from "../../config/services/services.ts";
import { handleSetupFailure, initializeStream, registerPendingStream } from "../setup/registration.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { StreamSetupError } from "../setup/setupFailure.ts";
import { completeStreamSetup } from "../setup/completion.ts";
import { createHash } from "node:crypto";
import { currentProfileName } from "../../config/profiles/siteProfiles.ts";
import { emitCurrentSystemStatus } from "../systemStatus.ts";
import { endFailoverPhase } from "../sources/failover.ts";
import { getAllChannels } from "../../config/channels/userChannels.ts";
import { getStreamClock } from "../streamClock.ts";
import { isLoginModeActive } from "../../browser/window/loginMode.ts";
import { isPredefinedChannelDisabled } from "../../config/channels/pageState.ts";
import { registerClient } from "../clients.ts";
import { reserveStreamSlot } from "../capacity.ts";
import { validateStreamUrl } from "../setup/setup.ts";

/* This module handles HLS (HTTP Live Streaming) output using fMP4 (fragmented MP4) segments. HLS mode captures the tab through the capture extension, its
 * video encoded by Chrome in the stream's capture codec and its AAC audio by Chrome or, where Chrome has no AAC encoder, by the host's FFmpeg child, and the
 * capture module muxes the samples to fMP4 before the fMP4 segmenter cuts it. The stream initialization flow has these phases:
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

// How long a playlist request waits for a playlist to exist, in milliseconds. It bounds the window between a pending entry's registration and the first playlist
// from either the preroll timer or the segmenter, so a setup that hangs without ever failing cannot hold a client request open indefinitely.
const PLAYLIST_WAIT_MS = 30000;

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
