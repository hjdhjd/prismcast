/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registration.ts: A stream's registration and initialization, and the answer to its setup failure.
 */

import type { HLSState, StreamRegistryEntry } from "../registry.ts";
import { LOG, formatError, registerAbortController } from "../../utils/index.ts";
import { StreamSetupError, classifyTuneFailure, isBrowserRefusal } from "./setupFailure.ts";
import type { TuneRequest, TuneSources } from "../requests/hls.ts";
import { createHLSState, getNextStreamId, getStream, makePendingCaptureIdentity, registerStream } from "../registry.ts";
import { firstTuneUrl, tunedBinding } from "../sources/attempt.ts";
import { getCaptureCodecString, getEffectiveCaptureCodec, resolveVideoBitrateMode } from "../codec.ts";
import { getResolvedChannel, getSourceDomain } from "../../config/services/services.ts";
import { setChannelStreamId, terminateStream } from "../lifecycle.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { InitializeStreamDeps } from "./streamDeps.ts";
import type { Nullable } from "../../types/index.ts";
import type { Request } from "express";
import type { StreamTarget } from "../sources/attempt.ts";
import { armPreroll } from "../packaging/preroll.ts";
import { completeStreamSetup } from "./completion.ts";
import { defaultInitializeStreamDeps } from "./streamDeps.ts";
import { describeSetupFailure } from "../requests/refusals.ts";
import { emitCurrentSystemStatus } from "../systemStatus.ts";
import { generateStreamId } from "./setup.ts";
import { getStreamClock } from "../streamClock.ts";
import { markSourceFailed } from "../../config/services/health/sourceHealth.ts";
import { reserveStreamSlot } from "../capacity.ts";
import { resolveChannelCaptureSurface } from "../../config/captureSurface.ts";
import { snapshotStreamSettings } from "../../config/settings/streamSettings.ts";
import { systemClock } from "homebridge-plugin-utils";

// Stream Initialization.

/**
 * Options for initializing a stream.
 */
export type InitializeStreamOptions = StreamTarget & TuneRequest & {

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
 * Registers a pending stream entry in the registry with deferred preroll. This is the synchronous Phase 1 (registration) of the stream initialization hls.ts's
 * module header describes, used by the HLS playlist handler. The pending entry has a real stream ID but no playlist yet - the response is held until either the preroll
 * timer fires (after PREROLL_DELAY_MS) or real content arrives from the segmenter/native proxy. A stream whose tune finishes before the timer skips preroll
 * entirely, and one still tuning gets preroll content after the delay, looping until live content's first segment is ready. Every registration arms the
 * placeholder, because how long a tune takes is known only once it ends, so the timer decides which streams play it, unless a relay that follows no placeholder
 * disarms the timer when it starts.
 *
 * The entry is created first and the preroll is armed after, its variant chosen from the surface and codec the entry carries, so the preroll a client plays and
 * the capture that follows it agree on the surface and the codec. A stream whose exact variant is not ready plays the nearest ready one and asks the scheduler
 * for nothing, so no encode starts beside a tune. Exported for unit-test coverage of that order, which its suite drives directly because the function is synchronous and
 * touches no browser, and for its one production caller, ensureChannelStream() in hls.ts, which admits a registration only while some variant is ready.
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
 * Exported for unit-test coverage of the ordering the recorded status depends on, and for the non-blocking path in hls.ts. Production callers reach this only through the
 * setup paths, initializeStream() above and ensureChannelStream() in hls.ts, never directly.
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
