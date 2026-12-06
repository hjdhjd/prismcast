/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registry.ts: Stream tracking for PrismCast.
 */

import type { CaptureCodec, MediaContainer, Nullable } from "../types/index.ts";
import { LOG, formatError } from "../utils/index.ts";
import type { VideoBitrateMode, VideoRate } from "../capture/index.ts";
import type { CaptureSession } from "./setup/captureSession.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import { EventEmitter } from "node:events";
import type { FMP4SegmenterResult } from "./packaging/fmp4Segmenter.ts";
import type { ManifestInterceptionResult } from "../browser/network/manifestInterceptor.ts";
import type { MonitorHandle } from "./recovery/recovery.ts";
import type { NativeProxy } from "../native/proxy.ts";
import type { Page } from "puppeteer-core";
import type { PrerollVariantKey } from "./packaging/preroll.ts";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import type { RefreshedFeedMetadata } from "../native/coordinator.ts";
import type { ResumePosition } from "./packaging/hlsResume.ts";
import type { StreamFailover } from "./sources/failover.ts";
import type { StreamSettings } from "../config/settings/streamSettings.ts";
import type { TuneFailureReading } from "./setup/setupFailure.ts";

/* The stream registry is the single source of truth for all active streaming sessions. Each stream is tracked in a single StreamRegistryEntry containing browser
 * state, HLS segment storage, and the segmenter reference. This consolidation prevents data desync issues that could occur with separate Maps for each concern. The
 * registry enables the /streams endpoint to list all active streams, the /health endpoint to report stream counts, graceful shutdown to terminate all streams,
 * browser disconnect handling to clean up orphaned streams, and concurrent stream limit enforcement.
 */

// Types.

/**
 * Typed event map for segment notifications. MPEG-TS consumers and lifecycle handlers subscribe to these events. Using a typed interface ensures event names and
 * argument types are checked at compile time, preventing misspelled event names or incorrect payloads.
 */
interface SegmentEmitterEventMap {

  audioSegment: [filename: string, data: Buffer];
  initSegment: [data: Buffer];
  segment: [filename: string, data: Buffer];
  terminated: [];
}

/**
 * Typed EventEmitter for segment notifications. Narrows Node's untyped EventEmitter to only accept the events defined in SegmentEmitterEventMap.
 */
export interface SegmentEmitter extends EventEmitter {

  emit<K extends keyof SegmentEmitterEventMap>(event: K, ...args: SegmentEmitterEventMap[K]): boolean;
  off<K extends keyof SegmentEmitterEventMap>(event: K, listener: (...args: SegmentEmitterEventMap[K]) => void): this;
  on<K extends keyof SegmentEmitterEventMap>(event: K, listener: (...args: SegmentEmitterEventMap[K]) => void): this;
}

/**
 * The two tracks a native fMP4 relay stores initialization segments for. Declared once here, beside the state that holds those segments, so every consuming
 * signature names the type rather than restating the literal pair.
 */
export type InitSegmentTrack = "audio" | "video";

/**
 * The HTTP status and user-facing message a failed stream setup answers its clients with.
 */
export interface SetupFailureStatus {

  readonly statusCode: number;
  readonly userMessage: string;
}

/**
 * HLS segment and playlist storage for a stream. This includes the fMP4 initialization segment (codec configuration), media segments (.m4s files), and the current
 * playlist content. The playlistReady promise allows callers to wait for the first playlist to be generated.
 *
 * HLSState lives beside StreamRegistryEntry because it is part of the entry's shape, and the registry owns that shape.
 */
export interface HLSState {

  // Playlist content.

  // The current m3u8 playlist content. For streams without separate audio, this is the variant playlist. For streams with separate audio, this is the master
  // playlist referencing video.m3u8 and audio.m3u8.
  playlist: string;

  // The video variant playlist content for streams with separate audio renditions. Empty string when not applicable.
  videoPlaylist: string;

  // The audio variant playlist content for streams with separate audio renditions. Empty string when not applicable.
  audioPlaylist: string;

  // Whether this stream has separate audio renditions. When true, stream.m3u8 serves a master playlist referencing video.m3u8 and audio.m3u8. When false (the
  // common case), stream.m3u8 serves the variant playlist directly.
  hasAudio: boolean;

  // Whether the segmenter has produced a real playlist (as opposed to a preroll-seeded playlist). Used by updatePlaylist to detect the first real playlist for timing
  // logs. Without this flag, the empty-string check would fail when preroll content pre-seeds the playlist field.
  hasRealPlaylist: boolean;

  // Segment storage.

  // The capture path's current fMP4 initialization segment, containing codec configuration. It is replaced when a continued capture brings a new one. Clients must
  // fetch this before any media segments.
  initSegment: Nullable<Buffer>;

  // Map of media segment filenames to their binary data.
  segments: Map<string, Buffer>;

  // Running total of all video segment buffer sizes in bytes. Updated by storeSegmentToMap on add and rotate. Eliminates O(n) iteration in getStreamMemoryUsage().
  segmentBytes: number;

  // Map of audio segment filenames to their binary data. Used only for streams with separate audio renditions (e.g., Google DAI on BET/VH1).
  audioSegments: Map<string, Buffer>;

  // Running total of all audio segment buffer sizes in bytes. Updated by storeSegmentToMap on add and rotate. Must be reset to zero when audioSegments is cleared
  // directly (e.g., native-to-capture fallback in monitor/nativeRelay.ts).
  audioSegmentBytes: number;

  /* Initialization segments a native fMP4 relay has fetched from upstream #EXT-X-MAP references, indexed by track and keyed by the name they are served under.
   * The per-track Record is what lets the store operate generically on initSegments[track] where the flat segments/audioSegments pair forces a branch, and it
   * makes cross-track isolation structural rather than a naming convention: pruning one track cannot reach the other's entries.
   *
   * A track holds more than one entry whenever an upstream MAP change is still referenced by segments in the playlist window - the outgoing init must remain
   * fetchable until the last segment that needs it rotates out. This differs from the capture path's single initSegment slot above: capture keeps one current
   * initialization, replaces it when a continued capture produces a new one, and announces the change with a versioned #EXT-X-MAP URI at the discontinuity.
   */
  initSegments: Record<InitSegmentTrack, Map<string, Buffer>>;

  // Running total of the bytes held across both init Maps. Maintained by the named-init store on store and prune so memory reporting stays O(1), the same shape
  // as the segment counters above.
  initSegmentBytes: number;

  // The init each track's freshly-stored segments currently reference, by served name, or null before the track's first init arrives. The store maintains this
  // and the playlist and remux paths read it; it is never derived by parsing filenames.
  currentInitNames: Record<InitSegmentTrack, Nullable<string>>;

  // Typed emitter for segment notifications. MPEG-TS consumers subscribe to these events to receive segment data in real time.
  segmentEmitter: SegmentEmitter;

  // Readiness signals.

  // Promise that resolves when the first init segment is stored. Used by MPEG-TS consumers to wait for codec configuration before starting their FFmpeg remuxer.
  initSegmentReady: Promise<void>;

  // Function to signal that the init segment is ready.
  signalInitSegmentReady: () => void;

  // Promise that resolves when the first playlist is available.
  playlistReady: Promise<void>;

  // Function to signal that the playlist is ready.
  signalPlaylistReady: () => void;

  // Preroll management.

  // The base URL for constructing absolute preroll segment URIs in the composite playlist (e.g., "http://192.168.1.100:5589"). Null when no preroll is active.
  prerollBaseUrl: Nullable<string>;

  // True from the arming of a preroll variant until live content's first segment is ready, the span in which the standalone preroll playlist loops the variant
  // without limit, and false on a stream that armed none. No path to live leaves it true: a capture's segmenter, a native fallback's included, and a relay with
  // muxed audio end the loop as they decide the switch, whose boundary then limits the reveal, and a relay with separate audio ends it with its first master
  // playlist, which decides no switch.
  prerollLooping: boolean;

  // Number of preroll segments that precede real content. Zero until the switch to live is decided, which sets it to the passes the placeholder had begun times
  // the variant's segment count, so real content follows whole passes. The capture segmenter and the native proxy each take it from the switch they decide, to
  // know which indices in the playlist sliding window are preroll entries vs real entries.
  prerollSegmentCount: number;

  // The stream clock's monotonic reading, in milliseconds, at the instant the preroll timer fired and the progressive preroll playlist began. Compared against the
  // same clock's reading at each playlist poll and at the switch to live, so the progressive window advances in real time, simulating a live stream, and a step of
  // the time of day moves neither. Null before the preroll timer fires.
  prerollStartTime: Nullable<number>;

  // Timer handle for deferred preroll seeding. The timer fires after PREROLL_DELAY_MS; if real content hasn't arrived yet, preroll is seeded and playlistReady is
  // signaled. Deliberately not cancelled in completeStreamSetup(), because live content's first segment can follow setup completion past the delay. Every path
  // that invalidates preroll state disarms it through cancelPrerollTimer(), the single disarm point.
  prerollTimer: Nullable<Disposable>;

  // The key of the preroll variant this stream serves, its codec and surface, which determines the variant the standalone preroll playlist and the composite
  // playlists reference. Null when no preroll is active.
  prerollVariant: Nullable<PrerollVariantKey>;

  // Resume continuity.

  // The position the prior session persisted for this channel, read once at registration and null when no entry was inside the TTL then. The standalone preroll
  // playlist's timer and its per-poll regeneration and the capture segmenter's creation on the preroll path all read it, so every playlist the stream serves
  // continues one pair of sequences.
  resumePosition: Nullable<ResumePosition>;

  // Setup failure.

  // The status a failed setup answers with, recorded just before the pending entry is terminated so a playlist request already waiting on this entry can answer
  // with it. Null for every stream whose setup has not failed.
  setupFailure: Nullable<SetupFailureStatus>;
}

/**
 * Stream-specific information for idle detection.
 */
export interface StreamInfo {

  // The monotonic reading at the stream's last access - a playlist or segment request, an MPEG-TS client's arrival, delivery or last close, or before any of them
  // its registration and its setup's completion - read against the same timeline by the idle sweep, the capacity reclaim, a walk's and a failover's client terms
  // and a one-stream service's reclaim, so a step of the time of day neither reaps a watched stream nor keeps an abandoned one.
  lastPlaylistRequest: number;

  // Key used to look up this stream in the channel-to-stream mapping.
  storeKey: string;
}

/**
 * The identity of a capture-mode stream: the screen-capture pipeline and the encoder facts that describe what it is producing.
 */
export interface CaptureStreamIdentity {

  // The name of the codec this stream captures in (e.g., "H264", "HEVC"), as captureCodecName derives it from the entry's codec, which the GPU's capabilities
  // and the user's allowlist decide. Null until setup completes.
  readonly captureCodec: Nullable<string>;

  /* The capture-pipeline composite: the capture recording, whose fragmented MP4 the capture module muxes, and the fMP4 segmenter, owned as one
   * self-disposing unit with the destroy-then-stop teardown order. The attached segmenter (read via captureSession.segmenter) is itself null
   * until createCaptureSegmenter wires it.
   *
   * Null IS the pending state - an entry registered before its async setup produced a pipeline.
   */
  readonly captureSession: Nullable<CaptureSession>;

  // Whether this stream is using hardware-accelerated video encoding on the local GPU: true when the capture's resolved encoder preferred a hardware encoder,
  // read from the capture session at each write of the encoder facts - the setup's completion, a tab replacement and the native-to-capture fallback. The pending
  // identity carries false until the first of them.
  readonly hardwareAccelerated: boolean;

  // The member that marks this identity as capture mode.
  readonly mode: "capture";
}

/**
 * The identity of a native-mode stream: the HLS proxy relaying the service's own segments, and the manifest facts that describe the feed it is bound to.
 */
export interface NativeStreamIdentity {

  // Video codec label extracted from the service's HLS manifest. Null when the CODECS attribute is absent or unrecognized.
  readonly captureCodec: Nullable<string>;

  // The member that marks this identity as native mode.
  readonly mode: "native";

  // Declared bandwidth from the service's HLS manifest in bits per second. Zero when the BANDWIDTH attribute is absent.
  readonly nativeBandwidth: number;

  // Container format of the upstream segments the proxy is relaying. Null on a feed the DRM path abandoned.
  readonly nativeContainer: Nullable<MediaContainer>;

  // Frame rate from the service's HLS manifest in frames a second. Null when the FRAME-RATE attribute is absent.
  readonly nativeFrameRate: Nullable<number>;

  // The native HLS proxy for streams that bypass screen capture. Never null: a native identity that had lost its proxy would leave health checking a permanent
  // no-op, so the type makes that state unrepresentable rather than guarding against it at every read.
  readonly nativeProxy: NativeProxy;

  // Video resolution from the service's HLS manifest (e.g., "1920x1080"). Null when the attribute is absent.
  readonly nativeResolution: Nullable<string>;

  /* Re-establishes this stream's channel on a page and returns the resulting manifest interception: the streaming layer builds this at native upgrade by closing
   * over the stream's own profile and url, so a token-refresh page reload acquires its manifest through the same tune machinery - navigation, overlay handling,
   * channel selection, adjudication, and verification - that established the stream. Never null: every write that produces a native identity supplies it.
   */
  readonly reestablishManifest: (page: Page) => Promise<Nullable<ManifestInterceptionResult>>;
}

/* A stream is either capturing the browser's compositor or relaying the service's own HLS, and the two carry entirely different state. Modelling that as a
 * discriminated union rather than as flat fields with an exclusivity convention makes the illegal states unrepresentable: a native identity without its proxy,
 * a capture identity carrying manifest quality, a half-completed mode flip.
 *
 * Mutation is by whole-identity replacement - `entry.identity = { ... }` - and every member being readonly is what makes that rule compiler-enforced rather than
 * asserted. A mode-CHANGING write is always a pure object literal, never a spread of the outgoing identity: a cross-variant spread evades excess-property
 * checking and could smuggle the old variant's members into the new one. A refresh that stays WITHIN a variant may spread its own current identity with the
 * changed members, since same-variant-in-same-variant-out leaves nothing to smuggle.
 *
 * The union settles the state, not the reading of it. A consumer narrows freshly on `entry.identity.mode` (or through the published predicates) before touching
 * variant members, and an asynchronous callback narrows AT FIRE TIME, because the identity it was created under may have been replaced by the time it runs.
 */
export type StreamIdentity = CaptureStreamIdentity | NativeStreamIdentity;

/**
 * How one source's attempt settled: it played, it failed as a walk over the channel's sources reads the failure, which says whether the walk tries the next source,
 * whether the failure counts against the source or is excused, and the phrase that names it after the source's label, or it played and then failed mid-stream, the
 * stream moving to another source, with the phrase that names how it stopped playing.
 */
export type SourceAttemptOutcome = { readonly kind: "failedMidStream"; readonly phrase: string } | { readonly kind: "played" } | TuneFailureReading;

/**
 * One source a stream tried: the source's key and label, the URL its attempt tuned, whether a failover walk began the attempt, how it settled, the epoch
 * millisecond instant it settled at and how long it took.
 */
export interface SourceAttempt {

  // How long the attempt took from its start to its settle, in milliseconds, a difference of the walk clock's monotonic readings, so a step of the time of day
  // while the attempt runs leaves it alone. Null while the attempt runs.
  durationMs: Nullable<number>;

  // Whether a failover walk began the attempt, tuning the source in the background for a stream that already played another.
  readonly failover: boolean;

  // The domain and icon the source's service display draws from, read as the attempt began, which the stream's status carries so the dashboard draws the
  // source a stream plays from as its icon.
  readonly icon: { readonly domain: string; readonly iconUrl?: string };

  // The key of the source the attempt tuned.
  readonly key: string;

  // The source's label as the attempt began, as every surface names the source, which the stream's status lists the attempt by.
  readonly label: string;

  // How the attempt settled, null while it runs.
  outcome: Nullable<SourceAttemptOutcome>;

  // The time of day the attempt settled at, in epoch milliseconds, which the stream's status shows its row at. Null while it runs.
  settledAt: Nullable<number>;

  // The walk clock's monotonic reading as the attempt began, which its duration is measured from. The status never carries it, since a page holds no monotonic
  // reading to place it against.
  readonly startMonotonic: number;

  // The URL the attempt tunes, the page it holds while it runs.
  readonly url: string;
}

/**
 * One page a stream holds in the browser, as the registry's page reader names it: the URL the page is on, and whether it is still tuning there rather than the
 * page the stream plays.
 */
export interface StreamPage {

  // Whether the page is still tuning, a running attempt's or a stream's still in its setup, rather than the page an established stream plays.
  readonly tuning: boolean;

  // The URL the page tunes or plays.
  readonly url: string;
}

/**
 * Registry entry for an active stream. This is the single source of truth for all stream data, including browser state, HLS segments, and the segmenter reference.
 */
export interface StreamRegistryEntry {

  // The bitrate mode the stream asks its captures for, resolved once at registration from the stream's saved mode, its codec and this machine, beside the codec,
  // and carried for the stream's life, so every capture the stream establishes, its tab replacements included, asks for a mode its encoder holds.
  readonly bitrateMode: VideoBitrateMode;

  // Channel name if streaming a named channel, or null for arbitrary URLs.
  channelName: Nullable<string>;

  // IP address of the client that initiated this stream. Used to identify the Channels DVR server for show info lookup.
  clientAddress: Nullable<string>;

  // The capture codec the stream encodes in, decided once from the stream's settings when this entry was created, beside them. Every capture the stream
  // establishes, its preroll variant and its status read this one decision, so a save or a GPU change mid-stream cannot split them.
  readonly codec: CaptureCodec;

  // The WebCodecs codec string the stream's captures encode in, the profile its codec states and the level its surface, frame rate and bitrate derive, computed
  // once beside the codec when this entry was created. Every capture the stream establishes reads it, while the status display and the stream's log line name
  // the codec through captureCodecName.
  readonly codecString: string;

  // Whether the stream's tune turned fallback off, as the request or the pretune that started it asked, so it tried the channel's first source alone. A request
  // joins the stream only when it asks for fallback alike, and a pretuned stream that plays the head of its channel's rank turns it on when a request with fallback
  // off takes the stream.
  fallbackOff: boolean;

  /* The stream's failover state: the sources it may move to when the source it plays stops playing, the source it plays with the attempt that tuned it, and
   * whether a failover walk is running, which the stream's termination ends. Null for a stream whose tune held no later source: an ad-hoc URL stream, a single
   * source, a tune with fallback off or a profile override, and every stream until its setup completes.
   */
  failover: Nullable<StreamFailover>;

  // HLS segment storage including init segment, media segments, and playlist.
  hls: HLSState;

  // Numeric identifier assigned by getNextStreamId(); unique for the lifetime of this process, not persisted across restarts.
  id: number;

  // What this stream is and what pipeline is producing it. Replaced whole at every mode transition; never mutated member by member.
  identity: StreamIdentity;

  // Stream-specific info for idle detection.
  info: StreamInfo;

  // The playback health monitor handle, or null if monitoring hasn't started. Exposes the live recovery metrics (read in the termination prologue) and a
  // self-contained dispose that stops the monitor's polling interval.
  monitor: Nullable<MonitorHandle>;

  // Count of active MPEG-TS client connections consuming this stream. Incremented when a client connects, decremented on disconnect. Used by idle timeout logic to
  // keep the stream alive while MPEG-TS clients are connected.
  mpegTsClientCount: number;

  // The browser page for this stream. Null for pending stream entries that have been registered but whose async setup has not yet completed.
  page: Nullable<Page>;

  // Whether this stream was started by the pretune module ahead of a scheduled recording. Pretuned streams are exempt from idle timeout until a real client
  // connects, at which point this flag is cleared and the stream follows normal idle timeout behavior.
  preTuned: boolean;

  // The probe-cache identity this stream resolves under - the channel key plus the stamp of the binding it was tuned from. Native recovery reads it here to
  // re-probe under the same identity the tune used, rather than reassembling one from a recovery frame that does not hold the binding. Null for pending stream
  // entries that have been registered but whose async setup has not yet completed.
  probeIdentity: Nullable<ProbeCacheIdentity>;

  // The settings the stream reads for its whole life, copied from the running configuration when this entry was created. They are read-only because a stream
  // that changed them mid-flight would cut, capture and judge its segments against values its own playlist and encoder never started with.
  readonly settings: StreamSettings;

  // Every source the stream tried, its tune's attempts and its failover walks', in order, each recorded as its attempt begins and settled as it ends, so what
  // reads the source a stream is on reads this record rather than resolving the channel's selection again. Empty for an ad-hoc URL stream, which has no sources.
  readonly sourceAttempts: SourceAttempt[];

  // The Clock port's monotonic reading, in milliseconds, at the instant the stream entry was created, read from the clock its wall-clock start is read from. Every
  // running time the server sends, the stream's end line, the tune time and the startup timing lines the logs report, the idle reclaim's setup ceiling and the
  // preroll's settle count from it, so a step of the server's clock moves none of them. It is set once and never sent, because its origin is the platform's and
  // means nothing to a page or after a restart.
  readonly startMonotonic: number;

  // The epoch millisecond instant the stream entry was created: the start a status and the stream listing report. The ISO form is produced where the value leaves
  // the process.
  readonly startTime: number;

  // String identifier for logging (e.g., "cnn-5jecl6").
  streamIdStr: string;

  // The surface the stream's captures render and encode at, with the reason it has that size, resolved once from the stream's settings, its channel and its
  // domain when this entry was created, beside them. The surface declaration, the encoder constraints, the preroll variant, a tab replacement and a native
  // fallback all read this one value, so a size learned or a preset saved mid-stream never reaches a running capture.
  readonly surface: CaptureSurface;

  // The URL being captured or proxied: the URL of the source the stream's tune is attempting, from that attempt's start, then of a source the stream moved to
  // mid-stream, from its switch, or an ad-hoc URL supplied by the caller.
  url: string;
}

// State.

// The unified stream registry. Maps numeric stream IDs to stream entries.
const streamRegistry = new Map<number, StreamRegistryEntry>();

// Counter for generating unique stream IDs. Incremented for each new stream.
let streamIdCounter = 0;

// The subscribers told of each registration. Module-level rather than per-stream, because the fact reported is about the registry rather than any one stream,
// and a subscriber holds its subscription only for as long as it has work that a stream starting should stop.
const registrationListeners = new Set<() => void>();

// Public API.

/**
 * Subscribes to stream registration: every stream registerStream records, announced once its entry is in the registry, so a subscriber reading the registry
 * from inside its listener finds the stream that started.
 * @param listener - Called after each registration.
 * @returns The closure that ends the subscription.
 */
export function onStreamRegistered(listener: () => void): () => void {

  registrationListeners.add(listener);

  return (): void => {

    registrationListeners.delete(listener);
  };
}

/**
 * Gets the next unique stream ID by incrementing the counter. Each call returns a new, higher ID that has never been used before in this process lifetime.
 * @returns The next unique stream ID.
 */
export function getNextStreamId(): number {

  return ++streamIdCounter;
}

/**
 * Registers a stream in the registry and tells every registration subscriber. Callers register the pending entry before setup begins, so a concurrent request
 * for the channel finds the stream at once and every later stage of the stream reads the entry it registered.
 * @param entry - The stream registry entry to add.
 */
export function registerStream(entry: StreamRegistryEntry): void {

  streamRegistry.set(entry.id, entry);

  // Each listener is called inside a swallow of its own, because a subscriber is somebody else's code and a registration cannot rest on it: a throw here would
  // leave the caller's entry registered without the channel mapping it writes next, a stream the registry counts for the life of the process.
  for(const listener of registrationListeners) {

    try {

      listener();
    } catch(error) {

      LOG.debug("streaming:setup", "A stream-registration subscriber failed to handle the report: %s.", formatError(error));
    }
  }
}

/**
 * Unregisters a stream from the registry. This should be called during stream cleanup to remove the stream from tracking.
 * @param id - The numeric stream ID to remove.
 */
export function unregisterStream(id: number): void {

  streamRegistry.delete(id);
}

/**
 * Gets a stream entry by its ID.
 * @param id - The numeric stream ID to look up.
 * @returns The stream entry if found, undefined otherwise.
 */
export function getStream(id: number): StreamRegistryEntry | undefined {

  return streamRegistry.get(id);
}

/**
 * Gets all stream entries in the registry.
 * @returns Array of all stream registry entries.
 */
export function getAllStreams(): StreamRegistryEntry[] {

  return Array.from(streamRegistry.values());
}

/**
 * Gets the total number of streams in the registry.
 * @returns The number of active streams.
 */
export function getStreamCount(): number {

  return streamRegistry.size;
}

/**
 * Reports whether a stream has been established on the browser. A stream is established once its entry holds its page, in every mode - a capture reads that
 * page's compositor output and a native relay keeps its page for re-establishment - and from that moment it depends on the browser the page lives in. A pending
 * entry holds no page until its setup completes. This is the one test of an established stream, which every reader asking whether a stream is still in setup
 * applies.
 * @param entry - The stream's registry entry.
 * @returns True when the entry holds its page.
 */
export function isEstablishedStream(entry: StreamRegistryEntry): boolean {

  return entry.page !== null;
}

/**
 * Reports whether any registered stream has been established on the browser, by isEstablishedStream's test. A pending entry holds no page, so a tune that has
 * released its page to wait on a relaunch does not count itself among the reasons that relaunch cannot run.
 * @returns True when at least one registered stream holds a page.
 */
export function hasEstablishedStreams(): boolean {

  return getAllStreams().some(isEstablishedStream);
}

/**
 * Names every page a stream holds in the browser, the one reader each reader of a stream's pages applies: the page an established stream plays, at the entry's
 * URL, and each attempt still running, a record whose outcome is null, at its record's URL, tuning. A stream still in its setup with no attempt running, an ad-hoc
 * stream's among them, holds the page its registered URL names, tuning. A settled record names no page, and neither does a record removed from the entry.
 * @param entry - The stream's registry entry.
 * @returns The stream's pages, each with the URL it is on and whether it is still tuning.
 */
export function listStreamPages(entry: StreamRegistryEntry): StreamPage[] {

  const running: StreamPage[] = entry.sourceAttempts.filter(({ outcome }) => outcome === null).map(({ url }) => ({ tuning: true, url }));

  if(isEstablishedStream(entry)) {

    return [ { tuning: false, url: entry.url }, ...running ];
  }

  return (running.length > 0) ? running : [{ tuning: true, url: entry.url }];
}

/**
 * Finds the record of the source a stream plays, the one reader each reader of that source applies: the last record that played, which a switch to another source
 * moves to that source's record by settling the one it leaves as failed mid-stream.
 * @param entry - The stream's registry entry.
 * @returns The record of the source the stream plays, or undefined while no source has played, and for an ad-hoc stream, which records none.
 */
export function findPlayedAttempt(entry: StreamRegistryEntry): SourceAttempt | undefined {

  return entry.sourceAttempts.findLast(({ outcome }) => outcome?.kind === "played");
}

// Identity.

/**
 * Builds the identity a stream is born with: capture mode, with no pipeline and no encoder facts yet. The literal exists here alone so the pending birth and the
 * native fallback's pre-flip declare the same shape rather than hand-copying it.
 * @returns A capture identity in its pending state.
 */
export function makePendingCaptureIdentity(): CaptureStreamIdentity {

  return { captureCodec: null, captureSession: null, hardwareAccelerated: false, mode: "capture" };
}

/**
 * Narrows a stream entry to capture mode. Published alongside the segment-health readers so consumers outside the streaming layer ask the registry what a stream
 * is rather than reaching into its identity themselves.
 * @param entry - The stream registry entry to test.
 * @returns True when the entry carries a capture identity, narrowing it for the caller.
 */
export function isCaptureIdentity(entry: StreamRegistryEntry): entry is StreamRegistryEntry & { identity: CaptureStreamIdentity } {

  return entry.identity.mode === "capture";
}

/**
 * Reports whether a stream is encoding on the local GPU. Hardware acceleration is a capture-mode fact, so native streams answer false: they pass the service's own
 * segments through and encode nothing locally. The status projections read it here rather than each narrowing the identity themselves.
 * @param entry - The stream registry entry to query.
 * @returns True when the stream is capturing with hardware-accelerated encoding.
 */
export function isHardwareAccelerated(entry: StreamRegistryEntry): boolean {

  return (entry.identity.mode === "capture") && entry.identity.hardwareAccelerated;
}

/**
 * Returns the bitrate mode a stream's capture encoder resolved, read off the capture session the identity holds. A native stream answers null because it encodes
 * nothing locally, and so does a capture stream whose pipeline is still pending, because no encoder has been resolved for it yet. The status projections read it
 * here rather than each narrowing the identity themselves.
 * @param entry - The stream registry entry to query.
 * @returns The resolved bitrate mode, or null when the stream has no resolved capture encoder.
 */
export function getCaptureBitrateMode(entry: StreamRegistryEntry): Nullable<VideoBitrateMode> {

  return (entry.identity.mode === "capture") ? (entry.identity.captureSession?.encoder.bitrateMode ?? null) : null;
}

/**
 * Returns the frame rate a stream's capture encoder last reported settling on, beside the rate the page delivered, read off the capture session the identity
 * holds. A native stream answers null because it encodes nothing locally, and so does a capture stream whose pipeline is still pending or whose measurement has
 * not settled, because no rate has been reported for it. The status projection reads it here rather than narrowing the identity itself.
 * @param entry - The stream registry entry to query.
 * @returns The encoder's latest rate report, or null when the stream's capture has reported none.
 */
export function getCaptureVideoRate(entry: StreamRegistryEntry): Nullable<VideoRate> {

  return (entry.identity.mode === "capture") ? (entry.identity.captureSession?.videoRate ?? null) : null;
}

/**
 * Returns the surface a stream is capturing at, or null for a native stream, which encodes nothing locally and whose manifest resolution is both its source and its
 * output. The entry carries its surface whatever its mode, so a native fallback captures at the surface the stream registered with; the status projections read the
 * capture-mode answer here rather than each narrowing the identity themselves.
 * @param entry - The stream registry entry to query.
 * @returns The capture surface with its reason, or null when the stream is native.
 */
export function getCaptureSurface(entry: StreamRegistryEntry): Nullable<CaptureSurface> {

  return (entry.identity.mode === "capture") ? entry.surface : null;
}

/**
 * Records the quality a token refresh has bound this stream to. The registry owns the mechanics because more than one layer relays the same refresh (the native
 * upgrade in nativeUpgrade.ts, the monitor's L2 recovery), and a hand-copied guard-then-spread in each would be one more chance to get it wrong.
 *
 * The narrow happens here, freshly, because every caller invokes this from an asynchronous callback that can fire long after any earlier check: a refresh that
 * completes while a capture fallback is mid-flight finds a capture identity and is skipped. Skipping is right in every case - quality metadata for a stream
 * midway through a fallback is moot, and a fallback that fails restores the proxy, whose next refresh writes the quality again.
 * @param entry - The stream registry entry to update.
 * @param refreshed - The quality facts of the freshly bound feed.
 */
export function applyNativeQualityRefresh(entry: StreamRegistryEntry, refreshed: RefreshedFeedMetadata): void {

  const identity = entry.identity;

  if(identity.mode !== "native") {

    return;
  }

  entry.identity = { ...identity, captureCodec: refreshed.codec, nativeBandwidth: refreshed.bandwidth, nativeFrameRate: refreshed.frameRate,
    nativeResolution: refreshed.resolution };
}

/**
 * Claims a pretuned stream for the client that joins it first, whichever route it joins on, so the pretune's safety timeout leaves the stream running and the idle
 * sweep reads its clients by the terms it reads every stream's. A stream already claimed, or never pretuned, is left as it is.
 * @param stream - The stream a client joined.
 * @param clientAddress - The joining client's address, for the debug line.
 */
export function claimPretunedStream(stream: StreamRegistryEntry, clientAddress: string): void {

  if(!stream.preTuned) {

    return;
  }

  stream.preTuned = false;

  LOG.debug("streaming:pretune", "Cleared pretune flag for stream %d on first client connection from %s.", stream.id, clientAddress);
}

/**
 * Updates the last playlist request stamp for a stream. This should be called whenever a playlist or segment is requested to keep the idle timeout accurate. The
 * caller hands the reading, so the registry reads no clock.
 * @param id - The numeric stream ID.
 * @param now - The monotonic reading at the request, on the timeline every reader of the stamp measures against.
 */
export function updateLastAccess(id: number, now: number): void {

  const entry = streamRegistry.get(id);

  if(entry) {

    entry.info.lastPlaylistRequest = now;
  }
}

/**
 * Creates the initial HLS state for a new stream. This sets up empty segment storage and the playlist readiness signaling mechanism.
 * @returns A new HLSState object ready to receive segments.
 */
export function createHLSState(): HLSState {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const { promise: initSegmentReady, resolve: signalInitSegmentReady } = Promise.withResolvers<void>();

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const { promise: playlistReady, resolve: signalPlaylistReady } = Promise.withResolvers<void>();

  const segmentEmitter = new EventEmitter() as SegmentEmitter;

  // Allow up to 20 listeners per event to support multiple concurrent MPEG-TS clients consuming the same stream.
  segmentEmitter.setMaxListeners(20);

  return {

    audioPlaylist: "",
    audioSegmentBytes: 0,
    audioSegments: new Map(),
    currentInitNames: { audio: null, video: null },
    hasAudio: false,
    hasRealPlaylist: false,
    initSegment: null,
    initSegmentBytes: 0,
    initSegmentReady,
    initSegments: { audio: new Map(), video: new Map() },
    playlist: "",
    playlistReady,
    prerollBaseUrl: null,
    prerollLooping: false,
    prerollSegmentCount: 0,
    prerollStartTime: null,
    prerollTimer: null,
    prerollVariant: null,
    resumePosition: null,
    segmentBytes: 0,
    segmentEmitter,
    segments: new Map(),
    setupFailure: null,
    signalInitSegmentReady,
    signalPlaylistReady,
    videoPlaylist: ""
  };
}

/**
 * Disarms a stream's deferred preroll timer and clears the handle. This is the single disarm point for the preroll timer: every path that invalidates preroll state -
 * the first real playlist arriving (updatePlaylist in hlsSegments.ts), a relay with separate audio or of MPEG-TS segments, whose first playlist replaces a
 * placeholder not yet seeded (startNativeProxy in nativeUpgrade.ts), and stream teardown (terminateStream in lifecycle.ts) - routes through here so the timer can never
 * fire against state that has already moved on. Safe to call when no timer is armed: the handle is already null and the call is a no-op.
 * @param hls - The HLS state whose preroll timer to disarm.
 */
export function cancelPrerollTimer(hls: HLSState): void {

  if(hls.prerollTimer) {

    hls.prerollTimer[Symbol.dispose]();
    hls.prerollTimer = null;
  }
}

// Memory Usage.

/**
 * Memory usage breakdown for a stream's HLS segment storage.
 */
export interface StreamMemoryUsage {

  // Size of the initialization segments in bytes - the capture path's single slot plus every initialization segment a native fMP4 relay is holding.
  initSegment: number;

  // Total size of all media segments in bytes.
  segments: number;

  // Total memory usage (initSegment + segments) in bytes.
  total: number;
}

/**
 * Returns the memory usage for a single stream's HLS segment storage. Uses the running byte counters maintained by storeSegmentToMap() for O(1) reads instead of
 * iterating all segment buffers. The init segment is a single buffer read (also O(1)).
 * @param entry - The stream registry entry to measure.
 * @returns Memory usage breakdown in bytes.
 */
export function getStreamMemoryUsage(entry: StreamRegistryEntry): StreamMemoryUsage {

  // Both init sources fold into one figure: the capture path's single slot and the running total the native relay's per-track init Maps maintain. A stream only
  // ever populates one of the two, but summing keeps the breakdown truthful without a mode branch here.
  const initSegmentSize = (entry.hls.initSegment?.length ?? 0) + entry.hls.initSegmentBytes;
  const segmentsSize = entry.hls.segmentBytes + entry.hls.audioSegmentBytes;

  return {

    initSegment: initSegmentSize,
    segments: segmentsSize,
    total: initSegmentSize + segmentsSize
  };
}

/**
 * Calculates the total segment memory usage across all active streams. This is useful for monitoring overall memory consumption by HLS buffers.
 * @returns Total memory usage in bytes across all streams.
 */
export function getTotalSegmentMemory(): number {

  let total = 0;

  for(const entry of streamRegistry.values()) {

    total += getStreamMemoryUsage(entry).total;
  }

  return total;
}

// Segment Health.

/**
 * Returns the fMP4 segmenter producing a stream's segments, or null when there is none: a native stream relays the service's own segments, and a capture stream
 * has no segmenter until createCaptureSegmenter wires one. This is the single place the capture-identity narrow and the pipeline walk are written, so the several
 * consumers that read segment indices, init segments, and session statistics all ask the same question the same way.
 *
 * An absent entry is accepted because callers routinely look the stream up and read its segmenter in one expression; a stream that is gone has no segmenter.
 * @param entry - The stream registry entry to query, or undefined when the lookup found nothing.
 * @returns The attached segmenter, or null.
 */
export function getStreamSegmenter(entry: StreamRegistryEntry | undefined): Nullable<FMP4SegmenterResult> {

  if(entry?.identity.mode !== "capture") {

    return null;
  }

  return entry.identity.captureSession?.segmenter ?? null;
}
