/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * proxy.ts: Native HLS proxy - manifest polling, segment fetching, and playlist generation.
 */

import { LOG, chromeFetch, formatError, resolveUrl, startTimer, timeoutSignal } from "../utils/index.ts";
import type { MediaContainer, Nullable } from "../types/index.ts";
import { buildPrerollEntries, buildPrerollInitUri, commitPrerollBoundary, computePrerollWindow } from "../streaming/packaging/preroll.ts";
import { decryptSegment, deriveIvFromSequence, fetchDecryptionKey, parseExplicitIv } from "./decrypt.ts";
import { findNamedInitSegment, pruneNamedInitSegments, storeAudioSegment, storeNamedInitSegment, storeSegment, updateAudioPlaylist, updatePlaylist,
  updateVideoPlaylist } from "../streaming/hlsSegments.ts";
import { CONFIG } from "../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { InitSegmentTrack } from "../streaming/registry.ts";
import type { PipelineShape } from "./probe.ts";
import type { PlaylistSegmentEntry } from "../streaming/packaging/playlistBuilder.ts";
import type { PrerollVariantKey } from "../streaming/packaging/preroll.ts";
import { buildPlaylist } from "../streaming/packaging/playlistBuilder.ts";
import { getStream } from "../streaming/registry.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This module implements the native HLS proxy that replaces Chrome screen capture for viable streams. It polls the service's variant manifest at regular intervals,
 * detects new segments by tracking #EXT-X-MEDIA-SEQUENCE, fetches each segment (optionally decrypting AES-128), stores them in the existing HLS segment system, and
 * generates an HLS playlist that faithfully propagates upstream metadata - discontinuity markers, program timestamps, and SCTE-35 ad signaling (cue-out, cue-in,
 * cue-out-cont).
 *
 * The proxy generates its own playlist rather than rewriting the service's playlist, which avoids dealing with CDN-relative URLs and service-specific quirks. However,
 * it preserves all playback-critical tags from the upstream manifest so that downstream consumers (Channels DVR) can correctly handle PTS resets at ad boundaries,
 * synchronize wall-clock time, and detect commercial breaks.
 *
 * Segment names carry the container. An MPEG-TS source stores "segment0.ts", "segment1.ts", and so on, with "audio0.ts" upward for a separate audio rendition.
 * An fMP4/CMAF source stores ".m4s" fragments under the same numbering, and the proxy additionally fetches the initialization segments its #EXT-X-MAP tags
 * reference, serves them under names it mints per track, and emits the matching MAP references in every playlist it generates.
 */

// Timeout for segment fetches.
const SEGMENT_FETCH_TIMEOUT = 10000;

// Maximum consecutive manifest poll failures before reporting an error. Client errors (4xx) use this threshold directly. Server errors (5xx) and network timeouts
// use double the threshold to tolerate transient CDN issues that typically self-resolve within a few retry cycles.
const MAX_MANIFEST_FAILURES = 3;

// Maximum consecutive tracked fetch failures before reporting an error. This governs media segments and the initialization segments an fMP4 source's #EXT-X-MAP
// tags reference, since both use the same tracker. Those fetches are smaller and far more numerous than manifest polls, so isolated transient failures (a
// dropped connection on one segment) are more common here; this higher tolerance than MAX_MANIFEST_FAILURES avoids escalating on blips that would otherwise
// self-resolve on the next fetch.
const MAX_SEGMENT_FAILURES = 5;

// Number of segment byte-fetches one track keeps in flight while its commit walk consumes the results in broadcast order. Running that many connections at once
// lifts a track's download throughput to roughly that many times the per-connection pacing a CDN edge grants, which is what keeps a high-bitrate channel ahead
// of its own production rate rather than accumulating a backlog that delays the next manifest poll. The bound is what keeps the gain cheap: at most
// PARALLEL_SEGMENT_FETCHES segments per track are resident at once - twice that when audio is a separate rendition, since each track runs its own window.
const PARALLEL_SEGMENT_FETCHES = 3;

// Manifest poll backoff base delay and cap. On success, the poll interval returns to the base delay (a fixed 3000ms, ~half a typical 6s segment). On failure, the delay
// doubles on each consecutive failure up to the cap. Jitter of +/-20% prevents multiple streams from retrying in lockstep after a shared CDN outage.
const MANIFEST_BACKOFF_BASE = 3000;
const MANIFEST_BACKOFF_CAP = 15000;

/**
 * Computes the consecutive-failure threshold for a manifest poll based on the HTTP status of the most recent failure. Client errors (4xx) typically indicate
 * permanent issues (auth expiry, content removed) that won't self-resolve, so they use the base threshold directly. Server errors (5xx), network errors, and
 * timeouts are transient CDN conditions that usually recover within a few retry cycles, so they get double the attempts. A missing status (network error, DNS
 * failure, connection reset, timeout) is treated as transient. This is the single source of truth for the 4xx-versus-else threshold decision across every
 * manifest-poll call site - video and audio, success-path and catch-path failure handlers alike - so audio and video share identical escalation logic.
 *
 * @param status - The HTTP status code of the failed response, or undefined for network/timeout errors that never produced a response.
 * @returns The consecutive-failure threshold to compare against before reporting an error.
 */
export function manifestFailureThreshold(status?: number): number {

  const isClientError = (status !== undefined) && (status >= 400) && (status < 500);

  return isClientError ? MAX_MANIFEST_FAILURES : (MAX_MANIFEST_FAILURES * 2);
}

/**
 * Result of resolving a segment's initialization vector. A discriminated union so the malformed-IV rejection is a typed outcome the caller must branch on rather
 * than an overloaded null that could be confused with a successfully-derived IV. The "ok" variant carries the 16-byte IV to use; the "reject" variant signals that
 * the manifest declared an explicit IV that failed to parse and the segment must not be decrypted.
 */
export type SegmentIvResult = { iv: Buffer; status: "ok" } | { status: "reject" };

/**
 * Resolves the initialization vector for a segment from the manifest's explicit IV (when present) or the media sequence number (when absent), per RFC 8216
 * Section 5.2. When the manifest provides an explicit IV in the #EXT-X-KEY tag, it is authoritative and must parse cleanly: a malformed explicit IV is rejected
 * rather than silently substituted with the sequence-derived IV. Substituting would decrypt the segment with the wrong IV, yielding corrupted CBC output on the
 * first block - plausible-looking but garbage video served silently. Rejecting lets the caller count a fetch failure so recovery can escalate. The genuine absence
 * of an explicit IV (ivHex === null) is the only case that derives the IV from the sequence number.
 *
 * @param ivHex - The explicit IV hex string from the manifest, or null when the manifest declares no explicit IV.
 * @param sequence - The media sequence number used to derive the IV when no explicit IV is provided.
 * @returns An "ok" result carrying the resolved IV, or a "reject" result when an explicit IV was provided but failed to parse.
 */
export function resolveSegmentIv(ivHex: Nullable<string>, sequence: number): SegmentIvResult {

  if(ivHex !== null) {

    const explicitIv = parseExplicitIv(ivHex);

    if(!explicitIv) {

      return { status: "reject" };
    }

    return { iv: explicitIv, status: "ok" };
  }

  return { iv: deriveIvFromSequence(sequence), status: "ok" };
}

/**
 * Options for creating a native HLS proxy.
 */
export interface NativeProxyOptions {

  // URL of the separate audio rendition playlist, or null when audio is muxed into the video variant.
  audioVariantUrl: Nullable<string>;

  // The channel name for logging.
  channelName: string;

  // The clock every deadline, store stamp and poll delay this proxy arms runs on. The coordinator passes the chain's clock; a caller that passes none gets the
  // system clock.
  clock?: Clock;

  // Container format of the upstream segments, as classified by the probe. It is fixed for the proxy's lifetime: an "fmp4" relay fetches and re-references the
  // initialization segments the source's #EXT-X-MAP tags name, while a "ts" relay passes self-describing segments through, and no running relay switches between
  // the two. It is part of the compatibility envelope getPipelineShape() reports.
  container: MediaContainer;

  // Encryption type classified by the probe.
  encryption: "aes128" | "clear";

  // AES-128 key URL from the probe result. Required when encryption is "aes128".
  keyUrl: Nullable<string>;

  // Callback invoked on errors for recovery orchestration.
  onError: (error: string) => void;

  // Pre-fetched AES-128 decryption key from the coordinator. When provided, the proxy uses this key directly instead of fetching it on the first segment.
  prefetchedKey: Nullable<Buffer>;

  // The key of the preroll variant for composite playlist construction, which determines the variant URLs and durations used. A caller with no preroll passes null.
  // The member is required rather than optional so a caller that drops the pass-through is a type error, never a proxy that silently builds no composite. A proxy
  // whose audio is muxed decides the switch from the stream's looping placeholder when it stores its first segment, and numbers its segments past the boundary.
  prerollVariant: Nullable<PrerollVariantKey>;

  // Numeric stream ID for segment storage.
  streamId: number;

  // String stream ID for logging.
  streamIdStr: string;

  // The variant manifest URL to poll.
  variantUrl: string;
}

/**
 * Public interface returned by createNativeProxy(). Provides start/stop control and health metrics.
 */
export interface NativeProxy {

  // Resets the consecutive-refresh-failure count. The coordinator calls it when a refresh succeeds, so the next failure starts its backoff at the floor delay
  // rather than inheriting an escalation the stream has already recovered from.
  clearRefreshFailures: () => void;

  // Returns the combined consecutive failure count across both tracks' segment fetches and manifest polls.
  getConsecutiveErrors: () => number;

  // Returns true if the proxy hit its error threshold and stopped itself. The monitor checks this to trigger immediate L3 fallback instead of waiting for the
  // staleness threshold.
  hasErrored: () => boolean;

  // Returns the proxy clock's monotonic reading at the last successfully stored segment, or null before the first, which the monitor reads as a relay with no
  // delivery to time a stall or a failure from.
  getLastSegmentTime: () => Nullable<number>;

  // Returns the refresh attempt currently in flight, or null when none is. A caller that finds one awaits it rather than starting a second attempt against the
  // same page, and receives that attempt's own outcome.
  getPendingRefresh: () => Nullable<Promise<boolean>>;

  // Returns the compatibility envelope this proxy was constructed around - the container it relays, the encryption kind it handles, and whether its audio is a
  // separate rendition. A token refresh selects a fresh feed against it, so what the refresh binds is always something this pipeline can serve.
  getPipelineShape: () => PipelineShape;

  // Returns the current segment index.
  getSegmentIndex: () => number;

  // Returns streaming statistics for the termination summary.
  getStats: () => NativeProxyStats;

  // Returns the target segment duration in seconds from the service's manifest. Used by the monitor for staleness detection (2x threshold).
  getTargetDuration: () => number;

  // Starts the manifest polling loop.
  start: () => void;

  // Returns true if the proxy has been stopped.
  isStopped: () => boolean;

  // Records one failed refresh and returns the new consecutive-failure count, which the coordinator reads to size the retry delay.
  noteRefreshFailure: () => number;

  // Stores the refresh attempt now in flight, or null to release the slot when it settles.
  setPendingRefresh: (refresh: Nullable<Promise<boolean>>) => void;

  // Sets the token refresh handle so it can be cancelled on stop. Called by the coordinator after scheduling a refresh. The proxy holds at most one live
  // refresh handle: arming a successor retires its predecessor.
  setTokenRefreshTimer: (timer: Disposable) => void;

  // Stops the proxy, cancels its open fetches, and cancels the pending token refresh timer.
  stop: () => void;

  // TC39 explicit resource management hook, aliasing stop() so the proxy can be released through the disposal protocol (a DisposableStack or "using"), as the
  // capture session that takes its place in capture mode can. Its teardown is self-contained - it owns the polling loop, the token-refresh timer and the proxy's
  // open fetches, and releases exactly those.
  [Symbol.dispose]: () => void;

  // Updates the audio variant URL after a token refresh. Only applicable for streams with separate audio renditions. The URL the track already polls is no swap
  // and changes nothing.
  updateAudioVariantUrl: (newUrl: string) => void;

  // Updates the variant URL after a token refresh. The URL the track already polls is no swap and changes nothing.
  updateVariantUrl: (newUrl: string) => void;
}

/**
 * Statistics tracked by the native proxy for the termination summary.
 */
export interface NativeProxyStats {

  // Total number of segment fetch errors.
  fetchErrors: number;

  // Total number of segments successfully fetched and stored.
  segmentsFetched: number;

  // Total number of variant URL swaps the token refreshes applied. A refresh that hands back the URL already polled swaps nothing and is not counted.
  tokenRefreshes: number;
}

// Parsed Manifest Types.

/**
 * A single segment parsed from a variant manifest, with its associated encryption state, discontinuity flags, and upstream metadata from the most recent tags.
 */
interface ParsedSegment {

  // True if this segment is preceded by an #EXT-X-CUE-IN tag (ad break end).
  cueIn: boolean;

  // #EXT-X-CUE-OUT duration value preceding this segment (ad break start), or null if not an ad boundary.
  cueOut: Nullable<string>;

  // #EXT-X-CUE-OUT-CONT value for this segment (ad break continuation with elapsed time and duration), or null when not inside an ad break.
  cueOutCont: Nullable<string>;

  // True if this segment is preceded by an #EXT-X-DISCONTINUITY tag (PTS reset boundary).
  discontinuity: boolean;

  // Segment duration from #EXTINF.
  duration: number;

  // Explicit IV hex string from #EXT-X-KEY, or null to derive from sequence number.
  ivHex: Nullable<string>;

  // AES-128 key URL from #EXT-X-KEY, or null for clear segments.
  keyUrl: Nullable<string>;

  // Absolute URL of the #EXT-X-MAP initialization segment this segment requires, or null when no MAP tag precedes it. Sticky within the document per RFC 8216
  // Section 4.3.2.4 - a MAP applies to every subsequent segment until another MAP replaces it.
  mapUri: Nullable<string>;

  // Upstream #EXT-X-PROGRAM-DATE-TIME ISO string preceding this segment, or null when the manifest omits it.
  programDateTime: Nullable<string>;

  // Media sequence number for this segment.
  sequence: number;

  // Absolute segment URL.
  url: string;
}

/**
 * Result of parsing a variant manifest's metadata and segment list.
 */
interface ManifestParseResult {

  // #EXT-X-MEDIA-SEQUENCE value.
  mediaSequence: number;

  // Parsed segment entries with duration, encryption state, discontinuity flags, and absolute URLs.
  segments: ParsedSegment[];

  // #EXT-X-TARGETDURATION value.
  targetDuration: number;
}

/**
 * Per-segment metadata tracked alongside the stored segment data. These Maps are keyed by local filename (e.g., "segment0.ts") and provide the information needed to
 * generate a faithful playlist with upstream tags propagated.
 */
interface SegmentMetadata {

  // Segments preceded by #EXT-X-CUE-IN in the upstream manifest.
  cueIns: Map<string, boolean>;

  // Segments with #EXT-X-CUE-OUT-CONT in the upstream manifest. Value is the full tag parameter string (elapsed time, duration, SCTE-35 data).
  cueOutConts: Map<string, string>;

  // Segments preceded by #EXT-X-CUE-OUT in the upstream manifest. Value is the duration string from the tag.
  cueOuts: Map<string, string>;

  // Segments preceded by #EXT-X-DISCONTINUITY in the upstream manifest, and an MPEG-TS relay's first segment after its cut from the stream's placeholder.
  discontinuities: Map<string, boolean>;

  // Segment durations from #EXTINF tags.
  durations: Map<string, number>;

  // The served initialization segment name each stored segment requires. Populated only for fMP4 sources; an MPEG-TS relay leaves this empty. The playlist
  // builder reads it to place #EXT-X-MAP references, and the prune path reads it to decide which initializations are still needed.
  mapUris: Map<string, string>;

  // The lowest #EXT-X-VERSION the track's playlists declare, the version a window with no #EXT-X-MAP lists. It starts at the version an MPEG-TS window needs and
  // takes the placeholder's version once the relay switches from a placeholder its stream listed, so a client reloading the stream's playlist never sees the
  // playlist's version drop.
  minimumVersion: number;

  // Wall-clock timestamps as ISO strings from #EXT-X-PROGRAM-DATE-TIME. Only present for segments where the upstream manifest provides this tag.
  timestamps: Map<string, string>;

  // Total number of discontinuities observed across all segments ever stored. Used with the count of discontinuities in the current playlist window to compute the
  // #EXT-X-DISCONTINUITY-SEQUENCE header value.
  totalDiscontinuities: number;
}

// Proxy State Types.

/**
 * Segment fetch error tracker with labels for log and error messages. Video and audio segment fetch paths each keep their own tracker, so each track has its
 * own consecutive-failure count against the shared MAX_SEGMENT_FAILURES threshold.
 */
interface SegmentFetchTracker {

  consecutiveFailures: number;
  debugLabel: string;
  label: string;
}

/**
 * Core proxy lifecycle state. Controls whether the proxy is running, tracks readiness signaling, and manages poll timing.
 */
interface ProxyLifecycleState {

  /* Cancels every fetch the proxy still has open - segments, initialization segments, and decryption keys - the moment the proxy stops or escalates. The scope
   * is the proxy and deliberately not the stream: a fallback to screen capture tears the proxy down while the stream continues, so a stream-scoped controller
   * would either outlive the fetches that must end here or cancel work the stream still needs. Both paths that abort it are terminal, so it is never re-armed.
   */
  abortController: AbortController;
  errorThresholdReached: boolean;
  firstPollComplete: boolean;
  manifestBackoffMs: number;

  /* The refresh attempt currently in flight, or null when none is. Both refresh triggers - the proactive timer and the monitor's failure recovery - reach the
   * same proxy, so this is where they meet: the second one to arrive awaits the promise the first one left here instead of starting a rival attempt against the
   * same page. It is set before the attempt's first suspension point and cleared when the attempt settles, whatever the outcome.
   */
  pendingRefresh: Nullable<Promise<boolean>>;

  readinessSignaled: boolean;

  // Consecutive failed refreshes since the last successful one. It paces the retry backoff, so a stream whose service is briefly unreachable retries promptly
  // while one whose tokens are genuinely dead backs off instead of hammering.
  refreshFailureCount: number;

  stopped: boolean;
  tokenRefreshTimer: Nullable<Disposable>;
}

/**
 * Video segment and manifest tracking state. Tracks media sequence progression, segment storage indices, failure counters, and token refresh coordination for the
 * video variant.
 */
interface VideoTrackingState {

  activeKeyUrls: Set<string>;
  consecutiveManifestFailures: number;
  fetchedSequences: Set<number>;
  highWaterSequence: number;
  initCounter: number;

  // The media sequence of the last poll, which feeds the no-new-segment line alone; a swap's baseline reads takenMediaSequence instead.
  lastMediaSequence: number;

  lastUpstreamMapUri: Nullable<string>;

  // The proxy clock's monotonic reading at the last stored segment, or null before the first.
  lastSegmentTime: Nullable<number>;
  lastTargetDuration: number;
  metadata: SegmentMetadata;
  segmentIndex: number;
  segmentTracker: SegmentFetchTracker;
  swapBaseline: Nullable<number>;
  takenMediaSequence: Nullable<number>;
  variantUrl: string;
}

/**
 * Audio segment and manifest tracking state. Mirrors the video tracking structure for streams with separate audio renditions. Includes the mutable audio variant URL
 * that changes on token refresh.
 */
interface AudioTrackingState {

  activeKeyUrls: Set<string>;
  consecutiveManifestFailures: number;
  fetchedSequences: Set<number>;
  highWaterSequence: number;
  initCounter: number;
  lastTargetDuration: number;
  lastUpstreamMapUri: Nullable<string>;
  metadata: SegmentMetadata;
  segmentIndex: number;
  segmentTracker: SegmentFetchTracker;
  swapBaseline: Nullable<number>;
  takenMediaSequence: Nullable<number>;
  variantUrl: Nullable<string>;
}

/**
 * The per-track state the initialization fetch reads and advances - the structural subset the video and audio tracking states share. Naming it separately lets
 * one helper serve both loops without either track's full shape leaking into a function that only does initialization bookkeeping.
 */
interface InitTrackingState {

  initCounter: number;
  lastUpstreamMapUri: Nullable<string>;
  segmentTracker: SegmentFetchTracker;
}

/**
 * Composite playlist discontinuity tracking state. Independent source of truth for DISCONTINUITY-SEQUENCE computation in composite playlists that stitch fMP4 preroll
 * entries with an fMP4 relay's real entries.
 */
interface CompositePlaylistState {

  baseOffset: number;
  discontinuities: Set<string>;
  seeded: boolean;
}

/**
 * Cumulative statistics tracked by the proxy for health reporting and the termination summary.
 */
interface ProxyStatsState {

  totalFetchErrors: number;
  totalSegmentsFetched: number;
  totalTokenRefreshes: number;
}

/**
 * Shared context passed from the closure to extracted module-level functions. Bundles references that don't change over the proxy's lifetime (channelName, streamId,
 * onError callback) alongside shared mutable state objects (lifecycle, stats) that extracted functions need to read and write.
 */
interface ProxyContext {

  channelName: string;

  // The clock the relay's segment-store calls take their instant from, so a store the relay drives stamps on the proxy's own time source rather than the store's
  // default reading.
  readonly clock: Clock;

  lifecycle: ProxyLifecycleState;
  onError: (error: string) => void;
  stats: ProxyStatsState;
  streamId: number;
}

/**
 * Callback type for the segment fetch function passed to extracted module-level functions. Wraps the closure-bound fetchTrackedSegment that handles HTTP fetch,
 * AES-128 decryption, and error tracking.
 */
type SegmentFetchFn = (tracker: SegmentFetchTracker, url: string, sequence: number, ivHex: Nullable<string>,
  segKeyUrl: Nullable<string>) => Promise<Nullable<Buffer>>;

/**
 * Callback the prefetch scheduler uses to start one segment's byte fetch. It is distinct from SegmentFetchFn in both job and shape: this one carries the
 * accounting-free core, because the pipeline applies failure accounting when a segment commits rather than when its bytes arrive, and it takes the parsed
 * segment whole rather than the positional values the tracked wrapper spreads.
 */
type SegmentPrefetchFn = (segment: ParsedSegment) => Promise<Nullable<Buffer>>;

/**
 * The settled result of one segment byte-fetch, as a discriminated union of what the fetch core can actually produce: the data, the core's untyped null failure
 * (an HTTP error or an unusable key, neither of which carries a status back to its caller), a thrown failure (a network error or the per-fetch timeout), and a
 * cancellation. Cancellation is its own case rather than a kind of failure, because the proxy cancels its own fetches at teardown and at escalation, and
 * counting those against the failure thresholds would report fetches the stop itself ended as fetches the CDN failed.
 */
type SegmentFetchOutcome = { data: Buffer; status: "success" } | { error: unknown; status: "failed-thrown" } | { status: "abort" } |
  { status: "failed-null" };

/**
 * The per-track state the segment pipeline reads and advances - the structural subset the video and audio tracking states share, extending the initialization
 * bookkeeping the init fetch already names. Naming it separately lets one pipeline serve both loops without either track's full shape leaking into a function
 * that only fetches, names, and stores.
 */
interface PipelineTrackingState extends InitTrackingState {

  fetchedSequences: Set<number>;
  highWaterSequence: number;
  metadata: SegmentMetadata;
  segmentIndex: number;
}

/**
 * The per-track state segment selection reads and advances - the structural subset the video and audio tracking states share, beside the pipeline's. Naming it
 * separately lets one selection serve every track's loop, so no track drifts from another on how a poll reads its window across a variant swap.
 */
interface SelectionTrackingState extends Pick<PipelineTrackingState, "fetchedSequences" | "highWaterSequence" | "segmentTracker"> {

  // The media sequence of the track's last non-empty take at the moment its variant URL was swapped, or null when no swap awaits its first non-empty take. It is
  // the window a swap's timeline check tests the new session against.
  swapBaseline: Nullable<number>;

  // The media sequence of the track's last non-empty take, or null before its first. No empty take moves it, so a swap that follows a frozen stretch still
  // records the window from before the freeze.
  takenMediaSequence: Nullable<number>;
}

/**
 * What one poll's selection decided: the segments to fetch, and the high-water mark a timeline reset discarded, or null when the take kept the timeline. The
 * discarded mark is reported rather than logged so each track's caller keeps its own reset line.
 */
interface SegmentSelection {

  readonly resetFrom: Nullable<number>;
  readonly segments: ParsedSegment[];
}

/**
 * A segment that has just been stored, handed to the track's afterCommit hook. The stored-segment count is sampled before the store, so a hook can tell a
 * window that grew from one that rotated its oldest entry out.
 */
interface SegmentCommit {

  byteLength: number;
  filename: string;
  storedBefore: number;
}

/**
 * One track's binding of the segment pipeline: how it fetches, how it stores, how it names, and where its bookkeeping lives. Built once per track at the
 * proxy's composition root, which is what keeps the pipeline itself free of any branch on track identity - everything that differs between the two tracks is
 * data here. The video track supplies the afterCommit hook carrying the extras only it keeps (the monitor's last-segment readings, the rotation-detect log, and
 * the first-segment timing log), and the beforeCommit hook that decides the switch from the stream's placeholder as its first segment is named and answers
 * whether that segment opens a discontinuity; the audio track omits them.
 */
interface SegmentPipelineTrack {

  afterCommit?: (commit: SegmentCommit) => void;
  beforeCommit?: () => boolean;
  countStored: (streamId: number) => number;
  fetchInit: SegmentFetchFn;
  fetchSegment: SegmentPrefetchFn;
  filenamePrefix: string;
  initTrack: InitSegmentTrack;
  store: (streamId: number, filename: string, data: Buffer) => void;
  tracking: PipelineTrackingState;
}

/**
 * Options for building a composite playlist with fMP4 preroll entries and an fMP4 relay's real entries.
 */
interface CompositePlaylistOptions {

  composite: CompositePlaylistState;
  prerollBaseUrl: string;
  prerollSegmentCount: number;
  prerollVariant: PrerollVariantKey;
  segmentEntries: string[];
  segmentIndex: number;
  targetDuration: number;
  videoMetadata: SegmentMetadata;
}

// Manifest Parsing Helpers.

/**
 * Parses a variant manifest into its metadata and segment list. Handles #EXT-X-MEDIA-SEQUENCE, #EXT-X-TARGETDURATION, #EXT-X-KEY (AES-128 with key rotation),
 * #EXT-X-DISCONTINUITY, #EXT-X-PROGRAM-DATE-TIME, #EXT-X-CUE-OUT, #EXT-X-CUE-OUT-CONT, #EXT-X-CUE-IN, and #EXTINF + segment URL pairs. Key/IV state and metadata
 * flags are tracked per-segment so key rotation and discontinuities within a single manifest are handled correctly.
 *
 * @param body - The variant manifest text content.
 * @param baseUrl - Base URL for resolving relative segment and key URLs.
 * @returns Parsed metadata and segment list.
 */
function parseVariantManifest(body: string, baseUrl: string): ManifestParseResult {

  const lines = body.split("\n");

  // Parse header tags: #EXT-X-MEDIA-SEQUENCE and #EXT-X-TARGETDURATION. The upstream #EXT-X-DISCONTINUITY-SEQUENCE is intentionally ignored - the proxy computes its
  // own value from its local sliding window, which differs from the upstream's window size and rotation rate.
  let mediaSequence = 0;
  let targetDuration = 6;

  for(const line of lines) {

    const trimmed = line.trim();

    if(trimmed.startsWith("#EXT-X-MEDIA-SEQUENCE:")) {

      mediaSequence = Number(trimmed.split(":")[1]);
    } else if(trimmed.startsWith("#EXT-X-TARGETDURATION:")) {

      targetDuration = Number(trimmed.split(":")[1]);
    }
  }

  // Parse segments: each #EXTINF line is followed by the segment URL. Per the HLS spec, each #EXT-X-KEY applies to all subsequent segments until the next
  // #EXT-X-KEY tag. We track the current key URL and IV per segment so key rotation within a single manifest is handled correctly. Metadata tags
  // (#EXT-X-DISCONTINUITY, #EXT-X-PROGRAM-DATE-TIME, #EXT-X-CUE-OUT, #EXT-X-CUE-IN, #EXT-X-CUE-OUT-CONT) are accumulated as pending flags and attached to the
  // next segment.
  const segments: ParsedSegment[] = [];
  let currentSequence = mediaSequence;
  let currentManifestKeyUrl: Nullable<string> = null;
  let currentIvHex: Nullable<string> = null;

  // The initialization segment currently in force, tracked exactly like the key above: an #EXT-X-MAP applies to every following segment until another replaces
  // it. This is per-document by design - the caller carries the cross-poll state, because a document that omits MAP entirely must leave the track's existing
  // initialization untouched rather than reset it.
  let currentMapUri: Nullable<string> = null;

  // Pending metadata flags - accumulated from tags between segments and attached to the next #EXTINF.
  let pendingCueIn = false;
  let pendingCueOut: Nullable<string> = null;
  let pendingCueOutCont: Nullable<string> = null;
  let pendingDiscontinuity = false;
  let pendingProgramDateTime: Nullable<string> = null;

  for(let i = 0; i < lines.length; i++) {

    const trimmed = lines[i]?.trim() ?? "";

    if(trimmed.startsWith("#EXT-X-KEY:")) {

      const method = /METHOD=([A-Za-z0-9-]+)/.exec(trimmed)?.[1]?.toUpperCase() ?? "NONE";

      if(method === "AES-128") {

        const uri = /URI="([^"]+)"/.exec(trimmed)?.[1];

        if(uri) {

          currentManifestKeyUrl = resolveUrl(uri, baseUrl);
        }

        // A quoted attribute value - most often the URI - may legally contain commas and arbitrary text, including a literal "IV=" sequence, so no attribute regex
        // may scan across one. We blank every quoted span to an empty "" before scanning for the IV attribute, while the URI extraction above still reads the
        // original line. The [:,] boundary ties IV= to the start of an attribute, right after the tag colon or a separating comma, so a coincidental attribute-name
        // suffix such as FOOIV= cannot match, and the \s* tolerates the whitespace-after-comma layout some services emit. The capture takes the raw attribute value
        // and defers every format judgment - the 0x or 0X prefix and the 32-hex length - to parseExplicitIv, the single owner of IV format rules.
        const attributeResidue = trimmed.replace(/"[^"]*"/g, "\"\"");

        currentIvHex = /[:,]\s*IV=([^,\s]+)/.exec(attributeResidue)?.[1] ?? null;
      } else if(method === "NONE") {

        currentManifestKeyUrl = null;
        currentIvHex = null;
      }

      continue;
    }

    if(trimmed.startsWith("#EXT-X-MAP:")) {

      // The URI attribute is extracted with the same quoted-attribute pattern the key handler uses. A MAP tag without a parseable URI leaves the current
      // initialization in force rather than clearing it, matching how the key handler treats a URI-less AES-128 tag.
      const uri = /URI="([^"]+)"/.exec(trimmed)?.[1];

      if(uri) {

        currentMapUri = resolveUrl(uri, baseUrl);
      }

      continue;
    }

    if(trimmed === "#EXT-X-DISCONTINUITY") {

      pendingDiscontinuity = true;

      continue;
    }

    if(trimmed.startsWith("#EXT-X-PROGRAM-DATE-TIME:")) {

      pendingProgramDateTime = trimmed.slice(25);

      continue;
    }

    if(trimmed.startsWith("#EXT-X-CUE-OUT-CONT:")) {

      pendingCueOutCont = trimmed.slice(20);

      continue;
    }

    if(trimmed.startsWith("#EXT-X-CUE-OUT:")) {

      pendingCueOut = trimmed.slice(15);

      continue;
    }

    if(trimmed === "#EXT-X-CUE-OUT") {

      pendingCueOut = "";

      continue;
    }

    if(trimmed === "#EXT-X-CUE-IN") {

      pendingCueIn = true;

      continue;
    }

    if(!trimmed.startsWith("#EXTINF:")) {

      continue;
    }

    const duration = Number(trimmed.slice(8).split(",")[0] ?? 0);
    const segUrl = lines[i + 1]?.trim() ?? "";

    if(!segUrl || segUrl.startsWith("#")) {

      currentSequence++;

      continue;
    }

    segments.push({

      cueIn: pendingCueIn,
      cueOut: pendingCueOut,
      cueOutCont: pendingCueOutCont,
      discontinuity: pendingDiscontinuity,
      duration,
      ivHex: currentIvHex,
      keyUrl: currentManifestKeyUrl,
      mapUri: currentMapUri,
      programDateTime: pendingProgramDateTime,
      sequence: currentSequence,
      url: resolveUrl(segUrl, baseUrl)
    });

    // Reset pending flags after attaching them to a segment.
    pendingCueIn = false;
    pendingCueOut = null;
    pendingCueOutCont = null;
    pendingDiscontinuity = false;
    pendingProgramDateTime = null;
    currentSequence++;
  }

  return { mediaSequence, segments, targetDuration };
}

/**
 * Builds a variant playlist string from stored segment filenames and their associated metadata. Emits #EXT-X-DISCONTINUITY, #EXT-X-DISCONTINUITY-SEQUENCE,
 * #EXT-X-PROGRAM-DATE-TIME, #EXT-X-CUE-OUT, #EXT-X-CUE-OUT-CONT, and #EXT-X-CUE-IN tags to faithfully represent upstream ad boundaries and PTS resets.
 *
 * @param segmentEntries - Ordered list of segment filenames from the segment Map.
 * @param metadata - Per-segment metadata (durations, timestamps, discontinuities, cue markers).
 * @param prefix - Filename prefix for extracting the sequence index (e.g., "segment" or "audio").
 * @param targetDuration - #EXT-X-TARGETDURATION value.
 * @returns The formatted m3u8 playlist string.
 */
function buildVariantPlaylist(segmentEntries: string[], metadata: SegmentMetadata, prefix: string, targetDuration: number): string {

  // Compute MEDIA-SEQUENCE from the first filename in the window. The filename encodes the local segment index between the prefix and the extension (e.g.,
  // "segment5.ts" or "segment5.m4s" -> 5). The index is read by slicing to the final dot rather than stripping a specific extension, so the derivation holds for
  // every container the relay names - stripping a hardcoded ".ts" would leave "5.m4s" and yield NaN for an fMP4 source.
  let mediaSequence = 0;

  const firstEntry = segmentEntries[0];

  if(firstEntry) {

    mediaSequence = Number(firstEntry.slice(prefix.length, firstEntry.lastIndexOf(".")));
  }

  // Compute DISCONTINUITY-SEQUENCE: total discontinuities ever observed minus those still visible in the current window. Only provided when > 0 to keep playlists
  // clean for streams that never have discontinuities.
  let windowDiscontinuities = 0;

  for(const filename of segmentEntries) {

    if(metadata.discontinuities.has(filename)) {

      windowDiscontinuities++;
    }
  }

  const discSeq = metadata.totalDiscontinuities - windowDiscontinuities;
  const discontinuitySequence = (discSeq > 0) ? discSeq : undefined;

  const entries = segmentEntries.map((filename) => buildEntryFromMetadata(filename, metadata, targetDuration));

  // Place the MAP references through the shared chokepoint. Version 7 is required whenever a MAP appears anywhere in the window - as the opening reference or as
  // a mid-window transition - because EXT-X-MAP is a version 6+ tag; an MPEG-TS window has neither and declares the track's minimum version.
  const initialMapUri = annotateMapTransitions(entries, metadata);
  const hasTransition = entries.some((entry) => entry.mapUri !== undefined);
  const version = ((initialMapUri !== null) || hasTransition) ? 7 : metadata.minimumVersion;

  return buildPlaylist({ discontinuitySequence, initialMapUri: initialMapUri ?? undefined, mediaSequence, targetDuration, version }, entries);
}

/**
 * Creates an empty SegmentMetadata instance with fresh Maps, a zeroed discontinuity counter, and the version an MPEG-TS window needs as its minimum.
 * @returns A new SegmentMetadata instance.
 */
function createSegmentMetadata(): SegmentMetadata {

  return {

    cueIns: new Map<string, boolean>(),
    cueOutConts: new Map<string, string>(),
    cueOuts: new Map<string, string>(),
    discontinuities: new Map<string, boolean>(),
    durations: new Map<string, number>(),
    mapUris: new Map<string, string>(),
    minimumVersion: 3,
    timestamps: new Map<string, string>(),
    totalDiscontinuities: 0
  };
}

/**
 * Records per-segment metadata from a parsed upstream segment into a SegmentMetadata instance. Stores duration, upstream program-date-time (when available),
 * discontinuity flag, and SCTE-35 cue markers.
 *
 * @param meta - The metadata instance to update.
 * @param filename - The local segment filename (e.g., "segment0.ts").
 * @param seg - The parsed segment with upstream metadata.
 * @param servedInitName - The served initialization segment name this segment requires, or null for a self-describing MPEG-TS segment.
 */
function storeSegmentMetadata(meta: SegmentMetadata, filename: string, seg: ParsedSegment, servedInitName: Nullable<string> = null): void {

  meta.durations.set(filename, seg.duration);

  if(servedInitName !== null) {

    meta.mapUris.set(filename, servedInitName);
  }

  if(seg.programDateTime) {

    meta.timestamps.set(filename, seg.programDateTime);
  }

  if(seg.discontinuity) {

    meta.discontinuities.set(filename, true);
    meta.totalDiscontinuities++;
  }

  if(seg.cueIn) {

    meta.cueIns.set(filename, true);
  }

  if(seg.cueOut !== null) {

    meta.cueOuts.set(filename, seg.cueOut);
  }

  if(seg.cueOutCont !== null) {

    meta.cueOutConts.set(filename, seg.cueOutCont);
  }
}

/**
 * Builds a PlaylistSegmentEntry from a segment's metadata. Translates the per-segment Maps (durations, timestamps, discontinuities, cue markers) into the shared entry
 * type used by the playlist builder. Used by both buildVariantPlaylist() and buildCompositePlaylist() to avoid duplicating the field-by-field metadata lookup.
 *
 * @param filename - The segment filename (e.g., "segment5.ts").
 * @param metadata - The metadata instance to read from.
 * @param defaultDuration - Fallback duration when the metadata Map has no entry for this filename.
 * @returns A PlaylistSegmentEntry with all applicable metadata fields set.
 */
function buildEntryFromMetadata(filename: string, metadata: SegmentMetadata, defaultDuration: number): PlaylistSegmentEntry {

  const entry: PlaylistSegmentEntry = {

    duration: metadata.durations.get(filename) ?? defaultDuration,
    url: filename
  };

  if(metadata.discontinuities.has(filename)) {

    entry.discontinuity = true;
  }

  const timestamp = metadata.timestamps.get(filename);

  if(timestamp) {

    entry.programDateTime = timestamp;
  }

  if(metadata.cueIns.has(filename)) {

    entry.cueIn = true;
  }

  const cueOut = metadata.cueOuts.get(filename);

  if(cueOut !== undefined) {

    entry.cueOut = cueOut;
  }

  const cueOutCont = metadata.cueOutConts.get(filename);

  if(cueOutCont !== undefined) {

    entry.cueOutCont = cueOutCont;
  }

  return entry;
}

/**
 * Places #EXT-X-MAP transition markers across a window of playlist entries and reports the initialization segment the window opens with. Every playlist the
 * relay emits routes its MAP placement through here, so the variant and composite builders cannot drift on where a MAP belongs.
 *
 * An entry carries its own filename as its url, so the metadata lookup needs no parallel array. Only transitions are marked: the first entry's initialization
 * becomes the window-level reference the caller emits as initialMapUri, and thereafter an entry gets a per-entry mapUri only when its initialization differs
 * from its predecessor's. Stamping every entry would be legal but would defeat a client's ability to see where the codec configuration actually changes, and an
 * MPEG-TS window - where no entry has an initialization at all - correctly produces neither.
 *
 * @param entries - The window's playlist entries, mutated in place to carry transition markers.
 * @param metadata - The metadata instance holding each stored segment's served initialization name.
 * @returns The initialization segment the window opens with, or null when the window's first entry needs none.
 */
function annotateMapTransitions(entries: PlaylistSegmentEntry[], metadata: SegmentMetadata): Nullable<string> {

  let previousInit: Nullable<string> = null;
  let initialMapUri: Nullable<string> = null;

  for(const [ index, entry ] of entries.entries()) {

    const servedInit = metadata.mapUris.get(entry.url) ?? null;

    if(index === 0) {

      initialMapUri = servedInit;
    } else if((servedInit !== null) && (servedInit !== previousInit)) {

      entry.mapUri = servedInit;
    }

    previousInit = servedInit;
  }

  return initialMapUri;
}

/**
 * Replaces the contents of a key-URL Set with the distinct AES-128 key URLs referenced by the segments of a freshly-parsed manifest. The Set is rebuilt from
 * scratch on each poll so it always reflects exactly the keys the current manifest window references - never a stale accumulation. The video and audio paths each
 * own one such Set; their union is the live working set the per-URL key cache prunes against at the end of each poll cycle, which bounds the cache to the keys the
 * stream is actually using rather than every key it has ever rotated through.
 *
 * @param target - The Set to rebuild in place.
 * @param segments - The parsed segments whose key URLs (when present) define the new active set.
 */
function refreshActiveKeyUrls(target: Set<string>, segments: ParsedSegment[]): void {

  target.clear();

  for(const seg of segments) {

    if(seg.keyUrl !== null) {

      target.add(seg.keyUrl);
    }
  }
}

/**
 * Evicts decryption keys whose URL is not in the active working set, mutating the cache in place. The cache is keyed by URL because each token rotation can
 * reference a different key URL; without this prune, the cache accumulates one dead entry per rotation indefinitely. The active set is the union of the URLs the
 * current video and audio manifests reference, so keys still in use survive while keys that rotated out of both manifests are released. Returns the number of
 * entries evicted so the caller can decide whether to log. Extracted as a pure module-level function (no closure capture) so the eviction rule is unit-testable
 * in isolation from the polling loop.
 *
 * @param keysByUrl - The per-URL key cache to prune in place.
 * @param activeKeyUrls - The union of key URLs referenced by the current video and audio manifests.
 * @returns The number of cache entries evicted.
 */
export function pruneKeyCache(keysByUrl: Map<string, Buffer>, activeKeyUrls: ReadonlySet<string>): number {

  let evicted = 0;

  for(const cachedKeyUrl of keysByUrl.keys()) {

    if(!activeKeyUrls.has(cachedKeyUrl)) {

      keysByUrl.delete(cachedKeyUrl);
      evicted++;
    }
  }

  return evicted;
}

/**
 * Fetches, identifies, and stores the initialization segment a track has just transitioned to. Both the video and audio loops call this, so init handling has one
 * implementation regardless of track.
 *
 * The fetch goes through the caller's tracked-fetch function with a null key URL, which makes it a plain fetch (the decrypt path gates on the key, and the
 * sequence argument only feeds keyed-IV derivation). Reusing that machinery is deliberate: the initialization fetch inherits the timeout, the consecutive-failure
 * accounting, the reset on any success, and the existing escalation threshold, rather than introducing a second failure counter whose bound-and-reset semantics
 * would have to be re-derived.
 *
 * Identity is content-based against everything the track still holds. A service that rotates a token through its MAP URI serves identical bytes under a new URL,
 * and an ad break can alternate between two initializations; comparing bytes lets both reuse the name already being served instead of minting one whose data a
 * client has. Only genuinely new bytes take the next name.
 *
 * On failure the upstream URI is deliberately not recorded, so the next poll cycle retries it and the caller's gate keeps dependent segments out of the window
 * meanwhile. After the fetch resolves the lifecycle is re-checked: the capture fallback stops the proxy and then clears the init store, and a write landing after
 * that clear would orphan itself permanently, because init pruning only ever runs from this poll loop.
 *
 * @param options - The context, the track and its bookkeeping state, the tracked-fetch function, and the upstream MAP URI to resolve.
 */
async function resolveTrackInit(options: { ctx: ProxyContext; fetchSegment: SegmentFetchFn; mapUri: string; track: InitSegmentTrack;
  tracking: InitTrackingState; }): Promise<void> {

  const { ctx, fetchSegment, mapUri, track, tracking } = options;

  const data = await fetchSegment(tracking.segmentTracker, mapUri, 0, null, null);

  if(!data) {

    LOG.debug("native:proxy", "Initialization segment fetch failed for %s (%s track, %s).", ctx.channelName, track, mapUri.slice(0, 80));

    return;
  }

  if(ctx.lifecycle.stopped) {

    return;
  }

  const existingName = findNamedInitSegment(ctx.streamId, track, data);
  let servedName = existingName;

  if(servedName === undefined) {

    servedName = ((track === "video") ? "init-v" : "init-a") + String(tracking.initCounter) + ".mp4";
    tracking.initCounter++;
  }

  storeNamedInitSegment(ctx.streamId, track, servedName, data, ctx.clock.monotonic());
  tracking.lastUpstreamMapUri = mapUri;

  LOG.debug("native:proxy", "Initialization segment %s for %s (%s track, %s bytes, %s).", (existingName === undefined) ? "stored as " + servedName :
    "reused as " + servedName, ctx.channelName, track, data.length, mapUri.slice(0, 80));
}

/**
 * Prunes stale entries from a SegmentMetadata instance. Removes entries for segments that are no longer in the active segment set (evicted from the sliding window).
 * This prevents unbounded growth over hours of streaming.
 *
 * @param meta - The metadata instance to prune.
 * @param activeSegments - Set of filenames currently in the segment store.
 */
function pruneMetadata(meta: SegmentMetadata, activeSegments: Set<string>): void {

  for(const key of meta.durations.keys()) {

    if(!activeSegments.has(key)) {

      meta.cueIns.delete(key);
      meta.cueOutConts.delete(key);
      meta.cueOuts.delete(key);
      meta.discontinuities.delete(key);
      meta.durations.delete(key);
      meta.mapUris.delete(key);
      meta.timestamps.delete(key);
    }
  }
}

/**
 * Releases a track's initialization segments that nothing in its playlist window still references. The retain set is every initialization named by a stored
 * segment plus the track's current one, so an initialization outlives its own transition exactly as long as a segment that needs it remains fetchable, and no
 * longer. Pruning per track keeps the two tracks' lifetimes independent.
 *
 * @param streamId - The numeric stream ID.
 * @param track - The track to prune.
 * @param metadata - The track's segment metadata, holding each stored segment's served initialization name.
 * @param windowFilenames - The segment filenames currently in the track's store.
 */
function pruneTrackInits(streamId: number, track: InitSegmentTrack, metadata: SegmentMetadata, windowFilenames: string[]): void {

  const retain = new Set<string>();

  for(const filename of windowFilenames) {

    const servedInit = metadata.mapUris.get(filename);

    if(servedInit !== undefined) {

      retain.add(servedInit);
    }
  }

  const currentName = getStream(streamId)?.hls.currentInitNames[track];

  if(currentName) {

    retain.add(currentName);
  }

  pruneNamedInitSegments(streamId, track, retain);
}

// Segment Fetch Pipeline.

/**
 * Performs the terminal transition every escalation site shares: latch the error state the monitor reads, stop the poll loop, cancel every fetch the proxy
 * still has open, and report the reason to the coordinator. Single-homed so no site can flip the flags while leaving fetches running on past the stop, and so
 * the state the monitor reads has exactly one writer.
 *
 * @param options - The proxy context and the message the coordinator receives.
 */
function escalateProxyFailure(options: { ctx: ProxyContext; message: string }): void {

  const { ctx, message } = options;

  ctx.lifecycle.errorThresholdReached = true;
  ctx.lifecycle.stopped = true;
  ctx.lifecycle.abortController.abort();

  ctx.onError(message);
}

/**
 * Applies a settled fetch outcome to a track's failure accounting: a success clears the consecutive count, a failure raises it along with the cumulative error
 * total, and crossing MAX_SEGMENT_FAILURES escalates. A cancellation touches neither counter - the proxy cancels its own fetches at teardown and at escalation,
 * and counting those would make the termination summary report the stop's own casualties as fetches that failed. Single-homed here so the tracked fetch wrapper
 * and the commit walk apply identical accounting to identical outcomes.
 *
 * @param options - The proxy context, the settled outcome, and the track's failure tracker.
 */
function recordFetchOutcome(options: { ctx: ProxyContext; outcome: SegmentFetchOutcome; tracker: SegmentFetchTracker }): void {

  const { ctx, outcome, tracker } = options;

  if(outcome.status === "abort") {

    return;
  }

  if(outcome.status === "success") {

    tracker.consecutiveFailures = 0;

    return;
  }

  // A thrown failure carries a cause worth narrating; the core's null failure has already logged whatever it knew at the point it gave up.
  if(outcome.status === "failed-thrown") {

    LOG.debug("native:proxy", "%s fetch failed for %s: %s.", tracker.debugLabel, ctx.channelName, String(outcome.error));
  }

  tracker.consecutiveFailures++;
  ctx.stats.totalFetchErrors++;

  if(tracker.consecutiveFailures >= MAX_SEGMENT_FAILURES) {

    const detail = (outcome.status === "failed-thrown") ? " fetch error: " + String(outcome.error) :
      " fetch failed " + String(tracker.consecutiveFailures) + " times";

    escalateProxyFailure({ ctx, message: tracker.label + detail });
  }
}

/**
 * Starts one fetch and settles with its outcome, never rejecting. The cancellation signal's own state is the first thing read at settlement: when the proxy has
 * aborted, the outcome is a cancellation whatever shape the settlement took, because a cancelled key fetch surfaces as a resolved null rather than as a
 * rejection and the signal is the one place cancellation is unambiguous. With the signal unaborted, shape decides: a rejection is a failure, which is how a
 * per-fetch timeout keeps counting as one, and a null return is the core's untyped failure. Every fetch the proxy starts settles through here, so no bare core
 * promise is left for the process-level rejection handler to catch.
 *
 * @param options - The fetch to start and the proxy's cancellation signal.
 * @returns The settled outcome.
 */
async function captureFetchOutcome(options: { fetchSegment: () => Promise<Nullable<Buffer>>; signal: AbortSignal }): Promise<SegmentFetchOutcome> {

  const { fetchSegment, signal } = options;

  try {

    const data = await fetchSegment();

    if(signal.aborted) {

      return { status: "abort" };
    }

    return data ? { data, status: "success" } : { status: "failed-null" };
  } catch(error) {

    return signal.aborted ? { status: "abort" } : { error, status: "failed-thrown" };
  }
}

/**
 * Reports whether a track's manifest body answers a URL the track no longer polls, writing the discard line when it does. A refresh can swap the track's variant
 * URL while a poll's fetch is in flight, and the body that arrives then belongs to the session the swap retired: read against the swapped track, a window the
 * retired edge kept serving would settle the swap's timeline check with a take from the wrong session. So such a body is discarded untouched, and the next poll
 * reads the URL the refresh bound.
 *
 * @param options - The channel name for the line, the URL the poll fetched, the URL the track polls, and the track the line names.
 * @returns True when the body must be discarded.
 */
function isManifestRetired(options: { channelName: string; current: Nullable<string>; polled: string; track: InitSegmentTrack }): boolean {

  const { channelName, current, polled, track } = options;

  if(current === polled) {

    return false;
  }

  LOG.debug("native:proxy", "Discarded the %s manifest for %s because a refresh swapped its variant URL during the fetch.", track, channelName);

  return true;
}

/**
 * Selects the segments one poll fetches for a track. The first take, with no high-water mark yet, fills the playlist window from the manifest's tail. Every
 * later take is the segments above the mark that have not been fetched, which filters out backfill from interleaved ad-insertion windows - segments new to the
 * fetched set but numbered below what was already served, whose replay would put a timestamp discontinuity in front of the client.
 *
 * A swap of the track's variant URL records its baseline, the media sequence of the track's last non-empty take, and the first non-empty take afterwards settles
 * it. A refresh can land the relay on a new CDN session that numbers its segments from zero again, and only that is reset: an empty take whose whole window
 * lies below the baseline clears the mark and the fetched set and takes the tail. A window that merely trails the previous one - an edge one segment behind,
 * whose media sequence and tail each sit one below the previous window's - is held instead, because no live edge lags below where the last take's window began. Since no
 * empty take moves the baseline's source, a swap after a frozen stretch tests the new window against the window from before the freeze, and recovers an old
 * session's renumbering. A restart inside a session younger than its upstream window is not reset, and the monitor's ladder answers it.
 *
 * An empty take also clears the track's segment-failure count: a poll with nothing to fetch has nothing failing, and a count left standing would hold the
 * monitor on its fetch-errors reading of a relay that has frozen, where its staleness reading sends the stream to a page reload.
 *
 * @param tracking - The track's selection state, advanced in place.
 * @param parsed - The poll's parsed manifest.
 * @returns The segments to fetch, with the high-water mark a reset discarded.
 */
function selectNewSegments(tracking: SelectionTrackingState, parsed: ManifestParseResult): SegmentSelection {

  const { mediaSequence, segments } = parsed;
  const firstTake = tracking.highWaterSequence === -1;
  let resetFrom: Nullable<number> = null;
  let taken = firstTake ? segments.slice(-CONFIG.hls.maxSegments) :
    segments.filter((segment) => (segment.sequence > tracking.highWaterSequence) && !tracking.fetchedSequences.has(segment.sequence));

  if(taken.length === 0) {

    tracking.segmentTracker.consecutiveFailures = 0;
  }

  const lastSequence = segments.at(-1)?.sequence;

  if(firstTake || (taken.length > 0)) {

    tracking.swapBaseline = null;
  } else if((tracking.swapBaseline !== null) && (lastSequence !== undefined) && (tracking.swapBaseline > lastSequence)) {

    resetFrom = tracking.highWaterSequence;
    tracking.highWaterSequence = -1;
    tracking.swapBaseline = null;
    tracking.fetchedSequences.clear();
    taken = segments.slice(-CONFIG.hls.maxSegments);
  }

  if(taken.length > 0) {

    tracking.takenMediaSequence = mediaSequence;
  }

  return { resetFrom, segments: taken };
}

/**
 * Fetches a poll cycle's new segments and commits them in broadcast order. The walk over the batch is the ordered one the relay performs for every track: the
 * initialization attempt at its transition, the unadopted skip, the container-true naming, the metadata, and the accounting all happen at the same points
 * against the same state. What the scheduler adds is where the bytes come from - it runs ahead of the walk and keeps up to PARALLEL_SEGMENT_FETCHES byte-fetches
 * open for the track, so the walk consumes results that are already settled or already downloading instead of opening each connection when it arrives. Download
 * throughput therefore scales with the window while the served window still advances one segment at a time, in upstream order.
 *
 * A slot is occupied from the moment a fetch starts until the item that owns it has committed: the window is topped up only at the head of an iteration, which
 * is after the previous item's store. Segments at or beyond an initialization transition the track has not adopted are never prefetched - the walk's own inline
 * attempt is what decides whether they are fetchable at all, and starting them early would spend connections on bytes the adoption outcome can make unusable.
 *
 * @param options - The proxy context, the cycle's new segments in upstream order, and the track's pipeline binding.
 * @returns True if at least one segment was stored.
 */
async function runSegmentPipeline(options: { ctx: ProxyContext; segments: ParsedSegment[]; track: SegmentPipelineTrack }): Promise<boolean> {

  const { ctx, segments, track } = options;
  const { lifecycle } = ctx;
  const tracking = track.tracking;
  const inFlight = new Map<number, Promise<SegmentFetchOutcome>>();

  // The next batch item the scheduler may start. It advances as fetches begin, and the walk carries it past any item it skips, so a batch that returns to the
  // adopted initialization after an unresolved transition still prefetches its remainder.
  let dispatchIndex = 0;

  // At most one initialization fetch per track per poll cycle. A function-scoped local is the whole mechanism: it cannot outlive the cycle, cannot be
  // forgotten, and cannot be shared with the other track, whose own pipeline call declares its own. One failing upstream initialization therefore costs one
  // fetch timeout per cycle rather than one per dependent segment.
  let initAttempted = false;
  let storedAny = false;

  /* Tops the window up to PARALLEL_SEGMENT_FETCHES open fetches, each started against the proxy's cancellation signal and wrapped so it settles rather than
   * rejects. Eligibility is read against the walk's adoption state as it stands at this moment, so the scheduler stops at the first segment declaring an
   * initialization the track has not adopted and resumes from there once the walk's inline attempt has settled that transition.
   */
  const fillWindow = (): void => {

    while((inFlight.size < PARALLEL_SEGMENT_FETCHES) && (dispatchIndex < segments.length) && !lifecycle.stopped) {

      const segment = segments[dispatchIndex];

      if(!segment || ((segment.mapUri !== null) && (segment.mapUri !== tracking.lastUpstreamMapUri))) {

        return;
      }

      inFlight.set(dispatchIndex, captureFetchOutcome({ fetchSegment: () => track.fetchSegment(segment), signal: lifecycle.abortController.signal }));
      dispatchIndex++;
    }
  };

  for(const [ index, segment ] of segments.entries()) {

    if(lifecycle.stopped) {

      break;
    }

    // Resolve this segment's initialization before its name is chosen, so the first segment of a fresh tune is named from the initialization its own document
    // established rather than transiently mislabeled.
    if((segment.mapUri !== null) && (segment.mapUri !== tracking.lastUpstreamMapUri) && !initAttempted) {

      initAttempted = true;

      // The attempt is sequential by contract: its outcome decides whether the rest of the batch is fetchable at all, so the walk holds here rather than
      // running ahead of an adoption that has not happened.
      // eslint-disable-next-line no-await-in-loop
      await resolveTrackInit({ ctx, fetchSegment: track.fetchInit, mapUri: segment.mapUri, track: track.initTrack, tracking });
    }

    /* Store only segments whose initialization is resolved. A segment declaring a MAP the track has not adopted is skipped whether this cycle's attempt at that
     * URI failed or the cycle's one attempt went to a different transition earlier in the window. Naming never falls back to the track's current initialization
     * for a segment whose own transition is unresolved, so a second distinct transition in one batch cannot be mislabeled with the first one's initialization.
     * The cost is bounded: each additional distinct transition in a batch resolves one cycle later.
     */
    if((segment.mapUri !== null) && (segment.mapUri !== tracking.lastUpstreamMapUri)) {

      // Carry the scheduler past an item that will not be fetched at all, so a later segment back under the adopted initialization is still prefetched.
      dispatchIndex = index + 1;

      continue;
    }

    fillWindow();

    const pending = inFlight.get(index);

    if(!pending) {

      // The window declines to start a fetch once the proxy is stopping, which is the only way the walk reaches an item with nothing open for it.
      break;
    }

    // Commits are sequential by contract - the served window advances one segment at a time, in upstream order - while the fetches the scheduler started ahead
    // of this point keep running concurrently. Waiting here is what the commit ordering costs, and it costs nothing in download time.
    // eslint-disable-next-line no-await-in-loop
    const outcome = await pending;

    inFlight.delete(index);

    // Every outcome the walk consumes goes through the one accounting helper, cancellations included - it is the helper that decides a cancellation counts as
    // neither a success nor a failure, and that decision is made in exactly one place.
    recordFetchOutcome({ ctx, outcome, tracker: tracking.segmentTracker });

    if(outcome.status === "abort") {

      // Only teardown and escalation cancel, and both have already stopped the loop, so the rest of the batch goes with this item.
      break;
    }

    if(outcome.status !== "success") {

      continue;
    }

    // A track that switches from the stream's placeholder decides it as this segment is named, and answers whether the segment opens a discontinuity.
    const opensDiscontinuity = track.beforeCommit?.() ?? false;

    // Name by container. A track holding an initialization is fMP4 and its fragments are .m4s; a track with none is MPEG-TS and keeps .ts.
    const servedInit = getStream(ctx.streamId)?.hls.currentInitNames[track.initTrack] ?? null;
    const filename = track.filenamePrefix + String(tracking.segmentIndex) + ((servedInit !== null) ? ".m4s" : ".ts");
    const storedBefore = track.countStored(ctx.streamId);

    track.store(ctx.streamId, filename, outcome.data);
    tracking.fetchedSequences.add(segment.sequence);
    tracking.highWaterSequence = Math.max(tracking.highWaterSequence, segment.sequence);
    storeSegmentMetadata(tracking.metadata, filename, opensDiscontinuity ? { ...segment, discontinuity: true } : segment, servedInit);
    storedAny = true;

    tracking.segmentIndex++;
    ctx.stats.totalSegmentsFetched++;

    track.afterCommit?.({ byteLength: outcome.data.length, filename, storedBefore });

    LOG.debug("native:proxy", "Stored %s (%s bytes, seq %s) for %s.", filename, outcome.data.length, segment.sequence, ctx.channelName);
  }

  return storedAny;
}

// Audio Stream Handler.

/**
 * Polls the audio variant manifest and fetches new audio segments. Combines the audio manifest poll and segment processing into a single entry point that mirrors the
 * video path. Only called for streams with separate audio renditions.
 *
 * @param ctx - Shared proxy context with lifecycle state, stats, channel name, and error callback.
 * @param audio - Audio-specific tracking state (sequence tracking, metadata, failure counters).
 * @param pipeline - The audio track's pipeline binding: its fetch callbacks, store, naming, and bookkeeping.
 * @returns True if new audio segments were stored, false otherwise.
 */
async function pollAudioStream(ctx: ProxyContext, audio: AudioTrackingState, pipeline: SegmentPipelineTrack): Promise<boolean> {

  if(ctx.lifecycle.stopped || !audio.variantUrl) {

    return false;
  }

  // The URL this poll fetches and parses against, held so a body that answers it after a refresh swapped the track's URL is discarded rather than read as the
  // new session's.
  const variantUrl = audio.variantUrl;

  try {

    const bound = timeoutSignal(SEGMENT_FETCH_TIMEOUT, { clock: ctx.clock });

    let body: string;

    try {

      const response = await chromeFetch(variantUrl, { signal: bound.signal });

      if(!response.ok) {

        audio.consecutiveManifestFailures++;
        ctx.stats.totalFetchErrors++;

        // Classify the failure via the shared threshold helper so the audio path escalates identically to the video path: 4xx uses the base threshold, 5xx and
        // network conditions get double the attempts.
        const effectiveThreshold = manifestFailureThreshold(response.status);

        LOG.debug("native:proxy", "Audio manifest poll failed for %s: HTTP %s (%s/%s).",
          ctx.channelName, response.status, audio.consecutiveManifestFailures, effectiveThreshold);

        if(audio.consecutiveManifestFailures >= effectiveThreshold) {

          escalateProxyFailure({ ctx, message: "audio manifest poll failed " + String(audio.consecutiveManifestFailures) + " times" });
        }

        return false;
      }

      audio.consecutiveManifestFailures = 0;

      body = await response.text();
    } finally {

      // The bound covers this poll's own network wait and nothing past it: a bound is armed for exactly the wait it bounds and disposed the moment that wait
      // settles, so the audio processing below runs with no timer of this poll's left pending on the proxy's clock.
      bound.cancel();
    }

    if(isManifestRetired({ channelName: ctx.channelName, current: audio.variantUrl, polled: variantUrl, track: "audio" })) {

      return false;
    }

    return await processAudioStream(ctx, audio, body, variantUrl, pipeline);
  } catch(error) {

    // Network errors (timeouts, DNS failures, connection resets) are transient - the threshold helper returns the doubled value for a missing status, matching the
    // video catch path so audio and video escalate identically.
    audio.consecutiveManifestFailures++;
    ctx.stats.totalFetchErrors++;

    const networkThreshold = manifestFailureThreshold();

    LOG.debug("native:proxy", "Audio manifest poll failed for %s: %s (%s/%s).", ctx.channelName, formatError(error), audio.consecutiveManifestFailures,
      networkThreshold);

    if(audio.consecutiveManifestFailures >= networkThreshold) {

      escalateProxyFailure({ ctx, message: "audio manifest poll error: " + formatError(error) });
    }

    return false;
  }
}

/**
 * Parses an audio variant manifest and fetches new audio segments. Handles sequence pruning, the segment selection every track shares, and metadata storage.
 * Playlist generation is handled by the caller after both video and audio segments are stored.
 *
 * @param ctx - Shared proxy context.
 * @param audio - Audio-specific tracking state.
 * @param body - The audio variant manifest text content.
 * @param baseUrl - The audio variant URL for resolving relative segment URLs.
 * @param pipeline - The audio track's pipeline binding: its fetch callbacks, store, naming, and bookkeeping.
 * @returns True if new segments were stored, false if the media sequence hadn't advanced.
 */
async function processAudioStream(ctx: ProxyContext, audio: AudioTrackingState, body: string, baseUrl: string,
  pipeline: SegmentPipelineTrack): Promise<boolean> {

  const parsed = parseVariantManifest(body, baseUrl);
  const { mediaSequence, segments, targetDuration } = parsed;

  audio.lastTargetDuration = targetDuration;

  // Record the AES-128 key URLs the current audio manifest references so the per-URL key cache can prune against the live video+audio working set at the end of
  // this poll cycle, rather than retaining a key per rotation indefinitely.
  refreshActiveKeyUrls(audio.activeKeyUrls, segments);

  // Prune old entries from audio fetchedSequences and audio metadata on each poll cycle.
  for(const seq of audio.fetchedSequences) {

    if(seq < mediaSequence) {

      audio.fetchedSequences.delete(seq);
    }
  }

  const audioPruneStream = getStream(ctx.streamId);
  const activeAudioSegments = audioPruneStream ? new Set(audioPruneStream.hls.audioSegments.keys()) : new Set<string>();

  pruneMetadata(audio.metadata, activeAudioSegments);

  const selection = selectNewSegments(audio, parsed);

  if(selection.resetFrom !== null) {

    LOG.debug("native:proxy", "Audio sequence timeline reset detected for %s after token refresh. Resetting high-water mark from %s.",
      ctx.channelName, selection.resetFrom);
  }

  if(selection.segments.length === 0) {

    return false;
  }

  LOG.debug("native:proxy", "Fetching %s new audio segment(s) for %s (sequence %s).", selection.segments.length, ctx.channelName, mediaSequence);

  return await runSegmentPipeline({ ctx, segments: selection.segments, track: pipeline });
}

// Composite Playlist Builder.

/**
 * Builds a composite playlist with fMP4 preroll entries and an fMP4 relay's real entries. Uses the same compositor and builder as the capture path's
 * generatePlaylist(), ensuring identical windowing behavior (the MAX_PREROLL_IN_WINDOW cap in streaming/packaging/preroll.ts, progressive falloff). The DISCONTINUITY
 * tag at the preroll-to-real boundary signals the transition between two independently-initialized runs of content, which is spec-compliant per RFC 8216
 * Section 4.3.3.3, and that boundary is also where the relay's own initialization reference is re-emitted. VERSION:7 is used throughout to support EXT-X-MAP.
 * An MPEG-TS relay never reaches here, because its segments cannot follow the preroll's initialization in one window.
 *
 * @param options - Composite playlist configuration with segment data, preroll settings, and composite tracking state.
 * @returns The formatted composite m3u8 playlist string.
 */
function buildCompositePlaylist(options: CompositePlaylistOptions): string {

  const { composite, prerollBaseUrl, prerollSegmentCount, prerollVariant, segmentEntries, segmentIndex, targetDuration, videoMetadata } = options;

  // Compute the sliding window start index via the compositor. The three-way max prevents negative indices, enforces the sliding window rule, and caps preroll
  // entries at the preroll-in-window cap to force clients past preroll toward the live edge.
  const realSegmentCount = segmentEntries.length;

  const startIndex = computePrerollWindow({

    currentSegmentIndex: segmentIndex,
    maxSegments: CONFIG.hls.maxSegments,
    prerollSegmentCount,

    // The relay numbers its composite from index 0, so its preroll starts there.
    prerollStartIndex: 0,
    realSegmentCount
  });

  // Build fMP4 preroll entries for preroll indices still in the window. These reference the global /preroll/ routes with absolute URLs.
  let prerollEntries: PlaylistSegmentEntry[] = [];

  if(startIndex < prerollSegmentCount) {

    prerollEntries = buildPrerollEntries({ baseUrl: prerollBaseUrl, prerollSegmentCount, startIndex, variant: prerollVariant });
  }

  // Build the relay's real entries from the video metadata maps via the shared helper.
  const realEntries = segmentEntries.map((filename) => buildEntryFromMetadata(filename, videoMetadata, targetDuration));

  // Mark the preroll-to-real boundary on the first real entry when preroll entries are present in the window. This is a playlist-level concern (the stitching of
  // preroll before real content), not a segment-level property - so it's applied here in the composite builder rather than injected into videoMetadata at segment
  // storage time. A seed can fire after the switch, so whether preroll entries precede real content is known only as each playlist is built, and marking it here
  // avoids a stray DISCONTINUITY tag on fast streams where the composite never activates.
  const firstRealEntry = realEntries[0];

  if((prerollEntries.length > 0) && firstRealEntry) {

    firstRealEntry.discontinuity = true;
  }

  // Bootstrap the composite discontinuity tracker on the first call. This captures any upstream discontinuities that occurred before the composite path activated
  // (e.g., the proxy ran in non-composite mode while the preroll timer hadn't fired). The Map has filenames of currently-stored discontinuity segments; the counter
  // includes historical ones that pruned out of the Map. The difference becomes a fixed offset for segments we can never recover by filename.
  if(!composite.seeded) {

    for(const filename of videoMetadata.discontinuities.keys()) {

      composite.discontinuities.add(filename);
    }

    composite.baseOffset = videoMetadata.totalDiscontinuities - videoMetadata.discontinuities.size;
    composite.seeded = true;
  }

  // Compute DISCONTINUITY-SEQUENCE using the composite path's independent discontinuity tracker. For each entry with discontinuity=true (whether from upstream
  // metadata or the synthetic preroll boundary), record its URL in the Set. The Set grows monotonically - once a discontinuity is observed, it's tracked forever.
  // DISCONTINUITY-SEQUENCE = total ever observed (offset + Set size) minus those visible in the current window.
  const entries = [ ...prerollEntries, ...realEntries ];

  let windowDiscontinuities = 0;

  for(const entry of entries) {

    if(entry.discontinuity) {

      composite.discontinuities.add(entry.url);
      windowDiscontinuities++;
    }
  }

  const discSeq = (composite.baseOffset + composite.discontinuities.size) - windowDiscontinuities;
  const discontinuitySequence = (discSeq > 0) ? discSeq : undefined;

  /* Determine the MAP references. Two initialization regimes can meet in this one window: the fMP4 preroll's own init, and the fMP4 relay's own.
   *
   * The real entries are annotated through the same chokepoint the variant playlist uses, which reports the initialization the real content opens with. When
   * preroll occupies the head of the window, the window-level reference must stay the preroll init, so a non-null real-content initialization is redirected onto
   * the first real entry. A MAP holds for every entry after it until the next MAP, so the reference on the first real entry is what re-establishes codec
   * configuration for the content that follows, and the DISCONTINUITY already marked there marks the new timeline. Once preroll has fallen out of the window, the
   * real content's own initialization becomes the window-level reference directly.
   */
  const realInitialMapUri = annotateMapTransitions(realEntries, videoMetadata);
  let initialMapUri = (prerollEntries.length > 0) ? buildPrerollInitUri(prerollBaseUrl, prerollVariant) : undefined;

  if(realInitialMapUri !== null) {

    if((prerollEntries.length > 0) && firstRealEntry) {

      firstRealEntry.mapUri = realInitialMapUri;
    } else {

      initialMapUri = realInitialMapUri;
    }
  }

  return buildPlaylist({

    discontinuitySequence,
    initialMapUri,
    mediaSequence: startIndex,
    targetDuration,
    version: 7
  }, entries);
}

/**
 * Creates a native HLS proxy that polls a variant manifest, fetches segments, and generates playlists.
 *
 * @param options - Proxy configuration.
 * @returns The native proxy interface.
 */
export function createNativeProxy(options: NativeProxyOptions): NativeProxy {

  const { channelName, clock = systemClock, container, encryption, keyUrl, onError, streamId } = options;
  const hasAudio = options.audioVariantUrl !== null;

  // The key of the preroll variant the stream registered with, or null when no preroll is active. The composite playlist is built only when it is present.
  const prerollVariant = options.prerollVariant;

  /* The preroll segments real content follows, zero until the relay stores its first segment and decides the switch from the stream's looping placeholder then,
   * after the tune, the manifest probe and the relay's first poll. From the switch, real segments are numbered past the boundary whether or not the deferred
   * preroll timer has fired, and the composite playlist's preroll entries are included only once it has, by checking stream.hls.prerollStartTime at playlist
   * generation time. Only a muxed-audio relay follows the placeholder, because the preroll content is muxed video+audio and can't be split into separate
   * renditions.
   */
  const followsPreroll = (prerollVariant !== null) && !hasAudio;

  /* An MPEG-TS relay never shares a window with the placeholder, because its segments carry no initialization to follow the placeholder's fMP4 one with. It cuts
   * from a placeholder its stream seeded instead: its first segment takes the index one past the boundary, which no playlist lists, so a client's next playlist
   * skips a number, the kind of skip Channels DVR was logged restarting its reader on rather than reading on under the placeholder's initialization, and that
   * segment opens a discontinuity, the relay listing its own segments alone from then on at the placeholder's version. Its stream is seeded by then or never,
   * because its startup disarmed a seed still due before the relay started.
   */
  const cutsFromPreroll = container === "ts";

  let prerollSegmentCount = 0;

  /* Proxy state. These track segment storage, manifest polling, error thresholds, and playlist generation across the proxy's lifetime. Mutable variables are organized
   * into typed state objects by subsystem (lifecycle, video tracking, audio tracking, composite playlist, statistics) to clarify ownership and interaction boundaries.
   * The ProxyContext bundles immutable references with shared mutable state for extracted module-level functions.
   */

  // Proxy lifecycle state. Controls whether the proxy is running, tracks readiness signaling, and manages poll timing.
  const lifecycle: ProxyLifecycleState = {

    abortController: new AbortController(),
    errorThresholdReached: false,
    firstPollComplete: false,
    manifestBackoffMs: MANIFEST_BACKOFF_BASE,
    pendingRefresh: null,
    readinessSignaled: false,
    refreshFailureCount: 0,
    stopped: false,
    tokenRefreshTimer: null
  };

  // Video segment and manifest tracking state.
  const video: VideoTrackingState = {

    activeKeyUrls: new Set<string>(),
    consecutiveManifestFailures: 0,
    fetchedSequences: new Set<number>(),
    highWaterSequence: -1,
    initCounter: 0,
    lastMediaSequence: -1,
    lastSegmentTime: null,
    lastTargetDuration: 6,
    lastUpstreamMapUri: null,
    metadata: createSegmentMetadata(),
    segmentIndex: 0,
    segmentTracker: { consecutiveFailures: 0, debugLabel: "Segment", label: "segment" },
    swapBaseline: null,
    takenMediaSequence: null,
    variantUrl: options.variantUrl
  };

  // Audio segment and manifest tracking state for streams with separate audio renditions.
  const audio: AudioTrackingState = {

    activeKeyUrls: new Set<string>(),
    consecutiveManifestFailures: 0,
    fetchedSequences: new Set<number>(),
    highWaterSequence: -1,
    initCounter: 0,
    lastTargetDuration: 6,
    lastUpstreamMapUri: null,
    metadata: createSegmentMetadata(),
    segmentIndex: 0,
    segmentTracker: { consecutiveFailures: 0, debugLabel: "Audio segment", label: "audio segment" },
    swapBaseline: null,
    takenMediaSequence: null,
    variantUrl: options.audioVariantUrl
  };

  // Composite playlist discontinuity tracking. This is the composite path's independent source of truth for DISCONTINUITY-SEQUENCE computation. The Set records URLs
  // of entries that have had discontinuity=true in any composite playlist (upstream or the synthetic preroll boundary). It grows monotonically - once a discontinuity
  // is observed, it's tracked forever. On the first composite call, the Set is bootstrapped from video.metadata to capture any upstream discontinuities that occurred
  // before the composite path activated. The offset accounts for historical discontinuities that pruned out of the metadata's Map but are preserved in its counter.
  // After bootstrap, the Set is self-sufficient. DISCONTINUITY-SEQUENCE = (offset + set.size) - windowDiscontinuities.
  const composite: CompositePlaylistState = {

    baseOffset: 0,
    discontinuities: new Set<string>(),
    seeded: false
  };

  // Cumulative statistics.
  const stats: ProxyStatsState = {

    totalFetchErrors: 0,
    totalSegmentsFetched: 0,
    totalTokenRefreshes: 0
  };

  // Shared context for extracted module-level functions. Bundles immutable references with shared mutable state objects.
  const ctx: ProxyContext = { channelName, clock, lifecycle, onError, stats, streamId };

  /* The two tracks' pipeline bindings. Construction happens here, at the proxy's composition root, so the pipeline that serves both loops carries no branch on
   * which track it is running: everything that differs between them - where segments are stored, how many are stored, how they are named, which initialization
   * slot they read, and the extra bookkeeping video alone keeps - is data on these two objects.
   */
  const videoPipeline: SegmentPipelineTrack = {

    afterCommit: ({ byteLength, storedBefore }): void => {

      video.lastSegmentTime = ctx.clock.monotonic();

      // Log the first segment fetch latency for timing diagnostics.
      if(stats.totalSegmentsFetched === 1) {

        LOG.debug("timing:native", "First segment fetched for %s (%s bytes).", channelName, byteLength);
      }

      // Detect segment rotation - if the count didn't increase, the oldest segment was evicted.
      const storedAfter = getStream(streamId)?.hls.segments.size ?? 0;

      if((storedAfter <= storedBefore) && (storedBefore > 0)) {

        LOG.debug("native:proxy", "Segment rotated for %s (oldest removed, %s segments retained).", channelName, storedAfter);
      }
    },
    beforeCommit: (): boolean => {

      if(!followsPreroll || (prerollSegmentCount > 0)) {

        return false;
      }

      // The relay's first segment is ready, so a stream still looping its placeholder switches to live here, and this segment and every one after it take the
      // indices past the boundary, a cut from a seeded placeholder leaving the boundary's own index unlisted and opening a discontinuity on this segment.
      const stream = getStream(streamId);

      if(!stream) {

        return false;
      }

      // A stream that listed its placeholder has served playlists at the placeholder's version, the one EXT-X-MAP needs, so the relay's playlists keep it for the
      // stream's life and a client reloading the stream's playlist never sees the playlist's version drop.
      if(stream.hls.prerollStartTime !== null) {

        video.metadata.minimumVersion = 7;
      }

      const cut = cutsFromPreroll && (stream.hls.prerollStartTime !== null);

      prerollSegmentCount = commitPrerollBoundary(stream.hls, ctx.clock.monotonic());
      video.segmentIndex = prerollSegmentCount + (cut ? 1 : 0);

      return cut;
    },
    countStored: (id: number): number => getStream(id)?.hls.segments.size ?? 0,
    fetchInit: fetchTrackedSegment,
    fetchSegment: prefetchSegment,
    filenamePrefix: "segment",
    initTrack: "video",
    store: storeSegment,
    tracking: video
  };

  const audioPipeline: SegmentPipelineTrack = {

    countStored: (id: number): number => getStream(id)?.hls.audioSegments.size ?? 0,
    fetchInit: fetchTrackedSegment,
    fetchSegment: prefetchSegment,
    filenamePrefix: "audio",
    initTrack: "audio",
    store: storeAudioSegment,
    tracking: audio
  };

  // AES-128 decryption key cache. Maps key URLs to their fetched 16-byte keys. Each segment in a manifest can reference a different key URL (key rotation), so we
  // cache by URL rather than maintaining a single "current key". The coordinator pre-fetches the initial key, which is seeded into the cache here.
  const keysByUrl = new Map<string, Buffer>();

  if(options.prefetchedKey && keyUrl) {

    keysByUrl.set(keyUrl, options.prefetchedKey);
  }

  /**
   * Prunes the per-URL decryption key cache against this stream's live working set - the union of the key URLs the most recently polled video and audio manifests
   * reference - and logs the eviction count. Called at the end of each poll cycle that processed a manifest, this bounds the cache to the keys the stream is
   * actually using (typically one or two) rather than retaining one dead entry per rotation, whether a key rotated out under the URL a track already polls or
   * through a refresh's swap, which the next processed cycle follows. The eviction itself lives in the pure module-level pruneKeyCache so the rule is unit-testable.
   */
  function pruneStreamKeyCache(): void {

    const activeKeyUrls = new Set<string>([ ...video.activeKeyUrls, ...audio.activeKeyUrls ]);
    const evicted = pruneKeyCache(keysByUrl, activeKeyUrls);

    if(evicted > 0) {

      LOG.debug("native:proxy", "Pruned %s stale decryption key(s) for %s (%s active).", evicted, channelName, keysByUrl.size);
    }
  }

  /**
   * Computes the next retry delay with exponential backoff and jitter. Doubles the current backoff (capped at MANIFEST_BACKOFF_CAP) and applies +/-20% jitter.
   * @returns The jittered delay in milliseconds.
   */
  function nextBackoffDelay(): number {

    lifecycle.manifestBackoffMs = Math.min(lifecycle.manifestBackoffMs * 2, MANIFEST_BACKOFF_CAP);

    const jitter = 0.8 + (Math.random() * 0.4);

    return Math.round(lifecycle.manifestBackoffMs * jitter);
  }

  /**
   * Orchestrates the poll cycle: fetches the video manifest first, then runs video segment processing in parallel with the audio poll (the audio manifest fetch
   * and its segments), and generates playlists after both stores are updated.
   */
  async function pollManifest(): Promise<void> {

    if(lifecycle.stopped) {

      return;
    }

    const pollElapsed = startTimer(clock);

    // The URL this poll fetches and parses against, held so a body that answers it after a refresh swapped the track's URL is discarded rather than read as the
    // new session's.
    const variantUrl = video.variantUrl;

    try {

      const bound = timeoutSignal(SEGMENT_FETCH_TIMEOUT, { clock });

      let body: string;

      try {

        const response = await chromeFetch(variantUrl, { signal: bound.signal });

        if(!response.ok) {

          video.consecutiveManifestFailures++;
          stats.totalFetchErrors++;

          // Classify the error via the shared threshold helper. Client errors (4xx) use the base threshold; server errors (5xx) and network conditions get double
          // the attempts. This is the same logic the audio poll path uses, so video and audio escalate identically.
          const isClientError = (response.status >= 400) && (response.status < 500);
          const effectiveThreshold = manifestFailureThreshold(response.status);

          LOG.debug("native:proxy", "Manifest poll failed for %s: HTTP %s (%s, %s/%s).",
            channelName, response.status, isClientError ? "client" : "server", video.consecutiveManifestFailures, effectiveThreshold);

          if(video.consecutiveManifestFailures >= effectiveThreshold) {

            escalateProxyFailure({ ctx, message: "manifest poll failed " + String(video.consecutiveManifestFailures) + " times (HTTP " +
              String(response.status) + ")" });

            return;
          }

          schedulePoll(nextBackoffDelay());

          return;
        }

        video.consecutiveManifestFailures = 0;
        lifecycle.manifestBackoffMs = MANIFEST_BACKOFF_BASE;

        body = await response.text();
      } finally {

        // The bound covers this poll's own network wait and nothing past it: a bound is armed for exactly the wait it bounds and disposed the moment that wait
        // settles, so the segment work below runs with no timer of this poll's left pending on the proxy's clock.
        bound.cancel();
      }

      LOG.debug("native:proxy", "Manifest poll for %s completed in %sms.", channelName, pollElapsed());
      LOG.debug("native:manifest", "Variant manifest for %s:\n%s", channelName, body);

      // A video body that answers a URL a refresh has retired ends the cycle with nothing touched, the audio poll and the playlists included, and the next poll
      // reads the URL the refresh bound.
      if(isManifestRetired({ channelName, current: video.variantUrl, polled: variantUrl, track: "video" })) {

        schedulePoll(MANIFEST_BACKOFF_BASE);

        return;
      }

      // Fetch and store video and audio segments in parallel so neither delays the other, and generate playlists after both stores are updated. This ensures video
      // and audio playlists are published atomically - no window where a client sees a master playlist referencing audio.m3u8 before audio segments exist.
      let hasNewVideoSegments: boolean;
      let hasNewAudioSegments = false;

      if(hasAudio) {

        [ hasNewVideoSegments, hasNewAudioSegments ] = await Promise.all([ processManifest(body, variantUrl), pollAudioStream(ctx, audio, audioPipeline) ]);
      } else {

        hasNewVideoSegments = await processManifest(body, variantUrl);
      }

      if(hasNewVideoSegments || hasNewAudioSegments) {

        generatePlaylist(video.lastTargetDuration);

        if(hasAudio) {

          generateAudioPlaylist(audio.lastTargetDuration);
        }
      }

      // Set firstPollComplete when segments are available. For streams with separate audio, require both video and audio segments before signaling readiness to
      // prevent publishing a master playlist before both variant playlists have content.
      if(!lifecycle.firstPollComplete && (video.segmentIndex > 0) && (!hasAudio || (audio.segmentIndex > 0))) {

        lifecycle.firstPollComplete = true;
      }

      // Signal playlist readiness after the first poll completes. Init readiness is a separate signal owned elsewhere: an MPEG-TS source has no separate
      // initialization segment, so nativeUpgrade.ts signals it the moment the proxy starts, while an fMP4 source's signal comes from the store when this loop's first
      // video initialization lands.
      if(lifecycle.firstPollComplete && !lifecycle.readinessSignaled) {

        lifecycle.readinessSignaled = true;

        const stream = getStream(streamId);

        if(stream) {

          stream.hls.signalPlaylistReady();
        }

        LOG.debug("native:proxy", "First poll cycle complete for %s. Segment index: %s.", channelName, video.segmentIndex);
      }

      // The cycle processed its manifests, so the key cache is held to the keys they reference, once every track's segment walk is done with this cycle's keys.
      pruneStreamKeyCache();
    } catch(error) {

      // Network errors (timeouts, DNS failures, connection resets) are transient - use the extended threshold and backoff. The threshold helper returns the doubled
      // value for a missing status, which is exactly the network-error case here.
      video.consecutiveManifestFailures++;
      stats.totalFetchErrors++;

      const networkThreshold = manifestFailureThreshold();

      LOG.debug("native:proxy", "Manifest poll failed for %s: %s (%s/%s).",
        channelName, formatError(error), video.consecutiveManifestFailures, networkThreshold);

      if(video.consecutiveManifestFailures >= networkThreshold) {

        escalateProxyFailure({ ctx, message: "manifest poll error: " + formatError(error) });

        return;
      }

      schedulePoll(nextBackoffDelay());

      return;
    }

    // Schedule the next poll at MANIFEST_BACKOFF_BASE for timely detection of new segments.
    lifecycle.manifestBackoffMs = MANIFEST_BACKOFF_BASE;

    schedulePoll(MANIFEST_BACKOFF_BASE);
  }

  /**
   * Parses a variant manifest and fetches new segments. Playlist generation is handled by the caller after both video and audio segments are stored.
   *
   * @param body - The variant manifest text content.
   * @param baseUrl - The variant URL the poll fetched, for resolving relative segment URLs.
   * @returns True if new segments were stored, false if the media sequence hadn't advanced.
   */
  async function processManifest(body: string, baseUrl: string): Promise<boolean> {

    const parsed = parseVariantManifest(body, baseUrl);
    const { mediaSequence, segments, targetDuration } = parsed;

    video.lastTargetDuration = targetDuration;

    // Record the AES-128 key URLs the current video manifest references so the per-URL key cache can prune against the live video+audio working set at the end of
    // this poll cycle, rather than retaining a key per rotation indefinitely.
    refreshActiveKeyUrls(video.activeKeyUrls, segments);

    // Prune old entries from the fetchedSequences Set and segment metadata on each poll cycle. The service's media sequence window slides forward, so entries below
    // the current base sequence will never be checked again. Without pruning, these structures grow unboundedly over hours of streaming.
    for(const seq of video.fetchedSequences) {

      if(seq < mediaSequence) {

        video.fetchedSequences.delete(seq);
      }
    }

    const pruneStream = getStream(streamId);
    const activeVideoSegments = pruneStream ? new Set(pruneStream.hls.segments.keys()) : new Set<string>();

    pruneMetadata(video.metadata, activeVideoSegments);

    const selection = selectNewSegments(video, parsed);

    if(selection.resetFrom !== null) {

      LOG.debug("native:proxy", "Sequence timeline reset detected for %s after token refresh. Resetting high-water mark from %s.", channelName,
        selection.resetFrom);
    }

    if(selection.segments.length === 0) {

      // No new segments - the media sequence hasn't advanced.
      if(video.lastMediaSequence === mediaSequence) {

        LOG.debug("native:proxy", "No new segments for %s (sequence still %s).", channelName, mediaSequence);
      }

      video.lastMediaSequence = mediaSequence;

      return false;
    }

    LOG.debug("native:proxy", "Fetching %s new segment(s) for %s (sequence %s).", selection.segments.length, channelName, mediaSequence);

    video.lastMediaSequence = mediaSequence;

    return await runSegmentPipeline({ ctx, segments: selection.segments, track: videoPipeline });
  }

  /**
   * Fetches and optionally decrypts a segment. This is the shared core used by both video and audio fetch paths, for media segments and for the initialization
   * segments an fMP4 source references. It handles the HTTP fetch, AES-128 decryption with key caching, and IV derivation. A caller with no key URL gets a plain
   * fetch, since the decryption block below gates on the key and the sequence argument only feeds keyed-IV derivation. Error tracking is the caller's
   * responsibility since video and audio keep separate consecutive-failure counts against the shared MAX_SEGMENT_FAILURES threshold.
   *
   * @param url - The segment URL.
   * @param sequence - The media sequence number (for IV derivation).
   * @param ivHex - Explicit IV hex string from the manifest, or null.
   * @param segKeyUrl - The key URL for this specific segment from the manifest's #EXT-X-KEY tag, or null for clear segments.
   * @param abortSignal - Optional cancellation signal, composed with this fetch's own timeout.
   * @returns The segment data (decrypted if necessary), or null on failure.
   */
  async function fetchAndDecryptSegment(url: string, sequence: number, ivHex: Nullable<string>, segKeyUrl: Nullable<string>,
    abortSignal?: AbortSignal): Promise<Nullable<Buffer>> {

    // The caller's cancellation and this fetch's own bound are composed, so the segment ends on whichever arrives first and a caller with nothing to cancel gets
    // the bound alone.
    const bound = timeoutSignal(SEGMENT_FETCH_TIMEOUT, { clock });

    let data: Buffer;

    try {

      const response = await chromeFetch(url, { signal: abortSignal ? AbortSignal.any([ abortSignal, bound.signal ]) : bound.signal });

      if(!response.ok) {

        LOG.debug("native:proxy", "Segment fetch failed for %s: HTTP %s.", channelName, response.status);

        return null;
      }

      data = Buffer.from(await response.arrayBuffer());
    } finally {

      // The bound covers the segment's own fetch and body read. The key lookup below carries its own bound, and the decryption is pure work, so neither belongs
      // inside this one.
      bound.cancel();
    }

    // Decrypt if this segment has a key URL. The manifest's #EXT-X-KEY tag is authoritative - DAI streams can switch between clear and AES-128 mid-stream (e.g., ad
    // pods encrypted while main content is clear), so the initial probe classification cannot be relied upon. Segments before the first #EXT-X-KEY tag have
    // segKeyUrl === null (clear).
    if(segKeyUrl) {

      // Look up the key in the per-URL cache, or fetch it if not cached.
      let key = keysByUrl.get(segKeyUrl);

      if(!key) {

        // The key fetch receives the raw cancellation signal rather than the composed one above, so it gets its own full timeout budget instead of inheriting
        // whatever this segment's fetch has already spent.
        key = await fetchDecryptionKey(segKeyUrl, { clock, signal: abortSignal }) ?? undefined;

        if(!key) {

          LOG.debug("native:proxy", "Decryption key unavailable for %s (key URL: %s).", channelName, segKeyUrl.slice(0, 80));

          return null;
        }

        keysByUrl.set(segKeyUrl, key);

        LOG.debug("native:proxy", "New decryption key cached for %s.", channelName);
      }

      // Determine the IV via the shared resolver. A malformed explicit IV is rejected rather than silently substituted with the sequence-derived IV, which would
      // decrypt the segment with the wrong IV and serve plausible-looking but garbage video. Rejecting returns null here so the fetch tracker counts a failure and
      // recovery can escalate.
      const ivResult = resolveSegmentIv(ivHex, sequence);

      if(ivResult.status === "reject") {

        LOG.warn("Rejecting segment %d for %s: the manifest provided a malformed explicit IV (%s).", sequence, channelName, ivHex ?? "none");

        return null;
      }

      LOG.debug("native:decrypt", "IV source for sequence %s: %s.", sequence, (ivHex !== null) ? "explicit" : "sequence");

      data = decryptSegment(data, key, ivResult.iv);
    }

    return data;
  }

  /**
   * Starts one segment's byte fetch for the prefetch scheduler, which applies accounting when the segment commits rather than when its bytes arrive. The
   * proxy's cancellation signal is supplied here, so a fetch the scheduler started ahead of the commit walk ends the moment the proxy stops.
   *
   * @param segment - The parsed segment to fetch.
   * @returns The segment data (decrypted if necessary), or null on failure.
   */
  async function prefetchSegment(segment: ParsedSegment): Promise<Nullable<Buffer>> {

    return fetchAndDecryptSegment(segment.url, segment.sequence, segment.ivHex, segment.keyUrl, lifecycle.abortController.signal);
  }

  /**
   * Fetches a segment with error tracking, for the callers that fetch outside the pipeline's window: the initialization segments an fMP4 source's #EXT-X-MAP
   * tags reference, which use the track's own tracker so their failures escalate through the one segment threshold rather than a parallel counter. The fetch
   * carries the proxy's cancellation signal and settles through the shared outcome classifier, so a cancelled initialization is discarded rather than counted.
   *
   * @param tracker - Mutable error tracking state with labels for log and error messages.
   * @param url - The segment URL.
   * @param sequence - The media sequence number (for IV derivation).
   * @param ivHex - Explicit IV hex string from the manifest, or null.
   * @param segKeyUrl - The key URL for this specific segment, or null for clear segments.
   * @returns The segment data (decrypted if necessary), or null on failure.
   */
  async function fetchTrackedSegment(tracker: SegmentFetchTracker, url: string, sequence: number,
    ivHex: Nullable<string>, segKeyUrl: Nullable<string>): Promise<Nullable<Buffer>> {

    const signal = lifecycle.abortController.signal;
    const outcome = await captureFetchOutcome({ fetchSegment: () => fetchAndDecryptSegment(url, sequence, ivHex, segKeyUrl, signal), signal });

    recordFetchOutcome({ ctx, outcome, tracker });

    return (outcome.status === "success") ? outcome.data : null;
  }

  /**
   * Generates playlists from the stored segments. For streams without separate audio, generates a single variant playlist. When preroll is active on an fMP4 relay
   * with muxed audio, produces a composite playlist with fMP4 preroll entries and the relay's real entries bridged by a DISCONTINUITY tag. The preroll entries use
   * the same fMP4 segments served during the standalone preroll phase, ensuring smooth MEDIA-SEQUENCE progression. An MPEG-TS relay lists its own segments alone,
   * its first segment carrying the discontinuity that marks its cut from the placeholder. For streams with separate audio, generates the video variant playlist and
   * the master playlist referencing video.m3u8 and audio.m3u8 (no preroll - preroll is muxed and can't be split into separate renditions); the audio variant
   * playlist is produced separately by generateAudioPlaylist(), which the poll loop calls alongside this function.
   *
   * @param targetDuration - The #EXT-X-TARGETDURATION value from the service's manifest.
   */
  function generatePlaylist(targetDuration: number): void {

    const stream = getStream(streamId);

    if(!stream) {

      return;
    }

    const segmentEntries = Array.from(stream.hls.segments.keys());

    if(!hasAudio) {

      if(!cutsFromPreroll && (prerollSegmentCount > 0) && (stream.hls.prerollStartTime !== null) && stream.hls.prerollBaseUrl && prerollVariant) {

        // Composite playlist with fMP4 preroll entries and the relay's fMP4 entries. The prerollStartTime check ensures we only include preroll entries when the
        // deferred timer has fired and the client is actually watching preroll. Without this check, fast native streams (where real content arrives before the
        // preroll delay) would include unnecessary preroll entries. The compositor handles the sliding window with the preroll-in-window cap.
        updatePlaylist(streamId, buildCompositePlaylist({

          composite,
          prerollBaseUrl: stream.hls.prerollBaseUrl,
          prerollSegmentCount,
          prerollVariant,
          segmentEntries,
          segmentIndex: video.segmentIndex,
          targetDuration,
          videoMetadata: video.metadata
        }), clock.monotonic());
      } else {

        // No preroll in the window - the relay's own variant playlist. The segment index may still start past the boundary to reserve the index space. An MPEG-TS
        // relay lists its own segments alone, its first segment carrying the discontinuity that marks its cut from the placeholder.
        updatePlaylist(streamId, buildVariantPlaylist(segmentEntries, video.metadata, "segment", targetDuration), clock.monotonic());
      }
    } else {

      // Separate audio - generate video variant playlist and master playlist. Preroll is not supported for separate audio streams (preroll is muxed).
      updateVideoPlaylist(streamId, buildVariantPlaylist(segmentEntries, video.metadata, "segment", targetDuration));

      // Estimate bandwidth from stored segment sizes and durations. Sum total bytes and total duration across video segments, then convert to bits per second.
      // Falls back to 5 Mbps when the video window holds no segment with a usable duration yet, such as an audio advance arriving before the first video segment.
      let bandwidth = 5000000;
      let totalBytes = 0;
      let totalDuration = 0;

      for(const filename of segmentEntries) {

        const size = stream.hls.segments.get(filename)?.length ?? 0;
        const duration = video.metadata.durations.get(filename);

        if(duration) {

          totalBytes += size;
          totalDuration += duration;
        }
      }

      if(totalDuration > 0) {

        bandwidth = Math.round((totalBytes * 8) / totalDuration);
      }

      // Generate the master playlist referencing video.m3u8 and audio.m3u8.
      const masterPlaylist = "#EXTM3U\n" +
        "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"English\",DEFAULT=YES,AUTOSELECT=YES,URI=\"audio.m3u8\"\n" +
        "#EXT-X-STREAM-INF:BANDWIDTH=" + String(bandwidth) + ",AUDIO=\"audio\"\n" +
        "video.m3u8\n";

      updatePlaylist(streamId, masterPlaylist, clock.monotonic());
    }

    // Release initialization segments the freshly-generated window no longer references. This runs after generation so the retain set reflects exactly the
    // segments the playlist just published.
    pruneTrackInits(streamId, "video", video.metadata, segmentEntries);

    LOG.debug("native:proxy", "Playlist generated for %s with %s segment(s), target duration %ss.", channelName, segmentEntries.length, targetDuration);
  }

  /**
   * Generates the audio variant playlist from stored audio segments.
   *
   * @param targetDuration - The #EXT-X-TARGETDURATION value from the audio manifest.
   */
  function generateAudioPlaylist(targetDuration: number): void {

    const stream = getStream(streamId);

    if(!stream) {

      return;
    }

    const audioEntries = Array.from(stream.hls.audioSegments.keys());

    updateAudioPlaylist(streamId, buildVariantPlaylist(audioEntries, audio.metadata, "audio", targetDuration));

    // Release initialization segments the freshly-generated audio window no longer references. The audio track's Map is pruned on its own, so this can never
    // evict a video initialization.
    pruneTrackInits(streamId, "audio", audio.metadata, audioEntries);
  }

  /**
   * Schedules the next manifest poll after a delay. The sleep is awaited through the injected Clock port (defaulting to the system clock) so tests drive the
   * polling cadence on a virtual timeline rather than against real timers. Cancellation semantics: stop() flips lifecycle.stopped, and the post-sleep guard
   * catches that flip before issuing the next poll. The in-flight sleep itself is not cancelled - in production a stopped proxy lingers for at most the currently
   * scheduled poll delay, which can be as long as MANIFEST_BACKOFF_CAP once jittered, before the awaiter wakes and exits cleanly. This is the same shape
   * retryOperation in utils/waits/retry.ts takes, for the same reason.
   *
   * @param delayMs - Delay in milliseconds before the next poll.
   */
  function schedulePoll(delayMs: number): void {

    if(lifecycle.stopped) {

      return;
    }

    void (async (): Promise<void> => {

      await clock.delay(delayMs);

      if(lifecycle.stopped) {

        return;
      }

      void pollManifest();
    })();
  }

  // The proxy's teardown: flip the lifecycle flag the polling awaiter checks, cancel the proxy's open fetches, and cancel the pending token-refresh timer.
  // Defined as a const so it can be exposed both as stop() (the established domain verb) and as [Symbol.dispose] (the TC39 protocol), making the proxy a
  // self-disposing node without duplicating the body.
  const stop = (): void => {

    lifecycle.stopped = true;

    // Cancel every fetch the proxy still has open - segments, initialization segments, and decryption keys - so teardown does not wait on a CDN and no
    // straggler write can land after the stream's state has been cleared.
    lifecycle.abortController.abort();

    // The polling cadence sleep is owned by schedulePoll's awaiter and is not cancelled here - the awaiter checks lifecycle.stopped after clock.delay resolves
    // and exits before issuing the next poll. See schedulePoll's docblock for the cancellation contract.

    // Cancel the pending token refresh timer to prevent fire-after-termination. Without this, the timer fires on a stopped proxy and attempts to navigate a
    // potentially closed or reused page.
    lifecycle.tokenRefreshTimer?.[Symbol.dispose]();
    lifecycle.tokenRefreshTimer = null;

    LOG.debug("native:proxy", "Stopped native proxy for %s.", channelName);
  };

  return {

    clearRefreshFailures: (): void => {

      lifecycle.refreshFailureCount = 0;
    },

    getConsecutiveErrors: (): number => video.segmentTracker.consecutiveFailures + video.consecutiveManifestFailures +
      audio.segmentTracker.consecutiveFailures + audio.consecutiveManifestFailures,

    getLastSegmentTime: (): Nullable<number> => video.lastSegmentTime,

    getPendingRefresh: (): Nullable<Promise<boolean>> => lifecycle.pendingRefresh,

    /* The envelope a refresh selects against, assembled from what construction fixed: the container the relay reads, the encryption kind it was built to handle,
     * and whether its audio arrives as a separate rendition. It lives here because the pipeline lives here - the coordinator that runs the refresh holds a proxy
     * reference and nothing else that could answer the question.
     */
    getPipelineShape: (): PipelineShape => ({ container, encryption, separateAudio: hasAudio }),

    getSegmentIndex: (): number => video.segmentIndex,

    getStats: (): NativeProxyStats => ({

      fetchErrors: stats.totalFetchErrors,
      segmentsFetched: stats.totalSegmentsFetched,
      tokenRefreshes: stats.totalTokenRefreshes
    }),

    getTargetDuration: (): number => video.lastTargetDuration,

    hasErrored: (): boolean => lifecycle.errorThresholdReached,

    isStopped: (): boolean => lifecycle.stopped,

    noteRefreshFailure: (): number => ++lifecycle.refreshFailureCount,

    setPendingRefresh: (refresh: Nullable<Promise<boolean>>): void => {

      lifecycle.pendingRefresh = refresh;
    },

    /* The proxy holds at most one live refresh timer, and this is the single site that writes the slot. Arming a successor therefore retires its predecessor
     * here, so a reschedule cannot leave an orphaned handle firing against a proxy that a newer schedule already speaks for, and the stop path retires whichever
     * handle is live when the stream ends.
     */
    setTokenRefreshTimer: (timer: Disposable): void => {

      lifecycle.tokenRefreshTimer?.[Symbol.dispose]();
      lifecycle.tokenRefreshTimer = timer;
    },

    start: (): void => {

      LOG.debug("native:proxy", "Starting native proxy for %s (%s).", channelName, encryption);
      void pollManifest();
    },

    stop,

    updateAudioVariantUrl: (newUrl: string): void => {

      // As on the video track, the URL this track already polls is no swap, so the track's state stands as it is.
      if(newUrl === audio.variantUrl) {

        return;
      }

      // The swap clears the fetched set and records its baseline exactly as the video track's does.
      audio.variantUrl = newUrl;
      audio.fetchedSequences.clear();
      audio.swapBaseline = audio.takenMediaSequence;

      LOG.debug("native:proxy", "Audio variant URL updated for %s.", channelName);
    },

    updateVariantUrl: (newUrl: string): void => {

      // A refresh that hands back the URL this track already polls has nothing to swap, so it returns before any write: the track's tracking state and the refresh
      // count stand as they are, and the timeline check a swap arms is never armed against the manifest the track already reads.
      if(newUrl === video.variantUrl) {

        return;
      }

      video.variantUrl = newUrl;
      stats.totalTokenRefreshes++;

      // Clear the fetched set so sequence numbers from the old CDN session don't cause segments in the new session to be incorrectly filtered as "already fetched."
      // The high-water mark is intentionally preserved - it's the same live stream with the same sequence timeline, just with fresh auth tokens. Resetting it would
      // allow the proxy to re-fetch segments the client already consumed, causing PTS discontinuities and visible playback glitches. The swap baseline records
      // where the last non-empty take's window began, so the selection can tell a new session that restarted its numbering (e.g., Fox Sports) from an edge
      // that merely trails the previous one. A swap before any take records none, and the first take's own rule covers that poll.
      video.fetchedSequences.clear();
      video.lastMediaSequence = -1;
      video.swapBaseline = video.takenMediaSequence;

      LOG.debug("native:proxy", "Variant URL updated for %s. Segment tracking reset.", channelName);
    },

    // TC39 explicit resource management hook aliasing stop(), so the proxy is a self-disposing node consumable via the protocol (a DisposableStack or "using"). The
    // explicit teardown in disposeStreamResources calls stop() directly, following the codebase convention that explicit call sites use the readable verb.
    [Symbol.dispose]: stop
  };
}
