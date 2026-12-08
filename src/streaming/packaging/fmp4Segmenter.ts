/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fmp4Segmenter.ts: fMP4 HLS segmentation for PrismCast.
 */

import { LOG, isCategoryEnabled, logCaptureLoad, toError } from "../../utils/index.ts";
import { buildPrerollEntries, buildPrerollInitUri, computePrerollWindow, getPrerollTotalDurationSec } from "./preroll.ts";
import { computeTimelinePosition, createMP4BoxParser, detectMoofKeyframe, offsetMoofTimestamps, parseInitSegmentTrackInfo, parseMoovCodecConfig,
  parseMoovTrackInfo } from "./mp4Parser.ts";
import { getSegmentCount, storeInitSegment, storeSegment, updatePlaylist } from "../hlsSegments.ts";
import { AsyncLocalStorage } from "node:async_hooks";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { MP4Box } from "./mp4Parser.ts";
import type { Nullable } from "../../types/index.ts";
import type { PlaylistSegmentEntry } from "./playlistBuilder.ts";
import type { PrerollVariantKey } from "./preroll.ts";
import type { Readable } from "node:stream";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import { buildPlaylist } from "./playlistBuilder.ts";
import { getStream } from "../registry.ts";
import { keyFrameIntervalSecondsFor } from "../codec.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This module transforms the capture's fragmented MP4 into HLS fMP4 segments. The overall flow is: (1) receive fMP4 data from the capture stream, which the
 * capture module muxes from the recording's encoded samples (the configured capture codec, H.264 or HEVC per codec.ts, paired with AAC audio, Chrome's or,
 * where Chrome has no AAC encoder, the host's FFmpeg child's, one fragment per group of pictures), (2) parse MP4 box structure to identify ftyp + moov
 * (initialization segment) and moof + mdat pairs (media fragments), (3) store init segment and accumulate media fragments into segments, and (4) generate
 * and update the m3u8 playlist.
 *
 * Keyframe detection is available for diagnostics through the streaming:segmenter debug category. While the category is on, each moof's traf/trun sample flags
 * are parsed (ISO 14496-12) to determine whether fragments start with sync samples (keyframes), which is useful for diagnosing frozen screen issues in
 * downstream HLS consumers. The statistics are logged as their own debug line at stream termination, and a segment that does not start with a keyframe is
 * noted at debug. The category is read at each fragment, so a toggle on the debug page applies from the next fragment. While it is off, the keyframe
 * sample-flag parse is skipped; the moof is still read for its per-track durations and its tfdt rewritten by the timestamp offset pass.
 */

/* The inter-track spread, in milliseconds, at or past which a segment boundary opens an episode the log warns about. Half a second is well above the spread a
 * healthy capture shows at a boundary, tens of milliseconds, and below a key interval, so a transient hold of one track's audio never crosses it and a drift a
 * viewer would hear does.
 */
export const SYNC_SPREAD_WARN_MS = 500;

// Types.

/* The playlist facts a stream's segmenters recorded about the segments they produced, handed to the segmenter that continues the stream's sequence so its
 * earlier segments keep the durations, program date-times and discontinuity markers its clients already read, and its discontinuity sequence keeps counting
 * from where it stood. Every continuity snapshot carries the history whole. A resume carries the persisted count as pruned, with the marker its preroll
 * playlist put on the preroll's first index when a preroll precedes, and carries none when it continues neither a preroll nor a count above zero; a fresh
 * segmenter has none. Its entries are keyed by segment index, so a producer hands it over together with the starting index it continues.
 */
export interface SegmentHistory {

  // Segment indices that carry a discontinuity marker, as the window held them.
  readonly discontinuityIndices: ReadonlySet<number>;

  // How many discontinuity markers have scrolled off the front of the playlist, which the discontinuity sequence counts.
  readonly prunedDiscontinuityCount: number;

  // The measured duration of each segment still in the window, in seconds.
  readonly segmentDurations: ReadonlyMap<number, number>;

  // The epoch millisecond instant each segment still in the window was produced, its program date-time.
  readonly segmentTimestamps: ReadonlyMap<number, number>;
}

/* What a fresh segmenter picks up from the sequence it continues, gathered as one value the segmenter module owns rather than separate fields every producer
 * and consumer threads by hand. A new continuity fact then forces every side of the handoff at once instead of relying on a mental checklist across modules.
 *
 * Every member is individually optional because absence carries meaning, and different producers in fact hold different subsets: a tab replacement snapshots a
 * live segmenter and has every member, while a resume from disk carries an index, the timestamps and init version when the persisted entry is still readable at
 * the segmenter's creation, the previous init segment when no preroll precedes, the segment history its member describes, and never session statistics. The
 * priorSessionStats member is the sharpest case - its presence is what tells the constructor a live prior session is continuing, which is what increments the
 * tab replacement counter, so a resume that fabricated an empty stats object would mint a phantom replacement into every resumed stream's session summary.
 */
export interface SegmenterContinuity {

  // Initial per-track timestamp counters. When provided, the segmenter continues writing timestamps from where the previous one left off, ensuring monotonic
  // baseMediaDecodeTime across capture restarts. Absent, all tracks start at 0.
  initialTrackTimestamps?: Map<number, bigint>;

  // The init segment (ftyp + moov) from the previous segmenter. When provided alongside pendingDiscontinuity, the new init segment is compared against this buffer.
  // If byte-identical, the discontinuity marker is suppressed because the decoder parameters have not changed.
  previousInitSegment?: Nullable<Buffer>;

  // The segment history of the sequence being continued. Its entries are keyed by segment index, so every producer hands it over together with the starting index
  // it continues. A tab replacement hands over its predecessor's whole window. A resume hands over a history that lists no segment, because the segment store
  // starts empty after a restart, holding the persisted discontinuity count as pruned and, behind a preroll, the marker at the preroll's first index, because the
  // preroll opens a new timeline; it hands over none when it continues neither a preroll nor a count above zero. A fresh stream passes none.
  priorSegmentHistory?: SegmentHistory;

  // Prior session stats to merge from the segmenter being succeeded. Present means a live prior session continues: the new segmenter inherits the accumulated
  // stats and increments the tab replacement counter, so the summary at stream end covers the whole session. Absent means a fresh stats object.
  priorSessionStats?: SessionStats;

  // Starting init version for URI cache busting. Ensures the init URI increments monotonically across segmenter instances so HLS clients re-fetch the init
  // segment when its content changes. Absent, it starts at 0.
  startingInitVersion?: number;

  // Starting segment index for playlist continuation. Absent, it starts at 0.
  startingSegmentIndex?: number;
}

/**
 * Options for creating an fMP4 segmenter.
 */
export interface FMP4SegmenterOptions {

  // The clock the segmenter reads. The segment cut, the fallback EXTINF duration and the keyframe intervals are differences of its monotonic readings, so a step of
  // the time of day moves none of them, while each segment's program date-time is its time of day. Defaults to the system clock; a test injects a virtual clock to
  // drive the cut boundary without waiting on real time.
  clock?: Clock;

  // What this segmenter continues from, when it continues from anything. Absent for a segmenter starting a stream from nothing.
  continuity?: SegmenterContinuity;

  // Callback when the segmenter encounters an error.
  onError: (error: Error) => void;

  // Callback when the segmenter stops (stream ended or error).
  onStop: () => void;

  // If true, the first segment from this segmenter should have a discontinuity marker. Set when the first segment opens a new timeline: after a tab replacement,
  // a resume, or a preroll. When the continuity carries a previous init segment, the marker is suppressed if the new init segment is byte-identical to it.
  pendingDiscontinuity?: boolean;

  // The base URL for constructing absolute preroll segment URIs in the composite playlist (e.g., "http://192.168.1.100:5589"). Null when no preroll is active.
  prerollBaseUrl?: Nullable<string>;

  // Number of preroll segments preceding this segmenter's content. When non-zero, generatePlaylist() includes preroll entries for indices below the continuity's
  // starting segment index that are still within the sliding window, creating a unified playlist that bridges the preroll-to-live transition with monotonic
  // MEDIA-SEQUENCE.
  prerollSegmentCount?: number;

  // The key of the preroll variant this segmenter's composite playlist lists, which determines the variant referenced in URLs and used for duration lookups. A
  // caller with no preroll passes null. The member is required rather than optional so a caller that drops the pass-through is a type error, never a segmenter
  // that silently lists no preroll.
  prerollVariant: Nullable<PrerollVariantKey>;

  // The duration, in seconds, the segmenter cuts at, declares as the playlist's target duration, and lists an earlier segment at when it holds no measured
  // duration for it. It comes from the stream's settings so every segmenter a stream builds agrees, because a playlist's target duration must not change within a
  // stream.
  segmentDuration: StreamSettings["segmentDuration"];

  // The numeric stream ID for storage.
  streamId: number;
}

/**
 * Keyframe detection statistics tracked across the lifetime of a segmenter. These metrics provide visibility into the actual keyframe frequency in the fMP4 output,
 * which is critical for diagnosing frozen screen issues in downstream consumers like Channels DVR.
 */
export interface KeyframeStats {

  // Average interval between keyframes in milliseconds. Computed from totalKeyframeIntervalMs / (keyframeCount - 1).
  averageKeyframeIntervalMs: number;

  // Total number of moof boxes where keyframe status could not be determined, whether from a null detection result or a parse failure.
  indeterminateCount: number;

  // Total number of moof boxes that started with a keyframe.
  keyframeCount: number;

  // Maximum observed interval between consecutive keyframes in milliseconds.
  maxKeyframeIntervalMs: number;

  // Minimum observed interval between consecutive keyframes in milliseconds.
  minKeyframeIntervalMs: number;

  // Total number of moof boxes that did not start with a keyframe.
  nonKeyframeCount: number;

  // Number of segments whose first moof was not a keyframe. This directly correlates with potential frozen frame issues.
  segmentsWithoutLeadingKeyframe: number;
}

/**
 * Session-level statistics accumulated across the lifetime of a stream, including across tab replacements. These metrics provide a summary of segmenter health and A-V
 * synchronization quality when the stream terminates.
 */
export interface SessionStats {

  // Number of moofs that failed timestamp processing (caught by try/catch in the moof handler). Non-zero values indicate malformed fMP4 from the capture.
  malformedMoofCount: number;

  // Number of segment-level A-V sync measurements. Each segment boundary at which two or more tracks have known timescales and active counters contributes one
  // measurement; a stream with no such boundary leaves it at zero and its session summary empty.
  syncSpreadCount: number;

  // Number of episodes in which the inter-track spread reached SYNC_SPREAD_WARN_MS, each counted once at the boundary that opened it however many boundaries it
  // lasted.
  syncSpreadEpisodeCount: number;

  // Maximum observed inter-track timing spread in milliseconds.
  syncSpreadMaxMs: number;

  // Minimum observed inter-track timing spread in milliseconds.
  syncSpreadMinMs: number;

  // Running sum of inter-track timing spreads for mean calculation.
  syncSpreadSumMs: number;

  // Number of tab replacements that occurred during this stream session.
  tabReplacementCount: number;
}

/**
 * Result of creating an fMP4 segmenter.
 */
export interface FMP4SegmenterResult {

  // Returns everything a successor segmenter needs to continue this one's sequence, read fresh at the moment of the call. Tab replacement reads it at the instant
  // it splices the new pipeline in, because the index, the timestamps, the session statistics, and the segment history all advance live while the replacement
  // page is being tuned.
  getContinuitySnapshot: () => SegmenterContinuity;

  // Returns every discontinuity marker the stream's segmenters have emitted, the pruned and the tracked together. The exit sequence persists it with the resume
  // state, so a resumed playlist continues the discontinuity sequence.
  getDiscontinuityCount: () => number;

  // Returns the combined init segment (ftyp + moov) buffer, or null if the init segment has not been received yet. Used by the exit sequence, which persists it
  // with the resume state so the resumed segmenter can compare its own init segment against it byte for byte.
  getInitSegment: () => Nullable<Buffer>;

  // Returns the current init version counter. Used by the exit sequence, which persists it with the resume state so the resumed stream's init URIs keep
  // increasing.
  getInitVersion: () => number;

  // Returns a snapshot of the current keyframe detection statistics.
  getKeyframeStats: () => KeyframeStats;

  // Get the current segment index. Used by the monitor to watch segment production, by stream termination to count the session's segments, and by the exit
  // sequence, which persists it with the resume state so the resumed playlist continues the numbering.
  getSegmentIndex: () => number;

  // Returns a snapshot of the accumulated session statistics. Used by stream termination to log the summary.
  getSessionStats: () => SessionStats;

  // Returns a copy of the per-track timestamp counters. Used by the exit sequence, which persists them with the resume state so the resumed segmenter
  // continues a monotonic baseMediaDecodeTime across the restart.
  getTrackTimestamps: () => Map<number, bigint>;

  // Flush the current fragment buffer as a short segment and mark the next segment with a discontinuity tag. Called after recovery events (source reload, page
  // navigation) that disrupt the video source, so HLS clients know to flush their decoder state and resynchronize.
  markDiscontinuity: () => void;

  // Pipe a readable stream to the segmenter.
  pipe: (stream: Readable) => void;

  // Stop the segmenter and clean up.
  stop: () => void;
}

/**
 * The input stream a segmenter was piped to, the listeners pipe attached there, and the writer of the spread episode's close report, each bound to the context
 * pipe ran in.
 */
interface PipedInput {

  readonly data: (chunk: Buffer) => void;
  readonly end: () => void;
  readonly error: (error: Error) => void;
  readonly reportEpisode: () => void;
  readonly stream: Readable;
}

/**
 * An inter-track spread episode in progress: the spread the latest segment boundary measured, the track behind at that boundary, and the episode's worst spread.
 */
interface SyncSpreadEpisode {

  // The track whose timeline trails the other's at the latest boundary.
  readonly behind: "audio" | "video";

  // The latest boundary's spread, in milliseconds.
  readonly latestMs: number;

  // The episode's worst spread, in milliseconds.
  readonly maxMs: number;
}

/**
 * Internal state for tracking segmentation progress.
 */
interface SegmenterState {

  // Segment indices that should have a discontinuity marker before them in the playlist.
  discontinuityIndices: Set<number>;

  // Whether the first segment has been emitted. When false, the moof handler cuts at the first opportunity (one moof+mdat pair) to minimize time-to-first-frame.
  firstSegmentEmitted: boolean;

  // Accumulated fragment data for the current segment.
  fragmentBuffer: Buffer[];

  // Whether we have received the complete init segment.
  hasInit: boolean;

  // Total number of moof boxes where keyframe status could not be determined, whether detection returned null or failed to parse.
  indeterminateCount: number;

  // Boxes collected for the init segment (ftyp + moov).
  initBoxes: Buffer[];

  // The combined init segment buffer (ftyp + moov) after it has been assembled. Null until the moov box is received. Retained for the continuity snapshot, so a
  // successor can compare its own init segment against it byte for byte, and for the getInitSegment() getter the resume state persists it through.
  initSegment: Nullable<Buffer>;

  // Monotonic version counter for the init segment URI. Incremented each time the init content changes (new stream startup, or different codec parameters in a
  // capture that continues an earlier one - a tab replacement or a resume). Used in #EXT-X-MAP:URI="init.mp4?v=N" to force HLS clients to re-fetch the init when
  // it changes, preventing timescale mismatches.
  initVersion: number;

  // Total number of moof boxes that started with a keyframe.
  keyframeCount: number;

  // The clock's monotonic reading at the last detected keyframe moof, for interval calculation. Null until the first keyframe is seen.
  lastKeyframeTime: Nullable<number>;

  // Maximum observed interval between consecutive keyframes in milliseconds.
  maxKeyframeIntervalMs: number;

  // Minimum observed interval between consecutive keyframes in milliseconds.
  minKeyframeIntervalMs: number;

  // Total number of moof boxes that did not start with a keyframe.
  nonKeyframeCount: number;

  // Normalized reference position in seconds the per-track offsets derive from, computed once when the moov is parsed. It is set from the continued counters (a
  // tab replacement or a resume) by converting initialTrackTimestamps to seconds via timescales and averaging across tracks, and overridden by the preroll's total
  // duration when a preroll precedes. Deriving every per-track offset from this single position removes the drift independent per-track counters would freeze at
  // the handoff, while the difference between the tracks' first decode times is the capture's own alignment and is kept: the earliest track anchors at this
  // position and every other at its distance from it, as anchoredTrackOffsets derives. Null when the segmenter continues no counters and has no preroll, which
  // leaves every offset at 0.
  normalizedReferencePositionSec: Nullable<number>;

  // Whether the next segment should have a discontinuity marker (consumed when the next segment is output).
  pendingDiscontinuity: boolean;

  // Running count of discontinuities whose segment index has scrolled below the sliding-window floor and been pruned from discontinuityIndices. The HLS
  // #EXT-X-DISCONTINUITY-SEQUENCE header is the number of #EXT-X-DISCONTINUITY tags that have been removed from the front of the playlist, so as soon as we prune a
  // discontinuity index to keep the set bounded we must carry its contribution here. generatePlaylist() adds this to the count of still-tracked discontinuities below
  // the window start, keeping the emitted sequence correct and monotonic across the prune boundary. Monotonic by construction - it only ever increases.
  prunedDiscontinuityCount: number;

  // The base URL for absolute preroll segment URIs in the composite playlist. Null when no preroll is active for this segmenter. Set at construction and never
  // modified - a stream keeps the preroll variant it registered with, and a variant's content never changes once generated.
  readonly prerollBaseUrl: Nullable<string>;

  // Number of preroll segments preceding this segmenter's real content. When non-zero, generatePlaylist() includes preroll entries for the indices directly below the
  // starting segment index that are still within the sliding window. Set at construction and never modified.
  readonly prerollSegmentCount: number;

  // The key of the preroll variant this segmenter's composite playlist lists, used for duration lookups and URL path construction. Null when no preroll is active for
  // this segmenter; every read sits behind a check that a preroll is active, and narrows the key with a null check of its own.
  readonly prerollVariant: Nullable<PrerollVariantKey>;

  // Actual media-time durations for each segment in seconds, computed from accumulated trun sample durations divided by the track timescale. Falls back to the
  // segment's elapsed time on the monotonic clock when media-time data is unavailable (e.g., moov timescale parsing failed). Used by generatePlaylist() for
  // accurate #EXTINF values. Pruned to keep only entries within the playlist sliding window.
  segmentDurations: Map<number, number>;

  // Whether the current segment's first moof has been checked for keyframe status. Reset when outputSegment() clears the fragment buffer.
  segmentFirstMoofChecked: boolean;

  // Current media segment index.
  segmentIndex: number;

  // The clock's monotonic reading when the current segment started accumulating. Used for segment cutting decisions (when to start a new segment) and as a
  // fallback for EXTINF duration when media-time data is unavailable, each a difference against a later monotonic reading, so a step of the time of day moves
  // neither.
  segmentStartTime: number;

  // The epoch millisecond instant each real segment was produced. Used to emit #EXT-X-PROGRAM-DATE-TIME in generatePlaylist(). Pruned alongside segmentDurations.
  segmentTimestamps: Map<number, number>;

  // Accumulated per-track trun durations for the current segment, in timescale units. Keyed by track_ID. Reset when a segment is output. Used with trackTimescales
  // to compute media-time EXTINF values that exactly match the fMP4 PTS progression.
  segmentTrackDurations: Map<number, bigint>;

  // Number of segments whose first moof was not a keyframe.
  segmentsWithoutLeadingKeyframe: number;

  // Running session statistics accumulated across the lifetime of this segmenter instance. Initialized from priorSessionStats (if provided during tab replacement) to
  // carry forward stats from previous segmenter instances.
  sessionStats: SessionStats;

  // The index of this segmenter's first segment. A preroll occupies the preroll count's indices directly below it. Set at construction and never modified.
  readonly startingSegmentIndex: number;

  // Whether the segmenter has been stopped.
  stopped: boolean;

  // The inter-track spread episode in progress, and null outside one. It is this segmenter's own rather than part of the session statistics, so a tab
  // replacement's successor starts outside an episode, and a spread that persists across the replacement is reported closed at the outgoing segmenter's stop
  // and warned about afresh by its successor.
  syncSpreadEpisode: Nullable<SyncSpreadEpisode>;

  // Running total of keyframe intervals in milliseconds. Used with keyframeCount to compute the average.
  totalKeyframeIntervalMs: number;

  // Per-track handler types parsed from the moov box, keyed by track_ID: "vide" for the video track and "soun" for the audio track. Populated once when the
  // moov box is received. The spread evaluation reads them to name the track behind.
  trackHandlers: Map<number, string>;

  // Per-track constant offsets applied to the capture's original tfdt values. Zero when the segmenter continues no counters and has no preroll (pure pass-through).
  // Otherwise derived from normalizedReferencePositionSec, the earliest of the tracks first seen together anchored at that position and every other kept at its
  // distance from it, or from the track's own continued counter when no reference is available. Computed lazily on first moof per track.
  trackOffsets: Map<number, bigint>;

  // Tracks which track IDs have had their offset computed. Offsets are computed lazily on the first moof per track because the capture's first tfdt value isn't
  // known until it arrives.
  trackOffsetsInitialized: Set<number>;

  // Per-track timescale values parsed from the moov box. Keyed by track_ID. Populated once when the moov box is received. Converts accumulated trun durations (in
  // timescale units) to seconds for EXTINF: seconds = duration / timescale.
  trackTimescales: Map<number, number>;

  // Per-track timestamp counters, keyed by track_ID. Each value is the next expected baseMediaDecodeTime (originalTfdt + offset + duration), handed to a successor
  // through the continuity snapshot and persisted with the resume state through getTrackTimestamps(). Audio and video tracks have separate counters because they may
  // use different timescales (e.g., 90000 for video, 48000 for audio).
  trackTimestamps: Map<number, bigint>;
}

// Keyframe Stats Formatting.

/**
 * Formats keyframe statistics into a human-readable summary, which stream termination in lifecycle.ts logs as its own streaming:segmenter debug line beside the
 * session summary. The statistics cover the newest capture, since a tab replacement starts a segmenter of its own whose statistics start afresh, and they are
 * gathered only while that category is on. Returns an empty string if no moof boxes were processed.
 *
 * Example output:
 * - "Keyframes: 2490 of 2490 moofs (100.0%), interval 1.9-2.1s avg 2.0s."
 * - "Keyframes: 85 of 198 moofs (42.9%), interval 1.8-12.4s avg 3.1s, 5 segments without leading keyframe."
 *
 * @param stats - The keyframe statistics to format.
 * @returns Formatted summary string, or empty string if no data.
 */
export function formatKeyframeStatsSummary(stats: KeyframeStats): string {

  const totalMoofs = stats.keyframeCount + stats.nonKeyframeCount + stats.indeterminateCount;

  // No moof boxes were processed - stream ended before any media fragments arrived.
  if(totalMoofs === 0) {

    return "";
  }

  const percentage = ((stats.keyframeCount / totalMoofs) * 100).toFixed(1);
  const parts: string[] = [ "Keyframes: ", String(stats.keyframeCount), " of ", String(totalMoofs), " moofs (", percentage, "%)" ];

  // Include interval statistics if we have at least two keyframes (needed for a meaningful interval).
  if(stats.keyframeCount >= 2) {

    const minSec = (stats.minKeyframeIntervalMs / 1000).toFixed(1);
    const maxSec = (stats.maxKeyframeIntervalMs / 1000).toFixed(1);
    const avgSec = (stats.averageKeyframeIntervalMs / 1000).toFixed(1);

    parts.push(", interval ", minSec, "-", maxSec, "s avg ", avgSec, "s");
  }

  // Note segments that didn't start with a keyframe - these directly correlate with potential frozen frame issues.
  if(stats.segmentsWithoutLeadingKeyframe > 0) {

    parts.push(", ", String(stats.segmentsWithoutLeadingKeyframe), " segment");

    if(stats.segmentsWithoutLeadingKeyframe !== 1) {

      parts.push("s");
    }

    parts.push(" without leading keyframe");
  }

  parts.push(".");

  return parts.join("");
}

/**
 * Formats session statistics into a human-readable summary for the termination log. Returns an empty string if no sync measurements were recorded. The format provides
 * a concise overview of segmenter health including A-V synchronization, tab replacements, and data integrity.
 *
 * Example output:
 * - "Session: 1725 segments, A-V sync: mean 12.0ms, min 0.7ms, max 25.7ms."
 * - "Session: 485 segments, A-V sync: mean 10.5ms, min 1.7ms, max 24.3ms, 2 tab replacements."
 * - "Session: 100 segments, A-V sync: mean 15.2ms, min 2.0ms, max 30.1ms, 1 tab replacement, 3 malformed moofs."
 *
 * @param stats - The session statistics to format.
 * @param segmentCount - Total number of segments produced across all segmenter instances.
 * @returns Formatted summary string, or empty string if no data.
 */
export function formatSessionStatsSummary(stats: SessionStats, segmentCount: number): string {

  if(stats.syncSpreadCount === 0) {

    return "";
  }

  const meanMs = (stats.syncSpreadSumMs / stats.syncSpreadCount).toFixed(1);

  const parts: string[] = [ "Session: ", String(segmentCount), " segments, A-V sync: mean ", meanMs, "ms, min ", stats.syncSpreadMinMs.toFixed(1), "ms, max ",
    stats.syncSpreadMaxMs.toFixed(1), "ms" ];

  if(stats.tabReplacementCount > 0) {

    parts.push(", ", String(stats.tabReplacementCount), " tab replacement");

    if(stats.tabReplacementCount !== 1) {

      parts.push("s");
    }
  }

  if(stats.syncSpreadEpisodeCount > 0) {

    parts.push(", ", String(stats.syncSpreadEpisodeCount), " sync episode");

    if(stats.syncSpreadEpisodeCount !== 1) {

      parts.push("s");
    }
  }

  if(stats.malformedMoofCount > 0) {

    parts.push(", ", String(stats.malformedMoofCount), " malformed moof");

    if(stats.malformedMoofCount !== 1) {

      parts.push("s");
    }
  }

  parts.push(".");

  return parts.join("");
}

// Discontinuity Sequence.

/**
 * Prunes discontinuity indices that have scrolled below the sliding-window floor, returning how many were removed. Keeping the set bounded over a long stream is the
 * whole point of pruning, but the removed indices still contributed to the HLS #EXT-X-DISCONTINUITY-SEQUENCE (the count of discontinuity tags removed from the front
 * of the playlist), so the caller folds the returned count into a running prunedDiscontinuityCount that computeDiscontinuitySequence() adds back. Every index below the
 * threshold has, by construction, also scrolled below every possible playlist window start (the prune threshold is segmentIndex - maxSegments, which is never greater
 * than any window start the generator computes), so removing it can never drop a discontinuity that is still visible.
 *
 * @param indices - The set of segment indices carrying a discontinuity marker. Mutated in place to remove entries below the threshold.
 * @param threshold - The sliding-window floor index. Indices strictly below this have scrolled out of every possible playlist window.
 * @returns The number of indices removed from the set.
 */
export function pruneDiscontinuityIndices(indices: Set<number>, threshold: number): number {

  let prunedCount = 0;

  for(const idx of indices) {

    if(idx < threshold) {

      indices.delete(idx);
      prunedCount++;
    }
  }

  return prunedCount;
}

/**
 * Computes the #EXT-X-DISCONTINUITY-SEQUENCE value for a playlist window, or undefined when no discontinuities exist in the stream's history (in which case the builder
 * omits the tag entirely). The value is the total number of discontinuities that have scrolled off the front of the playlist: those still tracked in the set at indices
 * below the window start, plus those already pruned from the set (prunedDiscontinuityCount). Because pruned indices are always below the window start, this sum exactly
 * reproduces the never-pruned count of "discontinuities below startIndex" while staying bounded, and it is monotonic since prunedDiscontinuityCount only ever grows.
 *
 * @param options - The discontinuity index set, the running pruned count, and the window start index.
 * @returns The discontinuity-sequence value, or undefined when the stream has no discontinuity history.
 */
export function computeDiscontinuitySequence(options: { discontinuityIndices: Set<number>; prunedDiscontinuityCount: number; startIndex: number }): number | undefined {

  const { discontinuityIndices, prunedDiscontinuityCount, startIndex } = options;

  // When neither a tracked nor a pruned discontinuity exists, the stream has never had one - signal "omit the tag" with undefined.
  if((discontinuityIndices.size === 0) && (prunedDiscontinuityCount === 0)) {

    return undefined;
  }

  // Count discontinuities still tracked in the set that have scrolled below the window start, then add those already pruned (all of which were below the start when
  // they were removed). The result equals what an unbounded set would have counted as "indices below startIndex".
  let discSeq = prunedDiscontinuityCount;

  for(const idx of discontinuityIndices) {

    if(idx < startIndex) {

      discSeq++;
    }
  }

  return discSeq;
}

// Segmenter Implementation.

/**
 * Rescales track counters from one set of timescales to another, each counter times its track's new timescale over its old one, rounded to nearest. A track
 * whose two timescales agree, or that either set lacks, keeps its counter.
 * @param options - The counters and the timescales they are counted in and are to be counted in.
 * @param options.counters - The track counters, keyed by track id.
 * @param options.from - The timescales the counters are counted in.
 * @param options.to - The timescales the counters are to be counted in.
 * @returns The rescaled counters, or the counters themselves when no track's timescale differs.
 */
export function rescaleTrackCounters({ counters, from, to }: { counters: ReadonlyMap<number, bigint>; from: ReadonlyMap<number, number>;
  to: ReadonlyMap<number, number>; }): ReadonlyMap<number, bigint> {

  const differs = Array.from(counters.keys()).some((trackId) => {

    const stored = from.get(trackId);
    const live = to.get(trackId);

    return (stored !== undefined) && (live !== undefined) && (stored !== live);
  });

  if(!differs) {

    return counters;
  }

  return new Map(Array.from(counters, ([ trackId, counter ]): [ number, bigint ] => {

    const stored = from.get(trackId);
    const live = to.get(trackId);

    if((stored === undefined) || (live === undefined) || (stored === live)) {

      return [ trackId, counter ];
    }

    // Rounded to nearest in integer arithmetic: twice the scaled value plus the divisor, over twice the divisor.
    return [ trackId, ((counter * BigInt(live) * 2n) + BigInt(stored)) / (BigInt(stored) * 2n) ];
  }));
}

// Formats a timescale map for a debug line, "track 1=90000, track 2=48000".
function formatTimescales(timescales: ReadonlyMap<number, number>): string {

  return Array.from(timescales, ([ trackId, timescale ]) => "track " + String(trackId) + "=" + String(timescale)).join(", ");
}

/**
 * Derives the offsets that anchor the tracks first seen together to one reference position: the earliest of their first decode times, in seconds, lands on the
 * reference, and every other track keeps its distance from that earliest one. The shared reference removes the drift independent per-track counters would
 * freeze, while the difference between the tracks' first decode times is the capture's own alignment, so it is kept rather than flattened. The earliest track's
 * term is the reference plus a difference of zero, so tracks whose first decode times are all zero anchor exactly where the reference alone places each. A track
 * whose timescale is unknown is left out of the answer, and a single track anchors on the reference.
 * @param options - The tracks' first decode times, the reference and the tracks' timescales.
 * @param options.firstTfdts - Each track's first baseMediaDecodeTime in the capture, in its own timescale, keyed by track id.
 * @param options.referenceSec - The position in seconds the earliest track anchors to.
 * @param options.timescales - Each track's timescale, in units per second, keyed by track id.
 * @returns Each anchored track's offset in its own timescale, keyed by track id.
 */
export function anchoredTrackOffsets({ firstTfdts, referenceSec, timescales }: { firstTfdts: ReadonlyMap<number, bigint>; referenceSec: number;
  timescales: ReadonlyMap<number, number>; }): Map<number, bigint> {

  const tracks = Array.from(firstTfdts).flatMap(([ trackId, firstTfdt ]) => {

    const timescale = timescales.get(trackId);

    return ((timescale === undefined) || (timescale <= 0)) ? [] : [{ firstSec: Number(firstTfdt) / timescale, firstTfdt, timescale, trackId }];
  });
  const earliestSec = Math.min(...tracks.map((track) => track.firstSec));

  return new Map(tracks.map(({ firstSec, firstTfdt, timescale, trackId }): [ number, bigint ] => [ trackId,
    BigInt(Math.round((referenceSec + (firstSec - earliestSec)) * timescale)) - firstTfdt ]));
}

/**
 * Creates an fMP4 segmenter that transforms MP4 input into HLS segments. The segmenter parses MP4 boxes, extracts the init segment, detects keyframes in each
 * moof fragment while the streaming:segmenter debug category is on, and accumulates media fragments into segments based on the segment duration it is given.
 * @param options - Segmenter options including stream ID and callbacks.
 * @returns The segmenter interface with pipe, stop, and keyframe stats methods.
 */
export function createFMP4Segmenter(options: FMP4SegmenterOptions): FMP4SegmenterResult {

  const { clock = systemClock, continuity, onError, onStop, pendingDiscontinuity, prerollBaseUrl, prerollSegmentCount, prerollVariant, segmentDuration,
    streamId } = options;
  const { initialTrackTimestamps, previousInitSegment, priorSegmentHistory, priorSessionStats, startingInitVersion, startingSegmentIndex } = continuity ?? {};

  // The continued track counters, rescaled at the moov when the initialization they were counted under declares other timescales than this capture's.
  let continuedTrackTimestamps: ReadonlyMap<number, bigint> | undefined = initialTrackTimestamps;

  // Initialize state. A continued sequence seeds the collections its playlist and its prune read from the history it carries, so an earlier segment is listed,
  // dated, marked, pruned and counted exactly as one this segmenter produced.
  const state: SegmenterState = {

    discontinuityIndices: new Set(priorSegmentHistory?.discontinuityIndices),
    firstSegmentEmitted: false,
    fragmentBuffer: [],
    hasInit: false,
    indeterminateCount: 0,
    initBoxes: [],
    initSegment: null,
    initVersion: startingInitVersion ?? 0,
    keyframeCount: 0,
    lastKeyframeTime: null,
    maxKeyframeIntervalMs: 0,
    minKeyframeIntervalMs: Infinity,
    nonKeyframeCount: 0,
    normalizedReferencePositionSec: null,
    pendingDiscontinuity: pendingDiscontinuity ?? false,
    prerollBaseUrl: prerollBaseUrl ?? null,
    prerollSegmentCount: prerollSegmentCount ?? 0,
    prerollVariant,
    prunedDiscontinuityCount: priorSegmentHistory?.prunedDiscontinuityCount ?? 0,
    segmentDurations: new Map(priorSegmentHistory?.segmentDurations),
    segmentFirstMoofChecked: false,
    segmentIndex: startingSegmentIndex ?? 0,
    segmentStartTime: clock.monotonic(),
    segmentTimestamps: new Map(priorSegmentHistory?.segmentTimestamps),
    segmentTrackDurations: new Map(),
    segmentsWithoutLeadingKeyframe: 0,
    sessionStats: priorSessionStats ? { ...priorSessionStats, tabReplacementCount: priorSessionStats.tabReplacementCount + 1 } :
      { malformedMoofCount: 0, syncSpreadCount: 0, syncSpreadEpisodeCount: 0, syncSpreadMaxMs: 0, syncSpreadMinMs: Infinity, syncSpreadSumMs: 0,
        tabReplacementCount: 0 },
    startingSegmentIndex: startingSegmentIndex ?? 0,
    stopped: false,
    syncSpreadEpisode: null,
    totalKeyframeIntervalMs: 0,
    trackHandlers: new Map(),
    trackOffsets: new Map(),
    trackOffsetsInitialized: new Set(),
    trackTimescales: new Map(),
    trackTimestamps: new Map(initialTrackTimestamps)
  };

  // The input stream pipe attached to and the listeners it attached there, held so stop removes exactly the references pipe added.
  let input: Nullable<PipedInput> = null;

  /**
   * Generates the m3u8 playlist content. When preroll metadata is present (prerollSegmentCount > 0), the playlist includes both preroll entries (served from global
   * /preroll/ routes with absolute URLs) and real entries (served from the stream's /hls/:name/ routes with relative URLs) in a single sliding window. The preroll
   * entries use a separate #EXT-X-MAP for the preroll init segment, and a #EXT-X-DISCONTINUITY tag marks the boundary between preroll and real content. As real
   * segments accumulate, preroll entries fall off the window naturally and the playlist becomes purely real content with zero overhead. A resumed stream's preroll
   * entry carries the marker its preroll playlist gave it, at the preroll's first index.
   *
   * Delegates all m3u8 formatting to the shared buildPlaylist() function. Preroll windowing and entry construction are handled by the compositor functions in
   * preroll.ts. This function is responsible for constructing real segment entries from the segmenter's state and computing the discontinuity sequence from the
   * segmenter's discontinuity history.
   */
  function generatePlaylist(): string {

    const realInitMapUri = "init.mp4?v=" + String(state.initVersion);

    // Check whether the preroll timer has fired and the client is actually watching preroll. The segment index offset (real segments starting past the preroll's
    // indices) is always applied structurally, but preroll entries are only included in the playlist when the deferred timer has fired - indicated by
    // prerollStartTime being set on the stream's HLS state. This is the same dynamic check the native proxy uses in its generatePlaylist(). Without this, fast
    // capture streams (tuning before the preroll delay elapses) would include unnecessary preroll entries in their first playlists.
    const stream = getStream(streamId);
    const prerollActive = (state.prerollSegmentCount > 0) && (stream?.hls.prerollStartTime !== null) && (stream?.hls.prerollStartTime !== undefined);

    // Compute the sliding window start index. When preroll is active, the compositor handles the three-way max (floor, sliding window, preroll cap). Without
    // preroll (or when the timer hasn't fired), the standard sliding window rule applies.
    const realSegmentCount = getSegmentCount(streamId);

    // The preroll occupies the preroll count's indices directly below the starting index: from 0 on a fresh stream, and from the persisted index on a resumed one,
    // so the window places the preroll at the media sequence its preroll playlist served.
    const prerollStartIndex = state.startingSegmentIndex - state.prerollSegmentCount;

    let startIndex: number;

    if(prerollActive) {

      startIndex = computePrerollWindow({

        currentSegmentIndex: state.segmentIndex,
        maxSegments: CONFIG.hls.maxSegments,
        prerollSegmentCount: state.prerollSegmentCount,
        prerollStartIndex,
        realSegmentCount
      });
    } else {

      startIndex = Math.max(0, state.segmentIndex - Math.min(realSegmentCount, CONFIG.hls.maxSegments));
    }

    // Build preroll entries for preroll indices still in the window, from the window start's offset into the preroll. Only included when the deferred preroll timer
    // has fired and the client is watching preroll.
    let prerollEntries: PlaylistSegmentEntry[] = [];

    if(prerollActive && state.prerollBaseUrl && state.prerollVariant && (startIndex < state.startingSegmentIndex)) {

      prerollEntries = buildPrerollEntries({ baseUrl: state.prerollBaseUrl, prerollSegmentCount: state.prerollSegmentCount, startIndex: startIndex - prerollStartIndex,
        variant: state.prerollVariant });

      // A preroll entry carries a marker by its index, as a real entry does, its index being the window start plus its position. The only marker a preroll range
      // holds sits at the preroll's first index, which is the window's first entry whenever the window lists it, under the preroll init the playlist's initial map
      // already names, so the entry re-emits no map.
      for(const [ offset, entry ] of prerollEntries.entries()) {

        if(state.discontinuityIndices.has(startIndex + offset)) {

          entry.discontinuity = true;
        }
      }
    }

    // Build real segment entries from the segmenter's state. Each entry carries its duration, optional discontinuity marker with init re-emission, and wall-clock
    // timestamp for PROGRAM-DATE-TIME. The starting index floors the real range only while the preroll is listed, because the preroll entries cover the indices
    // below it then; a segmenter with no preroll listed, a tab replacement's successor among them, lists the earlier segments its history carries below its
    // starting index.
    const realEntries: PlaylistSegmentEntry[] = [];
    const realStartIndex = prerollActive ? Math.max(startIndex, state.startingSegmentIndex) : startIndex;

    for(let i = realStartIndex; i < state.segmentIndex; i++) {

      const entry: PlaylistSegmentEntry = {

        duration: state.segmentDurations.get(i) ?? segmentDuration,
        url: "segment" + String(i) + ".m4s"
      };

      // Add discontinuity marker and re-emit the init segment reference at preroll-to-real boundaries and recovery events. The preroll-to-real boundary is marked
      // through pendingDiscontinuity - outputSegment() marks the starting segment index, the first real segment's, when it outputs that segment.
      if(state.discontinuityIndices.has(i)) {

        entry.discontinuity = true;
        entry.mapUri = realInitMapUri;
      }

      // Emit PROGRAM-DATE-TIME for real segments using the recorded wall-clock timestamp. Intentionally omitted from preroll segments - preroll is synthetic
      // placeholder content and assigning it wall-clock timestamps would create a backward time jump at the preroll-to-live boundary.
      const timestamp = state.segmentTimestamps.get(i);

      if(timestamp !== undefined) {

        entry.programDateTime = new Date(timestamp).toISOString();
      }

      realEntries.push(entry);
    }

    // Compute DISCONTINUITY-SEQUENCE: the count of discontinuities that have scrolled off the beginning of the playlist window. This counts both discontinuities still
    // tracked in discontinuityIndices below the window start and those already pruned from the set as their segments aged out, so the emitted value stays correct and
    // monotonic even though the set is bounded. Returns undefined when the stream has no discontinuity history, in which case the builder omits the tag entirely.
    const discontinuitySequence = computeDiscontinuitySequence({

      discontinuityIndices: state.discontinuityIndices,
      prunedDiscontinuityCount: state.prunedDiscontinuityCount,
      startIndex
    });

    // Determine the initial MAP URI. When the window starts with preroll entries, use the preroll init segment. Otherwise, use the real init segment. The base URL
    // and the variant key are guaranteed non-null when prerollEntries is non-empty (guarded by the conditional above), and the checks here narrow them again.
    const initialMapUri = ((prerollEntries.length > 0) && state.prerollBaseUrl && state.prerollVariant) ?
      buildPrerollInitUri(state.prerollBaseUrl, state.prerollVariant) : realInitMapUri;

    const entries = [ ...prerollEntries, ...realEntries ];

    return buildPlaylist({

      discontinuitySequence,
      initialMapUri,
      mediaSequence: startIndex,
      targetDuration: segmentDuration,
      version: 7
    }, entries);
  }

  /**
   * Resets the per-segment tracking state once a segment has been emitted, grouping the reset in one place so outputSegment reads cleanly and the next segment
   * starts from a known baseline.
   */
  function resetSegmentTracking(): void {

    state.fragmentBuffer = [];
    state.segmentFirstMoofChecked = false;
    state.segmentStartTime = clock.monotonic();
    state.segmentTrackDurations = new Map();
  }

  /**
   * Outputs the current fragment buffer as a segment.
   */
  function outputSegment(): void {

    if(state.fragmentBuffer.length === 0) {

      return;
    }

    // If a marker is pending (a continuation, a preroll boundary, or a recovery event through markDiscontinuity), record this segment's index for discontinuity
    // marking.
    if(state.pendingDiscontinuity) {

      state.discontinuityIndices.add(state.segmentIndex);
      state.pendingDiscontinuity = false;
    }

    // Compute the segment duration from accumulated trun durations (media timeline). Both audio and video tracks should produce nearly identical real-time values. We
    // take the maximum across tracks to handle edge cases where one track has slightly more data at a segment boundary. Falls back to the segment's elapsed time on
    // the monotonic clock if no media durations were accumulated (e.g., timestamp processing threw for every moof in this segment, or moov timescale parsing
    // failed). Floored at 0.1 seconds to prevent zero-duration entries that would violate HLS expectations.
    let mediaDuration = 0;

    for(const [ trackId, accumulated ] of state.segmentTrackDurations) {

      const timescale = state.trackTimescales.get(trackId);

      if(timescale && (accumulated > 0n)) {

        const seconds = Number(accumulated) / timescale;

        if(seconds > mediaDuration) {

          mediaDuration = seconds;
        }
      }
    }

    const actualDuration = Math.max(0.1, (mediaDuration > 0) ? mediaDuration : ((clock.monotonic() - state.segmentStartTime) / 1000));

    state.segmentDurations.set(state.segmentIndex, actualDuration);
    state.segmentTimestamps.set(state.segmentIndex, clock.now());

    // Compute the inter-track sync spread, the timing difference between the audio and video tracks at this segment boundary, which feeds the session statistics
    // the closing summary reports and the live warning when the tracks drift apart. A spread is a difference between timelines, so it is only computed when more
    // than one track has a known timescale and an active timestamp counter.
    if(state.trackTimescales.size >= 2) {

      let minPos = Infinity;
      let maxPos = -Infinity;
      let validCount = 0;
      let behindHandler: string | undefined;

      for(const [ trackId, timestamp ] of state.trackTimestamps) {

        const timescale = state.trackTimescales.get(trackId);

        if(timescale && (timestamp > 0n)) {

          const positionSec = Number(timestamp) / timescale;

          if(positionSec < minPos) {

            minPos = positionSec;
            behindHandler = state.trackHandlers.get(trackId);
          }

          if(positionSec > maxPos) {

            maxPos = positionSec;
          }

          validCount++;
        }
      }

      if(validCount >= 2) {

        const spreadMs = (maxPos - minPos) * 1000;

        state.sessionStats.syncSpreadCount++;
        state.sessionStats.syncSpreadSumMs += spreadMs;

        if(spreadMs < state.sessionStats.syncSpreadMinMs) {

          state.sessionStats.syncSpreadMinMs = spreadMs;
        }

        if(spreadMs > state.sessionStats.syncSpreadMaxMs) {

          state.sessionStats.syncSpreadMaxMs = spreadMs;
        }

        /* A spread at or past the bound opens an episode with one warning, the boundaries after it only record their spread and raise the episode's worst, and the
         * first boundary back under the bound closes it with one line...so a drift that persists for minutes writes a line at each end rather than one per
         * segment. A capture that ends with the episode still open writes the close report instead, from the latest boundary's record. The track behind is the
         * one whose timeline trails, and the capture carries one video track and one sound track, so a trailing track that is not the sound track is the video.
         */
        if(spreadMs >= SYNC_SPREAD_WARN_MS) {

          if(state.syncSpreadEpisode === null) {

            LOG.warn("This stream's audio and video timestamps are %dms apart at segment %d, beyond the %dms limit, so its sound may fall out of step with " +
              "its picture.", Math.round(spreadMs), state.segmentIndex, SYNC_SPREAD_WARN_MS);

            logCaptureLoad();

            state.sessionStats.syncSpreadEpisodeCount++;
          }

          state.syncSpreadEpisode = { behind: (behindHandler === "soun") ? "audio" : "video", latestMs: spreadMs,
            maxMs: Math.max(state.syncSpreadEpisode?.maxMs ?? spreadMs, spreadMs) };
        } else if(state.syncSpreadEpisode !== null) {

          LOG.info("This stream's audio and video timestamps are back within %dms of each other at segment %d, after drifting %dms apart at worst.",
            SYNC_SPREAD_WARN_MS, state.segmentIndex, Math.round(state.syncSpreadEpisode.maxMs));

          state.syncSpreadEpisode = null;
        }
      }
    }

    // Combine all fragment data into a single segment.
    const segmentData = Buffer.concat(state.fragmentBuffer);
    const segmentName = "segment" + String(state.segmentIndex) + ".m4s";

    storeSegment(streamId, segmentName, segmentData);

    // Increment segment index and mark the first segment as emitted.
    state.segmentIndex++;
    state.firstSegmentEmitted = true;

    // Prune duration and timestamp entries outside the playlist sliding window to prevent unbounded growth.
    const pruneThreshold = Math.max(0, state.segmentIndex - CONFIG.hls.maxSegments);

    for(const idx of state.segmentDurations.keys()) {

      if(idx < pruneThreshold) {

        state.segmentDurations.delete(idx);
        state.segmentTimestamps.delete(idx);
      }
    }

    // Prune discontinuity indices that have scrolled below the same window floor, folding each removed entry into prunedDiscontinuityCount so the
    // #EXT-X-DISCONTINUITY-SEQUENCE generatePlaylist() emits still accounts for every discontinuity that has left the front of the playlist. Without this carry, a long
    // stream would both leak the set unbounded and, once pruned, under-report the sequence and violate HLS monotonicity.
    state.prunedDiscontinuityCount += pruneDiscontinuityIndices(state.discontinuityIndices, pruneThreshold);

    // Clear the fragment buffer and reset segment-level tracking for the next segment.
    resetSegmentTracking();

    // Update the playlist.
    updatePlaylist(streamId, generatePlaylist(), clock.monotonic());
  }

  /**
   * Processes keyframe detection results for a moof box. Updates running statistics and logs a streaming:segmenter debug line when a segment doesn't start with
   * a keyframe. The interval between keyframes is a difference of the clock's monotonic readings, so a step of the time of day leaves the statistics alone.
   */
  function trackKeyframe(isKeyframe: Nullable<boolean>): void {

    const now = clock.monotonic();

    if(isKeyframe === true) {

      state.keyframeCount++;

      // Compute the interval from the previous keyframe. We need at least one prior keyframe for a meaningful interval.
      if(state.lastKeyframeTime !== null) {

        const intervalMs = now - state.lastKeyframeTime;

        state.totalKeyframeIntervalMs += intervalMs;

        if(intervalMs < state.minKeyframeIntervalMs) {

          state.minKeyframeIntervalMs = intervalMs;
        }

        if(intervalMs > state.maxKeyframeIntervalMs) {

          state.maxKeyframeIntervalMs = intervalMs;
        }

        LOG.debug("streaming:segmenter", "Keyframe detected, interval: %dms.", intervalMs);
      }

      state.lastKeyframeTime = now;
    } else if(isKeyframe === false) {

      state.nonKeyframeCount++;
    } else {

      state.indeterminateCount++;
    }

    // Check if this is the first moof in the current segment. A segment that doesn't start with a keyframe may cause frozen frames in downstream consumers.
    if(!state.segmentFirstMoofChecked) {

      state.segmentFirstMoofChecked = true;

      if(isKeyframe !== true) {

        state.segmentsWithoutLeadingKeyframe++;

        LOG.debug("streaming:segmenter", "Segment %d does not start with a keyframe.", state.segmentIndex);
      }
    }
  }

  /**
   * Handles a parsed MP4 box.
   */
  function handleBox(box: MP4Box): void {

    if(state.stopped) {

      return;
    }

    // Handle init segment boxes (ftyp, moov).
    if(!state.hasInit) {

      if((box.type === "ftyp") || (box.type === "moov")) {

        state.initBoxes.push(box.data);

        // The moov completes the init segment (the ftyp, when present, precedes it in initBoxes).
        if(box.type === "moov") {

          // Output the init segment.
          const initData = Buffer.concat(state.initBoxes);

          storeInitSegment(streamId, initData, clock.monotonic());

          state.hasInit = true;
          state.initSegment = initData;

          // Check whether the init content changed. Always true for a fresh stream, which continues nothing. A capture that continues an earlier one - a tab
          // replacement, or a resume across a restart - carries that capture's initialization, and an identical one suppresses the pending discontinuity.
          const initChanged = !previousInitSegment || !initData.equals(previousInitSegment);

          /* A continued capture whose initialization differs is the event worth counting in the field: the encoder came back with other parameters, so every
           * client re-initializes - an HLS client through the discontinuity and the re-emitted map URI, an MPEG-TS client through a connection end. One line per
           * occurrence, at a lifecycle event rather than per keyframe.
           */
          if(previousInitSegment && initChanged) {

            LOG.info("Capture parameters changed: the new initialization segment differs from the one this capture continues from.");
          }

          // Version the init URI for HLS cache busting. Incrementing the version makes the #EXT-X-MAP URI different from the previous playlist, forcing clients
          // to re-fetch the init segment. This prevents timescale mismatches when a capture's track timescales differ from the initialization it continues.
          if(initChanged) {

            state.initVersion++;
          }

          // Extract the per-track timescales and handler types from the moov box: the timescales for media-time EXTINF values, the handler types to name the
          // track behind in a spread episode. Wrapped in try/catch so a malformed moov never prevents stream startup - EXTINF falls back to the segment's elapsed
          // time if parsing fails.
          try {

            const trackInfo = parseMoovTrackInfo(box.data);

            for(const [ trackId, info ] of trackInfo) {

              state.trackHandlers.set(trackId, info.handlerType);
              state.trackTimescales.set(trackId, info.timescale);
            }

            if(state.trackTimescales.size === 0) {

              LOG.debug("streaming:segmenter", "No track info found in moov. EXTINF will use the elapsed-time fallback.");
            }
          } catch {

            LOG.debug("streaming:segmenter", "Failed to parse moov track info. EXTINF will use the elapsed-time fallback.");
          }

          // Log init segment details for debugging timescale or codec issues.
          const timescaleEntries: string[] = [];

          for(const [ trackId, timescale ] of state.trackTimescales) {

            timescaleEntries.push("track " + String(trackId) + "=" + String(timescale));
          }

          LOG.debug("streaming:segmenter", "Init segment received: %d bytes, version=%d, timescales=[%s].",
            initData.length, state.initVersion, timescaleEntries.join(", "));

          // Extract and log codec configuration from the moov for diagnostics. These parameters are needed to match preroll encoding with Chrome's output so
          // CDVR's transcoder sees consistent codec parameters across the preroll-to-real DISCONTINUITY boundary.
          try {

            const codecConfig = parseMoovCodecConfig(box.data);

            if(codecConfig.video) {

              LOG.debug("streaming:segmenter", "Video codec: profile=%d, profileCompatibility=0x%s, level=%d.",
                codecConfig.video.profile, codecConfig.video.profileCompatibility.toString(16).padStart(2, "0"), codecConfig.video.level);
            }

            if(codecConfig.audio) {

              // ISO/IEC 14496-3 AAC sampling-frequency index table, indexed by codecConfig.audio.sampleRateIndex.
              const sampleRates = [ 96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350 ];
              const sampleRate = sampleRates[codecConfig.audio.sampleRateIndex] ?? 0;

              LOG.debug("streaming:segmenter", "Audio codec: objectType=%d (AAC-LC=%d), sampleRate=%dHz (index=%d).",
                codecConfig.audio.objectType, codecConfig.audio.objectType === 2 ? 1 : 0, sampleRate, codecConfig.audio.sampleRateIndex);
            }
          } catch {

            LOG.debug("streaming:segmenter", "Failed to parse codec configuration from moov.");
          }

          /* A continued capture whose stored initialization declares other timescales than this one carries its counters in the stored scales: a resume
           * whose persisted initialization a different muxer wrote, its video at 16000 where this init reads 90000. Each counter is rescaled to this init's
           * timescale for its track, rounded to nearest, so the timeline continues at the live scale rather than converting the stored counters at the wrong
           * one. The segment index and the discontinuity count are counts, not media time, so they continue as they are.
           */
          if(continuedTrackTimestamps && previousInitSegment) {

            const storedTracks = parseInitSegmentTrackInfo(previousInitSegment);
            const storedTimescales = new Map(Array.from(storedTracks, ([ trackId, info ]): [ number, number ] => [ trackId, info.timescale ]));
            const rescaled = rescaleTrackCounters({ counters: continuedTrackTimestamps, from: storedTimescales, to: state.trackTimescales });

            if(rescaled !== continuedTrackTimestamps) {

              LOG.debug("streaming:segmenter", "Rescaled the continued track counters from the stored timescales [%s] to the live timescales [%s].",
                formatTimescales(storedTimescales), formatTimescales(state.trackTimescales));

              continuedTrackTimestamps = rescaled;
              state.trackTimestamps = new Map(rescaled);
            }
          }

          // Compute the normalized reference position the per-track offsets derive from when this segmenter continues earlier counters. computeTimelinePosition,
          // the timeline conversion in the parser module, converts the counters to seconds via the new moov's timescales (the stored counters having been
          // rescaled to them above), then averages across tracks to produce a single shared position - the same position the resume line reports from persisted counters.
          // Deriving every per-track offset from this shared reference removes the drift independent per-track counters would freeze at the moment of replacement,
          // while the distance between the capture's first decode times, its own alignment, is kept. A null result, when no track carries both a counter and a
          // timescale, leaves the reference unset.
          if(continuedTrackTimestamps) {

            state.normalizedReferencePositionSec = computeTimelinePosition({ timescales: state.trackTimescales, trackTimestamps: continuedTrackTimestamps });
          }

          // When preroll is active, override the normalized reference position with the total preroll duration in seconds. This makes the capture's real
          // content PTS continue from where the preroll ended, eliminating the PTS discontinuity at the preroll-to-live boundary. Without this, the capture
          // starts at PTS 0, causing CDVR's remuxer to detect a PTS reset and apply a sentinel pts_offset (1152921504606840.75) that breaks the Apple TV's timeline
          // display. With continuous PTS, the remuxer sees smooth progression and computes a normal offset. This overrides any resume-based reference because the
          // new session's preroll PTS timeline takes precedence over the prior session's timestamps. The offset is the total of the variant the stream registered
          // with, the one its preroll playlist served: the passes of its loop up to the boundary its switch to live set, times the variant's pass span, its longest
          // track's, so the earliest live track opens at or after every placeholder track's end, within half a tick of its own timescale.
          if((state.prerollSegmentCount > 0) && state.prerollVariant) {

            state.normalizedReferencePositionSec = getPrerollTotalDurationSec(state.prerollVariant, state.prerollSegmentCount);
          }

          // Suppress the discontinuity marker when codec parameters are unchanged (byte-identical init). This avoids an unnecessary decoder flush on the client.
          if(!initChanged && state.pendingDiscontinuity) {

            state.pendingDiscontinuity = false;
          }
        }

        return;
      }
    }

    // Handle media fragment boxes (moof, mdat).
    if(box.type === "moof") {

      // Start of a new fragment. Check whether we should cut a segment before adding this moof to the buffer.
      if(state.fragmentBuffer.length > 0) {

        if(!state.firstSegmentEmitted) {

          // Fast path: emit the first segment as soon as we have one complete moof+mdat pair.
          outputSegment();
        } else {

          /* A fragment arrives once per keyframe interval, which is the segment duration, so the cut fires within half an interval of the target and the
           * fragment nearest it closes the segment. A cut that waited for the full duration would pass on a fragment that arrived a little before it and
           * close the segment one fragment later, doubling every segment after the first.
           */
          const elapsedMs = clock.monotonic() - state.segmentStartTime;
          const targetMs = segmentDuration * 1000;
          const toleranceMs = (keyFrameIntervalSecondsFor(segmentDuration) * 1000) / 2;

          if(elapsedMs >= (targetMs - toleranceMs)) {

            outputSegment();
          }
        }
      }

      // Rewrite tfdt.baseMediaDecodeTime in each traf by adding a constant per-track offset to the capture's original values. This preserves the capture's own
      // inter-track alignment rather than regenerating timestamps from trun durations (which accumulates drift). The offset is 0 when the segmenter continues no
      // counters and has no preroll (pure pass-through). When it continues earlier counters (a tab replacement or a resume) or follows a preroll, offsets are
      // derived from a normalized reference position, the shared position in seconds the earliest track anchors to while every other keeps its distance from it -
      // see normalizedReferencePositionSec and anchoredTrackOffsets.
      // Wrapped in try/catch so a malformed moof never crashes the segmenter - the segment passes through with the capture's original timestamps, which is better
      // than dropping it entirely.
      try {

        const trackResults = offsetMoofTimestamps(box.data, state.trackOffsets);

        // The tracks first seen in this moof, each with its first decode time, so they anchor together and a track first seen alone in a later moof anchors on
        // itself.
        const firstTfdts = new Map<number, bigint>();

        for(const [ trackId, result ] of trackResults) {

          if(!state.trackOffsetsInitialized.has(trackId)) {

            firstTfdts.set(trackId, result.originalTfdt);
          }
        }

        // When a normalized reference position is available (continued counters or a preroll), the tracks first seen here anchor to it together: the earliest
        // lands on the reference and every other keeps its distance from it. A track the anchoring leaves out, its timescale unknown, falls back to its own
        // continued counter, or to 0 when it has none.
        const anchored = ((firstTfdts.size > 0) && (state.normalizedReferencePositionSec !== null)) ?
          anchoredTrackOffsets({ firstTfdts, referenceSec: state.normalizedReferencePositionSec, timescales: state.trackTimescales }) : null;

        // Two-pass offset handling. The first call above applied every already-known track's stored offset in place, leaving any track first seen in this moof at the
        // capture's original tfdt (an absent trackId is a 0n no-op write). This loop computes and stores each newly seen track's offset and records it in newOffsets -
        // the offsets finalized this moof, and only those. The corrective call below applies exactly newOffsets, so a track the first call already offset stays untouched
        // (absent from newOffsets, a 0n no-op) while a track initialized here is offset exactly once. No track's offset can be applied twice regardless of how tracks
        // stagger their first trafs across moofs.
        const newOffsets = new Map<number, bigint>();

        let needsRewrite = false;

        for(const [ trackId, firstTfdt ] of firstTfdts) {

          const initialValue = continuedTrackTimestamps?.get(trackId);
          const offset = anchored?.get(trackId) ?? ((initialValue !== undefined) ? (initialValue - firstTfdt) : 0n);

          state.trackOffsets.set(trackId, offset);
          state.trackOffsetsInitialized.add(trackId);
          newOffsets.set(trackId, offset);

          if(offset !== 0n) {

            needsRewrite = true;
          }

          LOG.debug("streaming:segmenter", "Initialized offset for track %d: %s (initial=%s, capture=%s).",
            trackId, String(offset), String(initialValue ?? 0n), String(firstTfdt));
        }

        // Corrective rewrite, scoped to the tracks initialized this moof. Those tracks still hold the capture's original tfdt (the first call left them at 0n), so
        // this single re-call with newOffsets applies each of their offsets exactly once. Already-known tracks are absent from newOffsets and pass through as 0n no-op
        // writes, so they cannot be offset a second time. Skipped entirely when no newly initialized track carries a nonzero offset.
        if(needsRewrite) {

          offsetMoofTimestamps(box.data, newOffsets);
        }

        // Track "next expected" for the continuity snapshot a successor reads and the resume state getTrackTimestamps() persists, and accumulate durations for EXTINF.
        for(const [ trackId, result ] of trackResults) {

          const trackOffset = state.trackOffsets.get(trackId) ?? 0n;

          state.trackTimestamps.set(trackId, result.originalTfdt + trackOffset + result.duration);

          // Accumulate duration for media-time EXTINF computation. No sanity check needed - the capture's trun durations are trusted.
          if(result.duration > 0n) {

            const prev = state.segmentTrackDurations.get(trackId) ?? 0n;

            state.segmentTrackDurations.set(trackId, prev + result.duration);
          }
        }
      } catch {

        state.sessionStats.malformedMoofCount++;

        LOG.debug("streaming:segmenter", "Failed to apply offset to moof timestamps.");
      }

      // While the streaming:segmenter debug category is on, parse traf/trun sample flags to detect whether this moof starts with a keyframe. The category is read
      // here, at each fragment, so a toggle on the debug page applies from the next fragment, and with no debug pattern set the read is one boolean. Wrapped in
      // try/catch for failure isolation - a malformed moof should never crash the segmenter.
      if(isCategoryEnabled("streaming:segmenter")) {

        try {

          const isKeyframe = detectMoofKeyframe(box.data);

          trackKeyframe(isKeyframe);
        } catch {

          state.indeterminateCount++;
        }
      }

      // Add moof to the fragment buffer.
      state.fragmentBuffer.push(box.data);

      return;
    }

    if(box.type === "mdat") {

      // Add mdat to the fragment buffer.
      state.fragmentBuffer.push(box.data);

      return;
    }

    // Other box types (styp, sidx, etc.) are passed through to the current segment.
    if(state.hasInit) {

      state.fragmentBuffer.push(box.data);
    }
  }

  // Create the MP4 box parser.
  const parser = createMP4BoxParser(handleBox);

  /**
   * Handles data from the input stream.
   */
  function handleData(chunk: Buffer): void {

    if(state.stopped) {

      return;
    }

    try {

      parser.push(chunk);
    } catch(error) {

      onError(toError(error));
    }
  }

  /**
   * Writes the close report when the segmenter's capture ends with a spread episode open, from the latest boundary's record, and ends the episode, so whichever
   * end reaches it first writes the report and no later one repeats it. Every end calls it through the piped input's bound writer, which carries the stream the
   * segmenter was piped for even from a stop that runs outside any stream's context, as the dispose at every termination does.
   */
  function reportOpenEpisode(): void {

    const episode = state.syncSpreadEpisode;

    if(episode === null) {

      return;
    }

    state.syncSpreadEpisode = null;

    LOG.info("This stream's audio and video timestamps were still %dms apart when its capture ended, %dms at worst, with its %s behind.",
      Math.round(episode.latestMs), Math.round(episode.maxMs), episode.behind);
  }

  /**
   * Handles the end of the input stream.
   */
  function handleEnd(): void {

    if(state.stopped) {

      return;
    }

    // Output any remaining data as a final segment, whose boundary measures the spread once more before the close report reads the episode.
    if(state.fragmentBuffer.length > 0) {

      outputSegment();
    }

    state.stopped = true;
    parser.flush();
    input?.reportEpisode();
    onStop();
  }

  /**
   * Handles input stream errors.
   */
  function handleError(error: Error): void {

    if(state.stopped) {

      return;
    }

    state.stopped = true;
    parser.flush();
    input?.reportEpisode();
    onError(error);
  }

  // The live continuity reads, named once so the individual getters and the snapshot below are the same reads rather than two sets that could drift. Each copies
  // what it returns, so a caller holding a snapshot is unaffected by the segments this segmenter goes on to produce.
  const readInitVersion = (): number => state.initVersion;
  const readSegmentHistory = (): SegmentHistory => ({

    discontinuityIndices: new Set(state.discontinuityIndices),
    prunedDiscontinuityCount: state.prunedDiscontinuityCount,
    segmentDurations: new Map(state.segmentDurations),
    segmentTimestamps: new Map(state.segmentTimestamps)
  });
  const readSegmentIndex = (): number => state.segmentIndex;
  const readSessionStats = (): SessionStats => ({ ...state.sessionStats });
  const readTrackTimestamps = (): Map<number, bigint> => new Map(state.trackTimestamps);

  return {

    getContinuitySnapshot: (): SegmenterContinuity => ({

      initialTrackTimestamps: readTrackTimestamps(),
      previousInitSegment: state.initSegment,
      priorSegmentHistory: readSegmentHistory(),
      priorSessionStats: readSessionStats(),
      startingInitVersion: readInitVersion(),
      startingSegmentIndex: readSegmentIndex()
    }),

    getDiscontinuityCount: (): number => state.prunedDiscontinuityCount + state.discontinuityIndices.size,

    getInitSegment: (): Nullable<Buffer> => state.initSegment,

    getInitVersion: readInitVersion,

    getKeyframeStats: (): KeyframeStats => ({

      averageKeyframeIntervalMs: (state.keyframeCount >= 2) ? (state.totalKeyframeIntervalMs / (state.keyframeCount - 1)) : 0,
      indeterminateCount: state.indeterminateCount,
      keyframeCount: state.keyframeCount,
      maxKeyframeIntervalMs: (state.keyframeCount >= 2) ? state.maxKeyframeIntervalMs : 0,
      minKeyframeIntervalMs: (state.keyframeCount >= 2) ? state.minKeyframeIntervalMs : 0,
      nonKeyframeCount: state.nonKeyframeCount,
      segmentsWithoutLeadingKeyframe: state.segmentsWithoutLeadingKeyframe
    }),

    getSegmentIndex: readSegmentIndex,

    getSessionStats: readSessionStats,

    getTrackTimestamps: readTrackTimestamps,

    markDiscontinuity: (): void => {

      if(state.stopped) {

        return;
      }

      // Flush any accumulated fragments as a short segment so pre-recovery and post-recovery content are cleanly separated.
      outputSegment();

      state.pendingDiscontinuity = true;
    },

    pipe: (stream: Readable): void => {

      /* Each input listener is bound to the context pipe runs in, as the capture session binds its own readers, because the capture stream emits from its
       * recording socket's callbacks, outside any stream's context, and every line the segmenter writes from its input belongs to the stream it was piped for.
       * The bound references are the ones attached, so they are the ones stop removes. The close report's writer takes the same bind, because stop runs from
       * the session's dispose, which every termination runs outside the stream's context.
       */
      input = { data: AsyncLocalStorage.bind(handleData), end: AsyncLocalStorage.bind(handleEnd), error: AsyncLocalStorage.bind(handleError),
        reportEpisode: AsyncLocalStorage.bind(reportOpenEpisode), stream };

      stream.on("data", input.data);
      stream.on("end", input.end);
      stream.on("error", input.error);
    },

    stop: (): void => {

      if(state.stopped) {

        return;
      }

      state.stopped = true;

      // Remove listeners from input stream.
      if(input) {

        input.stream.removeListener("data", input.data);
        input.stream.removeListener("end", input.end);
        input.stream.removeListener("error", input.error);
      }

      // Flush the parser.
      parser.flush();

      // A segmenter never piped measured nothing, so only a piped one can hold an episode to report.
      input?.reportEpisode();
    }
  };
}
