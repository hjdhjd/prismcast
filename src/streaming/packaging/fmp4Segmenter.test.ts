/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fmp4Segmenter.test.ts: Unit tests for the fMP4 segmenter module. createFMP4Segmenter pipes a Readable input through createMP4BoxParser, accumulates fragments,
 * stores them via hlsSegments.storeSegment, and emits playlists via hlsSegments.updatePlaylist. It is driven here with synthetic boxes against a registered stream,
 * asserting its cutting and storage, its continuity handoff (snapshot, segment history, discontinuity count) and its resumed-preroll windows. The formatters
 * (formatKeyframeStatsSummary, formatSessionStatsSummary) are pure string-builders that earn full coverage here. The discontinuity-sequence helpers
 * (pruneDiscontinuityIndices, computeDiscontinuitySequence) are the SSOT for keeping discontinuityIndices bounded over a long stream while preserving a correct,
 * monotonic #EXT-X-DISCONTINUITY-SEQUENCE across the prune boundary - the tests assert both properties at once. Real Chrome-capture fMP4 remains an end-to-end concern
 * only for codec/timescale fidelity.
 */

import type { FMP4SegmenterResult, KeyframeStats, SessionStats } from "./fmp4Segmenter.ts";
import { LOG, getStreamId, initDebugFilter, runWithStreamContext } from "../../utils/index.ts";
import { SYNC_SPREAD_WARN_MS, computeDiscontinuitySequence, createFMP4Segmenter, formatKeyframeStatsSummary, formatSessionStatsSummary,
  pruneDiscontinuityIndices, rescaleTrackCounters } from "./fmp4Segmenter.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { getInitSegment, getPlaylist, getSegment, getSegmentCount, storeSegment } from "../hlsSegments.ts";
import { getStream, registerStream, unregisterStream } from "../registry.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { PassThrough } from "node:stream";
import type { PrerollVariantKey } from "./preroll.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { buildResumeContinuity } from "../setup/captureSegmenter.ts";
import { format } from "node:util";
import { setImmediate as immediate } from "node:timers/promises";
import { keyFrameIntervalSecondsFor } from "../codec.ts";
import { makeBox } from "../../testing.helpers.ts";
import { makeRegistryEntry } from "../registry.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import os from "node:os";
import { presetVariantKey } from "./preroll.helpers.ts";

// The preroll variant the resumed-preroll rows' segmenters list, whose codec, surface, cadence and level their preroll URLs name. Its surface is not the default
// preset's, because a segmenter that read the preset's key in place of the one it carries would otherwise build the same URLs and pass.
const PREROLL_VARIANT: PrerollVariantKey = { cadence: 2, codec: "h264", height: 1080, level: "4.2", width: 1920 };

/* makeKeyframeStats builds a KeyframeStats literal with sensible zeros. Tests override only the fields they assert on.
 */
function makeKeyframeStats(overrides: Partial<KeyframeStats> = {}): KeyframeStats {

  return {

    averageKeyframeIntervalMs: 0,
    indeterminateCount: 0,
    keyframeCount: 0,
    maxKeyframeIntervalMs: 0,
    minKeyframeIntervalMs: 0,
    nonKeyframeCount: 0,
    segmentsWithoutLeadingKeyframe: 0,
    ...overrides
  };
}

/* makeSessionStats builds a SessionStats literal with sensible zeros. Tests override only the fields they assert on.
 */
function makeSessionStats(overrides: Partial<SessionStats> = {}): SessionStats {

  return {

    malformedMoofCount: 0,
    syncSpreadCount: 0,
    syncSpreadEpisodeCount: 0,
    syncSpreadMaxMs: 0,
    syncSpreadMinMs: 0,
    syncSpreadSumMs: 0,
    tabReplacementCount: 0,
    ...overrides
  };
}

describe("rescaleTrackCounters", () => {

  test("rescales each counter to its track's new timescale, rounded to nearest, and keeps a track whose timescales agree", () => {

    const rescaled = rescaleTrackCounters({ counters: new Map([ [ 1, 1928001n ], [ 2, 6072000n ] ]), from: new Map([ [ 1, 16000 ], [ 2, 48000 ] ]),
      to: new Map([ [ 1, 90000 ], [ 2, 48000 ] ]) });

    // 1928001 at 16000 is 10845005.625 at 90000, which rounds to 10845006.
    assert.deepEqual(Array.from(rescaled), [ [ 1, 10845006n ], [ 2, 6072000n ] ]);
  });

  test("answers the counters themselves when no track's timescale differs, so a continuation in the same scales is untouched", () => {

    const counters = new Map([ [ 1, 10845000n ], [ 2, 6072000n ] ]);

    assert.equal(rescaleTrackCounters({ counters, from: new Map([ [ 1, 90000 ], [ 2, 48000 ] ]), to: new Map([ [ 1, 90000 ], [ 2, 48000 ] ]) }), counters);
  });
});

describe("formatKeyframeStatsSummary", () => {

  test("returns the empty string when no moof boxes were processed", () => {

    // Boundary: zero total moofs short-circuits before formatting. The empty-string contract lets the lifecycle log builder skip the keyframe summary entirely.
    assert.equal(formatKeyframeStatsSummary(makeKeyframeStats()), "");
  });

  test("formats the canonical 100% keyframe case with interval statistics", () => {

    const stats = makeKeyframeStats({

      averageKeyframeIntervalMs: 2000,
      keyframeCount: 2490,
      maxKeyframeIntervalMs: 2100,
      minKeyframeIntervalMs: 1900
    });

    assert.equal(formatKeyframeStatsSummary(stats), "Keyframes: 2490 of 2490 moofs (100.0%), interval 1.9-2.1s avg 2.0s.");
  });

  test("formats the partial-keyframe case with non-keyframe segments noted", () => {

    const stats = makeKeyframeStats({

      averageKeyframeIntervalMs: 3100,
      keyframeCount: 85,
      maxKeyframeIntervalMs: 12400,
      minKeyframeIntervalMs: 1800,
      nonKeyframeCount: 113,
      segmentsWithoutLeadingKeyframe: 5
    });

    assert.equal(formatKeyframeStatsSummary(stats), "Keyframes: 85 of 198 moofs (42.9%), interval 1.8-12.4s avg 3.1s, 5 segments without leading keyframe.");
  });

  test("uses singular 'segment' when only one segment lacks a leading keyframe", () => {

    // Boundary: pluralization branch.
    const stats = makeKeyframeStats({

      averageKeyframeIntervalMs: 2000,
      keyframeCount: 99,
      maxKeyframeIntervalMs: 2100,
      minKeyframeIntervalMs: 1900,
      segmentsWithoutLeadingKeyframe: 1
    });

    assert.match(formatKeyframeStatsSummary(stats), /1 segment without leading keyframe\.$/);
  });

  test("omits interval statistics when fewer than 2 keyframes were detected", () => {

    // Boundary: a single keyframe doesn't yield a meaningful min/max/avg interval. The formatter must skip the interval suffix in that case.
    const stats = makeKeyframeStats({

      keyframeCount: 1,
      nonKeyframeCount: 5
    });

    const summary = formatKeyframeStatsSummary(stats);

    assert.match(summary, /Keyframes: 1 of 6 moofs/);
    assert.doesNotMatch(summary, /interval/, "no interval phrase when keyframeCount < 2");
  });

  test("counts indeterminate moofs in the totalMoofs denominator", () => {

    // The total includes keyframe + nonKeyframe + indeterminate. Locks the inclusion contract so percentage math reflects all observed boxes.
    const stats = makeKeyframeStats({

      indeterminateCount: 10,
      keyframeCount: 0,
      nonKeyframeCount: 0
    });

    const summary = formatKeyframeStatsSummary(stats);

    assert.match(summary, /Keyframes: 0 of 10 moofs/, "indeterminate moofs included in the total");
  });
});

describe("formatSessionStatsSummary", () => {

  test("returns the empty string when no sync measurements have been recorded", () => {

    // Boundary: zero syncSpreadCount short-circuits before formatting.
    assert.equal(formatSessionStatsSummary(makeSessionStats(), 0), "");
  });

  test("formats the canonical no-events session", () => {

    const stats = makeSessionStats({

      syncSpreadCount: 100,
      syncSpreadMaxMs: 25.7,
      syncSpreadMinMs: 0.7,
      syncSpreadSumMs: 1200
    });

    assert.equal(formatSessionStatsSummary(stats, 1725), "Session: 1725 segments, A-V sync: mean 12.0ms, min 0.7ms, max 25.7ms.");
  });

  test("appends tab replacement count when present (singular form)", () => {

    const stats = makeSessionStats({

      syncSpreadCount: 50,
      syncSpreadMaxMs: 24.3,
      syncSpreadMinMs: 1.7,
      syncSpreadSumMs: 525,
      tabReplacementCount: 1
    });

    assert.match(formatSessionStatsSummary(stats, 485), /1 tab replacement\.$/);
  });

  test("appends tab replacement count with plural 's' for multiple replacements", () => {

    const stats = makeSessionStats({

      syncSpreadCount: 50,
      syncSpreadMaxMs: 24.3,
      syncSpreadMinMs: 1.7,
      syncSpreadSumMs: 525,
      tabReplacementCount: 2
    });

    assert.match(formatSessionStatsSummary(stats, 485), /2 tab replacements\.$/);
  });

  test("appends malformed moof count when present (singular form)", () => {

    const stats = makeSessionStats({

      malformedMoofCount: 1,
      syncSpreadCount: 30,
      syncSpreadMaxMs: 30.1,
      syncSpreadMinMs: 2.0,
      syncSpreadSumMs: 456
    });

    assert.match(formatSessionStatsSummary(stats, 100), /1 malformed moof\.$/);
  });

  test("appends malformed moof count with plural 's' for multiple", () => {

    const stats = makeSessionStats({

      malformedMoofCount: 3,
      syncSpreadCount: 30,
      syncSpreadMaxMs: 30.1,
      syncSpreadMinMs: 2.0,
      syncSpreadSumMs: 456
    });

    assert.match(formatSessionStatsSummary(stats, 100), /3 malformed moofs\.$/);
  });

  test("composes both tab replacement and malformed moof segments together", () => {

    const stats = makeSessionStats({

      malformedMoofCount: 3,
      syncSpreadCount: 30,
      syncSpreadMaxMs: 30.1,
      syncSpreadMinMs: 2.0,
      syncSpreadSumMs: 456,
      tabReplacementCount: 1
    });

    const summary = formatSessionStatsSummary(stats, 100);

    assert.match(summary, /1 tab replacement,/);
    assert.match(summary, /3 malformed moofs\.$/);
  });

  test("appends the sync episode count between the tab replacement and malformed moof counts, with plural 's' for more than one", () => {

    const stats = makeSessionStats({

      malformedMoofCount: 3,
      syncSpreadCount: 30,
      syncSpreadEpisodeCount: 2,
      syncSpreadMaxMs: 4360,
      syncSpreadMinMs: 2.0,
      syncSpreadSumMs: 456,
      tabReplacementCount: 1
    });

    assert.equal(formatSessionStatsSummary(stats, 100),
      "Session: 100 segments, A-V sync: mean 15.2ms, min 2.0ms, max 4360.0ms, 1 tab replacement, 2 sync episodes, 3 malformed moofs.");
    assert.match(formatSessionStatsSummary({ ...stats, malformedMoofCount: 0, syncSpreadEpisodeCount: 1, tabReplacementCount: 0 }, 100),
      /max 4360\.0ms, 1 sync episode\.$/, "one episode reads in the singular");
  });

  test("computes mean A-V sync as syncSpreadSumMs / syncSpreadCount with one decimal", () => {

    // Boundary: the mean computation uses .toFixed(1). 33.45 / 3 = 11.15 -> "11.2" via toFixed rounding.
    const stats = makeSessionStats({

      syncSpreadCount: 3,
      syncSpreadMaxMs: 20,
      syncSpreadMinMs: 5,
      syncSpreadSumMs: 33.45
    });

    assert.match(formatSessionStatsSummary(stats, 1), /mean 11\.2ms/);
  });
});

describe("pruneDiscontinuityIndices", () => {

  test("removes indices strictly below the threshold and returns the count removed", () => {

    // Indices 0, 5, 10 are below the threshold of 12; 12 and 20 are kept (12 is not strictly below).
    const indices = new Set<number>([ 0, 5, 10, 12, 20 ]);

    const removed = pruneDiscontinuityIndices(indices, 12);

    assert.equal(removed, 3);
    assert.deepEqual([...indices].sort((a, b) => a - b), [ 12, 20 ]);
  });

  test("is a no-op returning zero when no index falls below the threshold", () => {

    const indices = new Set<number>([ 30, 31, 99 ]);

    assert.equal(pruneDiscontinuityIndices(indices, 30), 0);
    assert.equal(indices.size, 3);
  });

  test("empties the set and returns the full count when every index is below the threshold", () => {

    const indices = new Set<number>([ 1, 2, 3 ]);

    assert.equal(pruneDiscontinuityIndices(indices, 100), 3);
    assert.equal(indices.size, 0);
  });
});

describe("computeDiscontinuitySequence", () => {

  test("returns undefined when the stream has no discontinuity history", () => {

    // No tracked and no pruned discontinuities means the tag must be omitted entirely - the undefined contract signals that to the playlist builder.
    assert.equal(computeDiscontinuitySequence({ discontinuityIndices: new Set(), prunedDiscontinuityCount: 0, startIndex: 50 }), undefined);
  });

  test("returns 0 when discontinuities exist but none have scrolled below the window start", () => {

    // Discontinuities exist in the window, so the tag is emitted, but its value is 0 because none precede the window start. This is distinct from undefined.
    assert.equal(computeDiscontinuitySequence({ discontinuityIndices: new Set([ 12, 18 ]), prunedDiscontinuityCount: 0, startIndex: 10 }), 0);
  });

  test("counts only tracked indices strictly below the window start", () => {

    // Indices 3 and 8 precede startIndex 10; 10 and 14 do not (10 is not strictly below).
    assert.equal(computeDiscontinuitySequence({ discontinuityIndices: new Set([ 3, 8, 10, 14 ]), prunedDiscontinuityCount: 0, startIndex: 10 }), 2);
  });

  test("adds the pruned count to the tracked-below-start count", () => {

    // Five discontinuities already scrolled off and were pruned; two more are tracked below the window start - the sequence is the sum, 7.
    assert.equal(computeDiscontinuitySequence({ discontinuityIndices: new Set([ 30, 33, 90 ]), prunedDiscontinuityCount: 5, startIndex: 40 }), 7);
  });

  test("emits a value (not undefined) when only pruned discontinuities remain in the history", () => {

    // The set is empty but discontinuities have been pruned, so the history is non-empty and the tag must still be emitted with the pruned count.
    assert.equal(computeDiscontinuitySequence({ discontinuityIndices: new Set(), prunedDiscontinuityCount: 4, startIndex: 200 }), 4);
  });
});

describe("discontinuity-sequence bounded growth and prune-boundary correctness", () => {

  // This integrated test replays the outputSegment() prune loop and the generatePlaylist() sequence computation over a long synthetic stream, asserting two properties
  // at once: (1) discontinuityIndices stays bounded by the sliding window size, and (2) the emitted DISCONTINUITY-SEQUENCE matches an unbounded oracle at every
  // step - including across the prune boundary where indices begin scrolling out of the set, the boundary the prune must respect. The oracle is a never-pruned set
  // counted with idx < startIndex, so any divergence after pruning surfaces immediately.
  test("stays bounded while reproducing the unbounded discontinuity-sequence oracle at every step", () => {

    const maxSegments = 6;
    const totalSegments = 500;

    // A discontinuity is recorded on every fourth segment, dense enough to keep entries flowing through the window and across the prune boundary repeatedly.
    const discontinuityEvery = 4;

    // Bounded production state mirrors SegmenterState: a pruned set plus a running pruned counter.
    const boundedIndices = new Set<number>();

    let prunedDiscontinuityCount = 0;

    // Oracle state mirrors the original unbounded implementation: a set that is never pruned.
    const oracleIndices = new Set<number>();

    // The maximum size discontinuityIndices ever reaches under bounded pruning. A correct prune keeps this at or below the window span.
    let maxBoundedSize = 0;

    for(let segmentIndex = 0; segmentIndex < totalSegments; segmentIndex++) {

      // Record a discontinuity at this index in both the bounded set and the unbounded oracle.
      if((segmentIndex % discontinuityEvery) === 0) {

        boundedIndices.add(segmentIndex);
        oracleIndices.add(segmentIndex);
      }

      // Advance to the next index exactly as outputSegment() does after storing a segment, then prune to the window floor.
      const nextSegmentIndex = segmentIndex + 1;
      const pruneThreshold = Math.max(0, nextSegmentIndex - maxSegments);

      prunedDiscontinuityCount += pruneDiscontinuityIndices(boundedIndices, pruneThreshold);

      if(boundedIndices.size > maxBoundedSize) {

        maxBoundedSize = boundedIndices.size;
      }

      // Compute the window start the same way generatePlaylist() does for a mature stream (realSegmentCount >= maxSegments), which equals the prune threshold. This is
      // the boundary case the fix must get right: startIndex never dips below the prune threshold, so pruned indices are always strictly below startIndex.
      const startIndex = Math.max(0, nextSegmentIndex - maxSegments);

      const bounded = computeDiscontinuitySequence({ discontinuityIndices: boundedIndices, prunedDiscontinuityCount, startIndex });

      // The oracle: the original unbounded computation - undefined when no discontinuity history exists, otherwise the count of all indices below startIndex.
      let oracle: number | undefined;

      if(oracleIndices.size > 0) {

        let count = 0;

        for(const idx of oracleIndices) {

          if(idx < startIndex) {

            count++;
          }
        }

        oracle = count;
      }

      assert.equal(bounded, oracle, "bounded sequence must equal the unbounded oracle at segment " + String(segmentIndex));
    }

    // Bounded growth: a correct prune never lets the set exceed the number of indices that can coexist within one window span. With a discontinuity every
    // discontinuityEvery segments and a maxSegments window, at most ceil(maxSegments / discontinuityEvery) indices are ever resident, far below the
    // ceil(totalSegments / discontinuityEvery) a never-pruned set accumulates.
    assert.ok(maxBoundedSize <= maxSegments, "discontinuityIndices must stay bounded by the window span, saw " + String(maxBoundedSize));
    assert.equal(oracleIndices.size, Math.ceil(totalSegments / discontinuityEvery), "oracle accumulated every discontinuity, confirming the unbounded baseline");

    // The pruned counter must have absorbed every discontinuity that scrolled out, leaving only the still-resident ones in the bounded set.
    assert.equal(prunedDiscontinuityCount + boundedIndices.size, oracleIndices.size, "pruned count plus resident indices must equal the total discontinuity history");
  });
});

/* makeAndRegisterStream wraps the canonical makeRegistryEntry factory with registerStream so createFMP4Segmenter has a real registered stream to store init
 * segments, media segments, and playlists against - every hlsSegments.ts accessor gates on getStream(streamId) and silently no-ops for an unregistered id.
 */
function makeAndRegisterStream(): { streamId: number } {

  const entry = makeRegistryEntry();

  registerStream(entry);

  return { streamId: entry.id };
}

/* makeTfhd constructs a minimal tfhd (track fragment header) box carrying a trackId and an optional default sample duration - the two fields
 * offsetMoofTimestamps() and its trun-duration accumulation need to process a fragment without throwing.
 */
function makeTfhd(options: { defaultSampleDuration?: number; trackId: number }): Buffer {

  let flags = 0;
  const optional: number[] = [];

  if(options.defaultSampleDuration !== undefined) {

    flags |= 0x000008;
    optional.push(options.defaultSampleDuration);
  }

  // tfhd payload: 4 bytes version+flags, 4 bytes trackId, then optional fields.
  const payload = Buffer.alloc(8 + optional.length * 4);

  payload.writeUInt32BE(flags, 0);
  payload.writeUInt32BE(options.trackId, 4);

  for(let i = 0; i < optional.length; i++) {

    payload.writeUInt32BE(optional[i] ?? 0, 8 + i * 4);
  }

  return makeBox("tfhd", payload);
}

/* makeTfdt constructs a minimal tfdt (track fragment decode time) box with version 0 (32-bit baseMediaDecodeTime).
 */
function makeTfdt(baseMediaDecodeTime: number): Buffer {

  const payload = Buffer.alloc(8);

  payload.writeUInt32BE(0, 0);
  payload.writeUInt32BE(baseMediaDecodeTime, 4);

  return makeBox("tfdt", payload);
}

/* makeTrun constructs a minimal trun (track fragment run) box carrying just a sample count with no per-sample duration bit, so extractTrunTotalDuration()
 * falls back to the parent tfhd's defaultSampleDuration * sampleCount.
 */
function makeTrun(options: { sampleCount: number }): Buffer {

  const payload = Buffer.alloc(8);

  payload.writeUInt32BE(0, 0);
  payload.writeUInt32BE(options.sampleCount, 4);

  return makeBox("trun", payload);
}

/* makeTraf assembles a traf (track fragment) box from its child tfhd/tfdt/trun boxes.
 */
function makeTraf(...children: Buffer[]): Buffer {

  return makeBox("traf", Buffer.concat(children));
}

/* makeMoof assembles a moof (movie fragment) box from its traf children.
 */
function makeMoof(...trafs: Buffer[]): Buffer {

  return makeBox("moof", Buffer.concat(trafs));
}

/* makeFtyp builds a minimal ftyp box. Its payload content is irrelevant to the segmenter - only its raw bytes matter, since storeInitSegment() persists
 * ftyp+moov verbatim and the byte-identical-init suppression test below depends on feeding byte-identical ftyp+moov pairs across two segmenter instances.
 */
function makeFtyp(): Buffer {

  return makeBox("ftyp", Buffer.from("isom"));
}

/* makeMoov builds a minimal moov box with no trak children. parseMoovTrackInfo() and parseMoovCodecConfig() walk zero tracks against this payload and
 * degrade gracefully - an empty timescale map, no identified video track, and an elapsed-time EXTINF fallback - exactly as they would for a malformed real moov.
 */
function makeMoov(): Buffer {

  return makeBox("moov", Buffer.alloc(0));
}

/* makeMdat builds an mdat box wrapping the given payload string as its media bytes.
 */
function makeMdat(payload: string): Buffer {

  return makeBox("mdat", Buffer.from(payload));
}

/* makeTestMoof builds a moof carrying one traf for the given track: a tfhd declaring the track and a nominal default sample duration, a tfdt at
 * baseMediaDecodeTime 0, and a one-sample trun. This is the minimal structure offsetMoofTimestamps() needs to process a fragment without throwing; none of
 * the tests below assert on the resulting media-time values, only on segment-cutting and storage behavior.
 */
function makeTestMoof(trackId = 1): Buffer {

  return makeMoof(makeTraf(makeTfhd({ defaultSampleDuration: 2000, trackId }), makeTfdt(0), makeTrun({ sampleCount: 1 })));
}

/* makeKeyframeMoof builds the same one-sample moof with its trun carrying first_sample_flags that mark the sample as depending on no other, so the keyframe
 * detection reads it as starting with a keyframe, where makeTestMoof's trun carries no flags and reads as undetermined.
 */
function makeKeyframeMoof(): Buffer {

  const payload = Buffer.alloc(12);

  payload.writeUInt32BE(0x000004, 0);
  payload.writeUInt32BE(1, 4);
  payload.writeUInt32BE(0x02000000, 8);

  return makeMoof(makeTraf(makeTfhd({ defaultSampleDuration: 2000, trackId: 1 }), makeTfdt(0), makeBox("trun", payload)));
}

// The timescales the track-declaring moov gives its video track (track 1) and its audio track (track 2), and the duration of the one sample each track's traf
// carries, in that track's timescale.
const VIDEO_TIMESCALE = 90000;
const AUDIO_TIMESCALE = 48000;
const VIDEO_SAMPLE_DURATION = 2000;
const AUDIO_SAMPLE_DURATION = 1000;

/* makeTkhd, makeMdhd, and makeHdlr build the version-0 track header, media header, and handler boxes parseMoovTrackInfo reads: the track_ID at byte 20 of the
 * tkhd, the timescale at byte 20 of the mdhd, and the handler type at byte 16 of the hdlr.
 */
function makeTkhd(trackId: number): Buffer {

  const payload = Buffer.alloc(16);

  payload.writeUInt32BE(trackId, 12);

  return makeBox("tkhd", payload);
}

function makeMdhd(timescale: number): Buffer {

  const payload = Buffer.alloc(16);

  payload.writeUInt32BE(timescale, 12);

  return makeBox("mdhd", payload);
}

function makeHdlr(handlerType: string): Buffer {

  const payload = Buffer.alloc(12);

  payload.write(handlerType, 8, 4, "ascii");

  return makeBox("hdlr", payload);
}

/* makeMdia and makeTrak assemble the media and track containers from their children.
 */
function makeMdia(...children: Buffer[]): Buffer {

  return makeBox("mdia", Buffer.concat(children));
}

function makeTrak(...children: Buffer[]): Buffer {

  return makeBox("trak", Buffer.concat(children));
}

/* makeTrackMoov builds a moov declaring the video and audio tracks the trafs below carry, so parseMoovTrackInfo fills trackTimescales and the segmenter measures
 * the spread between the tracks' timelines at every segment boundary.
 */
function makeTrackMoov(): Buffer {

  return makeBox("moov", Buffer.concat([ makeTrak(makeTkhd(1), makeMdia(makeMdhd(VIDEO_TIMESCALE), makeHdlr("vide"))),
    makeTrak(makeTkhd(2), makeMdia(makeMdhd(AUDIO_TIMESCALE), makeHdlr("soun"))) ]));
}

/* videoTraf and audioTraf build a single-track traf with the given tfdt baseMediaDecodeTime and one sample. Track 1 is video, track 2 is audio.
 */
function videoTraf(baseMediaDecodeTime: number): Buffer {

  return makeTraf(makeTfhd({ defaultSampleDuration: VIDEO_SAMPLE_DURATION, trackId: 1 }), makeTfdt(baseMediaDecodeTime), makeTrun({ sampleCount: 1 }));
}

function audioTraf(baseMediaDecodeTime: number): Buffer {

  return makeTraf(makeTfhd({ defaultSampleDuration: AUDIO_SAMPLE_DURATION, trackId: 2 }), makeTfdt(baseMediaDecodeTime), makeTrun({ sampleCount: 1 }));
}

/* makeSyncMoof builds a moof carrying a video traf and an audio traf, each tfdt placed so the track's timeline ends at the given millisecond once its one sample
 * is counted. That end is the position the segmenter reads for the track at the boundary that closes the moof's segment, so the spread a row expects there is
 * the difference between the video and audio milliseconds it names.
 */
function makeSyncMoof(videoEndMs: number, audioEndMs: number): Buffer {

  return makeMoof(videoTraf(((videoEndMs * VIDEO_TIMESCALE) / 1000) - VIDEO_SAMPLE_DURATION),
    audioTraf(((audioEndMs * AUDIO_TIMESCALE) / 1000) - AUDIO_SAMPLE_DURATION));
}

/**
 * Feeds a segmenter's input the track-declaring moov and one segment per spread it is handed, each moof placing the audio timeline that many milliseconds past
 * the video timeline, so a negative spread puts the audio behind. The video timeline and the clock advance one segment duration per segment, so every moof after
 * the first cuts the segment before it, and the boundary closing segment N reads the Nth spread. The last moof stays in the segment being gathered.
 * @param readable - The input the segmenter was piped to.
 * @param clock - The clock the segmenter was created with.
 * @param spreadsMs - The spread of each segment, in milliseconds, in segment order.
 */
function feedSpreads(readable: PassThrough, clock: TestClock, spreadsMs: readonly number[]): void {

  const { segmentDuration } = makeStreamSettings();

  readable.write(makeFtyp());
  readable.write(makeTrackMoov());

  for(const [ index, spreadMs ] of spreadsMs.entries()) {

    const videoEndMs = (index + 1) * segmentDuration * 1000;

    clock.advance(segmentDuration * 1000);
    readable.write(makeSyncMoof(videoEndMs, videoEndMs + spreadMs));
    readable.write(makeMdat("m" + String(index)));
  }
}

/**
 * Pipes a fresh segmenter to an input fed one segment per spread it is handed, and leaves the input open for the row to end, fail or stop.
 * @param streamId - The registered stream the segmenter stores its segments against.
 * @param spreadsMs - The spread of each segment, in milliseconds, in segment order.
 * @returns The segmenter and its input, every boundary but the last segment's already cut.
 */
function pipeSpreads(streamId: number, spreadsMs: readonly number[]): { readable: PassThrough; segmenter: FMP4SegmenterResult } {

  const clock = new TestClock(1700000000000);
  const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration,
    streamId });
  const readable = new PassThrough();

  segmenter.pipe(readable);
  feedSpreads(readable, clock, spreadsMs);

  return { readable, segmenter };
}

/**
 * Drives a fresh segmenter through one segment per spread it is handed, the boundary closing segment N reading the Nth spread, and cuts the last of them with one
 * more moof whose tracks agree.
 * @param streamId - The registered stream the segmenter stores its segments against.
 * @param spreadsMs - The spread at each boundary, in milliseconds, in segment order.
 * @returns The segmenter, every boundary already cut.
 */
function driveSpreads(streamId: number, spreadsMs: readonly number[]): FMP4SegmenterResult {

  return pipeSpreads(streamId, [ ...spreadsMs, 0 ]).segmenter;
}

/* syncLines renders the calls a mocked LOG method recorded that report on the spread between a stream's audio and video timelines, each interpolated as the
 * logger interpolates it, so a row reads the sentence a log reader sees. Reading by prefix keeps a row indifferent to any other line written at the same level.
 */
function syncLines(calls: readonly { arguments: readonly unknown[] }[]): string[] {

  return calls.map((call) => format(...call.arguments)).filter((line) => line.startsWith("This stream's audio and video timestamps"));
}

/* reportCount counts the captured info lines that announce a changed initialization on a continued capture. Reading by prefix rather than by total keeps the
 * rows that use it indifferent to any other info line the segmenter emits on the same drive.
 */
function reportCount(messages: string[]): number {

  return messages.filter((message) => message.startsWith("Capture parameters changed")).length;
}

/**
 * One playlist entry as the builder emitted it.
 */
interface ListedEntry {

  // The tags the builder emitted directly above the URL, in order.
  readonly tags: readonly string[];

  // The entry's URL.
  readonly url: string;
}

/* listedEntries reads a segmenter playlist into its entries. The entries begin after the playlist's initial map, which every segmenter playlist carries, so a row
 * reads each entry's own marker, map, date-time and duration rather than counting lines.
 */
function listedEntries(playlist: string): ListedEntry[] {

  const lines = playlist.split("\n");
  const entries: ListedEntry[] = [];
  let tags: string[] = [];

  for(const line of lines.slice(lines.findIndex((candidate) => candidate.startsWith("#EXT-X-MAP:")) + 1)) {

    if(line.length === 0) {

      continue;
    }

    if(line.startsWith("#")) {

      tags.push(line);

      continue;
    }

    entries.push({ tags, url: line });
    tags = [];
  }

  return entries;
}

describe("createFMP4Segmenter", () => {

  let streamId: number;

  beforeEach(() => {

    ({ streamId } = makeAndRegisterStream());
  });

  afterEach(() => {

    unregisterStream(streamId);
  });

  test("stores the init segment on moov and bumps the version from a fresh start (no previousInitSegment)", (t) => {

    const infos: string[] = [];

    t.mock.method(LOG, "info", (message: string) => { infos.push(message); });

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ onError, onStop, prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    const ftyp = makeFtyp();
    const moov = makeMoov();

    readable.write(ftyp);
    readable.write(moov);

    const expectedInit = Buffer.concat([ ftyp, moov ]);

    assert.equal(getInitSegment(streamId)?.equals(expectedInit), true, "storeInitSegment() persisted ftyp+moov to the registry under this streamId");
    assert.equal(segmenter.getInitSegment()?.equals(expectedInit), true, "the segmenter's own getter mirrors the stored init segment");
    assert.equal(segmenter.getInitVersion(), 1, "a fresh stream (no previousInitSegment) always counts as changed and bumps the version 0 -> 1");
    assert.equal(reportCount(infos), 0, "a fresh start continues nothing, so there is no earlier initialization for it to differ from");
    assert.equal(onError.mock.calls.length, 0, "a well-formed init segment never reports an error");
  });

  test("emits the first segment via the fast path as soon as the second moof arrives, not before", () => {

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ onError, onStop, prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());

    const moof1 = makeTestMoof();
    const mdat1 = makeMdat("segment-zero-media");

    readable.write(moof1);
    readable.write(mdat1);

    assert.equal(getSegmentCount(streamId), 0, "nothing is cut until a second moof signals the first fragment is complete");
    assert.equal(segmenter.getSegmentIndex(), 0);

    readable.write(makeTestMoof());

    const segment0 = getSegment(streamId, "segment0.m4s");

    assert.ok(segment0, "the fast path emitted segment0 as soon as the second moof arrived");
    assert.equal(segment0.length, moof1.length + mdat1.length, "segment0 is exactly the first moof+mdat pair, nothing more and nothing less");
    assert.equal(segmenter.getSegmentIndex(), 1);
    assert.equal(onError.mock.calls.length, 0);
  });

  test("cuts the second segment once elapsed time reaches the segment duration it was constructed with less half a keyframe interval, never before", () => {

    const clock = new TestClock(1700000000000);
    const onError = mock.fn();
    const onStop = mock.fn();
    const { segmentDuration } = makeStreamSettings();
    const thresholdMs = (segmentDuration * 1000) - ((keyFrameIntervalSecondsFor(segmentDuration) * 1000) / 2);
    const segmenter = createFMP4Segmenter({ clock, onError, onStop, prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());

    // Drive to segment0 via the fast path.
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 1, "segment0 emitted via the fast path");

    // Accumulate the second fragment without advancing the injected clock. The moof that arrives here only evaluates the cut decision for the fragment already
    // sitting in the buffer - it does not itself get cut against.
    readable.write(makeMdat("m1"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 1, "zero elapsed time is below the segment-duration target, so no cut happens yet");

    // A millisecond short of the cut threshold, the target less half a keyframe interval, the buffered fragments still wait.
    clock.advance(thresholdMs - 1);

    readable.write(makeMdat("m2"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 1, "elapsed time short of the threshold does not cut");

    // Advance the injected clock to exactly the threshold and feed the next fragment. This is the boundary case (elapsed === threshold) that a flipped
    // comparison (> instead of >=) would get wrong in either direction.
    clock.advance(1);

    readable.write(makeMdat("m3"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 2, "elapsed time reaching the threshold cuts the second segment");
    assert.equal(onError.mock.calls.length, 0);
  });

  /* The cut is a difference of the clock's monotonic readings, the segment's start against the reading each later moof takes, so a step of the time of day
   * neither cuts a segment early nor holds one past its threshold. The cut is read on demand at each moof, so its two points sit a millisecond apart: the
   * threshold less one, where the buffered fragment waits, and the threshold, where the moof cuts the second segment. The moov declares no track, so the cut
   * segment's EXTINF falls back to the same elapsed time.
   */
  for(const [ direction, stepMs ] of ([ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const)) {

    test("cuts the second segment at the segment duration less half a keyframe interval when the time of day steps " + direction + " an hour", () => {

      const clock = new TestClock(1700000000000);
      const { segmentDuration } = makeStreamSettings();
      const thresholdMs = (segmentDuration * 1000) - ((keyFrameIntervalSecondsFor(segmentDuration) * 1000) / 2);
      const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
      const readable = new PassThrough();

      segmenter.pipe(readable);

      readable.write(makeFtyp());
      readable.write(makeMoov());
      readable.write(makeTestMoof());
      readable.write(makeMdat("m0"));
      readable.write(makeTestMoof());

      assert.equal(segmenter.getSegmentIndex(), 1, "precondition: segment0 emitted via the fast path, which starts the second segment");

      readable.write(makeMdat("m1"));
      clock.stepWall(stepMs);
      clock.advance(thresholdMs - 1);
      readable.write(makeTestMoof());

      assert.equal(segmenter.getSegmentIndex(), 1, "a millisecond short of the threshold the buffered fragment waits");

      readable.write(makeMdat("m2"));
      clock.advance(1);
      readable.write(makeTestMoof());

      const cut = listedEntries(getPlaylist(streamId) ?? "").find((entry) => entry.url === "segment1.m4s");

      assert.equal(segmenter.getSegmentIndex(), 2, "at the threshold the moof cuts the second segment");
      assert.equal(cut?.tags.at(-1), "#EXTINF:" + (thresholdMs / 1000).toFixed(3) + ",", "the cut segment lasts the elapsed time, which the step left alone");
    });
  }

  test("dates each segment at the time of day it was cut when the time of day steps back an hour and then forward two", () => {

    /* A segment's program date-time is the time of day it was cut, the one wall reading the segmenter keeps, so a step of the time of day moves the date-time of
     * each segment cut after it. The back step lands before the fast path's cut, which needs no elapsed time, and the forward step before the second cut, which
     * a cut on either clock makes once the segment duration has passed, so the row reads the date-times alone.
     */
    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    clock.stepWall(-3600000);
    readable.write(makeTestMoof());

    const firstAt = clock.now();

    readable.write(makeMdat("m1"));
    clock.stepWall(7200000);
    clock.advance(segmentDuration * 1000);
    readable.write(makeTestMoof());

    const secondAt = clock.now();
    const dates = listedEntries(getPlaylist(streamId) ?? "").map((entry) => entry.tags.find((tag) => tag.startsWith("#EXT-X-PROGRAM-DATE-TIME:")));

    assert.equal(segmenter.getSegmentIndex(), 2, "precondition: both segments were cut");
    assert.deepEqual(dates, [ "#EXT-X-PROGRAM-DATE-TIME:" + new Date(firstAt).toISOString(), "#EXT-X-PROGRAM-DATE-TIME:" + new Date(secondAt).toISOString() ],
      "each segment is dated by the clock's time of day at its cut");
  });

  test("cuts one segment per fragment when fragments arrive once per segment duration with jitter either side of it", () => {

    /* The capture's keyframe interval is the segment duration, so a fragment arrives about once per duration, a little early or a little late. Each one closes
     * its own segment, so every segment holds one group of pictures. A cut that waited for the full duration would pass on each early fragment and close the
     * segment one fragment later, two groups to a segment.
     */
    const clock = new TestClock(1700000000000);
    const onError = mock.fn();
    const { segmentDuration } = makeStreamSettings({ segmentDuration: 2 });
    const segmenter = createFMP4Segmenter({ clock, onError, onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();
    const arrivalsMs = [ 1850, 2150, 1900, 2100, 1950, 2050 ];

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    clock.advance(segmentDuration * 1000);
    readable.write(makeTestMoof());
    readable.write(makeMdat("m1"));

    assert.equal(segmenter.getSegmentIndex(), 1, "precondition: segment0 emitted via the fast path");

    for(const [ index, arrivalMs ] of arrivalsMs.entries()) {

      clock.advance(arrivalMs);
      readable.write(makeTestMoof());
      readable.write(makeMdat("m" + String(index + 2)));
    }

    assert.equal(segmenter.getSegmentIndex(), 1 + arrivalsMs.length, "each fragment closed one segment");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("flushes any remaining fragment as a final segment and invokes onStop exactly once when the input stream ends", async () => {

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ onError, onStop, prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("final"));

    assert.equal(segmenter.getSegmentIndex(), 0, "the lone moof+mdat pair has not been cut yet - only stream end will flush it");

    readable.end();

    // The "end" event fires on a later tick than the end() call itself, so waiting one macrotask guarantees handleEnd() has already run before we assert.
    await immediate();

    assert.equal(segmenter.getSegmentIndex(), 1, "handleEnd() flushed the buffered fragment as a final segment");
    assert.ok(getSegment(streamId, "segment0.m4s"), "the final segment was stored under the registry");
    assert.equal(onStop.mock.calls.length, 1, "onStop fires exactly once at stream end");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("marks the first emitted segment with a discontinuity when pendingDiscontinuity is set and there is no previous init to compare", () => {

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ onError, onStop, pendingDiscontinuity: true, prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration,
      streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 1, "segment0 emitted via the fast path");
    assert.match(getPlaylist(streamId) ?? "", /#EXT-X-DISCONTINUITY/, "the first segment after a tab replacement carries the discontinuity marker");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("suppresses both the discontinuity marker and the version bump when the new init is byte-identical to the previous one", (t) => {

    const ftyp = makeFtyp();
    const moov = makeMoov();
    const init = Buffer.concat([ ftyp, moov ]);

    const infos: string[] = [];

    t.mock.method(LOG, "info", (message: string) => { infos.push(message); });

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({

      continuity: { previousInitSegment: init, startingInitVersion: 5 },
      onError,
      onStop,
      pendingDiscontinuity: true,
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(ftyp);
    readable.write(moov);
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 1, "segment0 emitted via the fast path");
    assert.equal(segmenter.getInitVersion(), 5, "a byte-identical init never bumps the version - the exact contrast to the fresh-start case above");
    assert.doesNotMatch(getPlaylist(streamId) ?? "", /#EXT-X-DISCONTINUITY/, "an unchanged init suppresses the pending discontinuity marker");
    assert.equal(reportCount(infos), 0, "and an unchanged init reports nothing, because the parameters this capture continues from are the ones it came back with");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("reports a continued capture whose initialization differs from the one it continues from, once", (t) => {

    /* The field measurement, read as a count. The encoder coming back with other parameters is the event every client re-initializes on, and the segmenter
     * reports it once at the moment it happens. The row drives a continuation whose initialization genuinely differs and demands exactly one line, alongside the
     * effects that must still follow it: the version bump the map URI is cache-busted with, and the discontinuity marker the playlist carries. The fresh-start
     * row and the byte-identical row are its controls - both assert zero.
     */
    const previousInitSegment = Buffer.concat([ makeBox("ftyp", Buffer.from("iso6")), makeMoov() ]);

    const infos: string[] = [];

    t.mock.method(LOG, "info", (message: string) => { infos.push(message); });

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({

      continuity: { previousInitSegment, startingInitVersion: 5 },
      onError,
      onStop,
      pendingDiscontinuity: true,
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    readable.write(makeTestMoof());

    assert.equal(reportCount(infos), 1, "a continued capture whose initialization differs is reported exactly once");
    assert.equal(segmenter.getInitVersion(), 6, "and the version bumps, so clients re-fetch the init segment through a fresh map URI");
    assert.match(getPlaylist(streamId) ?? "", /#EXT-X-DISCONTINUITY/, "and the first segment carries the discontinuity marker");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("stop() detaches the input listeners so no further segments are produced, and a second call is a silent no-op", () => {

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ onError, onStop, prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    readable.write(makeTestMoof());

    assert.equal(getSegmentCount(streamId), 1, "segment0 emitted before stop()");

    segmenter.stop();

    // Further writes must have no effect: stop() removed the "data" listener, so handleData() can never run again for this input stream.
    readable.write(makeTestMoof());
    readable.write(makeMdat("m1"));
    readable.write(makeTestMoof());

    assert.equal(getSegmentCount(streamId), 1, "stop() detached the input listeners - no further segments are produced after it runs");
    assert.doesNotThrow(() => { segmenter.stop(); }, "a second stop() call is a silent no-op, not a throw");
  });

  test("stop() leaves the input's data, end and error listener counts where they stood before the pipe", () => {

    /* Every handler returns at once on a stopped segmenter, so a listener left attached produces nothing a row could read from the output. The counts are what
     * show it: the pipe attaches its bound listeners, and the stop must remove those same references, which a removal by the unbound handlers would miss.
     */
    const segmenter = createFMP4Segmenter({ onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration,
      streamId });
    const readable = new PassThrough();
    const events = [ "data", "end", "error" ] as const;
    const counts = (): number[] => events.map((event) => readable.listenerCount(event));
    const before = counts();

    segmenter.pipe(readable);

    assert.deepEqual(counts(), before.map((count) => count + 1), "precondition: the pipe attached one listener for each event");

    segmenter.stop();

    assert.deepEqual(counts(), before, "the stop removed every listener the pipe attached");
  });

  test("a line the segmenter writes from input fed outside any stream context carries the stream ID it was piped under", async (t) => {

    // The capture stream emits from its recording socket's callbacks, outside any stream's context, so the row pipes inside a stream's context and feeds the
    // input from outside it. The spread warning is written from the data listener, so its stream ID is the one the bound listener carried.
    const warnings: { message: string; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "warn", (message: string) => { warnings.push({ message, streamId: getStreamId() }); });

    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();

    await runWithStreamContext({ streamId: "nbc-piped" }, async () => { segmenter.pipe(readable); });

    assert.equal(getStreamId(), undefined, "precondition: the input is fed outside any stream context");

    feedSpreads(readable, clock, [ 600, 0 ]);

    const spreadWarnings = warnings.filter((warning) => warning.message.startsWith("This stream's audio and video timestamps"));

    assert.equal(spreadWarnings.length, 1, "precondition: the spread past the bound was warned about");
    assert.equal(spreadWarnings[0]?.streamId, "nbc-piped", "under the stream ID the segmenter was piped under");

    segmenter.stop();
  });

  /**
   * Drives a fresh segmenter through fragments a segment duration apart: a keyframe, an undetermined fragment that opens the second segment, and a keyframe
   * that opens the third.
   * @returns The segmenter, every fragment fed.
   */
  function driveKeyframes(): FMP4SegmenterResult {

    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);
    readable.write(makeFtyp());
    readable.write(makeMoov());

    for(const [ index, moof ] of [ makeKeyframeMoof(), makeTestMoof(), makeKeyframeMoof() ].entries()) {

      clock.advance(segmentDuration * 1000);
      readable.write(moof);
      readable.write(makeMdat("m" + String(index)));
    }

    return segmenter;
  }

  test("gathers the keyframe statistics and notes a segment without a leading keyframe at debug while streaming:segmenter is on", (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    initDebugFilter("streaming:segmenter");
    t.after(() => { initDebugFilter(""); });

    const stats = driveKeyframes().getKeyframeStats();

    assert.equal(stats.keyframeCount, 2, "each keyframe is counted");
    assert.equal(stats.indeterminateCount, 1, "and the undetermined fragment");
    assert.equal(stats.segmentsWithoutLeadingKeyframe, 1, "the segment the undetermined fragment opened has no leading keyframe");
    assert.match(formatKeyframeStatsSummary(stats), /^Keyframes: 2 of 3 moofs \(66\.7%\), interval .*, 1 segment without leading keyframe\.$/,
      "so the statistics line has something to say");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === "Segment %d does not start with a keyframe.").map((call) => call.arguments),
      [[ "streaming:segmenter", "Segment %d does not start with a keyframe.", 1 ]], "the segment is noted once at debug under streaming:segmenter");
    assert.equal(warn.mock.calls.length, 0, "and nothing warns");
  });

  test("gathers no keyframe statistics and notes nothing while streaming:segmenter is off", (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);

    initDebugFilter("");

    const stats = driveKeyframes().getKeyframeStats();

    assert.deepEqual(stats, { averageKeyframeIntervalMs: 0, indeterminateCount: 0, keyframeCount: 0, maxKeyframeIntervalMs: 0, minKeyframeIntervalMs: 0,
      nonKeyframeCount: 0, segmentsWithoutLeadingKeyframe: 0 }, "no fragment was read for its keyframe");
    assert.equal(formatKeyframeStatsSummary(stats), "", "so the statistics line has nothing to say");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === "Segment %d does not start with a keyframe.").length, 0, "and no segment is noted");
  });

  test("degrades gracefully on a minimal moov: a copyable timestamp map and a fresh stats object each call", () => {

    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ onError, onStop, prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("segment-zero-media"));
    readable.write(makeTestMoof());

    const segment0 = getSegment(streamId, "segment0.m4s");

    assert.ok(segment0, "segment0 emitted via the fast path");

    const timestamps = segmenter.getTrackTimestamps();

    assert.ok(timestamps instanceof Map);
    timestamps.set(999, 123n);
    assert.equal(segmenter.getTrackTimestamps().has(999), false, "the getter returns a fresh copy - mutating it must not leak into a subsequent call");

    const statsA = segmenter.getSessionStats();
    const statsB = segmenter.getSessionStats();

    assert.notEqual(statsA, statsB, "getSessionStats returns a new object on every call, not a shared reference");
    assert.deepEqual(statsA, statsB, "the two snapshots nonetheless carry identical field values");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("markDiscontinuity flushes the pending fragment immediately and marks the next output segment with a discontinuity", () => {

    const clock = new TestClock(1700000000000);
    const onError = mock.fn();
    const onStop = mock.fn();
    const { segmentDuration } = makeStreamSettings();
    const segmenter = createFMP4Segmenter({ clock, onError, onStop, prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());

    // Accumulate a lone moof with nothing to cut against yet, then flush it explicitly via markDiscontinuity() rather than waiting for a timing-based cut.
    readable.write(makeTestMoof());
    segmenter.markDiscontinuity();

    assert.equal(getSegmentCount(streamId), 1, "markDiscontinuity flushed the accumulated moof as its own segment");
    assert.equal(segmenter.getSegmentIndex(), 1);

    // Advance the injected clock by the constructed duration, so the next moof satisfies the cut condition and the pending discontinuity armed by
    // markDiscontinuity() above attaches to the segment it cuts.
    clock.advance(segmentDuration * 1000);

    readable.write(makeMdat("a"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 2, "the pending fragment was cut into a second segment");
    assert.match(getPlaylist(streamId) ?? "", /#EXT-X-DISCONTINUITY/, "the segment following markDiscontinuity carries the discontinuity marker");
    assert.equal(onError.mock.calls.length, 0);
  });

  test("a continuity carrying prior session statistics counts the handoff as a tab replacement", () => {

    // The presence-keyed half of the continuity contract. Statistics in hand mean a live prior segmenter is being succeeded, which is exactly what a tab
    // replacement is, so the counter advances and the summary at stream end covers the whole session rather than the last leg of it.
    const onError = mock.fn();
    const onStop = mock.fn();

    const segmenter = createFMP4Segmenter({

      continuity: { priorSessionStats: { malformedMoofCount: 2, syncSpreadCount: 0, syncSpreadEpisodeCount: 0, syncSpreadMaxMs: 0, syncSpreadMinMs: 0,
        syncSpreadSumMs: 0, tabReplacementCount: 1 } },
      onError,
      onStop,
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });

    assert.equal(segmenter.getSessionStats().tabReplacementCount, 2, "succeeding a live segmenter counts as one more replacement");
    assert.equal(segmenter.getSessionStats().malformedMoofCount, 2, "and the accumulated statistics carry across");
  });

  test("a continuity without prior session statistics is a fresh session, not a replacement", () => {

    /* The other half, and the reason every continuity member is individually optional. The resume-from-disk path holds timestamps and an index but has no
     * statistics to hand over, so it passes none - and must not be recorded as having replaced a tab. A migration that filled the gap with a zeroed statistics
     * object rather than leaving it absent would mint a phantom replacement into every resumed stream's session summary, and this row is what catches it.
     */
    const onError = mock.fn();
    const onStop = mock.fn();

    const segmenter = createFMP4Segmenter({

      continuity: { initialTrackTimestamps: new Map<number, bigint>([[ 1, 90000n ]]), startingInitVersion: 3, startingSegmentIndex: 42 },
      onError,
      onStop,
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });

    assert.equal(segmenter.getSessionStats().tabReplacementCount, 0, "a resume is a fresh session, however much sequence state it carries");
    assert.equal(segmenter.getSegmentIndex(), 42, "while the sequence state it does carry is honoured");
    assert.equal(segmenter.getInitVersion(), 3);
  });

  test("warns once when the spread between the timelines reaches the bound, naming the spread, the segment and the bound, and not again while it stays past it",
    (t) => {

      // The first boundary is in step, the second reads the spread at exactly the bound, which opens an episode, and the two after it read wider spreads that
      // keep it open. One warning names the boundary that opened it, where a warning per boundary would write three.
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const info = t.mock.method(LOG, "info", () => undefined);
      const spreadsMs = [ 20, 500, 800, 700 ];
      const segmenter = driveSpreads(streamId, spreadsMs);

      assert.equal(SYNC_SPREAD_WARN_MS, 500, "precondition: the bound the warning names");
      assert.equal(segmenter.getSessionStats().syncSpreadCount, spreadsMs.length, "precondition: every boundary measured the spread");
      assert.deepEqual(syncLines(warn.mock.calls),
        ["This stream's audio and video timestamps are 500ms apart at segment 1, beyond the 500ms limit, so its sound may fall out of step with its picture."],
        "one warning, at the boundary the spread first reached the bound");
      assert.deepEqual(syncLines(info.mock.calls), [], "and nothing reports the episode closed while the spread stays past the bound");
      assert.equal(segmenter.getSessionStats().syncSpreadEpisodeCount, 1, "the episode is counted once");
    });

  test("notes once, with the episode's worst spread, the boundary at which the timelines come back within the bound, and warns afresh at the next episode",
    (t) => {

      // The episode opens at the first boundary, reaches its worst at the second and closes at the fourth, and the fifth, still in step, writes nothing because
      // the closing line ended the episode. A later excursion is then a new episode with its own warning, and the statistics count each episode once.
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const info = t.mock.method(LOG, "info", () => undefined);
      const spreadsMs = [ 600, 900, 700, 20, 10, 650 ];
      const segmenter = driveSpreads(streamId, spreadsMs);

      assert.equal(SYNC_SPREAD_WARN_MS, 500, "precondition: the bound the lines name");
      assert.equal(segmenter.getSessionStats().syncSpreadCount, spreadsMs.length, "precondition: every boundary measured the spread");
      assert.deepEqual(syncLines(info.mock.calls),
        ["This stream's audio and video timestamps are back within 500ms of each other at segment 3, after drifting 900ms apart at worst."],
        "one line closes the episode, naming its worst spread");
      assert.deepEqual(syncLines(warn.mock.calls), [
        "This stream's audio and video timestamps are 600ms apart at segment 0, beyond the 500ms limit, so its sound may fall out of step with its picture.",
        "This stream's audio and video timestamps are 650ms apart at segment 5, beyond the 500ms limit, so its sound may fall out of step with its picture." ],
      "each episode opens with a warning of its own");
      assert.equal(segmenter.getSessionStats().syncSpreadEpisodeCount, 2, "and the statistics count each episode once");
    });

  test("follows each episode's opening warning with the machine's load at debug level under streaming:capture while the category is on", (t) => {

    // The same two episodes as above: the load line follows each opening warning, and the boundaries that only extend or close an episode read no load.
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(os, "loadavg", (): number[] => [ 4.257, 3, 2 ]);

    const debug = t.mock.method(LOG, "debug", () => undefined);

    initDebugFilter("streaming:capture");
    t.after(() => { initDebugFilter(""); });
    driveSpreads(streamId, [ 600, 900, 700, 20, 10, 650 ]);

    const loads = debug.mock.calls.filter((call) => call.arguments[0] === "streaming:capture").map((call) => format(...call.arguments.slice(1)));

    assert.deepEqual(loads, [ "Machine load at this warning: 4.26 (one-minute average).", "Machine load at this warning: 4.26 (one-minute average)." ],
      "one load line per episode opening");
  });

  test("writes nothing at boundaries whose spread stays under the bound", (t) => {

    // The spreads run up to a millisecond short of the bound, so the measurement is live at every boundary and only the bound keeps the log quiet.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const info = t.mock.method(LOG, "info", () => undefined);
    const spreadsMs = [ 0, 120, 499, 40 ];
    const stats = driveSpreads(streamId, spreadsMs).getSessionStats();

    assert.equal(SYNC_SPREAD_WARN_MS, 500, "precondition: the bound sits a millisecond past the widest spread");
    assert.equal(stats.syncSpreadCount, spreadsMs.length, "precondition: every boundary measured the spread");
    assert.equal(Math.round(stats.syncSpreadMaxMs), 499, "precondition: and the widest of them came within a millisecond of the bound");
    assert.equal(warn.mock.calls.length, 0, "no warning is written");
    assert.equal(info.mock.calls.length, 0, "and no information line");
    assert.equal(stats.syncSpreadEpisodeCount, 0, "and no episode is counted");
  });

  test("a stop with an episode open writes the close report once, from the latest boundary's spread and the episode's worst, naming the video behind", (t) => {

    // The boundaries read 600, 900 and 700, and the fourth segment is still gathering when the segmenter stops, so the latest spread is the third boundary's.
    const info = t.mock.method(LOG, "info", () => undefined);
    const { segmenter } = pipeSpreads(streamId, [ 600, 900, 700, 650 ]);

    assert.deepEqual(syncLines(info.mock.calls), [], "precondition: the episode is open, with no line closing it");

    segmenter.stop();
    segmenter.stop();

    assert.deepEqual(syncLines(info.mock.calls),
      ["This stream's audio and video timestamps were still 700ms apart when its capture ended, 900ms at worst, with its video behind."],
      "one close report, however often the segmenter stops");
  });

  test("an input that ends with an episode open writes the close report once, after the final segment's boundary measures the spread again", async (t) => {

    // The boundaries read 600 and 900, and the end cuts the gathering segment as a final one whose boundary reads 750, which keeps the episode open.
    const info = t.mock.method(LOG, "info", () => undefined);
    const { readable, segmenter } = pipeSpreads(streamId, [ 600, 900, 750 ]);

    readable.end();

    // The "end" event fires on a later tick than the end() call itself, so waiting one macrotask lets handleEnd() run before the stop and the assertions.
    await immediate();

    segmenter.stop();

    assert.deepEqual(syncLines(info.mock.calls),
      ["This stream's audio and video timestamps were still 750ms apart when its capture ended, 900ms at worst, with its video behind."],
      "one close report, from the final boundary's spread, and none from the stop after it");
  });

  test("an input that errors with an episode open writes the close report once", (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const { readable, segmenter } = pipeSpreads(streamId, [ 600, 900, 700, 650 ]);

    readable.emit("error", new Error("The capture's recording failed."));
    segmenter.stop();

    assert.deepEqual(syncLines(info.mock.calls),
      ["This stream's audio and video timestamps were still 700ms apart when its capture ended, 900ms at worst, with its video behind."],
      "one close report, and none from the stop after the error");
  });

  test("a stop after the episode closed writes no close report", (t) => {

    // The third boundary comes back within the bound and closes the episode, so the stop finds none open.
    const info = t.mock.method(LOG, "info", () => undefined);
    const { segmenter } = pipeSpreads(streamId, [ 600, 900, 20, 10 ]);

    segmenter.stop();

    assert.deepEqual(syncLines(info.mock.calls),
      ["This stream's audio and video timestamps are back within 500ms of each other at segment 2, after drifting 900ms apart at worst."],
      "the line that closed the episode, and no close report after it");
  });

  test("the close report names the audio as the track behind when the audio timeline trails", (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const { segmenter } = pipeSpreads(streamId, [ -600, -800, -700, -650 ]);

    segmenter.stop();

    assert.deepEqual(syncLines(info.mock.calls),
      ["This stream's audio and video timestamps were still 700ms apart when its capture ended, 800ms at worst, with its audio behind."],
      "the close report names the audio behind");
  });

  test("a stop called outside any stream context writes the close report under the stream ID the segmenter was piped under", async (t) => {

    // A termination disposes the capture session outside the stream's context, so the row pipes inside a stream's context and stops from outside it.
    const reports: { message: string; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "info", (message: string) => { reports.push({ message, streamId: getStreamId() }); });

    const clock = new TestClock(1700000000000);
    const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration: makeStreamSettings().segmentDuration,
      streamId });
    const readable = new PassThrough();

    await runWithStreamContext({ streamId: "nbc-closed" }, async () => { segmenter.pipe(readable); });

    feedSpreads(readable, clock, [ 600, 700 ]);

    assert.equal(getStreamId(), undefined, "precondition: the stop runs outside any stream context");

    segmenter.stop();

    const closeReports = reports.filter((report) => report.message.startsWith("This stream's audio and video timestamps were still"));

    assert.equal(closeReports.length, 1, "precondition: the stop wrote the close report");
    assert.equal(closeReports[0]?.streamId, "nbc-closed", "under the stream ID the segmenter was piped under");
  });

  test("the continuity snapshot reports what a successor needs, read live", () => {

    // The read the swap depends on. It composes the same live values the individual getters expose, so a successor seeded from it continues the exact sequence
    // the segmenter had reached at the instant of the call rather than at some earlier one.
    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({

      continuity: { startingInitVersion: 9, startingSegmentIndex: 17 },
      onError,
      onStop,
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });

    const snapshot = segmenter.getContinuitySnapshot();

    assert.equal(snapshot.startingSegmentIndex, 17);
    assert.equal(snapshot.startingInitVersion, 9);
    assert.deepEqual(snapshot.priorSessionStats, segmenter.getSessionStats(), "the snapshot's statistics are the segmenter's own");
    assert.notEqual(snapshot.priorSessionStats, segmenter.getSessionStats(), "handed over as a copy, so a successor cannot mutate this segmenter's state");
  });

  test("the snapshot's segment history and the discontinuity count read the segments produced, on top of the history a segmenter was seeded with", () => {

    /* A segmenter seeded with a pruned count and no listed segment produces two segments, the second marked. Its history reports each segment's duration measured
     * on the injected clock's monotonic readings, its instant on the clock's time of day and the marker it tracks, and its discontinuity count adds the marker it
     * tracks to the count it was seeded with, so a count that read one term alone would fall short of every marker the stream has emitted.
     */
    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const startedAt = clock.monotonic();
    const segmenter = createFMP4Segmenter({

      clock,
      continuity: { priorSegmentHistory: { discontinuityIndices: new Set(), prunedDiscontinuityCount: 2, segmentDurations: new Map(), segmentTimestamps: new Map() },
        startingSegmentIndex: 30 },
      onError: mock.fn(),
      onStop: mock.fn(),
      prerollVariant: null,
      segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m30"));

    // Flush the first segment half a second in, which arms the marker for the next one, then cut the marked segment once the duration has elapsed.
    clock.advance(500);
    segmenter.markDiscontinuity();

    const firstAt = clock.now();
    const firstElapsedAt = clock.monotonic();

    readable.write(makeTestMoof());
    readable.write(makeMdat("m31"));
    clock.advance(segmentDuration * 1000);
    readable.write(makeTestMoof());

    const secondAt = clock.now();
    const secondElapsedAt = clock.monotonic();

    assert.equal(segmenter.getSegmentIndex(), 32, "precondition: the segmenter produced its two segments from its starting index");
    assert.deepEqual(segmenter.getContinuitySnapshot().priorSegmentHistory, {

      discontinuityIndices: new Set([31]),
      prunedDiscontinuityCount: 2,
      segmentDurations: new Map([ [ 30, (firstElapsedAt - startedAt) / 1000 ], [ 31, (secondElapsedAt - firstElapsedAt) / 1000 ] ]),
      segmentTimestamps: new Map([ [ 30, firstAt ], [ 31, secondAt ] ])
    }, "the history holds the measured durations, the instants and the marker, beside the seeded count");
    assert.equal(segmenter.getDiscontinuityCount(), 3, "the seeded count plus the marker the segmenter tracks");
  });

  test("a segmenter declares and cuts at the duration it was constructed with while the running configuration holds another", () => {

    /* The negative control for the stream's settings. The running configuration is assigned a duration the segmenter was not constructed with, so a segmenter
     * that read the configuration at its playlist or at its cut would declare a target duration of 4 and hold its second segment until 4 seconds elapsed.
     * The fast-path first segment is the only entry in the window when the target is read, and its elapsed-time duration floors at a tenth of a second, so the
     * declared target is the floor the segmenter was given.
     */
    const clock = new TestClock(1700000000000);
    const onError = mock.fn();
    const onStop = mock.fn();
    const { segmentDuration } = makeStreamSettings({ segmentDuration: 1 });
    const originalSegmentDuration = CONFIG.hls.segmentDuration;

    CONFIG.hls.segmentDuration = 4;

    try {

      const segmenter = createFMP4Segmenter({ clock, onError, onStop, prerollVariant: null, segmentDuration, streamId });
      const readable = new PassThrough();

      segmenter.pipe(readable);

      readable.write(makeFtyp());
      readable.write(makeMoov());
      readable.write(makeTestMoof());
      readable.write(makeMdat("m0"));
      readable.write(makeTestMoof());

      assert.equal(segmenter.getSegmentIndex(), 1, "precondition: segment0 emitted via the fast path and is the window's only entry");
      assert.match(getPlaylist(streamId) ?? "", /^#EXT-X-TARGETDURATION:1$/m, "the playlist declares the constructed duration, not the running configuration's");

      readable.write(makeMdat("m1"));
      clock.advance(segmentDuration * 1000);
      readable.write(makeTestMoof());

      assert.equal(segmenter.getSegmentIndex(), 2, "the second segment is cut once the constructed duration has elapsed, not the running configuration's");
      assert.equal(onError.mock.calls.length, 0);
    } finally {

      CONFIG.hls.segmentDuration = originalSegmentDuration;
    }
  });

  test("a continuing segmenter lists earlier stored segments it holds no measured duration for at the duration it was constructed with", () => {

    /* A segmenter continuing at a starting index lists the stream's earlier segments, which live on the stream rather than the segmenter, and a segmenter with no
     * measured duration for one lists it at its own segment duration. The running configuration holds another duration, so a segmenter that fell back to the
     * configuration would list those segments at 7 seconds.
     */
    const onError = mock.fn();
    const onStop = mock.fn();
    const { segmentDuration } = makeStreamSettings({ segmentDuration: 3 });
    const originalSegmentDuration = CONFIG.hls.segmentDuration;

    for(const index of [ 0, 1, 2 ]) {

      storeSegment(streamId, "segment" + String(index) + ".m4s", Buffer.from("earlier-" + String(index)));
    }

    CONFIG.hls.segmentDuration = 7;

    try {

      const segmenter = createFMP4Segmenter({ continuity: { startingSegmentIndex: 3 }, onError, onStop, prerollVariant: null, segmentDuration, streamId });
      const readable = new PassThrough();

      segmenter.pipe(readable);

      readable.write(makeFtyp());
      readable.write(makeMoov());
      readable.write(makeTestMoof());
      readable.write(makeMdat("m3"));
      readable.write(makeTestMoof());

      const lines = (getPlaylist(streamId) ?? "").split("\n");

      assert.equal(segmenter.getSegmentIndex(), 4, "precondition: the continuing segmenter produced its first segment at its starting index");

      for(const index of [ 0, 1, 2 ]) {

        const urlLine = lines.indexOf("segment" + String(index) + ".m4s");

        assert.ok(urlLine > 0, "earlier segment " + String(index) + " is in the window");
        assert.equal(lines[urlLine - 1], "#EXTINF:" + segmentDuration.toFixed(3) + ",", "earlier segment " + String(index) + " is listed at the constructed duration");
      }

      assert.equal(onError.mock.calls.length, 0);
    } finally {

      CONFIG.hls.segmentDuration = originalSegmentDuration;
    }
  });

  test("a successor lists its predecessor's segments at their measured durations, date-times and markers, and continues the discontinuity sequence", () => {

    /* The tab replacement's handoff. The predecessor cuts a segment 600 ms past its duration, flushes on markDiscontinuity, and cuts a marked segment a second
     * past it; the successor, built from the predecessor's snapshot on a byte-identical init, lists the long and the marked segment from the predecessor's
     * measurements: the durations and the instants the injected clock gave them, the marker, and the discontinuity sequence it implies. A successor handed no
     * history lists them at the nominal duration with no date-time, no marker and no sequence tag.
     */
    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const ftyp = makeFtyp();
    const moov = makeMoov();
    const predecessor = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
    const before = new PassThrough();

    predecessor.pipe(before);

    before.write(ftyp);
    before.write(moov);
    before.write(makeTestMoof());
    before.write(makeMdat("m0"));
    before.write(makeTestMoof());
    before.write(makeMdat("m1"));
    clock.advance((segmentDuration * 1000) + 600);
    before.write(makeTestMoof());

    const longAt = clock.now();

    predecessor.markDiscontinuity();
    before.write(makeTestMoof());
    before.write(makeMdat("m3"));
    clock.advance((segmentDuration * 1000) + 1000);
    before.write(makeTestMoof());

    const markedAt = clock.now();

    assert.equal(predecessor.getSegmentIndex(), 4, "precondition: the fast-path segment, the long one, the flush and the marked one");

    const continuity = predecessor.getContinuitySnapshot();

    predecessor.stop();

    const successor = createFMP4Segmenter({ clock, continuity, onError: mock.fn(), onStop: mock.fn(), pendingDiscontinuity: true, prerollVariant: null, segmentDuration,
      streamId });
    const after = new PassThrough();

    successor.pipe(after);

    after.write(ftyp);
    after.write(moov);
    after.write(makeTestMoof());
    after.write(makeMdat("m4"));
    after.write(makeTestMoof());

    const playlist = getPlaylist(streamId) ?? "";
    const entries = listedEntries(playlist);
    const long = entries.find((entry) => entry.url === "segment1.m4s");
    const marked = entries.find((entry) => entry.url === "segment3.m4s");

    assert.equal(successor.getSegmentIndex(), 5, "precondition: the successor produced its first segment");
    assert.deepEqual(long?.tags, [ "#EXT-X-PROGRAM-DATE-TIME:" + new Date(longAt).toISOString(), "#EXTINF:" + (segmentDuration + 0.6).toFixed(3) + "," ],
      "the long segment keeps its measured duration and the instant it was produced");
    assert.deepEqual(marked?.tags, [ "#EXT-X-DISCONTINUITY", "#EXT-X-MAP:URI=\"init.mp4?v=" + String(successor.getInitVersion()) + "\"",
      "#EXT-X-PROGRAM-DATE-TIME:" + new Date(markedAt).toISOString(), "#EXTINF:" + (segmentDuration + 1).toFixed(3) + "," ],
    "the marked segment keeps its marker, its instant and its measured duration, its map naming the successor's init");
    assert.match(playlist, /^#EXT-X-DISCONTINUITY-SEQUENCE:0$/m, "the sequence continues from the predecessor's markers, none of them off the front yet");
  });

  test("a successor handed a pruned count reports it as its discontinuity sequence", () => {

    // The history's pruned count is what the sequence counts for markers already off the front, so a successor seeded with 2 and no marker in its window reports
    // 2 where a successor with no history would omit the tag.
    const segmenter = createFMP4Segmenter({

      continuity: { priorSegmentHistory: { discontinuityIndices: new Set(), prunedDiscontinuityCount: 2, segmentDurations: new Map(), segmentTimestamps: new Map() },
        startingSegmentIndex: 7 },
      onError: mock.fn(),
      onStop: mock.fn(),
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m7"));
    readable.write(makeTestMoof());

    assert.equal(segmenter.getSegmentIndex(), 8, "precondition: the successor produced its first segment");
    assert.match(getPlaylist(streamId) ?? "", /^#EXT-X-DISCONTINUITY-SEQUENCE:2$/m, "the carried pruned count is the sequence");
  });

  test("a successor prunes carried entries below its window exactly as its own, folding a pruned marker into the count", () => {

    /* The successor starts at index 20 with carried entries at 5 and 15, each a duration, an instant and a marker. Its first segment moves the prune floor past
     * 5 and not past 15, so its own snapshot drops index 5 and folds its marker into the pruned count, and keeps index 15's carried values and marker by value.
     */
    const carriedAt = 1700000000000;
    const segmenter = createFMP4Segmenter({

      continuity: {

        priorSegmentHistory: {

          discontinuityIndices: new Set([ 5, 15 ]),
          prunedDiscontinuityCount: 1,
          segmentDurations: new Map([ [ 5, 2.25 ], [ 15, 2.75 ] ]),
          segmentTimestamps: new Map([ [ 5, carriedAt ], [ 15, carriedAt + 20000 ] ])
        },
        startingSegmentIndex: 20
      },
      onError: mock.fn(),
      onStop: mock.fn(),
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();
    const floor = 21 - CONFIG.hls.maxSegments;

    assert.ok((floor > 5) && (floor <= 15), "precondition: the window's prune floor after one segment falls between the carried indices");

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m20"));
    readable.write(makeTestMoof());

    const history = segmenter.getContinuitySnapshot().priorSegmentHistory;

    assert.equal(segmenter.getSegmentIndex(), 21, "precondition: the successor produced its first segment");
    assert.ok(history, "the snapshot carries the history");
    assert.equal(history.segmentDurations.has(5), false, "index 5's duration is pruned");
    assert.equal(history.segmentTimestamps.has(5), false, "and its instant");
    assert.equal(history.discontinuityIndices.has(5), false, "and its marker");
    assert.equal(history.segmentDurations.get(15), 2.75, "index 15 keeps its carried duration");
    assert.equal(history.segmentTimestamps.get(15), carriedAt + 20000, "and its carried instant");
    assert.equal(history.discontinuityIndices.has(15), true, "and its marker");
    assert.equal(history.prunedDiscontinuityCount, 2, "the pruned marker folds into the carried count");
  });

  test("a snapshot holds copies, untouched by the marker and the segment the segmenter goes on to produce", () => {

    /* A snapshot taken before the segmenter is marked and produces its next segment must hold no trace of the marker or the segment, because a successor seeded
     * from it would otherwise list a segment its predecessor produced after the swap. Fewer segments than the window holds are produced, so nothing is pruned and
     * the only way a snapshot could gain the new index is by sharing the segmenter's own collections.
     */
    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const segmenter = createFMP4Segmenter({ clock, onError: mock.fn(), onStop: mock.fn(), prerollVariant: null, segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m0"));
    readable.write(makeTestMoof());

    const earlier = segmenter.getContinuitySnapshot().priorSegmentHistory;

    segmenter.markDiscontinuity();
    readable.write(makeTestMoof());
    readable.write(makeMdat("m2"));
    clock.advance(segmentDuration * 1000);
    readable.write(makeTestMoof());

    const later = segmenter.getContinuitySnapshot().priorSegmentHistory;

    assert.equal(segmenter.getSegmentIndex(), 3, "precondition: the segmenter produced the flush and the marked segment after the earlier snapshot");
    assert.ok(segmenter.getSegmentIndex() < CONFIG.hls.maxSegments, "precondition: nothing has been pruned");
    assert.ok(earlier, "the earlier snapshot carries a history");
    assert.ok(later, "and so does the later one");
    assert.equal(earlier.discontinuityIndices.has(2), false, "the earlier snapshot holds no marker for the new segment");
    assert.equal(earlier.segmentDurations.has(2), false, "nor its duration");
    assert.equal(earlier.segmentTimestamps.has(2), false, "nor its instant");
    assert.equal(later.discontinuityIndices.has(2), true, "while the segmenter's next snapshot holds the marker");
    assert.equal(later.segmentDurations.has(2), true, "and the duration");
    assert.equal(later.segmentTimestamps.has(2), true, "and the instant");
  });

  test("a resumed segmenter behind an active preroll marks the preroll's first entry by index and counts it once it leaves the window", () => {

    /* A resume at index 0 and a persisted count of 3 behind a preroll of 2. The segmenter's history holds the marker its preroll playlist put on the preroll's
     * first entry, so its composite lists that marker on the preroll entry and the preroll-to-real marker on its first segment, and reports the persisted count.
     * Once enough real segments push the window past the preroll's first index, that marker is counted in the sequence and only the real segment's remains.
     * Preroll durations fall back to 2 seconds, so the row needs no preroll variant.
     */
    const clock = new TestClock(1700000000000);
    const { segmentDuration } = makeStreamSettings();
    const stream = getStream(streamId);

    assert.ok(stream, "precondition: the stream is registered");
    assert.notDeepEqual(PREROLL_VARIANT, presetVariantKey("h264"), "precondition: the carried variant is not the preset's");
    stream.hls.prerollStartTime = clock.monotonic();

    const segmenter = createFMP4Segmenter({

      clock,
      continuity: buildResumeContinuity({ prerollSegmentCount: 2, registeredPosition: { discontinuityCount: 3, segmentIndex: 0 }, resumeData: null }),
      onError: mock.fn(),
      onStop: mock.fn(),
      pendingDiscontinuity: true,
      prerollBaseUrl: "http://127.0.0.1:1",
      prerollSegmentCount: 2,
      prerollVariant: PREROLL_VARIANT,
      segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m2"));
    readable.write(makeTestMoof());

    const first = getPlaylist(streamId) ?? "";
    const firstEntries = listedEntries(first);

    assert.equal(segmenter.getSegmentIndex(), 3, "precondition: the first real segment follows the preroll's indices");
    assert.deepEqual(firstEntries.map((entry) => entry.url), [ "http://127.0.0.1:1/preroll/h264/1920x1080/2/4.2/1/segment0.m4s",
      "http://127.0.0.1:1/preroll/h264/1920x1080/2/4.2/1/segment1.m4s", "segment2.m4s" ], "the window lists the preroll from its first index, then the real segment");
    assert.match(first, /^#EXT-X-MAP:URI="http:\/\/127\.0\.0\.1:1\/preroll\/h264\/1920x1080\/2\/4\.2\/1\/init\.mp4"$/m,
      "and maps the preroll's init at the carried variant");
    assert.deepEqual(firstEntries.map((entry) => entry.tags.includes("#EXT-X-DISCONTINUITY")), [ true, false, true ],
      "the preroll's first entry carries the resume's marker and the real segment the preroll-to-real one, two in all");
    assert.match(first, /^#EXT-X-DISCONTINUITY-SEQUENCE:3$/m, "the persisted count, with no marker off the front yet");

    // Cut the real segments at indices 3 to 10, which moves the window start past the preroll's first index.
    for(const index of [ 3, 4, 5, 6, 7, 8, 9, 10 ]) {

      readable.write(makeMdat("m" + String(index)));
      clock.advance(segmentDuration * 1000);
      readable.write(makeTestMoof());
    }

    const later = getPlaylist(streamId) ?? "";
    const laterEntries = listedEntries(later);

    assert.equal(segmenter.getSegmentIndex(), 11, "precondition: nine real segments follow the preroll");
    assert.match(later, /^#EXT-X-MEDIA-SEQUENCE:1$/m, "the window starts past the preroll's first index");
    assert.deepEqual(laterEntries.filter((entry) => entry.tags.includes("#EXT-X-DISCONTINUITY")).map((entry) => entry.url), ["segment2.m4s"],
      "only the real segment's marker remains in the window");
    assert.match(later, /^#EXT-X-DISCONTINUITY-SEQUENCE:4$/m, "and the resume's marker is counted once it has left");
  });

  test("a segmenter resumed far into a sequence lists its preroll at the media sequence the preroll playlist served, and no segment it never produced", () => {

    /* A resume at index 500 and a persisted count of 3 behind a preroll of 15, under the default window of 10. The preroll occupies indices 500 to 514, so after
     * the first real segment the window starts where the preroll cap, counted from the preroll's first index, puts it: the preroll's last entries, then the real
     * segment at 515. A window that placed the preroll at index 0 would start at 506 and list indices 506 to 514 as real segments the stream never produced.
     */
    const clock = new TestClock(1700000000000);
    const stream = getStream(streamId);

    assert.ok(stream, "precondition: the stream is registered");
    assert.equal(CONFIG.hls.maxSegments, 10, "precondition: the default window");
    assert.notDeepEqual(PREROLL_VARIANT, presetVariantKey("h264"), "precondition: the carried variant is not the preset's");
    stream.hls.prerollStartTime = clock.monotonic();

    const segmenter = createFMP4Segmenter({

      clock,
      continuity: buildResumeContinuity({ prerollSegmentCount: 15, registeredPosition: { discontinuityCount: 3, segmentIndex: 500 }, resumeData: null }),
      onError: mock.fn(),
      onStop: mock.fn(),
      pendingDiscontinuity: true,
      prerollBaseUrl: "http://127.0.0.1:1",
      prerollSegmentCount: 15,
      prerollVariant: PREROLL_VARIANT,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());
    readable.write(makeTestMoof());
    readable.write(makeMdat("m515"));
    readable.write(makeTestMoof());

    const playlist = getPlaylist(streamId) ?? "";
    const entries = listedEntries(playlist);

    assert.equal(segmenter.getSegmentIndex(), 516, "precondition: the first real segment follows the preroll's indices");
    assert.match(playlist, /^#EXT-X-MEDIA-SEQUENCE:512$/m, "the window starts at the preroll cap counted from the preroll's first index");
    assert.match(playlist, /^#EXT-X-DISCONTINUITY-SEQUENCE:4$/m, "the persisted count plus the resume's marker, which is off the front");
    assert.deepEqual(entries.map((entry) => entry.url), [ "http://127.0.0.1:1/preroll/h264/1920x1080/2/4.2/1/segment12.m4s",
      "http://127.0.0.1:1/preroll/h264/1920x1080/2/4.2/1/segment13.m4s", "http://127.0.0.1:1/preroll/h264/1920x1080/2/4.2/1/segment14.m4s", "segment515.m4s" ],
    "the preroll's last entries, then the first real segment, and nothing between");
    assert.match(playlist, /^#EXT-X-MAP:URI="http:\/\/127\.0\.0\.1:1\/preroll\/h264\/1920x1080\/2\/4\.2\/1\/init\.mp4"$/m,
      "the window maps the preroll's init at the carried variant");
    assert.equal(entries.at(-1)?.tags[0], "#EXT-X-DISCONTINUITY", "the real segment opens with the preroll-to-real marker");
  });
});
