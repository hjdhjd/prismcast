/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fmp4Segmenter.offsets.test.ts: Per-track PTS-offset application tests for the fMP4 segmenter's moof handler. The segmenter rewrites each traf's tfdt
 * baseMediaDecodeTime by a constant per-track offset so the capture's real-content PTS continues from the preroll/resume timeline. The offset for a track is
 * finalized the first moof that track appears in; the risk this file asserts is double application, where a moof mixing an already-offset track with a newly
 * initializing track re-walks the whole moof and offsets the known track twice. These tests drive createFMP4Segmenter with synthetic ftyp/moov/moof/mdat boxes and
 * a nonzero initialTrackTimestamps basis, then parse the emitted segment bytes and assert each track's tfdt carries exactly one offset application.
 *
 * The double-application rows build a deliberately trackless moov (zero trak children), so state.trackTimescales stays empty and the offset computation keeps the
 * per-track initialValue-minus-originalTfdt formula engaged - the expected tfdt values are derived from that formula. anchoredTrackOffsets is read on its own
 * first, over plain maps: tracks that all open at zero, tracks that open apart, a single track, and a track with no timescale. The shared-reference rows declare
 * tracks instead, to reach the shared reference position computeTimelinePosition converts the counters to, and their first moof opens the audio 0.694 ms before
 * the video, each at a non-zero decode time: a row whose counters name the declared tracks, so the earlier audio anchors at that one position and the video keeps its
 * distance from it, and a row whose counters name no declared track, so the conversion finds nothing and the reference stays unset. A preroll row declares them
 * too, for a segmenter behind two passes of a readied preroll variant whose video and audio tracks span unequally: the reference is those two passes times the
 * variant's pass span, its longest track's, so the earlier first real tfdt lands where the preroll's longest track ended. A resume row continues counters a stored
 * initialization counted in other timescales, so the counters are rescaled to the live moov's before the reference is taken, and a pass-through row continues
 * nothing and follows no preroll. Every box is written through the testing barrel's makeBox, and the builders of the particular boxes on top of it are this
 * file's own.
 */

import { afterEach, before, beforeEach, describe, mock, test } from "node:test";
import { anchoredTrackOffsets, createFMP4Segmenter } from "./fmp4Segmenter.ts";
import { ensurePrerollVariant, getPrerollTotalDurationSec, isPrerollReady } from "./preroll.ts";
import { makeSyntheticFmp4, makeSyntheticPrerollEncoder, presetVariantKey } from "./preroll.helpers.ts";
import { registerStream, unregisterStream } from "../registry.ts";
import { LOG } from "../../utils/index.ts";
import { PassThrough } from "node:stream";
import type { PrerollVariantKey } from "./preroll.ts";
import type { SegmenterContinuity } from "./fmp4Segmenter.ts";
import assert from "node:assert/strict";
import { getSegment } from "../hlsSegments.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { makeBox } from "../../testing.helpers.ts";
import { makeRegistryEntry } from "../registry.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { offsetMoofTimestamps } from "./mp4Parser.ts";

/* makeTfhd constructs a minimal tfhd (track fragment header) box carrying a trackId and a default sample duration.
 */
function makeTfhd(options: { defaultSampleDuration?: number; trackId: number }): Buffer {

  let flags = 0;
  const optional: number[] = [];

  if(options.defaultSampleDuration !== undefined) {

    flags |= 0x000008;
    optional.push(options.defaultSampleDuration);
  }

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

/* makeTrun constructs a minimal trun (track fragment run) box carrying just a sample count.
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

/* makeFtyp builds a minimal ftyp box.
 */
function makeFtyp(): Buffer {

  return makeBox("ftyp", Buffer.from("isom"));
}

/* makeMoov builds a minimal moov box with no trak children, so parseMoovTrackInfo walks zero tracks and leaves trackTimescales empty - the condition that keeps the
 * offset computation on the initialValue-minus-originalTfdt formula.
 */
function makeMoov(): Buffer {

  return makeBox("moov", Buffer.alloc(0));
}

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

// The timescales the track-declaring moov gives its video track (track 1) and its audio track (track 2).
const VIDEO_TIMESCALE = 90000;
const AUDIO_TIMESCALE = 48000;

/* makeTrackMoov builds a moov declaring the video and audio tracks the trafs below carry, so parseMoovTrackInfo fills trackTimescales and a continued segmenter
 * reaches the shared reference position. The video timescale defaults to the live one, and a resume row hands another for the stored initialization.
 */
function makeTrackMoov(videoTimescale = VIDEO_TIMESCALE): Buffer {

  return makeBox("moov", Buffer.concat([ makeTrak(makeTkhd(1), makeMdia(makeMdhd(videoTimescale), makeHdlr("vide"))),
    makeTrak(makeTkhd(2), makeMdia(makeMdhd(AUDIO_TIMESCALE), makeHdlr("soun"))) ]));
}

/* makeMdat builds an mdat box wrapping the given payload string as its media bytes.
 */
function makeMdat(payload: string): Buffer {

  return makeBox("mdat", Buffer.from(payload));
}

/* videoTraf and audioTraf build a single-track traf with the given tfdt baseMediaDecodeTime. Track 1 is video, track 2 is audio.
 */
function videoTraf(baseMediaDecodeTime: number): Buffer {

  return makeTraf(makeTfhd({ defaultSampleDuration: 2000, trackId: 1 }), makeTfdt(baseMediaDecodeTime), makeTrun({ sampleCount: 1 }));
}

function audioTraf(baseMediaDecodeTime: number): Buffer {

  return makeTraf(makeTfhd({ defaultSampleDuration: 1000, trackId: 2 }), makeTfdt(baseMediaDecodeTime), makeTrun({ sampleCount: 1 }));
}

/* readTrackTfdts extracts the leading moof from a stored segment (a moof box followed by an mdat box) and returns each track's current tfdt baseMediaDecodeTime.
 * offsetMoofTimestamps with an empty map returns each traf's tfdt as originalTfdt and writes it back unchanged (a 0n no-op), so it doubles as a read.
 */
function readTrackTfdts(segment: Buffer): Map<number, bigint> {

  const moofSize = segment.readUInt32BE(0);
  const moof = segment.subarray(0, moofSize);
  const results = offsetMoofTimestamps(moof, new Map());
  const tfdts = new Map<number, bigint>();

  for(const [ trackId, result ] of results) {

    tfdts.set(trackId, result.originalTfdt);
  }

  return tfdts;
}

/* makeAndRegisterStream wraps the canonical makeRegistryEntry factory with registerStream so the segmenter has a real registered stream to store segments against.
 */
function makeAndRegisterStream(): { streamId: number } {

  const entry = makeRegistryEntry();

  registerStream(entry);

  return { streamId: entry.id };
}

describe("fMP4 segmenter per-track offset application", () => {

  let streamId: number;

  // A nonzero offset basis for both tracks. Each initial value is chosen to differ from that track's moof tfdt so the finalized offset is nonzero: an absent or
  // zero audio offset would keep the corrective rewrite from firing, and the mixed-moof assertion would pass vacuously against a double-applying rewrite.
  const initialTrackTimestamps = new Map<number, bigint>([ [ 1, 90000n ], [ 2, 48000n ] ]);

  beforeEach(() => {

    ({ streamId } = makeAndRegisterStream());
  });

  afterEach(() => {

    unregisterStream(streamId);
  });

  test("applies each track's offset exactly once in a moof mixing an already-initialized track with a newly initializing one", async () => {

    // Track 1 (video) is initialized on a video-only first moof (offset 90000 - 1000 = 89000). The second moof adds track 2 (audio, offset 48000 - 500 = 47500) while
    // still carrying track 1. The corrective rewrite must offset only the newly initialized audio track, leaving the video track's single application intact. A
    // rewrite that re-applied the full offset map would offset the video tfdt twice (3000 + 89000 + 89000 = 181000); the scoped rewrite offsets it once (92000).
    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ continuity: { initialTrackTimestamps }, onError, onStop, prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());

    // First moof: video only. This finalizes track 1's offset without any mixing.
    readable.write(makeMoof(videoTraf(1000)));
    readable.write(makeMdat("v0"));

    // Second moof: video plus a first-seen audio traf. Its arrival cuts segment0 (the first moof+mdat pair) via the fast path, then this moof is rewritten and buffered.
    readable.write(makeMoof(videoTraf(3000), audioTraf(500)));
    readable.write(makeMdat("va1"));

    readable.end();

    await immediate();

    const mixedSegment = getSegment(streamId, "segment1.m4s");

    assert.ok(mixedSegment, "the mixed video+audio moof was flushed as segment1 on stream end");

    const tfdts = readTrackTfdts(mixedSegment);

    assert.equal(tfdts.get(1), 92000n, "the already-initialized video track's tfdt carries exactly one offset application (3000 + 89000), not two");
    assert.equal(tfdts.get(2), 48000n, "the newly initialized audio track's tfdt carries its single offset application (500 + 47500)");
    assert.equal(onError.mock.calls.length, 0, "no malformed-moof errors");
  });

  test("applies each track's offset exactly once when both tracks first appear together in the first moof (cold-tune parity)", async () => {

    // The common cold-tune shape: the first moof carries both tracks. This fixture's moov declares none (see makeMoov), so each offset comes from its initial value.
    // All tracks are new, so the first call is a pure pass-through and the corrective rewrite offsets both exactly once. Every track is finalized by this first moof,
    // so the rewrite covers both, and the assertion guards this common path against a regression.
    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ continuity: { initialTrackTimestamps }, onError, onStop, prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());

    // First moof: both tracks together. A second moof follows only to cut segment0 (this first pair) via the fast path.
    readable.write(makeMoof(videoTraf(1000), audioTraf(500)));
    readable.write(makeMdat("va0"));
    readable.write(makeMoof(videoTraf(5000)));

    await immediate();

    const firstSegment = getSegment(streamId, "segment0.m4s");

    assert.ok(firstSegment, "the both-tracks first moof was cut as segment0 when the second moof arrived");

    const tfdts = readTrackTfdts(firstSegment);

    assert.equal(tfdts.get(1), 90000n, "video tfdt is its initial value (1000 + 89000), one application");
    assert.equal(tfdts.get(2), 48000n, "audio tfdt is its initial value (500 + 47500), one application");
    assert.equal(onError.mock.calls.length, 0, "no malformed-moof errors");
  });

  test("does not re-run the corrective rewrite on a subsequent moof that introduces no new track (steady-state parity)", async () => {

    // Once both tracks are initialized, a later moof carrying both introduces no new track: newOffsets is empty, the corrective rewrite is skipped, and the first call
    // alone applies each stored offset once. The second moof's tfdts are the original values plus one offset each (3000 + 89000 = 92000, 800 + 47500 = 48300).
    const onError = mock.fn();
    const onStop = mock.fn();
    const segmenter = createFMP4Segmenter({ continuity: { initialTrackTimestamps }, onError, onStop, prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration, streamId });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeMoov());

    // First moof: both tracks, initializing their offsets. Second moof: both tracks again, no new track. Its arrival cuts segment0; stream end flushes it as segment1.
    readable.write(makeMoof(videoTraf(1000), audioTraf(500)));
    readable.write(makeMdat("va0"));
    readable.write(makeMoof(videoTraf(3000), audioTraf(800)));
    readable.write(makeMdat("va1"));

    readable.end();

    await immediate();

    const secondSegment = getSegment(streamId, "segment1.m4s");

    assert.ok(secondSegment, "the second both-tracks moof was flushed as segment1 on stream end");

    const tfdts = readTrackTfdts(secondSegment);

    assert.equal(tfdts.get(1), 92000n, "video tfdt is original plus one stored offset (3000 + 89000)");
    assert.equal(tfdts.get(2), 48300n, "audio tfdt is original plus one stored offset (800 + 47500)");
    assert.equal(onError.mock.calls.length, 0, "no malformed-moof errors");
  });
});

describe("anchoredTrackOffsets", () => {

  // The declared tracks' timescales, video as track 1 and audio as track 2, and the reference every row anchors to, 123.5 seconds.
  const TIMESCALES: ReadonlyMap<number, number> = new Map([ [ 1, VIDEO_TIMESCALE ], [ 2, AUDIO_TIMESCALE ] ]);
  const REFERENCE_SEC = 123.5;

  test("anchors tracks whose first decode times are all zero where the reference alone places each", () => {

    // The reference is 11115000 units of 90000 and 5928000 of 48000, and a track opening at zero is offset by exactly that much.
    assert.deepEqual(anchoredTrackOffsets({ firstTfdts: new Map([ [ 1, 0n ], [ 2, 0n ] ]), referenceSec: REFERENCE_SEC, timescales: TIMESCALES }),
      new Map([ [ 1, 11115000n ], [ 2, 5928000n ] ]));
  });

  test("lands the earlier track on the reference and keeps the later one at its distance from it", () => {

    /* The video opens at 1000 of 90000, 11.111 ms, and the audio at 500 of 48000, 10.417 ms, so the audio is the earlier and lands on the reference, 5928000 of
     * 48000, while the video keeps its 0.694 ms after it, 62.5 units of 90000 rounded to 63, so it lands at 11115063.
     */
    const offsets = anchoredTrackOffsets({ firstTfdts: new Map([ [ 1, 1000n ], [ 2, 500n ] ]), referenceSec: REFERENCE_SEC, timescales: TIMESCALES });

    assert.equal(500n + (offsets.get(2) ?? 0n), 5928000n, "the audio lands on the reference");
    assert.equal(1000n + (offsets.get(1) ?? 0n), 11115063n, "the video lands 63 units past it, its 0.694 ms rounded to the nearest unit");
  });

  test("lands a single track on the reference whatever its own first decode time", () => {

    assert.deepEqual(anchoredTrackOffsets({ firstTfdts: new Map([[ 1, 1000n ]]), referenceSec: REFERENCE_SEC, timescales: TIMESCALES }), new Map([[ 1, 11114000n ]]),
      "the video's 1000 is offset to the reference's 11115000");
  });

  test("leaves out a track whose timescale is unknown, which neither anchors nor moves the earliest", () => {

    // Track 3 opens at zero, earlier than the video, but has no timescale to place it by, so the video alone anchors and lands on the reference.
    assert.deepEqual(anchoredTrackOffsets({ firstTfdts: new Map([ [ 1, 1000n ], [ 3, 0n ] ]), referenceSec: REFERENCE_SEC, timescales: TIMESCALES }),
      new Map([[ 1, 11114000n ]]));
  });
});

describe("fMP4 segmenter shared reference position", () => {

  // The variant the preroll row carries, at a surface other than the preset's, and its fragments' video and audio durations: the video spans 7.5 seconds and the
  // audio the longer 7.6, while the fragments' longest durations sum to 7.7.
  const PREROLL_VARIANT: PrerollVariantKey = { cadence: 2, codec: "h264", height: 1080, level: "4.2", width: 1920 };
  const PREROLL_FRAGMENT_DURATIONS = [ 2, 2, 1.5, 2 ];
  const PREROLL_AUDIO_DURATIONS = [ 2.1, 1.9, 1.6, 2 ];

  let streamId: number;

  // The variant is readied before any row registers its stream, because the preroll scheduler holds every encode while a capture stream younger than its settle
  // period is registered, and each row's stream is registered fresh.
  before(async () => {

    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(PREROLL_FRAGMENT_DURATIONS, PREROLL_AUDIO_DURATIONS) });

    assert.equal(await ensurePrerollVariant(PREROLL_VARIANT, encoder), true, "the preroll row's variant is ready");
  });

  beforeEach(() => {

    ({ streamId } = makeAndRegisterStream());
  });

  afterEach(() => {

    unregisterStream(streamId);
  });

  // The first moof's audio opens at 500 of 48000 and its video at 1000 of 90000, so the audio is the earlier by 0.694 ms.
  const FIRST_DISTANCE_SEC = (1000 / VIDEO_TIMESCALE) - (500 / AUDIO_TIMESCALE);

  /**
   * The first moof's tfdts once anchored to a reference, restated from anchoredTrackOffsets's arithmetic: the earlier audio on the reference and the video its
   * distance past it, each rounded to its track's nearest unit.
   * @param referenceSec - The reference position in seconds.
   * @returns Each track's expected tfdt.
   */
  function anchoredTfdts(referenceSec: number): Map<number, bigint> {

    return new Map([ [ 1, BigInt(Math.round((referenceSec + FIRST_DISTANCE_SEC) * VIDEO_TIMESCALE)) ], [ 2, BigInt(Math.round(referenceSec * AUDIO_TIMESCALE)) ] ]);
  }

  /**
   * Starts a segmenter on the track-declaring moov with the given continuity, feeds it one moof carrying the video track at a tfdt of 1000 and the audio track
   * at 500, cuts that moof as the first segment with a second moof, and reads the first segment's tfdts back.
   * @param continuity - What the segmenter continues from: the counters, and the initialization they were counted under when the row continues one. Absent
   * for a segmenter that continues nothing.
   * @returns Each track's tfdt in the first segment.
   */
  async function firstSegmentTfdts(continuity?: SegmenterContinuity): Promise<Map<number, bigint>> {

    const onError = mock.fn();
    const segmenter = createFMP4Segmenter({

      continuity,
      onError,
      onStop: mock.fn(),
      prerollVariant: null,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeTrackMoov());
    readable.write(makeMoof(videoTraf(1000), audioTraf(500)));
    readable.write(makeMdat("va0"));
    readable.write(makeMoof(videoTraf(5000)));

    await immediate();

    const firstSegment = getSegment(streamId, "segment0.m4s");

    assert.ok(firstSegment, "the first moof was cut as segment0 when the second moof arrived");
    assert.equal(onError.mock.calls.length, 0, "no malformed-moof errors");

    return readTrackTfdts(firstSegment);
  }

  test("anchors the earlier track to the one position the counters convert to over the moov's timescales and keeps the other at its distance from it", async () => {

    /* The video counter is 120.5 seconds at its timescale and the audio counter 126.5 at its own, so the shared position is their mean, 123.5 seconds. The
     * earlier audio's first tfdt lands at that position in its own timescale rather than at its own counter, and the video's lands 0.694 ms past it, 63 units
     * of 90000, so the capture's own alignment survives the handoff.
     */
    const videoCounter = 10845000n;
    const audioCounter = 6072000n;
    const positionSec = ((Number(videoCounter) / VIDEO_TIMESCALE) + (Number(audioCounter) / AUDIO_TIMESCALE)) / 2;
    const tfdts = await firstSegmentTfdts({ initialTrackTimestamps: new Map([ [ 1, videoCounter ], [ 2, audioCounter ] ]) });

    assert.equal(tfdts.get(2), anchoredTfdts(positionSec).get(2), "the audio tfdt is the shared position in the audio timescale");
    assert.equal(tfdts.get(1), anchoredTfdts(positionSec).get(1), "the video tfdt is the shared position plus its distance from the audio, in the video timescale");
    assert.equal((tfdts.get(1) ?? 0n) - BigInt(Math.round(positionSec * VIDEO_TIMESCALE)), 63n, "which is 63 units past the position");
  });

  test("rescales a resume's counters from its stored initialization's timescales to the live moov's before anchoring the earlier track", async (t) => {

    /* The stored initialization counted the video at 16000 where the live moov reads 90000, so the video counter of 120.5 seconds is 1928000 in the stored scale.
     * Rescaled to 90000 it is the same 120.5 seconds the first row continues from, so the earlier audio anchors to the same 123.5-second position and the video
     * keeps its distance from it; converted at the live scale without the rescale, the video counter would read 21.4 seconds and pull the shared position far
     * back.
     */
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const storedInit = Buffer.concat([ makeFtyp(), makeTrackMoov(16000) ]);
    const positionSec = ((10845000 / VIDEO_TIMESCALE) + (6072000 / AUDIO_TIMESCALE)) / 2;
    const tfdts = await firstSegmentTfdts({ initialTrackTimestamps: new Map([ [ 1, 1928000n ], [ 2, 6072000n ] ]), previousInitSegment: storedInit });
    const rescaleLines = debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Rescaled the continued track counters"));

    assert.equal(tfdts.get(2), anchoredTfdts(positionSec).get(2), "the audio tfdt is the shared position in the audio timescale");
    assert.equal(tfdts.get(1), anchoredTfdts(positionSec).get(1), "the video tfdt is the shared position plus its distance from the audio, in the video timescale");
    assert.equal(rescaleLines.length, 1, "one debug line names the two timescale sets");
    assert.deepEqual(rescaleLines[0]?.arguments.slice(2), [ "track 1=16000, track 2=48000", "track 1=90000, track 2=48000" ]);
  });

  test("leaves the reference unset when no counter names a declared track, so each track keeps its own tfdt", async () => {

    const tfdts = await firstSegmentTfdts({ initialTrackTimestamps: new Map([[ 3, 10845000n ]]) });

    assert.equal(tfdts.get(1), 1000n, "the video tfdt passes through");
    assert.equal(tfdts.get(2), 500n, "the audio tfdt passes through");
  });

  test("writes every tfdt unchanged for a segmenter that continues nothing and follows no preroll", async () => {

    const tfdts = await firstSegmentTfdts();

    assert.equal(tfdts.get(1), 1000n, "the video tfdt passes through");
    assert.equal(tfdts.get(2), 500n, "the audio tfdt passes through, its distance from the video intact");
  });

  test("anchors the earlier track to the end of the preroll variant it carries, offsetting the other to keep its distance from it", async () => {

    /* The variant is readied on the synthetic encoder at a surface other than the preset's, from the video and audio fragments the describe declares, and the
     * segmenter carries it behind two passes of the preroll's segments, the way a fresh stream's capture segmenter follows a loop whose boundary its switch to live
     * rounded up to two passes. The reference is those two passes times the variant's pass span, the audio's 7.6 seconds. The earlier audio's offset is the
     * reference in its timescale minus its first tfdt, and the video's places it its distance past that, so the first real segment's tfdts read the original plus
     * each offset: real content continues from where the preroll's longest track ended rather than from zero, with the capture's own alignment.
     */
    const prerollVariant = PREROLL_VARIANT;
    const fragmentDurations = PREROLL_FRAGMENT_DURATIONS;
    const prerollSegmentCount = 2 * fragmentDurations.length;
    const referenceSec = 2 * 7.6;

    assert.notDeepEqual(prerollVariant, presetVariantKey("h264"), "precondition: the carried variant is not the preset's");
    assert.equal(isPrerollReady(prerollVariant), true, "precondition: the variant is ready");
    assert.equal(getPrerollTotalDurationSec(prerollVariant, prerollSegmentCount), referenceSec,
      "precondition: and its total through the two passes is two of its pass spans, its audio's");

    const onError = mock.fn();
    const segmenter = createFMP4Segmenter({

      continuity: { startingSegmentIndex: prerollSegmentCount },
      onError,
      onStop: mock.fn(),
      pendingDiscontinuity: true,
      prerollBaseUrl: "http://127.0.0.1:1",
      prerollSegmentCount,
      prerollVariant,
      segmentDuration: makeStreamSettings().segmentDuration,
      streamId
    });
    const readable = new PassThrough();

    segmenter.pipe(readable);

    readable.write(makeFtyp());
    readable.write(makeTrackMoov());
    readable.write(makeMoof(videoTraf(1000), audioTraf(500)));
    readable.write(makeMdat("va0"));
    readable.write(makeMoof(videoTraf(5000)));

    await immediate();

    const firstSegment = getSegment(streamId, "segment" + String(prerollSegmentCount) + ".m4s");

    assert.ok(firstSegment, "the first real moof was cut as the segment after the preroll's indices");
    assert.equal(onError.mock.calls.length, 0, "no malformed-moof errors");

    const tfdts = readTrackTfdts(firstSegment);

    assert.equal(tfdts.get(2), anchoredTfdts(referenceSec).get(2), "the audio tfdt is the two passes' span in the audio timescale");
    assert.equal(tfdts.get(1), anchoredTfdts(referenceSec).get(1), "the video tfdt is the two passes' span plus its distance from the audio, in the video timescale");
  });
});
