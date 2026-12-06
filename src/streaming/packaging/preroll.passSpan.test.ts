/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.passSpan.test.ts: Tests for the startup placeholder's one pass span: a variant stores its longest track's span, the loop moves every track of a later
 * pass by it, and the total through whole passes, the reference the capture's first live track anchors to, is the passes times it. The real-encode row reads it
 * off the encode itself: for every recognized codec it readies a small variant through the production encoder, holds the pass to one segment whose tracks
 * end within a millisecond of each other, and reads, through the init and segment routes, where the second pass opens each track against where the first pass
 * ended it. The synthetic rows ready a variant whose video and audio tracks span unequally on the synthetic encoder, and read a later pass's decode times
 * through the segment route and the total through the accessor.
 *
 * The real-encode row runs in the unit tier on purpose. It is the only guard against an encode whose tracks span unequally, which no synthetic fixture shows,
 * and its encodes take well under a second, far inside the per-test timeout npm test sets; in the integration tier, which counts a skip as a failure, the row
 * would fail on every host without FFmpeg rather than skip there. It skips only when no FFmpeg binary resolves. A binary that resolves but lacks an encoder, a
 * PATH build without libx265, fails the row at its precondition by design, because a skip keyed to a failed encode would also hide an argument that breaks the
 * encode.
 */

import { before, describe, test } from "node:test";
import { ensurePrerollVariant, getPrerollSegmentCount, getPrerollTotalDurationSec, prerollKeyFor, setupPrerollRoutes } from "./preroll.ts";
import { makeExpressStub, makeReqRes } from "../../routes/http/express.helpers.ts";
import { makeSyntheticFmp4, makeSyntheticPrerollEncoder } from "./preroll.helpers.ts";
import { offsetMoofTimestamps, parseInitSegmentTrackInfo } from "./mp4Parser.ts";
import type { Express } from "express";
import type { PixelSize } from "../../types/index.ts";
import type { PrerollVariantKey } from "./preroll.ts";
import { RECOGNIZED_CODECS } from "../../types/index.ts";
import type { RouteCapture } from "../../routes/http/express.helpers.ts";
import assert from "node:assert/strict";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { resolvePrerollFFmpegPath } from "../../utils/index.ts";

// The segments one pass of the placeholder holds, mirrored from preroll.ts, which the routes name in every URL and the real-encode row holds the encode to.
const PASS_SEGMENTS = 1;

// The surface the real-encode row encodes each codec at, small so its encodes stay quick.
const ENCODE_SURFACE: PixelSize = { height: 90, width: 160 };

// The synthetic variant's fragment durations. The video spans 7.5 seconds and the audio the longer 7.6, while the fragments' longest durations sum to 7.7, so the
// pass span reads apart from both the shorter track's span and the sum of the playlist's durations.
const VIDEO_DURATIONS = [ 2, 2, 1.5, 2 ];
const AUDIO_DURATIONS = [ 2.1, 1.9, 1.6, 2 ];
const PASS_SPAN_SEC = 7.6;

// The synthetic fixture's tracks, each by its id and its timescale.
const VIDEO_TRACK_ID = 1;
const VIDEO_TIMESCALE = 90000;
const AUDIO_TRACK_ID = 2;
const AUDIO_TIMESCALE = 48000;

/**
 * Returns where each track of a segment's moof opens and ends, its decode time and that time plus its duration, read through offsetMoofTimestamps with an empty
 * offset map on a copy, so the read writes nothing into the segment.
 * @param segment - The segment, its moof first.
 * @returns Each track's opening and end, in its own timescale, keyed by track id.
 */
function trackTimes(segment: Buffer): Map<number, { end: bigint; start: bigint }> {

  const tracks = offsetMoofTimestamps(Buffer.from(segment.subarray(0, segment.readUInt32BE(0))), new Map());

  return new Map(Array.from(tracks, ([ trackId, { duration, originalTfdt } ]): [ number, { end: bigint; start: bigint } ] => [ trackId,
    { end: originalTfdt + duration, start: originalTfdt } ]));
}

describe("the placeholder's pass span", () => {

  let initRoute: RouteCapture;
  let segmentRoute: RouteCapture;

  // The synthetic variant, at a surface no other row readies.
  const syntheticKey = prerollKeyFor({ codec: "h264", settings: makeStreamSettings(), surface: { height: 360, width: 640 } });

  before(async () => {

    const stub = makeExpressStub();

    setupPrerollRoutes(stub.app as Express);

    const init = stub.routes.find((route) => route.path === "/preroll/:codec/:surface/:cadence/:level/:pass/init.mp4");
    const segment = stub.routes.find((route) => route.path === "/preroll/:codec/:surface/:cadence/:level/:pass/:segment");

    assert.ok(init && segment, "precondition: the init and segment routes are registered");
    initRoute = init;
    segmentRoute = segment;

    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(VIDEO_DURATIONS, AUDIO_DURATIONS) });

    assert.equal(await ensurePrerollVariant(syntheticKey, encoder), true, "precondition: the synthetic variant is ready");
  });

  /**
   * Requests one of a variant's routes and returns the bytes it sent: the init segment, or a segment by its index, any pass's.
   * @param key - The variant.
   * @param index - The segment's index, or absent for the init segment.
   * @returns The bytes the route sent.
   */
  function serve(key: PrerollVariantKey, index?: number): Buffer {

    const params = { cadence: String(key.cadence), codec: key.codec, level: key.level, pass: String(PASS_SEGMENTS),
      surface: String(key.width) + "x" + String(key.height) };
    const request = makeReqRes({ params: (index === undefined) ? params : { ...params, segment: "segment" + String(index) + ".m4s" } });

    void ((index === undefined) ? initRoute : segmentRoute).handler(request.req, request.res);

    assert.equal(request.status.mock.calls.length, 0, "precondition: the route serves " + ((index === undefined) ? "the init segment" : "segment " + String(index)));

    return request.send.mock.calls[0]?.arguments[0] as Buffer;
  }

  test("a real encode of every recognized codec spans its tracks alike, so a second pass opens each track where its first pass ends", async (t) => {

    const ffmpegBin = await resolvePrerollFFmpegPath();

    if(!ffmpegBin) {

      t.skip("no FFmpeg binary resolves on this host, so there is no encode to read");

      return;
    }

    for(const codec of RECOGNIZED_CODECS) {

      const key = prerollKeyFor({ codec, settings: makeStreamSettings(), surface: ENCODE_SURFACE });

      // eslint-disable-next-line no-await-in-loop -- each codec's variant is encoded and read in turn, so a red names the one encode it read.
      assert.equal(await ensurePrerollVariant(key), true, "precondition: the " + codec + " placeholder encodes with " + ffmpegBin);

      // With frag_keyframe each segment opens on a keyframe and holds only that one, so the pass's segment count is its keyframe count.
      const count = getPrerollSegmentCount(key);

      assert.equal(count, PASS_SEGMENTS, "the " + codec + " pass holds one segment, its keyframes at its cadence alone");

      const tracks = parseInitSegmentTrackInfo(serve(key));

      assert.equal(tracks.size, 2, "precondition: the " + codec + " placeholder carries a video and an audio track");

      const lastOfFirstPass = trackTimes(serve(key, count - 1));
      const firstOfSecondPass = trackTimes(serve(key, count));

      // A pass's tracks end together where the switch to live falls, every segment's end on a pass of one, within a millisecond, far inside one frame or one
      // audio packet.
      const endsSec = Array.from(tracks, ([ trackId, { timescale } ]) => Number(lastOfFirstPass.get(trackId)?.end ?? 0n) / timescale);

      assert.ok((Math.max(...endsSec) - Math.min(...endsSec)) <= 0.001, "the " + codec + " pass ends its tracks together, at " + endsSec.join(" and ") + " seconds");

      /* Under the one pass span a track whose own span is the shorter cannot open exactly where its first pass ended: its span is a whole number of its own
       * ticks, which the longest span converted to its timescale can pass by a tick. So each track is held at or after its own end and within a millisecond
       * of it, far inside one frame or one audio packet.
       */
      for(const [ trackId, { timescale } ] of tracks) {

        const end = lastOfFirstPass.get(trackId)?.end;
        const opens = firstOfSecondPass.get(trackId)?.start;
        const label = "the " + codec + " second pass opens track " + String(trackId) + " at " + String(opens) + " against its first pass's end at " + String(end);

        assert.ok((end !== undefined) && (opens !== undefined), "precondition: each segment read carries track " + String(trackId) + " of the " + codec + " placeholder");
        assert.ok(opens >= end, label + ", at or after it");
        assert.ok((opens - end) <= BigInt(Math.round(timescale / 1000)), label + ", within a millisecond of it");
      }
    }
  });

  test("a later pass moves every track by its longest track's span", () => {

    const count = VIDEO_DURATIONS.length;
    const opens = (index: number): (bigint | undefined)[] => {

      const tracks = trackTimes(serve(syntheticKey, index));

      return [ tracks.get(VIDEO_TRACK_ID)?.start, tracks.get(AUDIO_TRACK_ID)?.start ];
    };

    const videoSpan = BigInt(Math.round(PASS_SPAN_SEC * VIDEO_TIMESCALE));
    const audioSpan = BigInt(Math.round(PASS_SPAN_SEC * AUDIO_TIMESCALE));

    assert.deepEqual(opens(0), [ 0n, 0n ], "precondition: the first pass opens every track at zero");
    assert.deepEqual(opens(count), [ videoSpan, audioSpan ], "segment " + String(count) + " opens every track one pass span on, the audio's 7.6 seconds");
    assert.deepEqual(opens(2 * count), [ 2n * videoSpan, 2n * audioSpan ], "and segment " + String(2 * count) + " opens every track two pass spans on");
  });

  test("the total through whole passes is the passes times the pass span", () => {

    const count = VIDEO_DURATIONS.length;

    assert.equal(getPrerollTotalDurationSec(syntheticKey), PASS_SPAN_SEC, "one pass is the pass span, the audio's 7.6 seconds");
    assert.equal(getPrerollTotalDurationSec(syntheticKey, 2 * count), 2 * PASS_SPAN_SEC, "and two passes are twice it");
  });
});
