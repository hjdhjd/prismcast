/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * capture.helpers.test.ts: Tests for the capture doubles. makeCaptureStreamDouble answers each part a row states and a healthy capture's for each part it leaves
 * out: the clock its sound arrives on, its encoder, the hooks its destroy and its stop call, and its recording's completion, over a real stream whose start skew
 * and video clock settle at once. makeCaptureSessionDouble does the same for a session: the clock its sound arrives on, its encoder, its recording's end, its
 * track arrivals, the hook its wire-up calls, its own segmenter's index, the segmenter a row hands it and its frame rate report. Its records count each disposal
 * and keep what was wired to it, and its end and fault stay inert.
 */

import { describe, test } from "node:test";
import { makeCaptureSessionDouble, makeCaptureStreamDouble } from "./capture.helpers.ts";
import type { FMP4SegmenterResult } from "../streaming/packaging/fmp4Segmenter.ts";
import type { Nullable } from "../types/index.ts";
import { PassThrough } from "node:stream";
import type { ResolvedEncoder } from "../capture/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { systemClock } from "homebridge-plugin-utils";

// The instant each row's test clock starts at.
const START = 1700000000000;

// Lets every promise continuation and stream event queued so far run, so a destroyed stream's close has reached its listeners.
async function settleEvents(): Promise<void> {

  await new Promise<void>((resolve) => { setImmediate(resolve); });
}

describe("makeCaptureStreamDouble", () => {

  test("its sound arrives at every read on the clock it is handed, and on the system clock when it is handed none", () => {

    const clock = new TestClock(START);
    const handed = makeCaptureStreamDouble({ clock });

    assert.deepEqual(handed.lastSampleArrivals(), { audio: clock.monotonic(), video: null },
      "the sound's last frame reads the handed clock's monotonic reading, with no picture frame read");

    clock.advance(5000);

    assert.deepEqual(handed.lastSampleArrivals(), { audio: clock.monotonic(), video: null }, "at every read");

    const before = systemClock.monotonic();
    const { audio } = makeCaptureStreamDouble().lastSampleArrivals();

    assert.ok((audio !== null) && (audio >= before) && (audio <= systemClock.monotonic()), "and a double handed no clock reads the system clock");
  });

  test("answers the encoder it is handed, and a hardware encoder at the variable mode when it is handed none", () => {

    const encoder: ResolvedEncoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 96000, encoder: "host" }, bitrateMode: "constant", hardware: false });

    assert.equal(makeCaptureStreamDouble({ encoder }).encoder, encoder, "the handed encoder is the one the stream answers");
    assert.deepEqual(makeCaptureStreamDouble().encoder, { audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable", hardware: true },
      "and the default is a hardware encoder at the variable mode");
  });

  test("calls the hook it is handed at each destroy, ahead of the stream's own destroy, a call on a destroyed stream included", () => {

    const seen: boolean[] = [];
    const stream = makeCaptureStreamDouble({ onDestroy: (): void => { seen.push(stream.destroyed); } });

    stream.destroy();

    assert.deepEqual(seen, [false], "the hook runs once, before the stream reads destroyed");
    assert.equal(stream.destroyed, true, "and the stream's own destroy runs after it");

    stream.destroy();

    assert.deepEqual(seen, [ false, true ], "a call on a destroyed stream reaches the hook too");

    const unhooked = makeCaptureStreamDouble();

    unhooked.destroy();

    assert.equal(unhooked.destroyed, true, "and a double handed no hook destroys with nothing to call");
  });

  test("calls the hook it is handed at each stop, every stop answering the same completion", () => {

    let stops = 0;

    const stream = makeCaptureStreamDouble({ onStop: (): void => { stops++; } });
    const first = stream.stop();

    assert.equal(stops, 1, "the hook runs at the stop");
    assert.equal(stream.stop(), first, "and a second stop answers the same completion");
    assert.equal(stops, 2, "calling the hook again");
    assert.equal(first, stream.stopped, "which is the recording's completion");
  });

  test("completes its recording at the first stop and at the stream's close when it is handed no completion, and answers the one it is handed otherwise",
    async () => {

      const settled = (promise: Promise<void>): Promise<boolean> => Promise.race([ promise.then(() => true), settleEvents().then(() => false) ]);
      const stopped = makeCaptureStreamDouble();

      assert.equal(await settled(stopped.stopped), false, "a running recording has not completed");

      void stopped.stop();

      assert.equal(await settled(stopped.stopped), true, "the first stop completes it");

      const closed = makeCaptureStreamDouble();

      closed.destroy();

      assert.equal(await settled(closed.stopped), true, "and so does the stream's close");

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const completion = Promise.withResolvers<void>();
      const handed = makeCaptureStreamDouble({ stopped: completion.promise });

      assert.equal(handed.stopped, completion.promise, "the handed completion is the recording's");
      assert.equal(handed.stop(), completion.promise, "and the one every stop answers");

      handed.destroy();

      assert.equal(await settled(handed.stopped), false, "which neither the stop nor the close settles");

      completion.resolve();

      assert.equal(await settled(handed.stopped), true, "and the row settles itself");
    });

  test("is a real stream whose start skew and video clock settle at once, as a healthy recording worker sends each as it starts", async () => {

    const stream = makeCaptureStreamDouble();

    assert.ok(stream instanceof PassThrough, "the stream is a real one");
    assert.equal(await stream.startSkewMs, 0, "its start skew settles at once");
    assert.deepEqual(await stream.videoClock, { latencyMs: 0, method: "bridge" }, "and so does its video clock, placed by the host's clock reading");
  });
});

describe("makeCaptureSessionDouble", () => {

  test("its sound arrives at every read on the clock it is handed, and on the system clock when it is handed none", () => {

    const clock = new TestClock(START);
    const handed = makeCaptureSessionDouble({ clock });

    assert.deepEqual(handed.lastSampleArrivals(), { audio: clock.monotonic(), video: null },
      "the sound's last frame reads the handed clock's monotonic reading, with no picture frame read");

    clock.advance(5000);

    assert.deepEqual(handed.lastSampleArrivals(), { audio: clock.monotonic(), video: null }, "at every read");

    const before = systemClock.monotonic();
    const { audio } = makeCaptureSessionDouble().lastSampleArrivals();

    assert.ok((audio !== null) && (audio >= before) && (audio <= systemClock.monotonic()), "and a double handed no clock reads the system clock");
  });

  test("answers the encoder it is handed, and a hardware encoder at the variable mode when it is handed none", () => {

    const encoder: ResolvedEncoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 96000, encoder: "host" }, bitrateMode: "constant", hardware: false });

    assert.equal(makeCaptureSessionDouble({ encoder }).encoder, encoder, "the handed encoder is the one the session answers");
    assert.deepEqual(makeCaptureSessionDouble().encoder, { audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable", hardware: true },
      "and the default is a hardware encoder at the variable mode");
  });

  test("reads its recording ended from the flag or the reader it is handed at every read, and running when it is handed no end", () => {

    let ended = false;

    const read = makeCaptureSessionDouble({ ended: (): boolean => ended });

    assert.equal(read.ended, false, "the reader answers running");

    ended = true;

    assert.equal(read.ended, true, "and the next read follows the reader");
    assert.equal(makeCaptureSessionDouble({ ended: true }).ended, true, "a flag answers as stated");
    assert.equal(makeCaptureSessionDouble().ended, false, "and a double handed no end runs");
  });

  test("answers the track arrivals it is handed, and no frame on any track for null", () => {

    const arrivals = (): { audio: number; video: number } => ({ audio: 4000, video: 3000 });

    assert.equal(makeCaptureSessionDouble({ lastSampleArrivals: arrivals }).lastSampleArrivals, arrivals, "the handed arrivals are the session's");
    assert.deepEqual(makeCaptureSessionDouble({ lastSampleArrivals: null }).lastSampleArrivals(), { audio: null, video: null },
      "and null answers no frame on any track");
  });

  test("records the segmenter wired to it and calls the hook it is handed as the wire-up runs, leaving its own segmenter in place", () => {

    const wired = { getSegmentIndex: (): number => 7 } as unknown as FMP4SegmenterResult;
    const seen: Nullable<FMP4SegmenterResult>[] = [];
    const session = makeCaptureSessionDouble({ onAttach: (): void => { seen.push(session.attached()); }, segmenter: null });

    assert.equal(session.attached(), null, "nothing is wired before the attach");

    session.attachSegmenter(wired);

    assert.deepEqual(seen, [wired], "the hook runs once, as the wire-up records the segmenter");
    assert.equal(session.attached(), wired, "the double keeps the segmenter wired to it");
    assert.equal(session.segmenter, null, "and its own segmenter stays as stated");
    assert.doesNotThrow(() => { makeCaptureSessionDouble().attachSegmenter(wired); }, "a double handed no hook wires with nothing to call");
  });

  test("its own segmenter reads the index it is handed, and an index that advances at every read when it is handed none, its discontinuity mark inert", () => {

    let index = 3;

    const read = makeCaptureSessionDouble({ segmentIndex: (): number => index }).segmenter;
    const own = makeCaptureSessionDouble().segmenter;

    assert.ok(read && own, "precondition: a double handed no segmenter carries its own");
    assert.equal(read.getSegmentIndex(), 3, "the segmenter reads the handed index");

    index = 4;

    assert.equal(read.getSegmentIndex(), 4, "at every read");
    assert.deepEqual([ own.getSegmentIndex(), own.getSegmentIndex(), own.getSegmentIndex() ], [ 1, 2, 3 ], "and the default index advances at every read");
    assert.doesNotThrow(() => { own.markDiscontinuity(); }, "its discontinuity mark records nothing");
  });

  test("carries the segmenter it is handed, and none for null", () => {

    const segmenter = { getSegmentIndex: (): number => 9 } as unknown as FMP4SegmenterResult;

    assert.equal(makeCaptureSessionDouble({ segmenter }).segmenter, segmenter, "the handed segmenter is the session's");
    assert.equal(makeCaptureSessionDouble({ segmenter: null }).segmenter, null, "and null leaves the session with none");
  });

  test("holds the frame rate report it is handed, and none when it is handed none", () => {

    const videoRate = Object.freeze({ configuredFps: 30, deliveredFps: 29 });

    assert.equal(makeCaptureSessionDouble({ videoRate }).videoRate, videoRate, "the handed report is the one the session holds");
    assert.equal(makeCaptureSessionDouble().videoRate, null, "and a double handed none holds none");
  });

  test("counts each disposal through dispose and [Symbol.dispose] alike, tearing nothing down, and its end and fault stay inert", () => {

    const session = makeCaptureSessionDouble();

    assert.equal(session.disposals(), 0, "no disposal before the first");

    session.dispose();
    session[Symbol.dispose]();

    assert.equal(session.disposals(), 2, "each call counts, whichever name it goes through");
    assert.equal(session.disposed, false, "and reads not disposed, as its dispose tears nothing down");

    session.fault(new Error("The pipeline failed."));

    assert.equal(session.end.aborted, false, "its end never aborts, a fault included");
    assert.equal(session.ended, false, "and the fault ends nothing");
  });
});
