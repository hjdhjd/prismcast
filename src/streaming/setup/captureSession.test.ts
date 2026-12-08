/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSession.test.ts: Unit tests for the capture-pipeline composite. createCaptureSession owns the pipeline's resources (the capture stream and the fMP4
 * segmenter) and exposes a single Disposable whose teardown runs destroy -> stop. These tests assert that order against synthetic doubles, the repeated-dispose
 * safety, the segmenter-less (setup-phase / native-upgrade) shape, the "using" scope-bound path, and the orphaned-segmenter fold where attaching a segmenter to an
 * already-disposed session stops it instead of wiring it. The composite is pure orchestration over the handles' own operations that are already safe to call
 * twice, so synthetic doubles fully exercise it without a real browser capture or fMP4 feed. The end signal and the ended flag that reads it are read the same
 * way: the capture stream double can complete its recording, fail and report its start skew on demand, so a row tells a recording that died under its session
 * from a teardown's own completion, and reads the reason the signal carries for each death. A fault is read through the same double, whose destroy emits the error it is
 * handed, so a row reads the fault's one report and the ended flag it raises. The double reports an audio gap and a video gap on demand too, as the muxer emits each gap
 * frame, so a row reads each gap's line, the capture's closing lines at dispose, and the stream context each is written in. It reports the video encoder's
 * rate the same way, as the muxer emits each video rate frame, so a row reads the report's line, and it reports a repeated sample the same way, as the muxer
 * emits each one it drops, so a row reads the drop's line. It settles its video clock on demand, as the muxer does on the clock frame, so a row reads
 * the clock's line at the level its method earns and the stream context it is written in.
 */

import { AUDIO_GAP_EVENT, SAMPLE_REPEAT_EVENT, VIDEO_GAP_EVENT, VIDEO_RATE_EVENT } from "../../capture/index.ts";
import type { AudioGap, CaptureStream, ResolvedEncoder, SampleRepeat, VideoClock, VideoGap, VideoRate } from "../../capture/index.ts";
import { LOG, getStreamId, initDebugFilter, runWithStreamContext } from "../../utils/index.ts";
import { describe, test } from "node:test";
import { EventEmitter } from "node:events";
import type { FMP4SegmenterResult } from "../packaging/fmp4Segmenter.ts";
import type { Nullable } from "../../types/index.ts";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";
import { format } from "node:util";
import os from "node:os";

// A recording of every teardown operation across the pipeline's resources, shared by a rig's doubles so tests can assert ordering and call counts.
interface RigCalls {

  destroyCount: number;
  order: string[];
  stopCount: number;
}

// A rig bundles the synthetic resources plus the shared call record, a reader for the segmenter's pipe target, and the capture stream's signals.
interface Rig {

  calls: RigCalls;
  complete: () => void;
  fail: (error: Error) => void;
  pipedTo: () => Nullable<CaptureStream>;
  rawCaptureStream: CaptureStream;
  reportGap: (gap: AudioGap) => void;
  reportRepeat: (repeat: SampleRepeat) => void;
  reportSkew: (skewMs: number) => void;
  reportVideoClock: (videoClock: VideoClock) => void;
  reportVideoGap: (gap: VideoGap) => void;
  reportVideoRate: (rate: VideoRate) => void;
  segmenter: FMP4SegmenterResult;
}

/* createRig builds the two synthetic capture resources wired to a shared call record. The capture stream double holds its recording's completion, its start
 * skew and its video clock as promises a row settles, and its error, its audio and video gaps, its video rate reports and its repeated samples as events a row
 * emits, the way a recording's socket closing, its document's skew and clock frames, a muxer refusal, the muxer's reading of a gap or a rate frame and its drop
 * of a repeated sample would.
 * A destroy handed an error emits it on the next tick, as a Node stream's does, so a fault that ends the stream reaches the session's error listener the way it
 * would in production. startDestroyed seeds an already-destroyed capture stream to exercise the destroy guard, and encoder states the encoder the capture
 * resolved, a frozen variable-rate hardware encoder unless a row states its own.
 */
function createRig(options: { encoder?: ResolvedEncoder; startDestroyed?: boolean } = {}): Rig {

  const { encoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable", hardware: true }),
    startDestroyed = false } = options;

  const calls: RigCalls = { destroyCount: 0, order: [], stopCount: 0 };
  const errors = new EventEmitter();
  const skew = Promise.withResolvers<number>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const stopped = Promise.withResolvers<void>();
  const videoClock = Promise.withResolvers<VideoClock>();

  let destroyed = startDestroyed;
  let pipedTo: Nullable<CaptureStream> = null;

  // The session only ever touches destroy(), destroyed, encoder, the error, audio gap, video gap, video rate and repeated sample listeners, stopped, startSkewMs
  // and videoClock, so the double carries just those (the cast satisfies the rest of the CaptureStream contract).
  const rawCaptureStream = {

    destroy: (error?: Error): void => {

      calls.destroyCount++;
      destroyed = true;
      calls.order.push("destroy");

      if(error) {

        process.nextTick(() => errors.emit("error", error));
      }
    },

    get destroyed(): boolean {

      return destroyed;
    },

    encoder,
    on: (event: string, listener: (payload: AudioGap | Error | SampleRepeat | VideoGap | VideoRate) => void): unknown => errors.on(event, listener),
    startSkewMs: skew.promise,
    stopped: stopped.promise,
    videoClock: videoClock.promise
  } as unknown as CaptureStream;

  const segmenter = {

    pipe: (target: CaptureStream): void => {

      pipedTo = target;
    },
    stop: (): void => {

      calls.stopCount++;
      calls.order.push("stop");
    }
  } as unknown as FMP4SegmenterResult;

  return {

    calls,
    complete: (): void => { stopped.resolve(); },
    fail: (error: Error): void => { errors.emit("error", error); },
    pipedTo: (): Nullable<CaptureStream> => pipedTo,
    rawCaptureStream,
    reportGap: (gap: AudioGap): void => { errors.emit(AUDIO_GAP_EVENT, gap); },
    reportRepeat: (repeat: SampleRepeat): void => { errors.emit(SAMPLE_REPEAT_EVENT, repeat); },
    reportSkew: (skewMs: number): void => { skew.resolve(skewMs); },
    reportVideoClock: (clock: VideoClock): void => { videoClock.resolve(clock); },
    reportVideoGap: (gap: VideoGap): void => { errors.emit(VIDEO_GAP_EVENT, gap); },
    reportVideoRate: (rate: VideoRate): void => { errors.emit(VIDEO_RATE_EVENT, rate); },
    segmenter
  };
}

// Lets every promise continuation queued so far run, so a settled stopped, startSkewMs or videoClock promise has reached the session's handler.
async function settle(): Promise<void> {

  await new Promise<void>((resolve) => { setImmediate(resolve); });
}

describe("createCaptureSession - teardown order", () => {

  test("disposes in destroy -> stop order with the segmenter attached", () => {

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.dispose();

    assert.deepEqual(rig.calls.order, [ "destroy", "stop" ]);
  });

  test("destroys the capture stream when no segmenter has been attached", () => {

    // The setup-phase failure paths and the native upgrade dispose the session before a segmenter is wired. Teardown must still destroy the capture stream, and must
    // not throw on the absent segmenter.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    assert.equal(session.segmenter, null);

    session.dispose();

    assert.deepEqual(rig.calls.order, ["destroy"]);
  });

  test("does not re-destroy an already-destroyed capture stream", () => {

    const rig = createRig({ startDestroyed: true });
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.dispose();

    assert.equal(rig.calls.destroyCount, 0);
    assert.deepEqual(rig.calls.order, ["stop"]);
  });
});

describe("createCaptureSession - repeat safety", () => {

  test("a second dispose is a no-op", () => {

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.dispose();
    session.dispose();

    assert.equal(rig.calls.destroyCount, 1);
    assert.equal(rig.calls.stopCount, 1);
    assert.equal(session.disposed, true);
  });

  test("[Symbol.dispose] is the same disposer as dispose() and shares the disposed guard", () => {

    // The "using" contract rests on [Symbol.dispose] being the exact dispose closure, so a regression that pointed it at a second, independently-flagged closure
    // would break repeat safety without any other test noticing. Assert both the identity and that a repeated dispose through the Symbol alias is a no-op.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);

    assert.equal(session[Symbol.dispose], session.dispose);

    session[Symbol.dispose]();
    session[Symbol.dispose]();

    assert.equal(rig.calls.destroyCount, 1);
    assert.equal(rig.calls.stopCount, 1);
  });

  test("disposes deterministically at scope exit via the using declaration", () => {

    const rig = createRig();

    {

      using session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

      session.attachSegmenter(rig.segmenter);

      assert.equal(session.disposed, false);
    }

    assert.deepEqual(rig.calls.order, [ "destroy", "stop" ]);
  });
});

describe("createCaptureSession - segmenter wiring", () => {

  test("pipes the segmenter to the capture stream", () => {

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);

    assert.equal(rig.pipedTo(), rig.rawCaptureStream);
    assert.equal(session.segmenter, rig.segmenter);
  });

  test("stops the orphan and does not wire it when attaching to an already-disposed session", () => {

    // The session contract owns orphaned-segmenter cleanup: a stream terminated mid-setup disposes the session before the segmenter is created, so the later attach
    // must stop the orphan rather than pipe it into a torn-down pipeline.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.dispose();
    session.attachSegmenter(rig.segmenter);

    assert.equal(rig.calls.stopCount, 1);
    assert.equal(rig.pipedTo(), null);
    assert.equal(session.segmenter, null);
  });

  test("retains the segmenter reference after disposal so post-stop statistics remain readable", () => {

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.dispose();

    assert.equal(session.segmenter, rig.segmenter);
  });
});

describe("createCaptureSession - the recording's end", () => {

  test("reads ended once the recording completes while the session stands, before anything has read the stream", async () => {

    // A replacement capture is never read before its swap, so its stream never emits an end; the recording's own completion is what tells a recording that died
    // under a standing session, which the monitor answers as a dead pipeline and a tab replacement discards before its swap.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    assert.equal(session.ended, false, "a recording still running has not ended");

    rig.complete();
    await settle();

    assert.equal(rig.pipedTo(), null, "precondition: nothing ever read the stream");
    assert.equal(session.ended, true, "the recording's completion under a standing session reads as ended");
    assert.equal(session.disposed, false, "and the session is still standing, its teardown left to its owner");
  });

  test("reads not ended after a dispose, even when the recording's completion arrives behind it", async () => {

    // Disposal completes the recording through the stop the stream's close sends, so a completion behind a teardown is the teardown's own, not a recording that
    // died.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.dispose();
    rig.complete();
    await settle();

    assert.equal(session.ended, false, "a completion behind the teardown does not read as a dead recording");
  });

  test("reads ended on the stream's error and logs the fault at error level in the stream's context while no segmenter is attached", async (t) => {

    // A muxer refusal before the segmenter attaches has no other reader, so the session's line is the one that names the fault, in the stream's context although
    // the stream emits from its socket's callbacks, outside it.
    const errors: { args: unknown[]; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "error", (...args: unknown[]) => { errors.push({ args, streamId: getStreamId() }); });

    const rig = createRig();
    const session = await runWithStreamContext({ streamId: "nbc-session" },
      async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.fail(new Error("The capture muxer refused a sample out of order."));

    assert.equal(session.ended, true, "a failed stream reads as ended");
    assert.equal(errors.length, 1, "the fault is logged once");
    assert.equal(errors[0]?.streamId, "nbc-session", "in the stream's own context");
    assert.match(String(errors[0].args[1]), /refused a sample out of order/, "naming the muxer's fault");
  });

  test("reads ended on the stream's error without logging it once a segmenter is attached, and whatever the session's state", (t) => {

    // Once the segmenter is attached it hands every error it meets to the session's fault, which is the one line, so the listener logs nothing of its own. A
    // failed stream is a dead recording even behind a teardown.
    const error = t.mock.method(LOG, "error", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    rig.fail(new Error("The capture muxer refused a frame shorter than its header."));

    assert.equal(session.ended, true, "a failed stream reads as ended");
    assert.equal(error.mock.callCount(), 0, "the line is left to the fault the segmenter reports");

    const disposedRig = createRig();
    const disposedSession = createCaptureSession({ rawCaptureStream: disposedRig.rawCaptureStream });

    disposedSession.dispose();
    disposedRig.fail(new Error("The capture muxer refused a frame shorter than its header."));

    assert.equal(disposedSession.ended, true, "a failure behind a teardown still reads as ended");
  });

  test("logs the recording's start skew once at debug level under streaming:setup", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const rig = createRig();

    createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    rig.reportSkew(-12);
    await settle();

    const lines = debug.mock.calls.filter((call) => call.arguments[0] === "streaming:setup");

    assert.equal(lines.length, 1, "one line per recording");
    assert.equal(lines[0]?.arguments[2], -12, "carrying the skew the document measured");
  });
});

describe("createCaptureSession - the end signal", () => {

  test("aborts with an error naming the completion once the recording completes while the session stands", async () => {

    // The signal a replacement's tune races. A recording that completed under a standing session died, so the signal aborts with a reason that says so, and
    // ended reads the same answer off it.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    assert.equal(session.end.aborted, false, "a recording still running has not ended");
    assert.equal(session.ended, session.end.aborted, "and ended reads the signal");

    rig.complete();
    await settle();

    assert.equal(session.end.aborted, true, "the completion under a standing session aborts the signal");
    assert.ok(session.end.reason instanceof Error, "with an error as its reason");
    assert.equal(session.end.reason.message, "The capture's recording ended on its own.", "naming the recording's completion");
    assert.equal(session.ended, session.end.aborted, "and ended reads the signal");
  });

  test("stays unaborted after a dispose, even when the recording's completion arrives behind it", async () => {

    // A teardown completes the recording through the stop the stream's close sends, so a completion behind it is the teardown's own and must not read as a
    // death, which would end a tune whose session its own owner disposed.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.dispose();
    rig.complete();
    await settle();

    assert.equal(session.end.aborted, false, "a completion behind the teardown does not abort the signal");
    assert.equal(session.ended, session.end.aborted, "and ended reads the signal");
  });

  test("aborts with the stream's error, before a dispose and after one", (t) => {

    // A failed stream is a dead recording whatever the session's state, so its error is the signal's reason on either side of a teardown.
    t.mock.method(LOG, "error", () => undefined);

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    const failure = new Error("The capture muxer refused a sample out of order.");

    rig.fail(failure);

    assert.equal(session.end.aborted, true, "the stream's error aborts the signal");
    assert.equal(session.end.reason, failure, "with that error as its reason");
    assert.equal(session.ended, session.end.aborted, "and ended reads the signal");

    const disposedRig = createRig();
    const disposedSession = createCaptureSession({ rawCaptureStream: disposedRig.rawCaptureStream });
    const lateFailure = new Error("The capture muxer refused a frame shorter than its header.");

    disposedSession.dispose();
    disposedRig.fail(lateFailure);

    assert.equal(disposedSession.end.aborted, true, "a failure behind a teardown still aborts the signal");
    assert.equal(disposedSession.end.reason, lateFailure, "with that error as its reason");
    assert.equal(disposedSession.ended, disposedSession.end.aborted, "and ended reads the signal");
  });
});

describe("createCaptureSession - the video clock", () => {

  test("logs a clock the host's reading placed once at debug level under streaming:setup with the first frame's latency, rounded, in the stream's context",
    async (t) => {

      // The recording settles its clock from its socket's callbacks, outside the stream's context, and the line reads the context the session was created in
      // through the promise's continuation. The latency falls between two milliseconds, so a line that cut the figure short rather than rounding it reads another.
      const lines: { args: unknown[]; streamId: string | undefined }[] = [];
      const info = t.mock.method(LOG, "info", () => undefined);

      t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

      const rig = createRig();

      await runWithStreamContext({ streamId: "nbc-clock" }, async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

      rig.reportVideoClock({ latencyMs: 33.6, method: "bridge" });
      await settle();

      const clockLines = lines.filter((line) => line.args[0] === "streaming:setup");

      assert.equal(clockLines.length, 1, "one line per recording");
      assert.equal(clockLines[0]?.streamId, "nbc-clock", "in the stream's own context");
      assert.equal(format(...clockLines[0].args.slice(1)), "Capture video clock placed by the host's clock reading; the first frame arrived 34 ms after its capture.",
        "naming the method and the latency, rounded to the millisecond");
      assert.equal(info.mock.callCount(), 0, "and nothing at information level, the reading being the default");
    });

  test("logs a clock the arrival skew placed once at information level, naming the latency that ruled the host's reading out, in the stream's context",
    async (t) => {

      // The fallback is a deviation from the default, so its line is information rather than debug, and its latency is the implausible one the reading implied.
      const lines: { args: unknown[]; streamId: string | undefined }[] = [];
      const debug = t.mock.method(LOG, "debug", () => undefined);

      t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

      const rig = createRig();

      await runWithStreamContext({ streamId: "nbc-arrival" }, async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

      rig.reportVideoClock({ latencyMs: 10021.4, method: "arrival" });
      await settle();

      assert.equal(lines.length, 1, "one line per recording");
      assert.equal(lines[0]?.streamId, "nbc-arrival", "in the stream's own context");
      assert.equal(format(...lines[0].args), "The capture lined up its video with its audio by their arrival times, because its clock reading implied an " +
        "implausible 10021ms delay for the first video frame.", "naming the fallback and the latency, rounded to the millisecond, the whole line one sentence");
      assert.equal(debug.mock.calls.filter((call) => call.arguments[0] === "streaming:setup").length, 0, "and no debug line of the bridge's");
    });
});

describe("createCaptureSession - the audio gaps", () => {

  test("logs a gap that inserted silence at warn level with the gap and the silence, each rounded, in the stream's context", async (t) => {

    // The recording emits each gap from its socket's callbacks, outside the stream's context, so the line reads the context the session was created in.
    const warnings: { args: unknown[]; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "warn", (...args: unknown[]) => { warnings.push({ args, streamId: getStreamId() }); });

    const rig = createRig();

    await runWithStreamContext({ streamId: "nbc-gap" }, async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.reportGap({ filledMs: 2400.4, gapMs: 2412.6 });

    assert.equal(warnings.length, 1, "one line for the gap");
    assert.equal(warnings[0]?.streamId, "nbc-gap", "in the stream's own context");
    assert.equal(warnings[0].args[1], 2413, "carrying the gap");
    assert.equal(warnings[0].args[2], 2400, "and the silence inserted for it");
  });

  test("logs a gap that inserted no silence once at debug level under streaming:capture, and nothing at warn level", (t) => {

    // A negative gap has nothing to fill, so it is a debug line rather than a warning.
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const rig = createRig();

    createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    rig.reportGap({ filledMs: 0, gapMs: -6.2 });

    const lines = debug.mock.calls.filter((call) => call.arguments[0] === "streaming:capture");

    assert.equal(lines.length, 1, "one line for the gap");
    assert.equal(lines[0]?.arguments[2], -6, "carrying the gap, rounded");
    assert.equal(warn.mock.callCount(), 0, "and no warning");
  });

  test("logs a positive gap that inserted no silence once at debug level under streaming:capture, and nothing at warn level", (t) => {

    // A gap the pump could not fill reports no silence however far the buffer arrived past its expectation, so the line follows the silence inserted rather than
    // the gap's sign.
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const rig = createRig();

    createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    rig.reportGap({ filledMs: 0, gapMs: 2412.6 });

    const lines = debug.mock.calls.filter((call) => call.arguments[0] === "streaming:capture");

    assert.equal(lines.length, 1, "one line for the gap");
    assert.equal(lines[0]?.arguments[2], 2413, "carrying the gap, rounded");
    assert.equal(warn.mock.callCount(), 0, "and no warning");
  });

  test("logs one information line at dispose counting the gaps that inserted silence and its total, in the stream's context", async (t) => {

    // Every teardown path disposes outside the stream's context, so the line reads the context the session was created in. The gap that inserted no silence is
    // no part of the count, and a second dispose writes no second line.
    const lines: { args: unknown[]; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });
    t.mock.method(LOG, "warn", () => undefined);

    const rig = createRig();
    const session = await runWithStreamContext({ streamId: "nbc-summary" },
      async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.reportGap({ filledMs: 2400.4, gapMs: 2412.6 });
    rig.reportGap({ filledMs: 0, gapMs: -6.2 });
    rig.reportGap({ filledMs: 1200.3, gapMs: 1210 });
    session.dispose();
    session.dispose();

    assert.equal(lines.length, 1, "one line, however often the session is disposed");
    assert.equal(lines[0]?.streamId, "nbc-summary", "in the stream's own context");
    assert.equal(lines[0].args[1], 2, "counting the gaps that inserted silence");
    assert.equal(lines[0].args[2], "s", "in the plural");
    assert.equal(lines[0].args[3], 3601, "and the silence they inserted in all, rounded");
    assert.equal(format(...lines[0].args), "This capture filled 2 audio gaps with 3601ms of silence in all.", "the whole line one sentence");
  });

  test("logs no information line at dispose for a capture that inserted no silence", (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.dispose();

    assert.equal(info.mock.callCount(), 0, "a capture with no gap writes no closing line");
  });

  test("follows a gap that inserted silence with the machine's load at debug level under streaming:capture while the category is on", (t) => {

    // The load is read through the os default export platform.ts holds, so the row fixes the reading there.
    t.mock.method(os, "loadavg", (): number[] => [ 1.5, 0.75, 0.5 ]);
    t.mock.method(LOG, "warn", () => undefined);

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const rig = createRig();

    initDebugFilter("streaming:capture");
    t.after(() => { initDebugFilter(""); });

    createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    rig.reportGap({ filledMs: 2400, gapMs: 2412 });

    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ "streaming:capture", "Machine load at this warning: %s (one-minute average).", "1.50" ]],
      "one load line, to two decimals");
  });

  test("reads no load beside a gap while streaming:capture is off", (t) => {

    const loadavg = t.mock.method(os, "loadavg", (): number[] => [ 1.5, 0.75, 0.5 ]);

    t.mock.method(LOG, "warn", () => undefined);

    const rig = createRig();

    createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    rig.reportGap({ filledMs: 2400, gapMs: 2412 });

    assert.equal(loadavg.mock.callCount(), 0, "the load is never read");
  });
});

describe("createCaptureSession - the video gaps", () => {

  test("logs a pause once at debug level under streaming:capture with its length, rounded, in the stream's context, and nothing at warn level", async (t) => {

    // The recording emits each pause from its socket's callbacks, outside the stream's context, so the line reads the context the session was created in.
    const lines: { args: unknown[]; streamId: string | undefined }[] = [];
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

    const rig = createRig();

    await runWithStreamContext({ streamId: "nbc-pause" }, async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.reportVideoGap({ gapMs: 1500.4 });

    const pauses = lines.filter((line) => line.args[0] === "streaming:capture");

    assert.equal(pauses.length, 1, "one line for the pause");
    assert.equal(pauses[0]?.streamId, "nbc-pause", "in the stream's own context");
    assert.match(String(pauses[0].args[1]), /so its picture froze for that long/, "naming the freeze");
    assert.equal(pauses[0].args[2], 1500, "carrying the pause, rounded");
    assert.equal(warn.mock.callCount(), 0, "and no warning");
  });

  test("logs one information line at dispose counting the pauses and their total, in the stream's context", async (t) => {

    // Every teardown path disposes outside the stream's context, so the line reads the context the session was created in. The total is rounded once, so a
    // line that summed the rounded pauses reads another value, and a second dispose writes no second line.
    const lines: { args: unknown[]; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

    const rig = createRig();
    const session = await runWithStreamContext({ streamId: "nbc-pauses" },
      async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.reportVideoGap({ gapMs: 1500.4 });
    rig.reportVideoGap({ gapMs: 700.3 });
    session.dispose();
    session.dispose();

    assert.equal(lines.length, 1, "one line, however often the session is disposed");
    assert.equal(lines[0]?.streamId, "nbc-pauses", "in the stream's own context");
    assert.match(String(lines[0].args[0]), /This capture's video paused/, "the video line");
    assert.equal(lines[0].args[1], 2, "counting the pauses");
    assert.equal(lines[0].args[2], "s", "in the plural");
    assert.equal(lines[0].args[3], 2201, "and their total, rounded");
    assert.equal(format(...lines[0].args), "This capture's video paused 2 times, freezing the picture for 2201ms in all.", "the whole line one sentence");
  });

  test("logs no video line at dispose for a capture that saw no pause, and leaves the audio line as it stands", (t) => {

    const lines: unknown[][] = [];

    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push(args); });
    t.mock.method(LOG, "warn", () => undefined);

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    rig.reportGap({ filledMs: 2400.4, gapMs: 2412.6 });
    session.dispose();

    assert.equal(lines.length, 1, "one closing line, the audio one");
    assert.match(String(lines[0]?.[0]), /filled %d audio gap%s/, "the audio line");
    assert.equal(lines[0]?.[1], 1, "counting its one gap");
    assert.equal(lines[0][2], "", "in the singular");
    assert.equal(lines[0][3], 2400, "and its silence, rounded");
  });

  test("logs the audio closing line and then the video closing line at dispose, for a capture that filled an audio gap and saw a pause", (t) => {

    // Each closing line is written independently of the other, so a summary that stopped after the audio line reads one line here.
    const lines: unknown[][] = [];

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push(args); });
    t.mock.method(LOG, "warn", () => undefined);

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    rig.reportGap({ filledMs: 2400.4, gapMs: 2412.6 });
    rig.reportVideoGap({ gapMs: 1500.4 });
    session.dispose();

    assert.equal(lines.length, 2, "two closing lines");
    assert.match(String(lines[0]?.[0]), /filled %d audio gap%s/, "the audio line first");
    assert.deepEqual(lines[0]?.slice(1), [ 1, "", 2400 ], "counting its one gap in the singular and its silence, rounded");
    assert.match(String(lines[1]?.[0]), /video paused %d time%s/, "then the video line");
    assert.deepEqual(lines[1]?.slice(1), [ 1, "", 1500 ], "counting its one pause in the singular and its length, rounded");
  });
});

describe("createCaptureSession - the video rate", () => {

  test("logs one debug line per rate report under streaming:capture naming the encoder's rate and the page's rate, in the stream's context", async (t) => {

    // The recording emits each rate report from its socket's callbacks, outside the stream's context, so the line reads the context the session was created in.
    const lines: { args: unknown[]; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

    const info = t.mock.method(LOG, "info", () => undefined);
    const rig = createRig();

    await runWithStreamContext({ streamId: "nbc-retune" }, async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.reportVideoRate({ configuredFps: 30, deliveredFps: 29 });
    rig.reportVideoRate({ configuredFps: 60, deliveredFps: 60 });

    const retunes = lines.filter((line) => line.args[0] === "streaming:capture");

    assert.equal(retunes.length, 2, "one line for each rate report");
    assert.equal(retunes[0]?.streamId, "nbc-retune", "in the stream's own context");
    assert.equal(format(...retunes[0].args.slice(1)), "The capture's video encoder runs at 30 fps, for a page delivering 29 fps.", "naming both rates");
    assert.equal(format(...(retunes[1]?.args.slice(1) ?? [])), "The capture's video encoder runs at 60 fps, for a page delivering 60 fps.", "and so does the next");
    assert.equal(info.mock.callCount(), 0, "and no information line");
  });

  test("holds the encoder's latest rate report, null until the first", () => {

    // The status and the stream's end line read the rate the encoder last reported, so the session answers its latest report rather than its first.
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    assert.equal(session.videoRate, null, "no rate before the first rate report");

    rig.reportVideoRate({ configuredFps: 30, deliveredFps: 29 });
    rig.reportVideoRate({ configuredFps: 24, deliveredFps: 24 });

    assert.deepEqual(session.videoRate, { configuredFps: 24, deliveredFps: 24 }, "the latest rate report after two");
  });
});

describe("createCaptureSession - a repeated sample", () => {

  test("logs one debug line per dropped repeat under streaming:capture, naming its track, its time and its bytes' verdict, in the stream's context",
    async (t) => {

      // The recording emits each drop from its socket's callbacks, outside the stream's context, so the line reads the context the session was created in. The
      // row's track is audio, so a line that named the video track whatever the event carried reads another value, and its timestamp falls between two
      // milliseconds, so a line that cut the figure short rather than rounding it reads another one.
      const lines: { args: unknown[]; streamId: string | undefined }[] = [];
      const info = t.mock.method(LOG, "info", () => undefined);

      t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

      const rig = createRig();

      await runWithStreamContext({ streamId: "nbc-repeat" }, async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

      rig.reportRepeat({ bytes: "copy", timestampUs: 7000600, track: "audio" });

      const drops = lines.filter((line) => line.args[0] === "streaming:capture");

      assert.equal(drops.length, 1, "one line for the drop");
      assert.equal(drops[0]?.streamId, "nbc-repeat", "in the stream's own context");
      assert.equal(format(...drops[0].args.slice(1)), "The capture's audio track dropped a sample at 7001 ms whose timestamp repeated its predecessor's, a " +
        "byte-for-byte copy of its predecessor.", "naming the drop, its time rounded to the millisecond and the copy, the whole line one sentence");
      assert.equal(drops[0].args[2], "audio", "and the track it was dropped from");
      assert.equal(info.mock.callCount(), 0, "and no information line before the dispose");
    });

  test("closes a dropped repeat's line on the second encode's words when its bytes differ from its predecessor's", (t) => {

    const lines: string[] = [];

    t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push(format(...args.slice(1))); });

    const rig = createRig();

    createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });
    rig.reportRepeat({ bytes: "encode", timestampUs: 1231632020000, track: "video" });

    assert.deepEqual(lines, ["The capture's video track dropped a sample at 1231632020 ms whose timestamp repeated its predecessor's, a second encode whose " +
      "bytes differ from its predecessor's."], "one line, closing on the second encode's words");
  });

  test("logs one information line at dispose counting the dropped repeats in the plural, in the stream's context, however often it is disposed", async (t) => {

    // Every teardown path disposes outside the stream's context, so the line reads the context the session was created in. Each drop counts once whichever
    // track it came from, and a second dispose writes no second line.
    const lines: { args: unknown[]; streamId: string | undefined }[] = [];

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push({ args, streamId: getStreamId() }); });

    const rig = createRig();
    const session = await runWithStreamContext({ streamId: "nbc-drops" },
      async () => Promise.resolve(createCaptureSession({ rawCaptureStream: rig.rawCaptureStream })));

    rig.reportRepeat({ bytes: "copy", timestampUs: 7000600, track: "video" });
    rig.reportRepeat({ bytes: "encode", timestampUs: 7033900, track: "video" });
    rig.reportRepeat({ bytes: "unread", timestampUs: 7050000, track: "audio" });
    session.dispose();
    session.dispose();

    assert.equal(lines.length, 1, "one line, however often the session is disposed");
    assert.equal(lines[0]?.streamId, "nbc-drops", "in the stream's own context");
    assert.equal(lines[0].args[1], 3, "counting every drop");
    assert.equal(lines[0].args[2], "s", "in the plural");
    assert.equal(format(...lines[0].args), "This capture dropped 3 frames that repeated the timestamp of the frame before.", "the whole line one sentence");
  });

  test("logs the drop line in the singular for one drop, after the video closing line", (t) => {

    const lines: unknown[][] = [];

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push(args); });

    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    rig.reportRepeat({ bytes: "copy", timestampUs: 7000600, track: "video" });
    rig.reportVideoGap({ gapMs: 1500.4 });
    session.dispose();

    assert.equal(lines.length, 2, "two closing lines");
    assert.match(String(lines[0]?.[0]), /video paused %d time%s/, "the video line first");
    assert.equal(format(...(lines[1] ?? [])), "This capture dropped 1 frame that repeated the timestamp of the frame before.", "then the drop line, in the singular");
  });

  test("logs no drop line at dispose for a capture that dropped no repeat", (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.dispose();

    assert.equal(info.mock.callCount(), 0, "a capture with no drop writes no drop line");
  });
});

describe("createCaptureSession - the resolved encoder", () => {

  test("reads the encoder its capture stream resolved as its own", () => {

    // The row's encoder differs from the rig's default in every member, so a session that answered a constant or the default reads another value.
    const encoder: ResolvedEncoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 96000, encoder: "host" }, bitrateMode: "constant", hardware: false });
    const rig = createRig({ encoder });
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    assert.equal(session.encoder, rig.rawCaptureStream.encoder, "the session's encoder is the stream's");
    assert.deepEqual(session.encoder, { audio: { bitsPerSecond: 96000, encoder: "host" }, bitrateMode: "constant", hardware: false },
      "with the members the capture resolved");
  });
});

describe("createCaptureSession - a fault", () => {

  test("reports the fault once at error level and ends the stream with it, so the session reads ended", async (t) => {

    // A segmenter that cannot parse what it was fed hands the fault to the session, which ends the stream with it. The stream's own error path then raises ended,
    // the flag a refusal raises, so the monitor answers every death alike.
    const error = t.mock.method(LOG, "error", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.fault(new Error("The segmenter could not parse a fragment."));

    assert.equal(error.mock.callCount(), 1, "the fault is reported once");
    assert.equal(rig.calls.destroyCount, 1, "and the stream is ended with it");

    await settle();

    assert.equal(session.ended, true, "which the stream's own error path reads as a dead recording");
    assert.equal(error.mock.callCount(), 1, "with no second line");
  });

  test("reports nothing on a second fault", (t) => {

    // The segmenter meets the error fault ended the stream with and hands it back, so one fault reaches the session twice.
    const error = t.mock.method(LOG, "error", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.fault(new Error("The segmenter could not parse a fragment."));
    session.fault(new Error("The segmenter could not parse a fragment."));

    assert.equal(error.mock.callCount(), 1, "the second fault writes no line");
    assert.equal(rig.calls.destroyCount, 1, "and ends no stream already ended");
  });

  test("reports a stream error followed by a fault once", async (t) => {

    // The listener reports a refusal while no segmenter is attached, and the same death can still reach fault afterwards, so the report is shared between them.
    const error = t.mock.method(LOG, "error", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    rig.fail(new Error("The capture muxer refused a sample out of order."));
    session.fault(new Error("The capture muxer refused a sample out of order."));
    await settle();

    assert.equal(session.ended, true, "the failed stream reads as ended");
    assert.equal(error.mock.callCount(), 1, "and the death is reported once, whichever reader reached it first");
  });

  test("does nothing once the session is disposed", async (t) => {

    // A disposed session's teardown already ended the stream, so a fault arriving behind it has nothing to report and nothing to end.
    const error = t.mock.method(LOG, "error", () => undefined);
    const rig = createRig();
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    session.attachSegmenter(rig.segmenter);
    session.dispose();
    session.fault(new Error("The segmenter could not parse a fragment."));
    await settle();

    assert.equal(error.mock.callCount(), 0, "no line is written");
    assert.equal(rig.calls.destroyCount, 1, "the stream is ended once, by the teardown");
    assert.equal(session.ended, false, "and the teardown does not read as a dead recording");
  });
});
