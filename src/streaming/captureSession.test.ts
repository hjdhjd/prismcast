/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSession.test.ts: Unit tests for the capture-pipeline composite. createCaptureSession owns the pipeline's resources (the capture stream and the fMP4
 * segmenter) and exposes a single Disposable whose teardown runs destroy -> stop. These tests assert that order against synthetic doubles, the repeated-dispose
 * safety, the segmenter-less (setup-phase / native-upgrade) shape, the "using" scope-bound path, and the orphaned-segmenter fold where attaching a segmenter to an
 * already-disposed session stops it instead of wiring it. The composite is pure orchestration over the handles' own operations that are already safe to call
 * twice, so synthetic doubles fully exercise it without a real browser capture or fMP4 feed. The ended flag is read the same way: the capture stream double can
 * complete its recording, fail and report its start skew on demand, so a row tells a recording that died under its session from a teardown's own completion. A
 * fault is read through the same double, whose destroy emits the error it is handed, so a row reads the fault's one report and the ended flag it raises.
 */
import { LOG, getStreamId, runWithStreamContext } from "../utils/index.ts";
import { describe, test } from "node:test";
import type { CaptureStream } from "../browser/index.ts";
import { EventEmitter } from "node:events";
import type { FMP4SegmenterResult } from "./fmp4Segmenter.ts";
import type { Nullable } from "../types/index.ts";
import type { ResolvedEncoder } from "../capture/index.ts";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";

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
  reportSkew: (skewMs: number) => void;
  segmenter: FMP4SegmenterResult;
}

/* createRig builds the two synthetic capture resources wired to a shared call record. The capture stream double holds its recording's completion and its start
 * skew as promises a row settles, and its error as an event a row emits, the way a recording's socket closing, its document's skew frame and a muxer refusal would.
 * A destroy handed an error emits it on the next tick, as a Node stream's does, so a fault that ends the stream reaches the session's error listener the way it
 * would in production. startDestroyed seeds an already-destroyed capture stream to exercise the destroy guard, and encoder states the encoder the capture
 * resolved, a frozen variable-rate hardware encoder unless a row states its own.
 */
function createRig(options: { encoder?: ResolvedEncoder; startDestroyed?: boolean } = {}): Rig {

  const { encoder = Object.freeze({ bitrateMode: "variable", hardware: true }), startDestroyed = false } = options;

  const calls: RigCalls = { destroyCount: 0, order: [], stopCount: 0 };
  const errors = new EventEmitter();
  const skew = Promise.withResolvers<number>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const stopped = Promise.withResolvers<void>();

  let destroyed = startDestroyed;
  let pipedTo: Nullable<CaptureStream> = null;

  // The session only ever touches destroy(), destroyed, encoder, the error listener, stopped and startSkewMs, so the double carries just those (the cast
  // satisfies the rest of the CaptureStream contract).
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
    on: (event: string, listener: (error: Error) => void): unknown => errors.on(event, listener),
    startSkewMs: skew.promise,
    stopped: stopped.promise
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
    reportSkew: (skewMs: number): void => { skew.resolve(skewMs); },
    segmenter
  };
}

// Lets every promise continuation queued so far run, so a settled stopped or startSkewMs promise has reached the session's handler.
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

describe("createCaptureSession - the resolved encoder", () => {

  test("reads the encoder its capture stream resolved as its own", () => {

    // The row's encoder differs from the rig's default in every member, so a session that answered a constant or the default reads another value.
    const encoder: ResolvedEncoder = Object.freeze({ bitrateMode: "constant", hardware: false });
    const rig = createRig({ encoder });
    const session = createCaptureSession({ rawCaptureStream: rig.rawCaptureStream });

    assert.equal(session.encoder, rig.rawCaptureStream.encoder, "the session's encoder is the stream's");
    assert.deepEqual(session.encoder, { bitrateMode: "constant", hardware: false }, "with the members the capture resolved");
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
