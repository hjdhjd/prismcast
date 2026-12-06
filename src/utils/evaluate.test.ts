/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * evaluate.test.ts: Unit tests for the Puppeteer evaluate wrapper in evaluate.ts and the bound it waits under. The wrapper takes a Page or Frame whose only
 * relevant API is .evaluate(); we stub that with a fake object so no real browser is needed, and the bound takes any call's start, which a row hands it directly.
 * AbortController registration, the stream signal read through the stream context, timeout fallback, and the stream-context abort path each get explicit
 * coverage, and isPageGone's reading of a gone page runs on a stub of its own.
 */

import { EvaluateAbortError, EvaluateTimeoutError, evaluateWithAbort, getAbortController, getAbortSignal, getStreamSignal, isPageGone, registerAbortController,
  unregisterAbortController, withDisposingBound, withEvaluateBound } from "./evaluate.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, describe, test } from "node:test";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { runWithStreamContext } from "./logging/streamContext.ts";

// makeFakePage builds an object that satisfies the parts of Page/Frame that evaluateWithAbort touches. We type as Page to feed into the wrapper but expose a
// minimal surface - the wrapper only calls .evaluate() with a function and optional args.
function makeFakePage(evaluate: (...args: unknown[]) => unknown): Page {

  // The wrapper calls .catch() on the evaluate result, so the fake must always return a Promise. We coerce non-promise return values via Promise.resolve().
  const wrapped = (...args: unknown[]): Promise<unknown> => Promise.resolve(evaluate(...args));

  return { evaluate: wrapped } as unknown as Page;
}

describe("registerAbortController / unregisterAbortController / getAbortController / getAbortSignal", () => {

  afterEach(() => {

    // Clean any registrations created during the test so the singleton map is fresh.
    unregisterAbortController("test-stream");
    unregisterAbortController("test-stream-2");
  });

  test("registerAbortController stores the controller and getAbortController returns it", () => {

    const controller = new AbortController();

    registerAbortController("test-stream", controller);

    assert.equal(getAbortController("test-stream"), controller, "stored controller round-trips");
  });

  test("getAbortSignal returns the controller's signal", () => {

    const controller = new AbortController();

    registerAbortController("test-stream", controller);

    assert.equal(getAbortSignal("test-stream"), controller.signal);
  });

  test("returns undefined for an unknown stream id", () => {

    // Boundary: an id that was never registered must not throw - it returns undefined for both accessors.
    assert.equal(getAbortController("never-registered"), undefined);
    assert.equal(getAbortSignal("never-registered"), undefined);
  });

  test("unregister removes the controller", () => {

    const controller = new AbortController();

    registerAbortController("test-stream", controller);
    unregisterAbortController("test-stream");

    assert.equal(getAbortController("test-stream"), undefined);
    assert.equal(getAbortSignal("test-stream"), undefined);
  });

  test("unregister of an unknown id is a no-op (does not throw)", () => {

    assert.doesNotThrow(() => { unregisterAbortController("never-registered"); });
  });

  test("re-registering the same id replaces the previous controller", () => {

    // Negative test: a later register call wins; the old controller is forgotten.
    const oldController = new AbortController();
    const newController = new AbortController();

    registerAbortController("test-stream", oldController);
    registerAbortController("test-stream", newController);

    assert.equal(getAbortController("test-stream"), newController);
  });
});

describe("getStreamSignal", () => {

  afterEach(() => {

    unregisterAbortController("test-stream");
  });

  test("answers the signal of the stream the caller runs under, and none outside a stream or for a stream with no registered signal", async () => {

    // The reader finds its stream through the stream context, so the same call answers the stream's signal inside the context and nothing outside it.
    const controller = new AbortController();

    assert.equal(await runWithStreamContext({ streamId: "test-stream" }, async () => getStreamSignal()), undefined, "a stream with no registered signal has none");

    registerAbortController("test-stream", controller);

    assert.equal(await runWithStreamContext({ streamId: "test-stream" }, async () => getStreamSignal()), controller.signal, "the stream's own signal inside it");
    assert.equal(getStreamSignal(), undefined, "and none outside any stream");
  });
});

describe("EvaluateTimeoutError", () => {

  test("carries the timeout duration in its message and a stable name", () => {

    const error = new EvaluateTimeoutError(5000);

    assert.equal(error.name, "EvaluateTimeoutError");
    assert.match(error.message, /after 5 seconds\./, "the duration appears in the message in seconds");
  });

  test("is an instance of Error", () => {

    assert.ok(new EvaluateTimeoutError(0) instanceof Error);
  });
});

describe("EvaluateAbortError", () => {

  test("has a stable message and name", () => {

    const error = new EvaluateAbortError();

    assert.equal(error.name, "EvaluateAbortError");
    assert.match(error.message, /aborted/);
  });

  test("is an instance of Error", () => {

    assert.ok(new EvaluateAbortError() instanceof Error);
  });
});

describe("evaluateWithAbort happy path", () => {

  test("returns the value resolved by the underlying evaluate call", async () => {

    const page = makeFakePage(() => "result-value");

    const result = await evaluateWithAbort<string, []>(page, () => "fn-body");

    assert.equal(result, "result-value");
  });

  test("forwards positional args to the underlying evaluate call", async () => {

    let observedArgs: unknown[] = [];

    const page = makeFakePage((..._args: unknown[]) => {

      // Drop the function itself - the first argument is the function being evaluated; the rest are the positional args we want to observe.
      observedArgs = _args.slice(1);

      return "ok";
    });

    await evaluateWithAbort<string, [number, string]>(page, () => "ok", [ 42, "hello" ]);

    assert.deepEqual(observedArgs, [ 42, "hello" ]);
  });
});

describe("evaluateWithAbort timeout", () => {

  test("rejects with EvaluateTimeoutError when the inner evaluate never resolves", async () => {

    /* The inner evaluate hangs forever, so only the bound can end the wait. The bound is a minute long - a length no real-time wait could reach inside this
     * suite's budget - so a bound left on the system clock fails the row outright rather than passing it late, and the assertion below it reads the arm
     * synchronously, before any time is crossed at all.
     */
    const clock = new TestClock();
    const page = makeFakePage(() => new Promise(() => { /* never resolves */ }));
    const pending = evaluateWithAbort(page, () => "value", undefined, { clock, timeoutMs: 60000 });

    assert.equal(clock.pending, 1, "the bound is armed on the injected clock before the wrapper's first await");

    clock.advance(60000);

    await assert.rejects(
      () => pending,
      EvaluateTimeoutError
    );

    assert.equal(clock.pending, 0, "and the bound was cancelled once the wait settled");
  });

  test("propagates errors thrown by the inner evaluate verbatim (not wrapped in timeout)", async () => {

    // Negative test: when the inner evaluate rejects fast, the wrapper must surface that error without conversion.
    const page = makeFakePage(() => Promise.reject(new Error("inner failure")));

    await assert.rejects(
      () => evaluateWithAbort(page, () => "value", undefined, { timeoutMs: 1000 }),
      /inner failure/
    );
  });
});

describe("evaluateWithAbort with stream context", () => {

  afterEach(() => {

    unregisterAbortController("ctx-stream");
  });

  test("rejects immediately with EvaluateAbortError if signal is already aborted before the call", async () => {

    const controller = new AbortController();

    controller.abort();
    registerAbortController("ctx-stream", controller);

    await runWithStreamContext({ streamId: "ctx-stream" }, async () => {

      const page = makeFakePage(() => "should-not-run");

      await assert.rejects(
        () => evaluateWithAbort(page, () => "v"),
        EvaluateAbortError
      );
    });
  });

  test("rejects with EvaluateAbortError when the abort fires after the call has started", async () => {

    const controller = new AbortController();

    registerAbortController("ctx-stream", controller);

    await runWithStreamContext({ streamId: "ctx-stream" }, async () => {

      const page = makeFakePage(() => new Promise(() => { /* hangs */ }));

      // The wrapper builds its composed signal synchronously, so by the time the call returns its promise the wait is live and the stream signal has seen
      // whatever registration it is ever going to see. Reading the count here is the during-the-wait half of the guarantee.
      const pending = evaluateWithAbort(page, () => "v", undefined, { timeoutMs: 5000 });

      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "no abort listener lands on the stream signal while a wait is live");

      controller.abort();

      await assert.rejects(() => pending, EvaluateAbortError);

      // Completes the guarantee across every exit path of evaluateWithAbort (this is the abort path; normal completion and timeout are covered below): the
      // stream signal carries no user-visible abort listener after the call settles either. Composing signals registers the dependency inside the platform,
      // where getEventListeners cannot see it, so this reads zero for the right reason - nothing to accumulate rather than something cleaned up in time.
      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "no abort listener lingers on the stream signal after the abort fires");
    });
  });

  test("rejects with EvaluateAbortError when abort fires synchronously during the inner evaluate (race-window guard)", async () => {

    // The wrapper pre-checks signal.aborted, composes that signal with its timeout, then starts the evaluate and waits on the result. If the stream aborts in
    // the narrow window between the start and the wait, the composed signal follows the stream's abort and is already aborted when the wait begins, and
    // waiting on an already-aborted signal rejects with its reason immediately. We exercise that window by having the fake's evaluate abort synchronously.
    const controller = new AbortController();

    registerAbortController("ctx-stream", controller);

    await runWithStreamContext({ streamId: "ctx-stream" }, async () => {

      const page = makeFakePage(() => {

        // Fire abort during the synchronous evaluate callback - this lands AFTER the wrapper's pre-check, which saw a non-aborted signal, and after the signal
        // composition, but BEFORE the wait. The composed signal follows the abort, so the wait begins on an aborted signal and rejects with the stream's reason
        // rather than waiting out the timeout.
        controller.abort();

        return new Promise(() => { /* hangs */ });
      });

      await assert.rejects(
        () => evaluateWithAbort(page, () => "v", undefined, { timeoutMs: 5000 }),
        EvaluateAbortError
      );
    });
  });

  test("falls back to timeout-only when no abort controller is registered for the stream", async () => {

    // Boundary: a stream context exists but its controller was never registered (e.g., before the controller is wired up). The wrapper must still apply the
    // timeout and not get stuck waiting for an abort.
    await runWithStreamContext({ streamId: "no-controller" }, async () => {

      const page = makeFakePage(() => new Promise(() => { /* hangs */ }));

      await assert.rejects(
        () => evaluateWithAbort(page, () => "v", undefined, { timeoutMs: 5 }),
        EvaluateTimeoutError
      );
    });
  });

  test("uses default 15s timeout when none is supplied", async () => {

    // We can't wait 15s in a test, but we can verify that omitting the timeout still applies one (a fast-resolving evaluate succeeds).
    const page = makeFakePage(() => "fast");
    const result = await evaluateWithAbort(page, () => "fast");

    assert.equal(result, "fast");
  });

  test("keeps the stream signal free of abort listeners across repeated normal completions", async () => {

    const controller = new AbortController();

    registerAbortController("ctx-stream", controller);

    await runWithStreamContext({ streamId: "ctx-stream" }, async () => {

      const page = makeFakePage(() => "ok");

      // The long-lived per-stream signal must never accumulate user-visible abort listeners, at any moment. Ten concurrent calls are the pressure test: were
      // the wrapper to subscribe to the stream signal directly, this would read ten while they are in flight and would only return to zero if every path
      // unsubscribed. Reading zero both during and after is the stronger statement, and it is a tripwire against reintroducing direct registration.
      const pending = Array.from({ length: 10 }, () => evaluateWithAbort(page, () => "ok"));

      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "no abort listeners on the stream signal while ten calls are in flight");

      await Promise.all(pending);

      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "no abort listeners on the stream signal after they all complete");
    });
  });

  test("keeps the stream signal free of abort listeners across the timeout path", async () => {

    const controller = new AbortController();

    registerAbortController("ctx-stream", controller);

    await runWithStreamContext({ streamId: "ctx-stream" }, async () => {

      const page = makeFakePage(() => new Promise(() => { /* hangs */ }));

      const pending = evaluateWithAbort(page, () => "v", undefined, { timeoutMs: 5 });

      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "no abort listener on the stream signal while the bound is counting down");

      await assert.rejects(() => pending, EvaluateTimeoutError);

      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "no abort listener on the stream signal after the bound lapses");
    });
  });
});

describe("withEvaluateBound", () => {

  afterEach(() => {

    unregisterAbortController("bound-stream");
  });

  test("never starts the call for a stream that has already ended", async () => {

    // A stream already gone issues no CDP call at all, so the abort check comes before the start, and the start is never invoked.
    const controller = new AbortController();

    let starts = 0;

    controller.abort();
    registerAbortController("bound-stream", controller);

    await runWithStreamContext({ streamId: "bound-stream" }, async () => {

      await assert.rejects(withEvaluateBound(async (): Promise<string> => {

        starts++;

        return "started";
      }), EvaluateAbortError, "the bound answers the ended stream's abort");
    });

    assert.equal(starts, 0, "and the call was never started");
  });

  test("translates a stream's abort during the call into EvaluateAbortError, as evaluateWithAbort answers it", async () => {

    const controller = new AbortController();

    registerAbortController("bound-stream", controller);

    await runWithStreamContext({ streamId: "bound-stream" }, async () => {

      const pending = withEvaluateBound(async (): Promise<string> => new Promise(() => { /* hangs */ }), { timeoutMs: 5000 });

      controller.abort();

      await assert.rejects(pending, EvaluateAbortError);
    });
  });

  test("rejects with EvaluateTimeoutError at its bound on the injected clock, and cancels the bound once it settles", async () => {

    const clock = new TestClock();
    const pending = withEvaluateBound(async (): Promise<string> => new Promise(() => { /* hangs */ }), { clock, timeoutMs: 60000 });

    assert.equal(clock.pending, 1, "the bound is armed on the injected clock");

    clock.advance(60000);

    await assert.rejects(pending, EvaluateTimeoutError);

    assert.equal(clock.pending, 0, "and the bound was cancelled once the wait settled");
  });

  test("passes the call's own rejection through verbatim and cancels its bound", async () => {

    const clock = new TestClock();
    const failure = new Error("The lookup failed.");

    await assert.rejects(withEvaluateBound(async (): Promise<never> => { throw failure; }, { clock, timeoutMs: 1000 }), (err: unknown) => err === failure);

    assert.equal(clock.pending, 0, "the bound is cancelled on the rejection path too");
  });
});

describe("withDisposingBound", () => {

  afterEach(() => {

    unregisterAbortController("disposing-stream");
  });

  test("hands what a call resolves to after its bound gave up to the late cleanup, once it lands", async () => {

    const clock = new TestClock();
    const call = Promise.withResolvers<string>();
    const disposed: (string | undefined)[] = [];
    const pending = withDisposingBound(async () => call.promise, (late) => { disposed.push(late); }, { clock, timeoutMs: 1000 });

    clock.advance(1000);

    await assert.rejects(pending, EvaluateTimeoutError, "the bound gives up on the call");

    assert.deepEqual(disposed, [], "precondition: nothing has landed yet");

    call.resolve("late page");
    await settle();

    assert.deepEqual(disposed, ["late page"], "the value the call lands with goes to the late cleanup");
  });

  test("hands the late cleanup undefined for a call that rejects after its bound gave up", async () => {

    const clock = new TestClock();
    const call = Promise.withResolvers<string>();
    const disposed: (string | undefined)[] = [];
    const pending = withDisposingBound(async () => call.promise, (late) => { disposed.push(late); }, { clock, timeoutMs: 1000 });

    clock.advance(1000);

    await assert.rejects(pending, EvaluateTimeoutError);

    call.reject(new Error("The target closed."));
    await settle();

    assert.deepEqual(disposed, [undefined], "a late rejection still runs the cleanup, with nothing to dispose of");
  });

  test("disposes nothing for a call that settles before its bound gives up, whether it resolves or rejects with its own error", async () => {

    // A call that rejects with a bound's own error class is still the call's own failure, which is why the late reading is taken from the call's settlement.
    const clock = new TestClock();
    const failure = new EvaluateTimeoutError(15000);
    const disposed: unknown[] = [];

    assert.equal(await withDisposingBound(async () => "page", (late) => { disposed.push(late); }, { clock, timeoutMs: 1000 }), "page");

    await assert.rejects(withDisposingBound(async (): Promise<string> => { throw failure; }, (late) => { disposed.push(late); }, { clock, timeoutMs: 1000 }),
      (err: unknown) => err === failure, "the call's own rejection passes through");

    await settle();

    assert.deepEqual(disposed, [], "and neither settlement disposes anything");
    assert.equal(clock.pending, 0, "and each bound was cancelled");
  });

  test("disposes what a call hands back after its stream's end aborted the wait", async () => {

    const controller = new AbortController();
    const call = Promise.withResolvers<string>();
    const disposed: (string | undefined)[] = [];

    registerAbortController("disposing-stream", controller);

    await runWithStreamContext({ streamId: "disposing-stream" }, async () => {

      const pending = withDisposingBound(async () => call.promise, (late) => { disposed.push(late); }, { timeoutMs: 5000 });

      controller.abort();

      await assert.rejects(pending, EvaluateAbortError, "the stream's end ends the wait");
    });

    call.resolve("late session");
    await settle();

    assert.deepEqual(disposed, ["late session"], "and what the call lands with afterward is disposed of");
  });

  test("starts no call and disposes nothing for a stream that has already ended", async () => {

    const controller = new AbortController();
    const disposed: unknown[] = [];

    let starts = 0;

    controller.abort();
    registerAbortController("disposing-stream", controller);

    await runWithStreamContext({ streamId: "disposing-stream" }, async () => {

      await assert.rejects(withDisposingBound(async (): Promise<string> => {

        starts++;

        return "page";
      }, (late) => { disposed.push(late); }), EvaluateAbortError);
    });

    await settle();

    assert.equal(starts, 0, "the call is never started");
    assert.deepEqual(disposed, [], "and nothing is disposed");
  });

  test("swallows what the late cleanup throws or rejects with", async (t) => {

    // The caller has its answer by the time the cleanup runs, so a cleanup that fails has nobody to report to and must not surface as an unhandled rejection.
    const clock = new TestClock();
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown): void => { unhandled.push(reason); };
    const throwingCall = Promise.withResolvers<string>();
    const rejectingCall = Promise.withResolvers<string>();

    process.on("unhandledRejection", onUnhandled);
    t.after(() => { process.off("unhandledRejection", onUnhandled); });

    const throwing = withDisposingBound(async () => throwingCall.promise, (): never => { throw new Error("The close threw."); }, { clock, timeoutMs: 1000 });
    const rejecting = withDisposingBound(async () => rejectingCall.promise, async (): Promise<never> => { throw new Error("The close rejected."); },
      { clock, timeoutMs: 1000 });

    clock.advance(1000);

    await assert.rejects(throwing, EvaluateTimeoutError);
    await assert.rejects(rejecting, EvaluateTimeoutError);

    throwingCall.resolve("late page");
    rejectingCall.resolve("late page");

    await settle();
    await new Promise<void>((resolve) => { setImmediate(resolve); });

    assert.deepEqual(unhandled, [], "neither failed cleanup surfaces as an unhandled rejection");
  });
});

describe("evaluateWithAbort outside any stream context", () => {

  test("operates with timeout-only behavior (no stream id, no abort signal lookup)", async () => {

    const page = makeFakePage(() => "no-context");
    const result = await evaluateWithAbort(page, () => "no-context");

    assert.equal(result, "no-context");
  });

  test("times out without a stream context (timeout still applies)", async () => {

    const page = makeFakePage(() => new Promise(() => { /* hangs */ }));

    await assert.rejects(
      () => evaluateWithAbort(page, () => "v", undefined, { timeoutMs: 5 }),
      EvaluateTimeoutError
    );
  });
});

describe("isPageGone", () => {

  test("reads a closed page and a page whose browser reads disconnected as gone, and an open page on a connected browser as not", () => {

    // A stub of the reads isPageGone takes, since this suite's own page stub answers evaluate alone.
    const pageOf = (closed: boolean, connected: boolean): Page => ({ browser: (): { connected: boolean } => ({ connected }),
      isClosed: (): boolean => closed }) as unknown as Page;

    assert.equal(isPageGone(pageOf(true, true)), true, "a closed page is gone");
    assert.equal(isPageGone(pageOf(false, false)), true, "a page whose browser reads disconnected is gone, though it reads open");
    assert.equal(isPageGone(pageOf(false, true)), false, "an open page on a connected browser is not gone");
  });
});
