/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * element.test.ts: Unit tests for element.ts: the evaluate-backed helpers that route through evaluateWithAbort with no other browser interaction (getVideoState,
 * enforceVideoVolume, validateVideoElement, checkVideoPresence, reloadVideoSource, startVideoPlayback), and suppressPageAudio, which registers its in-page script
 * via page.evaluateOnNewDocument and also runs an immediate page.evaluate to mute existing videos.
 * Each helper is exercised against a stub context whose evaluate() returns a configurable value or throws, so the helper's argument-passing and result-handling
 * contracts are locked without spinning up Chrome.
 */

import { checkVideoPresence, enforceVideoVolume, getVideoState, reloadVideoSource, startVideoPlayback, suppressPageAudio, validateVideoElement } from "./element.ts";
import { describe, test } from "node:test";
import { makeContextStub, makePageStub } from "./element.helpers.ts";
import assert from "node:assert/strict";

describe("getVideoState", () => {

  test("returns the value the in-page function resolved to (passes through unchanged)", async () => {

    const stateValue = {

      currentTime: 12.5,
      ended: false,
      error: false,
      muted: false,
      networkState: 2,
      paused: false,
      readyState: 4,
      videoHeight: 720,
      videoWidth: 1280,
      volume: 1
    };

    const { context, stub } = makeContextStub(() => stateValue);

    const result = await getVideoState(context, "selectFirstVideo");

    assert.deepEqual(result, stateValue, "evaluate result surfaces verbatim");
    assert.equal(stub.calls.length, 1, "evaluate called exactly once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type passed through to in-page function");
  });

  test("returns null when the in-page function reports no video element", async () => {

    // Boundary: when the page has no video, the in-page function returns null. The wrapper passes that through.
    const { context } = makeContextStub(() => null);

    assert.equal(await getVideoState(context, "selectReadyVideo"), null, "null surfaces");
  });

  test("forwards the selectReadyVideo selector type as the only argument", async () => {

    const { context, stub } = makeContextStub(() => null);

    await getVideoState(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selectReadyVideo argument forwarded verbatim");
  });
});

describe("enforceVideoVolume", () => {

  test("invokes evaluate with the selector type and resolves without a value (void return)", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await enforceVideoVolume(context, "selectFirstVideo");

    assert.equal(stub.calls.length, 1, "evaluate called exactly once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type forwarded");
  });

  test("propagates errors thrown by evaluate (no internal swallow)", async () => {

    // enforceVideoVolume does not wrap evaluate in a try/catch - errors bubble. This locks the contract that callers handle errors at the boundary.
    const { context } = makeContextStub(() => {

      throw new Error("synthetic evaluate failure");
    });

    await assert.rejects(() => enforceVideoVolume(context, "selectReadyVideo"), /synthetic evaluate failure/, "error propagates");
  });
});

describe("validateVideoElement", () => {

  test("returns the validation result the in-page function resolved with (found case)", async () => {

    const { context } = makeContextStub(() => ({ found: true, readyState: 4 }));

    assert.deepEqual(await validateVideoElement(context, "selectFirstVideo"), { found: true, readyState: 4 }, "found result surfaces");
  });

  test("returns { found: false } when no video element exists", async () => {

    const { context } = makeContextStub(() => ({ found: false }));

    assert.deepEqual(await validateVideoElement(context, "selectFirstVideo"), { found: false }, "not-found result surfaces");
  });

  test("forwards the selector type to the in-page function", async () => {

    const { context, stub } = makeContextStub(() => ({ found: true, readyState: 3 }));

    await validateVideoElement(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selector type forwarded");
  });
});

describe("checkVideoPresence", () => {

  test("returns the in-page function's full presence result for the no-video case", async () => {

    // Boundary: when the page has no video elements at all, the helper reports a zero-count result. We lock the field shape.
    const { context } = makeContextStub(() => ({ anyVideoExists: false, readyVideoFound: false, videoCount: 0 }));

    const result = await checkVideoPresence(context, "selectFirstVideo");

    assert.deepEqual(result, { anyVideoExists: false, readyVideoFound: false, videoCount: 0 }, "zero-count shape surfaces");
  });

  test("returns the in-page function's full presence result for the ready-video case", async () => {

    const { context } = makeContextStub(() => ({ anyVideoExists: true, maxReadyState: 4, readyVideoFound: true, videoCount: 2 }));

    const result = await checkVideoPresence(context, "selectReadyVideo");

    assert.deepEqual(result, { anyVideoExists: true, maxReadyState: 4, readyVideoFound: true, videoCount: 2 }, "ready-video shape surfaces");
  });

  test("forwards the selector type, which the in-page function hands the profile's selection", async () => {

    const { context, stub } = makeContextStub(() => ({ anyVideoExists: false, readyVideoFound: false, videoCount: 0 }));

    await checkVideoPresence(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selectReadyVideo forwarded");
  });
});

describe("reloadVideoSource", () => {

  test("invokes evaluate with the selector type once", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await reloadVideoSource(context, "selectFirstVideo");

    assert.equal(stub.calls.length, 1, "evaluate called once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type forwarded");
  });

  test("propagates evaluate failures (no internal swallow)", async () => {

    const { context } = makeContextStub(() => {

      throw new Error("synthetic reload failure");
    });

    await assert.rejects(() => reloadVideoSource(context, "selectFirstVideo"), /synthetic reload failure/, "error propagates");
  });
});

describe("startVideoPlayback", () => {

  test("invokes evaluate with the selector type once", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await startVideoPlayback(context, "selectReadyVideo");

    assert.equal(stub.calls.length, 1, "evaluate called once");
    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selector type forwarded");
  });
});

describe("suppressPageAudio", () => {

  test("registers an evaluateOnNewDocument hook and runs an immediate evaluate to mute current videos", async () => {

    const { page, stub } = makePageStub();

    await suppressPageAudio(page);

    assert.equal(stub.evaluateOnNewDocumentCalls, 1, "prototype override registered for future plays");
    assert.equal(stub.evaluateCalls, 1, "immediate evaluate runs to mute already-playing videos");
  });

  test("absorbs evaluate errors silently (best-effort current-video mute)", async () => {

    // Negative test: the immediate evaluate is wrapped in try/catch. An error here must not abort the suppression - the prototype override has already been
    // registered and will catch future play() calls. We verify by passing an evaluateImpl that throws.
    const { page, stub } = makePageStub({

      evaluateImpl: (): never => {

        throw new Error("synthetic mute failure");
      }
    });

    await assert.doesNotReject(() => suppressPageAudio(page), "errors must not escape");
    assert.equal(stub.evaluateOnNewDocumentCalls, 1, "registration still completed");
  });

  test("absorbs an evaluateOnNewDocument failure (best-effort prototype override)", async () => {

    // Negative test for the other half of the best-effort contract: the prototype-override registration is guarded too, so an injection failure - a page
    // mid-navigation or tearing down as the stream switches to native delivery - must not abort suppression or the switch that called it. makePageStub
    // hardcodes a resolving evaluateOnNewDocument, so we replace it on this instance to drive the rejecting branch.
    const { page, stub } = makePageStub();

    (page as unknown as { evaluateOnNewDocument: () => Promise<never> }).evaluateOnNewDocument = async (): Promise<never> => {

      throw new Error("synthetic injection failure");
    };

    await assert.doesNotReject(() => suppressPageAudio(page), "injection errors must not escape");
    assert.equal(stub.evaluateCalls, 1, "the immediate mute still runs after a failed registration");
  });
});
