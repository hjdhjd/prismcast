/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureProbe.verdict.test.ts: Unit tests for the mid-life capture verdict - the one shared promise a refused tune waits on to learn whether the browser it was
 * refused by is still worth retrying against.
 *
 * Two properties carry the whole heal and neither is visible from the establishment above it. The first is single-flight by identity: every caller that asks
 * while a verdict is unsettled has to receive the SAME promise, because a burst of tunes refused in one second must cost one probe, one mark, and one relaunch
 * rather than a dozen of each. The second is the settlement point: a failed verdict starts a browser restart, and the restart holds the supervisor in its draining
 * state where acquire() rejects rather than joins - so a verdict that settled ahead of its own restart would send every waiting tune into that drain. Both are
 * asserted here, against the real single-flight slot, with the collaborators injected so no capture lock, browser, or Chrome is involved.
 *
 * The same slot is the mark's other end, the restart tick's re-check of a marked browser, so its rows sit here too: a re-check that captures clears the mark it
 * read as it began on the instance it probed, one that fails leaves the mark standing, and a re-check that outlasts a tick is joined rather than doubled.
 */

import type { CaptureProbeOutcome, CaptureVerdictDeps } from "./captureProbe.ts";
import { beforeEach, describe, test } from "node:test";
import { noteCaptureInfrastructureFailure, recheckCaptureCapability } from "./captureProbe.ts";
import { registerAbortController, runWithStreamContext, unregisterAbortController, withEvaluateBound } from "../../utils/index.ts";
import type { Browser } from "puppeteer-core";
import type { CaptureImpairment } from "../../browser/chrome/browserSupervisor.ts";
import type { Nullable } from "../../types/index.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { systemClock } from "homebridge-plugin-utils";

// The instance every case probes. Its only job is to be recognisable when the mark reports which browser it was handed.
const BROWSER = { connected: true } as unknown as Browser;

// The reason a failed probe reports, read back off both the mark's arguments and the verdict itself.
const PROBE_REASON = "The capture probe could not start a capture.";

/* The answer a race gives when the promise it was raced against has not settled. A symbol rather than a string or null, because every other value in play here is
 * a legitimate verdict and a sentinel that could be mistaken for one would make the pendingness assertion meaningless.
 */
const STILL_PENDING = Symbol("still pending");

// What the current case's probe answers, how many times it was asked, and the browser it was handed.
let probeAnswer: () => Promise<CaptureProbeOutcome> = async (): Promise<CaptureProbeOutcome> => ({ kind: "captured" });
let probeCalls = 0;
let probedBrowsers: Browser[] = [];

// What the mark does and what it was told. The deferred is what a case holds open to keep a restart running while it reads the verdict's pendingness.
let markAnswer: () => Promise<void> = async (): Promise<void> => undefined;
let markCalls: { browser: Browser; reason: string }[] = [];

// What the clear was told, each call naming the instance and the mark object it was handed, and what it answers.
let restoreAnswer = true;
let restoreCalls: { browser: Browser; mark: CaptureImpairment }[] = [];

// What the two reads answer for the current case: the published browser, and any mark already recorded against it.
let publishedBrowser: Nullable<Browser> = BROWSER;
let recordedImpairment: Nullable<CaptureImpairment> = null;

const deps: CaptureVerdictDeps = {

  clock: systemClock,
  getBrowserInstance: (): Nullable<Browser> => publishedBrowser,
  getCaptureImpairment: (): Nullable<CaptureImpairment> => recordedImpairment,
  noteBrowserCaptureImpaired: async (browser: Browser, reason: string): Promise<void> => {

    markCalls.push({ browser, reason });

    await markAnswer();
  },
  noteBrowserCaptureRestored: (browser: Browser, mark: CaptureImpairment): boolean => {

    restoreCalls.push({ browser, mark });

    return restoreAnswer;
  },
  probe: async (browser: Browser): Promise<CaptureProbeOutcome> => {

    probeCalls++;
    probedBrowsers.push(browser);

    return await probeAnswer();
  }
};

beforeEach(() => {

  markAnswer = async (): Promise<void> => undefined;
  markCalls = [];
  probeAnswer = async (): Promise<CaptureProbeOutcome> => ({ kind: "captured" });
  probeCalls = 0;
  probedBrowsers = [];
  publishedBrowser = BROWSER;
  recordedImpairment = null;
  restoreAnswer = true;
  restoreCalls = [];
});

describe("noteCaptureInfrastructureFailure", () => {

  test("hands every caller in a burst the identical promise, and probes once", async () => {

    /* The identity is the assertion, not merely the count. What a refused tune waits on is the browser's one verdict rather than its own call's, so two callers
     * that received distinct promises would be two callers the slot failed to join - and the second probe that follows would spend the capture lock a second time
     * on a question already being answered.
     */
    const held = Promise.withResolvers<CaptureProbeOutcome>();

    probeAnswer = (): Promise<CaptureProbeOutcome> => held.promise;

    const first = noteCaptureInfrastructureFailure(deps);
    const second = noteCaptureInfrastructureFailure(deps);

    assert.equal(first, second, "both callers hold the same verdict, not one each");

    held.resolve({ kind: "captured" });

    assert.deepEqual(await first, { kind: "captured" }, "and they settle on it together");
    assert.equal(probeCalls, 1, "one probe answered the burst");
  });

  test("reaches its verdict for every caller joined to it when the stream whose failure started it ends mid-probe", async (t) => {

    // The probe's calls into Chrome wait under the evaluate bound, which carries the abort of whichever stream's context the verdict runs in, so a verdict run
    // in the context of the stream that started it would be decided by that stream's end for the caller joined to it as well.
    const held = Promise.withResolvers<CaptureProbeOutcome>();
    const controller = new AbortController();

    registerAbortController("failing-stream", controller);
    t.after(() => { unregisterAbortController("failing-stream"); });

    probeAnswer = async (): Promise<CaptureProbeOutcome> => withEvaluateBound(async () => held.promise);

    const started = runWithStreamContext({ streamId: "failing-stream" }, async () => noteCaptureInfrastructureFailure(deps));
    const joined = noteCaptureInfrastructureFailure(deps);

    await immediate();

    controller.abort();
    held.resolve({ kind: "failed", reason: PROBE_REASON });

    assert.deepEqual(await started, { kind: "failed", reason: PROBE_REASON }, "the stream that started the verdict is handed the probe's own answer");
    assert.deepEqual(await joined, { kind: "failed", reason: PROBE_REASON }, "and so is the caller joined to it");
    assert.deepEqual(markCalls, [{ browser: BROWSER, reason: PROBE_REASON }], "and the verdict marked the browser once");
  });

  test("answers with no verdict at all when no browser is published", async () => {

    // A disconnect already handled the readiness loss, so there is no instance to reach a verdict about and nothing a retry would start from.
    publishedBrowser = null;

    assert.equal(await noteCaptureInfrastructureFailure(deps), null, "the absence of a verdict is a null rather than a throw");
    assert.equal(probeCalls, 0, "and no probe was spent on it");
  });

  test("reports the recorded reason for a browser that already carries a mark, without probing", async () => {

    // The refusal belongs to a tune that acquired the browser an instant before the mark landed. The verdict is already on record and the relaunch already
    // scheduled, so re-establishing it would spend the capture lock on a settled question.
    recordedImpairment = { reason: PROBE_REASON, since: 0 };

    assert.deepEqual(await noteCaptureInfrastructureFailure(deps), { kind: "failed", reason: PROBE_REASON }, "the recorded reason is the verdict");
    assert.equal(probeCalls, 0, "no second probe runs against a browser whose fate is decided");
  });

  test("stays unsettled until the restart the mark triggered has settled", async () => {

    /* The ordering the whole heal rests on. The mark starts a browser restart, and while that restart runs the supervisor is draining, where acquire() rejects
     * rather than joins - so a tune released at the mark instead of at the restart would re-acquire straight into the drain and fail on a browser that was about
     * to serve it. The row holds the restart open and reads that the verdict has not settled, then releases it and reads that it has.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const restart = Promise.withResolvers<void>();

    markAnswer = (): Promise<void> => restart.promise;
    probeAnswer = async (): Promise<CaptureProbeOutcome> => ({ kind: "failed", reason: PROBE_REASON });

    const verdict = noteCaptureInfrastructureFailure(deps);

    // Drain every microtask the probe and the mark queue, so the pendingness below is the awaited restart rather than a verdict that simply has not caught up.
    await immediate();

    assert.deepEqual(markCalls, [{ browser: BROWSER, reason: PROBE_REASON }], "the mark names the exact instance that was probed, and why");
    assert.equal(await Promise.race([ verdict, Promise.resolve(STILL_PENDING) ]), STILL_PENDING, "the verdict is unsettled while the restart is running");

    restart.resolve();

    assert.deepEqual(await verdict, { kind: "failed", reason: PROBE_REASON }, "and it settles on the failure once the restart has");
  });

  test("answers captured without marking anything when the browser can still capture", async () => {

    // The complementary control. A browser that started a capture for the probe is healthy, so the setup failure that brought the caller here belonged to the
    // stream rather than to the browser, and marking it would relaunch a working instance out from under its running captures.
    probeAnswer = async (): Promise<CaptureProbeOutcome> => ({ kind: "captured" });

    assert.deepEqual(await noteCaptureInfrastructureFailure(deps), { kind: "captured" }, "the browser proved itself");
    assert.deepEqual(markCalls, [], "and nothing was marked");
    assert.deepEqual(restoreCalls, [], "nor cleared, with no mark standing as the probe began");
    assert.deepEqual(probedBrowsers, [BROWSER], "the probe ran against the published instance");
  });

  test("clears nothing when it captures after a mark landed mid-probe, the verdict having started with none", async () => {

    /* The realistic entry to the race the clear is keyed against: a setup failure's verdict starts on an unmarked browser, and another path marks it while the
     * probe runs - the wedge, or the extension's closed document. The probe then captures, but the mark that landed is not the one this verdict was for, since it
     * was for none, so the clear is never asked: a verdict reads its mark when it begins, never when it settles.
     */
    const held = Promise.withResolvers<CaptureProbeOutcome>();

    probeAnswer = (): Promise<CaptureProbeOutcome> => held.promise;

    const verdict = noteCaptureInfrastructureFailure(deps);

    recordedImpairment = { reason: "capture initialization wedged past the recovery bound", since: 5000 };
    held.resolve({ kind: "captured" });

    assert.deepEqual(await verdict, { kind: "captured" }, "the probe captured");
    assert.deepEqual(restoreCalls, [], "and the mark that landed mid-probe was not cleared");
  });

  test("asks the browser afresh once the previous verdict has settled", async () => {

    // The slot holds a verdict only while it is unsettled. A failure arriving later is a new question about a browser whose state has moved on, so it earns its
    // own probe rather than an answer about a moment that has passed.
    await noteCaptureInfrastructureFailure(deps);
    await noteCaptureInfrastructureFailure(deps);

    assert.equal(probeCalls, 2, "the second failure started a probe of its own");
  });
});

describe("recheckCaptureCapability", () => {

  // The mark a re-check runs against: the impairment the restart tick found standing on the published browser.
  const STANDING_MARK: CaptureImpairment = { reason: PROBE_REASON, since: 1000 };

  test("probes a marked browser once and, on a capture, clears that mark on the instance it probed", async () => {

    // The mark's other end. The clear is handed the very mark object the re-check read when it began, because the supervisor compares it by identity.
    recordedImpairment = STANDING_MARK;

    await recheckCaptureCapability(deps);

    assert.equal(probeCalls, 1, "one probe ran");
    assert.equal(restoreCalls.length, 1, "and the clear was asked once");

    const [restore] = restoreCalls;

    assert.ok(restore, "precondition: the clear's call was recorded");
    assert.equal(restore.browser, BROWSER, "for the instance probed");
    assert.equal(restore.mark, STANDING_MARK, "and the mark object it read, not a copy of it");
    assert.deepEqual(markCalls, [], "with nothing marked");
  });

  test("on a failed probe asks for the mark once and clears nothing", async () => {

    // A failed re-check meets the mark it was for: the supervisor declines the second mark, the first winning, so the mark, its reason and its alarm stand.
    recordedImpairment = STANDING_MARK;
    probeAnswer = async (): Promise<CaptureProbeOutcome> => ({ kind: "failed", reason: "The capture probe could not start a capture again." });

    await recheckCaptureCapability(deps);

    assert.deepEqual(markCalls, [{ browser: BROWSER, reason: "The capture probe could not start a capture again." }], "the mark is asked for once");
    assert.deepEqual(restoreCalls, [], "and nothing is cleared");
  });

  test("joins a re-check still in flight, so a second call during an unsettled probe probes once and settles with the first", async () => {

    // A re-check that outlasts a tick meets the next tick's call. The slot's single-flight hands that call the unsettled verdict rather than a second probe.
    const held = Promise.withResolvers<CaptureProbeOutcome>();

    recordedImpairment = STANDING_MARK;
    probeAnswer = (): Promise<CaptureProbeOutcome> => held.promise;

    const first = recheckCaptureCapability(deps);
    const second = recheckCaptureCapability(deps);

    await immediate();

    assert.equal(await Promise.race([ second, Promise.resolve(STILL_PENDING) ]), STILL_PENDING, "the second call waits on the first's probe");

    held.resolve({ kind: "captured" });

    await Promise.all([ first, second ]);

    assert.equal(probeCalls, 1, "one probe answered both calls");
  });

  test("resolves at once with no probe when no mark stands", async () => {

    // A re-check that captured in the tick's own await can have cleared the mark before this call, and the port's contract is the re-check of a marked browser.
    await recheckCaptureCapability(deps);

    assert.equal(probeCalls, 0, "no probe was spent on an unmarked browser");
    assert.deepEqual(restoreCalls, [], "and nothing was cleared");
  });

  test("resolves at once with no probe when no browser is published", async () => {

    publishedBrowser = null;
    recordedImpairment = STANDING_MARK;

    await recheckCaptureCapability(deps);

    assert.equal(probeCalls, 0, "no probe was spent with nothing published to probe");
  });
});
