/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserSupervisor.test.ts: Unit tests for the browser capture-readiness supervisor. The supervisor's launch is an injected port and its clock is an injected
 * monotonic(), so the entire lifecycle state machine - the gate, the loop-safe governor wiring, and every transition - is exercised here with a fake launch and
 * a fake clock, without ever spawning Chrome. The headline guarantees asserted below: single-flight launches, and NO launch attempt while the governor
 * is cooling (the loop bound).
 */

import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError, createBrowserSupervisor } from "./browserSupervisor.ts";
import { describe, test } from "node:test";
import { registerAbortController, runWithStreamContext, unregisterAbortController, withEvaluateBound } from "../../utils/index.ts";
import type { Browser } from "puppeteer-core";
import type { BrowserSupervisorPorts } from "./browserSupervisor.ts";
import type { LaunchGovernorPolicy } from "./launchGovernor.ts";
import assert from "node:assert/strict";

// Trips on the 2nd failed launch within a 10s window; cooldown ladder 1s -> 5s; 30s of sustained readiness resets to CLOSED.
const POLICY: LaunchGovernorPolicy = { cooldownLadderMs: [ 1000, 5000 ], failureThreshold: 2, failureWindowMs: 10000, healthHoldMs: 30000 };

// The supervisor never calls any Browser method, so an opaque stub suffices as the "launched" instance.
const stubBrowser = {} as unknown as Browser;

// A second, distinct instance. The identity guard on the mark compares by reference, so telling it apart from the published browser needs a different object and
// nothing else.
const otherBrowser = {} as unknown as Browser;

/* Test harness: a controllable launch port and clock. `env.launchImpl` is the per-test launch behavior (resolve a stub, reject, or return a deferred promise for
 * single-flight); `env.launchCalls` counts how many times the port was actually invoked - the assertion that proves the loop bound; `env.monotonic` is the
 * injected monotonic reading, the time source of every stamp; `env.shuttingDown` is what the shutdown port reads at each launch decision. The governor policy
 * defaults to the fixture above; a test that needs different bounds passes its own rather than building its own ports.
 */
function makeHarness(policy: LaunchGovernorPolicy = POLICY): {
  env: { closeCalls: number; launchCalls: number; launchImpl: () => Promise<Browser>; monotonic: number; shuttingDown: boolean };
  sup: ReturnType<typeof createBrowserSupervisor>;
  transitions: string[];
} {

  const env = { closeCalls: 0, launchCalls: 0, launchImpl: ((): Promise<Browser> => Promise.resolve(stubBrowser)), monotonic: 0, shuttingDown: false };
  const transitions: string[] = [];

  const ports: BrowserSupervisorPorts = {

    close: async (): Promise<void> => { env.closeCalls++; },
    isShuttingDown: (): boolean => env.shuttingDown,
    launch: async (): Promise<Browser> => {

      env.launchCalls++;

      return env.launchImpl();
    },
    monotonic: (): number => env.monotonic,
    onStateChange: (next): void => {

      // A marked ready state records as its own marker, so an assertion can count the transition that carries the mark without reading the state back. Every other
      // transition records as its bare kind, which is what the assertions written before the mark existed read.
      transitions.push(((next.kind === "ready") && (next.impairment !== null)) ? "ready:impaired" : next.kind);
    },
    policy: (): LaunchGovernorPolicy => policy
  };

  return { env, sup: createBrowserSupervisor(ports), transitions };
}

const failLaunch = (): Promise<Browser> => Promise.reject(new Error("extension dead"));

describe("browserSupervisor: acquire happy path", () => {

  test("launches lazily from absent and becomes ready", async () => {

    const h = makeHarness();

    assert.equal(h.sup.inspect().kind, "absent");

    const browser = await h.sup.acquire("page");

    assert.equal(browser, stubBrowser);
    assert.equal(h.sup.inspect().kind, "ready");
    assert.equal(h.env.launchCalls, 1);
    assert.equal(h.sup.current(), stubBrowser);
  });

  test("returns the ready browser without relaunching", async () => {

    const h = makeHarness();

    await h.sup.acquire("page");
    const again = await h.sup.acquire("page");

    assert.equal(again, stubBrowser);
    assert.equal(h.env.launchCalls, 1, "a ready browser is reused, not relaunched");
  });

  test("currentLaunchTime reflects the moment the browser became ready", async () => {

    const h = makeHarness();

    h.env.monotonic = 4242;
    await h.sup.acquire("page");

    assert.equal(h.sup.currentLaunchTime(), 4242);
  });
});

describe("browserSupervisor: the time ports", () => {

  test("stamps every time from the monotonic reading", async () => {

    /* The monotonic reading is the supervisor's one time source: the launch time the browser's age is measured from, and every horizon, the cooldown's `until`,
     * the health hold, the impairment's `since`, the drain's horizon and each refusal's `retryAfter`, is stamped from it and read against a later reading of it.
     * The reading starts away from zero and moves before the launch, the mark and the drain, so a stamp that echoed an earlier one, or a hardcoded zero, reads
     * otherwise.
     */
    const h = makeHarness();

    h.env.monotonic = 1000;
    h.env.launchImpl = failLaunch;
    h.env.shuttingDown = true;

    await assert.rejects(h.sup.acquire("page"), { constructor: BrowserUnavailableError, retryAfter: 1000 }, "a shutdown refusal from absent carries the reading");
    h.env.shuttingDown = false;

    await assert.rejects(h.sup.acquire("page"));
    await assert.rejects(h.sup.acquire("page"));

    const degraded = h.sup.inspect();

    assert.equal(degraded.kind, "degraded");
    assert.equal(degraded.until, 1000 + 1000, "the cooldown's horizon is measured from the reading");

    // A millisecond short of the horizon the cooldown still refuses, carrying its horizon as the retry-after, and a shutdown refusal carries the reading itself.
    h.env.monotonic = degraded.until - 1;
    await assert.rejects(h.sup.acquire("page"), { constructor: BrowserUnavailableError, retryAfter: degraded.until }, "a cooling refusal carries the horizon");

    h.env.shuttingDown = true;
    await assert.rejects(h.sup.acquire("page"), { constructor: BrowserUnavailableError, retryAfter: degraded.until - 1 }, "a shutdown refusal's horizon is the reading");
    h.env.shuttingDown = false;

    h.env.monotonic = degraded.until;
    h.env.launchImpl = (): Promise<Browser> => Promise.resolve(stubBrowser);

    await h.sup.acquire("page");

    assert.equal(h.sup.currentLaunchTime(), degraded.until, "the launch time is the reading at the launch");

    // The hold is measured from the reading at the launch, so it has not elapsed a millisecond short of the hold, and it has at the hold.
    h.env.monotonic = degraded.until + POLICY.healthHoldMs - 1;
    assert.equal(h.sup.noteSustainedHealth(), false, "the health hold is measured from the reading at the launch");
    h.env.monotonic = degraded.until + POLICY.healthHoldMs;
    assert.equal(h.sup.noteSustainedHealth(), true, "and it resets the governor at the hold");

    h.env.monotonic = 50000;

    assert.equal(h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source"), true, "the mark records");
    assert.equal(h.sup.captureImpairment()?.since, 50000, "the impairment's time is the reading");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: teardown } = Promise.withResolvers<void>();

    h.env.monotonic = 60000;
    h.sup.noteReadinessLost();
    h.sup.noteTeardownBegun(teardown, 7000);

    const closing = h.sup.inspect();

    assert.equal(closing.kind, "closing");
    assert.equal(closing.until, 60000 + 7000, "the drain's horizon is measured from the reading");
    await assert.rejects(h.sup.acquire("page"), { constructor: BrowserUnavailableError, retryAfter: 60000 + 7000 }, "and a refusal mid-drain carries it");
  });
});

describe("browserSupervisor: single-flight", () => {

  test("concurrent acquire calls join one in-flight launch", async () => {

    const h = makeHarness();
    const { promise, resolve } = Promise.withResolvers<Browser>();

    h.env.launchImpl = (): Promise<Browser> => promise;

    const a = h.sup.acquire("page");
    const b = h.sup.acquire("page");

    assert.equal(h.env.launchCalls, 1, "only one launch is started for concurrent acquirers");
    assert.equal(h.sup.inspect().kind, "launching");

    resolve(stubBrowser);

    assert.equal(await a, stubBrowser);
    assert.equal(await b, stubBrowser);
    assert.equal(h.sup.inspect().kind, "ready");
  });

  test("a launch a stream's request started completes for every caller joined to it when that stream ends mid-launch", async (t) => {

    // The launch's own calls wait under the evaluate bound, which carries the abort of whichever stream's context it runs in, so a launch run in the context of
    // the stream that started it would fail at that stream's end for the caller joined to it as well.
    const h = makeHarness();
    const step = Promise.withResolvers<Browser>();
    const controller = new AbortController();

    registerAbortController("launching-stream", controller);
    t.after(() => { unregisterAbortController("launching-stream"); });

    h.env.launchImpl = async (): Promise<Browser> => withEvaluateBound(async () => step.promise);

    const started = runWithStreamContext({ streamId: "launching-stream" }, async () => h.sup.acquire("page"));
    const joined = h.sup.acquire("page");

    controller.abort();
    step.resolve(stubBrowser);

    assert.equal(await started, stubBrowser, "the stream that started the launch is handed the browser");
    assert.equal(await joined, stubBrowser, "and so is the caller joined to it");
    assert.equal(h.env.launchCalls, 1, "precondition: the callers shared one launch");
    assert.equal(h.sup.inspect().kind, "ready");
  });
});

describe("browserSupervisor: failure handling and the loop bound", () => {

  test("a failure below the threshold returns to absent and relaunches on the next request", async () => {

    const h = makeHarness();

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    assert.equal(h.sup.inspect().kind, "absent", "below the threshold there is no cooldown");

    // The next request relaunches immediately - the common transient costs no cooldown.
    h.env.launchImpl = (): Promise<Browser> => Promise.resolve(stubBrowser);

    const browser = await h.sup.acquire("page");

    assert.equal(browser, stubBrowser);
    assert.equal(h.env.launchCalls, 2);
  });

  test("reaching the threshold trips to degraded and then rejects WITHOUT spawning Chrome (the loop bound)", async () => {

    const h = makeHarness();

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const degraded = h.sup.inspect();

    assert.equal(degraded.kind, "degraded");
    assert.equal(h.env.launchCalls, 2, "two real launch attempts so far");

    // While cooling, acquire must fail fast WITHOUT a third launch - this is what bounds the request-driven relaunch loop.
    await assert.rejects(h.sup.acquire("page"), BrowserUnavailableError);
    await assert.rejects(h.sup.acquire("page"), BrowserUnavailableError);

    assert.equal(h.env.launchCalls, 2, "no Chrome is spawned while the governor is cooling, regardless of request volume");
  });
});

describe("browserSupervisor: HALF-OPEN trial and escalation", () => {

  test("once the cooldown elapses a single trial launches; success becomes ready", async () => {

    const h = makeHarness();

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const degraded = h.sup.inspect();

    assert.equal(degraded.kind, "degraded");

    // Advance past the cooldown; the next acquire is the HALF-OPEN trial. assert.equal above narrows the union by its kind tag, so .until is directly accessible.
    h.env.monotonic = degraded.until;
    h.env.launchImpl = (): Promise<Browser> => Promise.resolve(stubBrowser);

    const browser = await h.sup.acquire("page");

    assert.equal(browser, stubBrowser);
    assert.equal(h.sup.inspect().kind, "ready");
    assert.equal(h.env.launchCalls, 3, "exactly one trial launch after the cooldown");
  });

  test("a failed trial escalates the cooldown along the ladder", async () => {

    const h = makeHarness();

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const first = h.sup.inspect();

    assert.equal(first.kind, "degraded");

    const firstUntil = first.until;

    assert.equal(firstUntil, 0 + 1000, "first cooldown is the first ladder rung");

    // Cooldown elapses; the trial also fails -> escalate to the second rung.
    h.env.monotonic = firstUntil;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const second = h.sup.inspect();

    assert.equal(second.kind, "degraded");
    assert.equal(second.until, firstUntil + 5000, "the failed trial escalates to the next rung");
  });
});

/* A production-ratio fixture: every cooldown rung is at least as long as the failure window, which is the regime production runs in. The trial that follows such a
 * cooldown therefore fails outside the window, where the window's own lapse-restart would otherwise read the trial as a forgiven first failure.
 */
const TRIAL_POLICY: LaunchGovernorPolicy = { cooldownLadderMs: [ 2000, 8000 ], failureThreshold: 2, failureWindowMs: 1000, healthHoldMs: 30000 };

describe("browserSupervisor: HALF-OPEN trial with a cooldown longer than the failure window", () => {

  test("a failed trial re-trips and escalates even though the failure window lapsed during the cooldown", async () => {

    const h = makeHarness(TRIAL_POLICY);

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    h.env.monotonic = 100;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const first = h.sup.inspect();

    assert.equal(first.kind, "degraded");

    const firstUntil = first.until;

    assert.equal(firstUntil, 100 + 2000, "the second failure trips to the first rung");

    // The cooldown outlasts the failure window, so the trial's failure arrives after the window has lapsed - the case the trial rule exists for.
    h.env.monotonic = firstUntil;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const second = h.sup.inspect();

    assert.equal(second.kind, "degraded", "a failed trial cools down again rather than returning to absent");
    assert.equal(second.until, firstUntil + 8000, "the failed trial escalates to the next rung");
    assert.equal(h.env.launchCalls, 3, "two initial launches plus the one trial");

    // Still cooling: a request arriving before the escalated horizon is rejected without spawning Chrome.
    await assert.rejects(h.sup.acquire("page"), BrowserUnavailableError);
    assert.equal(h.env.launchCalls, 3, "no launch is attempted while the escalated cooldown holds");
  });
});

describe("browserSupervisor: readiness loss and health-gated reset", () => {

  test("noteReadinessLost from ready returns to absent and relaunches on the next request", async () => {

    const h = makeHarness();

    await h.sup.acquire("page");
    assert.equal(h.sup.inspect().kind, "ready");

    h.sup.noteReadinessLost();

    assert.equal(h.sup.inspect().kind, "absent");
    assert.equal(h.sup.current(), null);

    const browser = await h.sup.acquire("page");

    assert.equal(browser, stubBrowser);
    assert.equal(h.env.launchCalls, 2);
  });

  test("a readiness-loss during an in-flight launch supersedes it: the orphan is closed, not published", async () => {

    // The stale-launch race: a disconnect (or intentional close) fires while a launch is suspended at the launch port. The completing launch must NOT clobber the
    // resulting absent state with a ready browser the supervisor was told to abandon - it closes the orphan and signals the caller to retry.
    const h = makeHarness();
    const { promise, resolve } = Promise.withResolvers<Browser>();

    h.env.launchImpl = (): Promise<Browser> => promise;

    const acquired = h.sup.acquire("page");

    assert.equal(h.sup.inspect().kind, "launching");

    // Readiness is lost while the launch is still in flight.
    h.sup.noteReadinessLost();
    assert.equal(h.sup.inspect().kind, "absent");

    // The launch now completes - but it was superseded.
    resolve(stubBrowser);

    await assert.rejects(acquired, BrowserSupersededError, "the superseded launch rejects so the initiating request retries");
    assert.equal(h.sup.inspect().kind, "absent", "the superseded launch did not clobber absent with ready");
    assert.equal(h.sup.current(), null);
    assert.equal(h.env.closeCalls, 1, "the orphaned browser was closed to avoid a leaked Chrome process");
  });

  test("sustained readiness resets the governor, so accrued failures no longer count toward a trip", async () => {

    const h = makeHarness();

    // Trip to degraded, then recover via a trial.
    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const degraded = h.sup.inspect();

    assert.equal(degraded.kind, "degraded");

    h.env.monotonic = degraded.until;
    h.env.launchImpl = (): Promise<Browser> => Promise.resolve(stubBrowser);
    await h.sup.acquire("page");
    assert.equal(h.sup.inspect().kind, "ready");

    // Before the hold elapses, the health tick does not reset.
    assert.equal(h.sup.noteSustainedHealth(), false);

    // After the hold, the tick resets the governor to CLOSED.
    h.env.monotonic += POLICY.healthHoldMs;
    assert.equal(h.sup.noteSustainedHealth(), true, "sustained readiness recovers to CLOSED");

    // Prove the reset: a single subsequent failure no longer trips (fresh window), so we land in absent rather than degraded.
    h.sup.noteReadinessLost();
    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    assert.equal(h.sup.inspect().kind, "absent", "after the reset a lone failure does not trip the governor");
  });
});

describe("browserSupervisor: the teardown drain", () => {

  test("a teardown holds the lifecycle closed to launches and rejects acquires with the drain's horizon", async () => {

    const h = makeHarness();

    await h.sup.acquire("page");
    assert.equal(h.sup.inspect().kind, "ready");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: teardown } = Promise.withResolvers<void>();

    // The adapter's order: retire the session, then publish the teardown of the Chrome that is still exiting.
    h.env.monotonic = 9000;
    h.sup.noteReadinessLost();
    h.sup.noteTeardownBegun(teardown, 7000);

    const closing = h.sup.inspect();

    assert.equal(closing.kind, "closing");
    assert.equal(closing.until, 9000 + 7000, "the horizon is the drain bound measured from the moment the teardown began");

    await assert.rejects(h.sup.acquire("page"), (error: unknown) => {

      assert.ok(error instanceof BrowserUnavailableError, "a request mid-drain gets the retryable rejection, not a second Chrome");
      assert.equal(error.retryAfter, 16000, "and carries the drain's horizon as its retry-after");

      return true;
    });

    assert.equal(h.env.launchCalls, 1, "no launch is attempted while the retiring Chrome still holds the profile lock");
  });

  test("the settled teardown returns the lifecycle to absent so the next request launches fresh", async () => {

    const h = makeHarness();

    await h.sup.acquire("page");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: teardown, resolve } = Promise.withResolvers<void>();

    h.sup.noteReadinessLost();
    h.sup.noteTeardownBegun(teardown, 7000);
    assert.equal(h.sup.inspect().kind, "closing");

    resolve();
    await teardown;

    assert.equal(h.sup.inspect().kind, "absent", "the drain is over, so the launch window reopens");

    const browser = await h.sup.acquire("page");

    assert.equal(browser, stubBrowser);
    assert.equal(h.env.launchCalls, 2, "the next request launches a fresh browser");
  });

  test("a teardown that fails still ends the session", async () => {

    // A close that could not confirm the process exited leaves the lifecycle in exactly the same place a clean one does: absent, ready to launch. Any Chrome that
    // outlived the close is the stale-process sweep's problem at the next launch, not a reason to hold the launch window shut indefinitely.
    const h = makeHarness();

    await h.sup.acquire("page");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: teardown, reject } = Promise.withResolvers<void>();

    h.sup.noteReadinessLost();
    h.sup.noteTeardownBegun(teardown, 7000);

    reject(new Error("chrome would not exit"));
    await assert.rejects(teardown, /chrome would not exit/);

    assert.equal(h.sup.inspect().kind, "absent");
    assert.equal(await h.sup.acquire("page"), stubBrowser);
    assert.equal(h.env.launchCalls, 2, "a failed close does not strand the lifecycle in closing");
  });

  test("a teardown begun without a preceding readiness loss still supersedes an in-flight launch", async () => {

    // The adapter always relinquishes readiness first, so this order does not arise in production. The assertion exists because the method advances the launch epoch
    // itself rather than trusting the caller to have done it, and that self-sufficiency is what makes the contract safe to reason about at any call site.
    const h = makeHarness();
    const { promise: launch, resolve: completeLaunch } = Promise.withResolvers<Browser>();

    h.env.launchImpl = (): Promise<Browser> => launch;

    const acquired = h.sup.acquire("page");

    assert.equal(h.sup.inspect().kind, "launching");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: teardown, resolve: settleTeardown } = Promise.withResolvers<void>();

    h.sup.noteTeardownBegun(teardown, 7000);
    assert.equal(h.sup.inspect().kind, "closing");

    completeLaunch(stubBrowser);

    await assert.rejects(acquired, BrowserSupersededError, "the launch that was in flight does not publish over the teardown");
    assert.equal(h.env.closeCalls, 1, "the orphaned browser was closed rather than leaked");
    assert.equal(h.sup.inspect().kind, "closing", "and the drain is still in progress");

    settleTeardown();
    await teardown;

    assert.equal(h.sup.inspect().kind, "absent");
  });

  test("a later teardown episode owns the state, and the earlier one settling cannot end it", async () => {

    // Each episode arms its own exit handler against the exact state it published, so a drain that settles after the lifecycle has moved on finds a state it does
    // not own and leaves it alone. The adapter never opens a second teardown over an unsettled one; only a direct call at the contract level reaches this.
    const h = makeHarness();

    await h.sup.acquire("page");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: firstDrain, resolve: settleFirst } = Promise.withResolvers<void>();

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: secondDrain, resolve: settleSecond } = Promise.withResolvers<void>();

    // Distinct bounds so the horizon identifies which episode owns the state.
    h.env.monotonic = 9000;
    h.sup.noteReadinessLost();
    h.sup.noteTeardownBegun(firstDrain, 7000);
    h.sup.noteTeardownBegun(secondDrain, 3000);

    const second = h.sup.inspect();

    assert.equal(second.kind, "closing");
    assert.equal(second.until, 9000 + 3000, "the later episode owns the state");

    settleFirst();
    await firstDrain;

    const afterFirst = h.sup.inspect();

    assert.equal(afterFirst.kind, "closing", "the earlier episode's settle does not end a drain it no longer owns");
    assert.equal(afterFirst.until, 9000 + 3000, "and leaves the later episode's horizon untouched");

    settleSecond();
    await secondDrain;

    assert.equal(h.sup.inspect().kind, "absent", "the owning episode's settle returns the lifecycle to absent");
  });
});

describe("browserSupervisor: capture impairment", () => {

  test("marks the published browser without disturbing anything else about it", async () => {

    /* The mark is a fact recorded on the instance that earned it, so nothing else about the ready state moves: the same browser is still current, and the launch
     * time still reads the monotonic reading at which the launch completed rather than the one at which the mark landed. The reading is advanced between the
     * launch and the mark so a `since` that echoed the launch time, or a hardcoded zero, would fail the reading.
     */
    const h = makeHarness();

    h.env.monotonic = 300;
    await h.sup.acquire("page");

    const before = h.transitions.length;

    h.env.monotonic = 5300;

    assert.equal(h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source"), true, "the first mark on the published browser records");
    assert.deepEqual(h.sup.captureImpairment(), { reason: "Could not start video source", since: 5300 }, "the record carries the reason and the mark's own clock");
    assert.equal(h.sup.current(), stubBrowser, "the browser is still published");
    assert.equal(h.sup.currentLaunchTime(), 300, "and its launch time is untouched by the mark");
    assert.deepEqual(h.transitions.slice(before), ["ready:impaired"], "the observer fired exactly once, for the transition carrying the mark");
  });

  test("declines a mark aimed at an instance that is no longer the published one", async () => {

    // The identity guard: a caller confirms a specific browser, and a disconnect plus relaunch during that confirmation can have replaced it. A verdict about the
    // instance that is gone must never land on the one that took its place.
    const h = makeHarness();

    await h.sup.acquire("page");

    assert.equal(h.sup.noteCaptureImpaired(otherBrowser, "Could not start video source"), false, "a mark aimed elsewhere does not record");
    assert.equal(h.sup.captureImpairment(), null, "and the published browser stays unmarked");
  });

  test("declines a second mark on an already-marked instance and keeps the first record", async () => {

    // First mark wins. The adapter's alarm and its status emit both belong to the transition that records the mark, so a second verdict against the same
    // instance must not fire either of them again - which is what the transition count proves - and the record it would have overwritten stays as it was.
    const h = makeHarness();

    await h.sup.acquire("page");

    h.env.monotonic = 5000;
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const after = h.transitions.length;

    h.env.monotonic = 60000;

    assert.equal(h.sup.noteCaptureImpaired(stubBrowser, "a later, different failure"), false, "the second mark does not record");
    assert.deepEqual(h.sup.captureImpairment(), { reason: "Could not start video source", since: 5000 }, "the first reason and its timestamp survive");
    assert.equal(h.transitions.length, after, "and no transition fired");
  });

  test("refuses a capture acquire on a marked browser without launching, and still serves a page acquire", async () => {

    /* The refusal is the loop bound applied to the mark: a second Chrome against the profile lock the still-serving instance holds is never the answer, so the
     * launch port must not be touched. The page acquire proves the refusal is scoped to the operation the browser can no longer perform.
     */
    const h = makeHarness();

    await h.sup.acquire("page");

    h.env.monotonic = 5000;
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const launches = h.env.launchCalls;

    await assert.rejects(() => h.sup.acquire("capture"), (error: unknown) => {

      assert.ok(error instanceof BrowserCaptureImpairedError);
      assert.equal(error.impairment.reason, "Could not start video source");
      assert.equal(error.impairment.since, 5000);

      return true;
    }, "a capture acquire rejects with the recorded impairment");

    assert.equal(h.env.launchCalls, launches, "and no launch was attempted");
    assert.equal(await h.sup.acquire("page"), stubBrowser, "a page acquire still returns the marked browser");
    assert.equal(h.env.launchCalls, launches, "and it launched nothing either");
  });

  test("serves a capture acquire on an unmarked ready browser without launching", async () => {

    // The other half of the guard. A guard that dropped the impairment term, or inverted it, would refuse here - and would pass every assertion that only ever asks a
    // marked browser.
    const h = makeHarness();

    await h.sup.acquire("page");

    const launches = h.env.launchCalls;

    assert.equal(await h.sup.acquire("capture"), stubBrowser, "an unmarked ready browser serves a capture acquire");
    assert.equal(h.env.launchCalls, launches, "from the published instance, with no launch");
  });

  test("the mark dies with the instance: a readiness loss and relaunch publishes an unmarked browser", async () => {

    // The member exists only on the ready variant, so there is nowhere for a mark to survive a readiness loss. The relaunch is a real one - the launch count is
    // what proves the fresh ready state came from the port rather than from a state that was never left.
    const h = makeHarness();

    await h.sup.acquire("page");

    h.env.monotonic = 5000;
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");
    h.sup.noteReadinessLost();

    assert.equal(h.sup.captureImpairment(), null, "the mark is gone the moment readiness is");

    const launches = h.env.launchCalls;

    await h.sup.acquire("page");

    assert.equal(h.env.launchCalls, launches + 1, "the next acquire launched a fresh instance");
    assert.equal(h.sup.inspect().kind, "ready", "which is published ready");
    assert.equal(h.sup.captureImpairment(), null, "carrying no mark");
  });

  test("declines a mark when nothing is published and while a launch is still in flight", async () => {

    /* A verdict needs a published instance to attach to. From absent there is none, and mid-launch the browser the caller would be describing has not been
     * published yet - the state holds the launch's promise, not a browser.
     */
    const h = makeHarness();

    assert.equal(h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source"), false, "nothing published, nothing to mark");

    const { promise: launched, resolve: finishLaunch } = Promise.withResolvers<Browser>();

    h.env.launchImpl = (): Promise<Browser> => launched;

    const acquiring = h.sup.acquire("page");

    assert.equal(h.sup.inspect().kind, "launching", "the launch is in flight");
    assert.equal(h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source"), false, "and a mark against it does not record");

    finishLaunch(stubBrowser);

    await acquiring;

    assert.equal(h.sup.captureImpairment(), null, "the browser the launch published is unmarked");
  });

  test("a clear of the standing mark on the published instance lifts it, and a capture acquire is then served without a launch", async () => {

    // The mark's other end. A re-check that started a capture hands back the instance it probed and the mark it read, and the clear lands in place: the same
    // browser stays published, unmarked, and the capture purpose it refused is served again from that instance.
    const h = makeHarness();

    await h.sup.acquire("page");
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const mark = h.sup.captureImpairment();
    const before = h.transitions.length;
    const launches = h.env.launchCalls;

    assert.ok(mark, "precondition: the published browser carries a mark");
    assert.equal(h.sup.noteCaptureRestored(stubBrowser, mark), true, "the clear of the standing mark records");
    assert.equal(h.sup.captureImpairment(), null, "the mark is gone");
    assert.deepEqual(h.transitions.slice(before), ["ready"], "the observer fired once, for the unmarked ready state");
    assert.equal(await h.sup.acquire("capture"), stubBrowser, "a capture acquire is served by the same instance");
    assert.equal(h.env.launchCalls, launches, "with no launch");
  });

  test("declines a clear aimed at an instance that is no longer the published one", async () => {

    // The identity guard the mark carries, mirrored. The standing mark is real, but the clear names a foreign browser - a state no production path reaches, since a
    // relaunch publishes a fresh, unmarked ready state - so this row holds the guard's shape rather than a production sequence.
    const h = makeHarness();

    await h.sup.acquire("page");
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const mark = h.sup.captureImpairment();

    assert.ok(mark, "precondition: the published browser carries a mark");
    assert.equal(h.sup.noteCaptureRestored(otherBrowser, mark), false, "a clear aimed elsewhere does not record");
    assert.equal(h.sup.captureImpairment(), mark, "and the standing mark is untouched");
  });

  test("declines a clear for a mark that is not the standing one, even with the same fields", async () => {

    // Each mark is a fresh record, compared by identity, so a verdict for an earlier episode cannot clear a later one that happens to carry the same reason.
    const h = makeHarness();

    await h.sup.acquire("page");

    h.env.monotonic = 5000;
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const mark = h.sup.captureImpairment();

    assert.ok(mark, "precondition: the published browser carries a mark");
    assert.equal(h.sup.noteCaptureRestored(stubBrowser, { ...mark }), false, "a second object with the same fields does not clear");
    assert.equal(h.sup.captureImpairment(), mark, "and the standing mark is untouched");
  });

  test("declines a clear on an unmarked browser and while nothing is published", async () => {

    const h = makeHarness();
    const mark = { reason: "Could not start video source", since: 0 };

    assert.equal(h.sup.noteCaptureRestored(stubBrowser, mark), false, "nothing published, nothing to clear");

    await h.sup.acquire("page");

    const before = h.transitions.length;

    assert.equal(h.sup.noteCaptureRestored(stubBrowser, mark), false, "an unmarked browser has nothing to clear");
    assert.equal(h.transitions.length, before, "and no transition fired");
  });

  test("records a second mark after a clear, as a new episode on the same instance", async () => {

    // First-mark-wins holds while a mark stands. A clear ends the episode, so a later failure on the same instance is a new mark whose alarm fires again.
    const h = makeHarness();

    await h.sup.acquire("page");
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const first = h.sup.captureImpairment();

    assert.ok(first, "precondition: the published browser carries a mark");
    h.sup.noteCaptureRestored(stubBrowser, first);

    h.env.monotonic = 9000;

    assert.equal(h.sup.noteCaptureImpaired(stubBrowser, "a later failure"), true, "the second mark records");
    assert.deepEqual(h.sup.captureImpairment(), { reason: "a later failure", since: 9000 }, "carrying its own reason and clock");
  });

  test("a marked span never counts as sustained readiness, while the same timeline unmarked does", async () => {

    /* The governor has something to reset only once a failure has accrued, so each harness first fails one launch, below the threshold, and then launches
     * cleanly. Past the hold, the unmarked control resets while the marked browser declines: a marked span is not capture-readiness.
     */
    const accrue = async (h: ReturnType<typeof makeHarness>): Promise<void> => {

      h.env.launchImpl = failLaunch;
      await assert.rejects(h.sup.acquire("page"), /extension dead/);
      h.env.launchImpl = (): Promise<Browser> => Promise.resolve(stubBrowser);
      h.env.monotonic = 1000;
      await h.sup.acquire("page");
    };

    const marked = makeHarness();
    const unmarked = makeHarness();

    await accrue(marked);
    await accrue(unmarked);

    marked.env.monotonic = 2000;
    marked.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    marked.env.monotonic = 1000 + POLICY.healthHoldMs + 1;
    unmarked.env.monotonic = 1000 + POLICY.healthHoldMs + 1;

    assert.equal(marked.sup.noteSustainedHealth(), false, "the marked browser declines the reset past the hold");
    assert.equal(unmarked.sup.noteSustainedHealth(), true, "while the same timeline unmarked resets, the control");
  });

  test("a clear re-anchors the health hold, so the hold measures from the clear rather than from the launch", async () => {

    // A launch's success at t, a mark at t + 1000 and a clear at t + 5000: the hold of 30000 is measured from the clear, so it has not elapsed at t + 31000,
    // which a hold measured from the launch would read as elapsed, and it has at t + 35000.
    const h = makeHarness();
    const t = 1000;

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);
    h.env.launchImpl = (): Promise<Browser> => Promise.resolve(stubBrowser);
    h.env.monotonic = t;
    await h.sup.acquire("page");

    h.env.monotonic = t + 1000;
    h.sup.noteCaptureImpaired(stubBrowser, "Could not start video source");

    const mark = h.sup.captureImpairment();

    assert.ok(mark, "precondition: the published browser carries a mark");

    h.env.monotonic = t + 5000;
    h.sup.noteCaptureRestored(stubBrowser, mark);

    h.env.monotonic = t + 31000;
    assert.equal(h.sup.noteSustainedHealth(), false, "the hold has not elapsed from the clear");

    h.env.monotonic = t + 35000;
    assert.equal(h.sup.noteSustainedHealth(), true, "and it has once the hold is measured out from the clear");
  });
});

describe("browserSupervisor: the shutdown refusal", () => {

  test("refuses a launch from absent once shutdown has begun, starting no Chrome", async () => {

    const h = makeHarness();

    h.env.shuttingDown = true;

    await assert.rejects(h.sup.acquire("page"), BrowserUnavailableError, "the request meets the retryable refusal");
    assert.equal(h.env.launchCalls, 0, "no Chrome is started into a process that is exiting");
    assert.equal(h.sup.inspect().kind, "absent", "and the lifecycle stays absent");
  });

  test("refuses the trial a degraded browser is owed once shutdown has begun, starting no Chrome", async () => {

    const h = makeHarness();

    h.env.launchImpl = failLaunch;
    await assert.rejects(h.sup.acquire("page"), /extension dead/);
    await assert.rejects(h.sup.acquire("page"), /extension dead/);

    const degraded = h.sup.inspect();

    assert.equal(degraded.kind, "degraded");

    // The cooldown has elapsed, so the acquire below would run the trial if shutdown had not begun.
    h.env.monotonic = degraded.until;
    h.env.shuttingDown = true;

    await assert.rejects(h.sup.acquire("page"), BrowserUnavailableError, "the request meets the retryable refusal");
    assert.equal(h.env.launchCalls, 2, "the trial is not started");
    assert.equal(h.sup.inspect().kind, "degraded", "and the lifecycle stays degraded");
  });

  test("serves a ready browser for a page once shutdown has begun, since only the close retires it", async () => {

    const h = makeHarness();

    await h.sup.acquire("page");

    h.env.shuttingDown = true;

    assert.equal(await h.sup.acquire("page"), stubBrowser, "the published browser is served");
    assert.equal(h.env.launchCalls, 1, "and nothing is launched");
  });
});
