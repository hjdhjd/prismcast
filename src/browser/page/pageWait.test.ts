/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageWait.test.ts: Unit tests for the shared page wait. Every row runs the wait on a virtual clock over the general page double, and stands in for the
 * browser by emitting the page events Puppeteer delivers: a request with the frame that started it, a response, a failed request, a committed navigation, the
 * load event and the page's close. What the rows guard is the one rule the wait exists for: it ends on readiness, and it gives up only when the page has shown
 * no progress for its stall window or its ceiling has arrived, a page whose main document is loading showing progress all the while.
 *
 * Teardown is guarded beside the outcome in most rows, because the wait is held on pages that live on after it: a listener left on the page or a timer left on
 * the clock would outlive every wait that ever ran on that page. The give-up reader the navigate step and a reload share has a row of its own.
 */

import { LOG, TimeLimitError, isSessionClosedError } from "../../utils/index.ts";
import { PageWaitError, isPageGiveUp, isPageWaitError, waitForPage } from "./pageWait.ts";
import type { PageWaitOptions, PageWaitSlice } from "./pageWait.ts";
import { assertNoUnhandledRejections, makeFakePage, makePageRequest } from "../../testing.helpers.ts";
import { describe, test } from "node:test";
import type { FakePage } from "../../testing.helpers.ts";
import type { HTTPRequest } from "puppeteer-core";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { isCaptureInfrastructureError } from "../../streaming/recovery/recovery.ts";

// The windows most rows wait under: the stall window at the default video timeout, and a ceiling well past it.
const STALL_MS = 11000;
const CEILING_MS = 30000;

// What the rows' waits are for, the phrase each give-up names.
const DESCRIBE = "the test guide's channel list";

// The outcome of a wait as a row reads it after moving the clock: still running, resolved with a value, or rejected with an error.
type Outcome = { readonly error: unknown; readonly kind: "rejected" } | { readonly kind: "pending" } | { readonly kind: "resolved"; readonly value: unknown };

/**
 * Tracks a wait's outcome, so a row can move the clock and read whether the wait has settled without awaiting it.
 * @param wait - The wait.
 * @returns A reader of the outcome so far.
 */
function track(wait: Promise<unknown>): () => Outcome {

  let outcome: Outcome = { kind: "pending" };

  wait.then((value) => { outcome = { kind: "resolved", value }; }, (error: unknown) => { outcome = { error, kind: "rejected" }; });

  return (): Outcome => outcome;
}

/**
 * Moves the clock and lets every continuation the move released run.
 * @param clock - The row's clock.
 * @param ms - How far to move it.
 */
async function advance(clock: TestClock, ms: number): Promise<void> {

  clock.advance(ms);

  await immediate();
}

/**
 * Reads the error a settled wait rejected with, failing the row when the wait is still running or resolved.
 * @param outcome - The wait's outcome.
 * @returns The error.
 */
function rejectionOf(outcome: Outcome): unknown {

  assert.equal(outcome.kind, "rejected", "the wait has rejected");

  return (outcome as { readonly error: unknown }).error;
}

// A row's wait: its outcome reader, the slices its readiness was handed, and the readiness's own answer for the row to settle.
interface StartedWait {

  readonly answer: PromiseWithResolvers<string>;
  readonly outcome: () => Outcome;
  readonly slices: PageWaitSlice[];
  readonly wait: Promise<string>;
}

/**
 * Starts a wait on the page double whose readiness is one promise the row settles, the shape a load's goto has. The wait starts the navigation unless the row
 * says otherwise, so a row reads the document's readiness only when it asks to.
 * @param fake - The page double.
 * @param clock - The row's clock.
 * @param overrides - The options the row sets.
 * @returns The started wait.
 */
function start(fake: FakePage, clock: TestClock, overrides: Partial<PageWaitOptions<string>> = {}): StartedWait {

  const answer = Promise.withResolvers<string>();
  const slices: PageWaitSlice[] = [];
  const wait = waitForPage<string>({

    ceilingMs: CEILING_MS,
    clock,
    describe: DESCRIBE,
    page: fake.page,
    ready: async (slice: PageWaitSlice): Promise<string> => {

      slices.push(slice);

      return answer.promise;
    },
    stallMs: STALL_MS,
    startsNavigation: true,
    ...overrides
  });

  return { answer, outcome: track(wait), slices, wait };
}

/**
 * Builds the main frame's navigation request on the page double.
 * @param fake - The page double.
 * @param url - The URL the navigation loads.
 * @returns The request.
 */
function navigationOf(fake: FakePage, url = "https://guide.test/listings"): HTTPRequest {

  return makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url });
}

/**
 * Builds a response to a request, as Puppeteer hands it to a response listener.
 * @param request - The request it answers.
 * @param status - The HTTP status.
 * @returns The response double.
 */
function responseTo(request: HTTPRequest, status: number): unknown {

  return { request: (): HTTPRequest => request, status: (): number => status, url: (): string => request.url() };
}

/**
 * Asserts that a wait left nothing behind on its page or its clock.
 * @param fake - The page double.
 * @param clock - The row's clock.
 * @param label - What exit the row took, for the assertion messages.
 */
function assertTornDown(fake: FakePage, clock: TestClock, label: string): void {

  assert.equal(fake.listeners.length, 0, "the wait left no listener on the page after " + label);
  assert.equal(clock.pending, 0, "and no timer on the clock");
}

describe("waitForPage", () => {

  test("ends on readiness with its value, and leaves no listener or timer behind", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock);

    assert.equal(fake.listeners.length, 7, "precondition: the wait listens to the page while it runs");

    wait.answer.resolve("ready");

    assert.equal(await wait.wait, "ready", "the wait answers what its readiness resolved with");
    assertTornDown(fake, clock, "readiness");
  });

  test("gives up as stalled once the page shows no progress for the stall window, naming what was awaited and the page's last activity", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock);

    await advance(clock, 1000);
    fake.emit("request", makePageRequest({ url: "https://cdn.test/app.js" }));
    await advance(clock, STALL_MS - 1);

    assert.equal(wait.outcome().kind, "pending", "the window runs from the page's last activity, so it has not run out a millisecond short of it");

    await advance(clock, 1);

    const error = rejectionOf(wait.outcome());

    assert.ok(isPageWaitError(error), "the give-up is a PageWaitError");
    assert.equal(error.kind, "stalled", "of the stalled kind");
    assert.equal(error.elapsedMs, 1000 + STALL_MS, "after the time the wait ran");
    assert.deepEqual(error.lastActivity, { ageMs: STALL_MS, url: "https://cdn.test/app.js" }, "carrying the last activity's URL and age");
    assert.equal(error.message, "The page made no progress for 11 seconds while waiting for " + DESCRIBE + "; the page's last activity was 11 seconds earlier, at " +
      "https://cdn.test/app.js.", "its message names what was awaited and that activity");
    assert.equal(debug.mock.calls.filter((call) => (call.arguments[0] === "browser:pageWait") && (call.arguments[2] === error.message)).length, 1,
      "and the give-up is logged once at debug in the wait's own category");
    assertTornDown(fake, clock, "a stall");
  });

  test("holds while the main document loads, however long, and runs the stall window from the load event", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock, { ceilingMs: 60000 });

    fake.emit("request", navigationOf(fake));
    await advance(clock, 25000);

    assert.equal(wait.outcome().kind, "pending", "a page loading its main document shows progress with no other activity at all");

    fake.emit("framenavigated", fake.page.mainFrame());
    fake.emit("load");
    await advance(clock, STALL_MS - 1);

    assert.equal(wait.outcome().kind, "pending", "the stall window runs from the load");

    await advance(clock, 1);

    assert.equal((rejectionOf(wait.outcome()) as PageWaitError).kind, "stalled", "and gives up once it runs out");
  });

  test("an earlier document's load before the main frame commits the new navigation leaves the page loading", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock, { ceilingMs: 60000 });

    fake.emit("request", navigationOf(fake));
    fake.emit("load");
    await advance(clock, 20000);

    assert.equal(wait.outcome().kind, "pending", "the load the earlier document fired does not end the new navigation's loading");

    fake.emit("framenavigated", fake.page.mainFrame());
    fake.emit("load");
    await advance(clock, STALL_MS);

    assert.equal((rejectionOf(wait.outcome()) as PageWaitError).kind, "stalled", "while the load after the commit does");
  });

  test("gives up at its ceiling while the page keeps loading", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock);

    fake.emit("request", navigationOf(fake));
    await advance(clock, CEILING_MS - 1);

    assert.equal(wait.outcome().kind, "pending", "precondition: the loading page holds the wait up to its ceiling");

    await advance(clock, 1);

    const error = rejectionOf(wait.outcome()) as PageWaitError;

    assert.equal(error.kind, "ceiling", "the give-up is the ceiling's");
    assert.equal(error.message, "The wait for " + DESCRIBE + " reached its 30 second limit; the page's last activity was 30 seconds earlier, at " +
      "https://guide.test/listings.", "naming what was awaited, the ceiling and the last activity");
    assertTornDown(fake, clock, "the ceiling");
  });

  /* The stall window is a difference of the clock's monotonic readings, so a step of the time of day after the page's last activity moves neither of its
   * points: the wait holds a millisecond short of the window and gives up as stalled at it, measuring the time it ran and the activity's age on that timeline.
   */
  const stallsAcrossWallStep = async (stepMs: number): Promise<void> => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock);

    await advance(clock, 1000);
    fake.emit("request", makePageRequest({ url: "https://cdn.test/app.js" }));
    clock.stepWall(stepMs);
    await advance(clock, STALL_MS - 1);

    assert.equal(wait.outcome().kind, "pending", "the window has not run out a millisecond short of it");

    await advance(clock, 1);

    const error = rejectionOf(wait.outcome());

    assert.ok(isPageWaitError(error) && (error.kind === "stalled"), "the wait gives up as stalled at the window");
    assert.equal(error.elapsedMs, 1000 + STALL_MS, "after the time the wait ran");
    assert.deepEqual(error.lastActivity, { ageMs: STALL_MS, url: "https://cdn.test/app.js" }, "carrying the last activity's age");
  };

  test("gives up as stalled at its stall window when the time of day steps forward an hour", async () => {

    await stallsAcrossWallStep(3600000);
  });

  test("gives up as stalled at its stall window when the time of day steps back an hour", async () => {

    await stallsAcrossWallStep(-3600000);
  });

  /* What is left of the ceiling is a difference of the clock's monotonic readings too, so a step of the time of day while a sliced readiness runs moves no
   * slice: each runs at most the protocol limit, the last runs to the ceiling, and the ceiling ends the wait at its own length and not a millisecond before.
   */
  const slicesAcrossWallStep = async (stepMs: number): Promise<void> => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const slices: PageWaitSlice[] = [];
    const wait = track(waitForPage({ ceilingMs: 120000, clock, describe: DESCRIBE, page: fake.page, ready: async (slice: PageWaitSlice): Promise<never> => {

      slices.push(slice);

      const ended = Promise.withResolvers<never>();

      slice.signal.addEventListener("abort", () => { ended.reject(slice.signal.reason); }, { once: true });

      return ended.promise;
    }, stallMs: STALL_MS, startsNavigation: true }));

    fake.emit("request", navigationOf(fake));
    clock.stepWall(stepMs);
    await advance(clock, PAGE_WAIT_LIMIT_MS);
    await advance(clock, PAGE_WAIT_LIMIT_MS);

    assert.deepEqual(slices.map((slice) => slice.timeoutMs), [ PAGE_WAIT_LIMIT_MS, PAGE_WAIT_LIMIT_MS, 20000 ], "the last slice runs to the ceiling");

    await advance(clock, 19999);

    assert.equal(wait().kind, "pending", "the loading page holds the wait a millisecond short of its ceiling");

    await advance(clock, 1);

    const error = rejectionOf(wait()) as PageWaitError;

    assert.equal(error.kind, "ceiling", "and the ceiling ends it");
    assert.equal(error.elapsedMs, 120000, "after the time the wait ran");
  };

  test("runs its last slice to the ceiling and gives up there when the time of day steps forward an hour", async () => {

    await slicesAcrossWallStep(3600000);
  });

  test("runs its last slice to the ceiling and gives up there when the time of day steps back an hour", async () => {

    await slicesAcrossWallStep(-3600000);
  });

  test("names no address for a last activity at the address the load requested, which the load's description already names", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock, { describe: "the page at https://guide.test/listings to load", requestedUrl: "https://guide.test/listings" });

    fake.emit("request", navigationOf(fake));
    await advance(clock, CEILING_MS);

    const error = rejectionOf(wait.outcome()) as PageWaitError;

    assert.equal(error.message, "The wait for the page at https://guide.test/listings to load reached its 30 second limit; the page's last activity was 30 " +
      "seconds earlier.", "the address named once, in the description");
    assert.deepEqual(error.lastActivity, { ageMs: CEILING_MS, url: "https://guide.test/listings" }, "while the give-up still carries the activity's address");
  });

  test("names the last activity's address where it differs from the address the load requested, as a redirect's does", async () => {

    // The load's request is redirected, and the redirect's hop is the navigation in flight when the ceiling arrives, so the address the activity names is the
    // one the page went to rather than the one the load requested.
    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock, { describe: "the page at https://guide.test/listings to load", requestedUrl: "https://guide.test/listings" });

    fake.emit("request", navigationOf(fake));
    await advance(clock, 5000);
    fake.emit("request", navigationOf(fake, "https://guide.test/sign-in"));
    await advance(clock, CEILING_MS - 5000);

    const error = rejectionOf(wait.outcome()) as PageWaitError;

    assert.equal(error.kind, "ceiling", "precondition: the redirected load held the wait to its ceiling");
    assert.equal(error.message, "The wait for the page at https://guide.test/listings to load reached its 30 second limit; the page's last activity was 25 " +
      "seconds earlier, at https://guide.test/sign-in.", "naming the address the page went to");
  });

  test("a navigation request that fails ends loading, and the stall window runs from the failure", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const navigation = navigationOf(fake);
    const wait = start(fake, clock);

    fake.emit("request", navigation);
    await advance(clock, 5000);
    fake.emit("requestfailed", navigation);
    await advance(clock, STALL_MS - 1);

    assert.equal(wait.outcome().kind, "pending", "the window runs from the failure");

    await advance(clock, 1);

    assert.equal((rejectionOf(wait.outcome()) as PageWaitError).elapsedMs, 5000 + STALL_MS, "and the page stalls once it runs out");
  });

  test("a navigation answered with No Content or Reset Content ends loading, while one answered in full keeps it", async () => {

    for(const status of [ 204, 205 ]) {

      const clock = new TestClock();
      const fake = makeFakePage();
      const navigation = navigationOf(fake);
      const wait = start(fake, clock);

      fake.emit("request", navigation);
      // eslint-disable-next-line no-await-in-loop -- Each status runs its own wait to its end.
      await advance(clock, 3000);
      fake.emit("response", responseTo(navigation, status));
      // eslint-disable-next-line no-await-in-loop -- Each status runs its own wait to its end.
      await advance(clock, STALL_MS);

      assert.equal((rejectionOf(wait.outcome()) as PageWaitError).elapsedMs, 3000 + STALL_MS, "a " + String(status) + " answer ends loading where it lands");
    }

    const clock = new TestClock();
    const fake = makeFakePage();
    const navigation = navigationOf(fake);
    const wait = start(fake, clock);

    fake.emit("request", navigation);
    fake.emit("response", responseTo(navigation, 200));
    await advance(clock, STALL_MS * 2);

    assert.equal(wait.outcome().kind, "pending", "a document answered in full is still loading until its load event");
  });

  test("the caller's signal ends the wait with its reason, and a signal already aborted ends it before readiness is asked", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const controller = new AbortController();
    const reason = new Error("The stream was terminated.");
    const wait = start(fake, clock, { signal: controller.signal });

    controller.abort(reason);
    await immediate();

    assert.equal(rejectionOf(wait.outcome()), reason, "the wait ends with the signal's own reason");
    assertTornDown(fake, clock, "the caller's abort");

    const early = start(fake, clock, { signal: AbortSignal.abort(reason) });

    await immediate();

    assert.equal(rejectionOf(early.outcome()), reason, "an aborted signal ends the wait at once");
    assert.equal(early.slices.length, 0, "before its readiness is asked, so a load never navigates");
    assertTornDown(fake, clock, "an aborted start");
  });

  test("a page that closes ends the wait with an error the closed-session check reads", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock);

    fake.emit("close");
    await immediate();

    const error = rejectionOf(wait.outcome());

    assert.ok(isSessionClosedError(error), "the close reads as a closed session, which the retry ladder passes through unretried");
    assert.ok(!isPageWaitError(error), "and as no give-up");
    assertTornDown(fake, clock, "a close");
  });

  test("a ceiling past the protocol limit runs readiness in slices, asking again with a fresh signal each time a slice ends", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const slices: PageWaitSlice[] = [];

    // A readiness shaped like a Puppeteer wait with its timer off: it ends only when its slice's signal aborts.
    const wait = track(waitForPage({ ceilingMs: 120000, clock, describe: DESCRIBE, page: fake.page, ready: async (slice: PageWaitSlice): Promise<never> => {

      slices.push(slice);

      const ended = Promise.withResolvers<never>();

      slice.signal.addEventListener("abort", () => { ended.reject(slice.signal.reason); }, { once: true });

      return ended.promise;
    }, stallMs: STALL_MS, startsNavigation: true }));

    fake.emit("request", navigationOf(fake));
    await advance(clock, PAGE_WAIT_LIMIT_MS);

    assert.equal(slices.length, 2, "the first slice ended at the protocol limit and the readiness was asked again");
    assert.equal(slices[0]?.signal.aborted, true, "the ended slice's signal aborted");
    assert.equal(slices[1]?.signal.aborted, false, "and the next slice runs on a fresh one");
    assert.deepEqual(slices.map((slice) => slice.timeoutMs), [ PAGE_WAIT_LIMIT_MS, PAGE_WAIT_LIMIT_MS ], "each slice at most the limit long");

    await advance(clock, PAGE_WAIT_LIMIT_MS);

    assert.deepEqual(slices.map((slice) => slice.timeoutMs), [ PAGE_WAIT_LIMIT_MS, PAGE_WAIT_LIMIT_MS, 20000 ], "the last slice runs to the ceiling");

    await advance(clock, 20000);

    assert.equal((rejectionOf(wait()) as PageWaitError).kind, "ceiling", "and the ceiling ends the wait, never a slice");
    assertTornDown(fake, clock, "sliced readiness");

    // A ceiling inside the limit takes one call, which is how a load's goto is raced whole.
    const whole = start(fake, clock, { ceilingMs: PAGE_WAIT_LIMIT_MS });

    fake.emit("request", navigationOf(fake));
    await advance(clock, PAGE_WAIT_LIMIT_MS);

    assert.equal(whole.slices.length, 1, "a ceiling inside the limit asks its readiness once");
    assert.equal((rejectionOf(whole.outcome()) as PageWaitError).kind, "ceiling", "and its ceiling ends it");
  });

  test("a readiness rejection that is not its slice's end propagates unchanged", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const failure = new Error("Waiting failed");
    const wait = start(fake, clock, { ceilingMs: 120000 });

    wait.answer.reject(failure);
    await immediate();

    assert.equal(rejectionOf(wait.outcome()), failure, "the readiness's own rejection is the wait's");
    assert.equal(wait.slices.length, 1, "and the readiness is not asked again");
    assertTornDown(fake, clock, "a failed readiness");
  });

  test("a wait that did not start the navigation reads the document's readiness once, and a document still loading holds it to its load", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock, { ceilingMs: 60000, startsNavigation: false });

    assert.equal(fake.evaluations.length, 1, "one read of the document's readiness");

    fake.evaluations[0]?.resolve("interactive");
    await immediate();
    await advance(clock, STALL_MS * 2);

    assert.equal(wait.outcome().kind, "pending", "a document the page is still loading holds the wait");

    fake.emit("load");
    await advance(clock, STALL_MS);

    assert.equal((rejectionOf(wait.outcome()) as PageWaitError).elapsedMs, STALL_MS * 3, "and its load ends loading, the window running from there");
  });

  test("a navigation event outranks the read's answer, and a read that fails throws nothing and changes nothing", async () => {

    const clock = new TestClock();
    const fake = makeFakePage();
    const wait = start(fake, clock, { startsNavigation: false });

    // The page finished loading while the read was out, so the read's answer describes a document state the load has already ended.
    fake.emit("load");
    fake.evaluations[0]?.resolve("loading");
    await immediate();
    await advance(clock, STALL_MS);

    assert.equal((rejectionOf(wait.outcome()) as PageWaitError).kind, "stalled", "the load, which spoke first, decides");

    const failing = makeFakePage();
    const failed = start(failing, clock, { startsNavigation: false });

    failing.emit("request", navigationOf(failing));
    failing.evaluations[0]?.reject(new Error("Execution context was destroyed."));
    await advance(clock, STALL_MS * 2);

    assert.equal(failed.outcome().kind, "pending", "the failed read neither ends the wait nor ends the loading the navigation started");
  });

  test("a wait that starts the navigation itself reads nothing of the document", () => {

    const clock = new TestClock();
    const fake = makeFakePage();

    start(fake, clock);

    assert.equal(fake.evaluations.length, 0, "the navigation's own request marks the page loading, so no read is made");
  });

  test("a read still out when the wait ends is ended with it and raises nothing", async () => {

    const restore = assertNoUnhandledRejections();

    try {

      const clock = new TestClock();
      const fake = makeFakePage();
      const wait = start(fake, clock, { startsNavigation: false });

      await advance(clock, STALL_MS);

      assert.equal((rejectionOf(wait.outcome()) as PageWaitError).kind, "stalled", "precondition: the wait gave up with its read still out");

      await immediate();
    } finally {

      restore();
    }
  });

  test("leaves no listener or timer behind on any exit", async () => {

    const exits: Record<string, (fake: FakePage, clock: TestClock, wait: StartedWait, controller: AbortController) => Promise<void>> = {

      abort: async (_fake, _clock, _wait, controller) => { controller.abort(); await immediate(); },
      ceiling: async (fake, clock) => { fake.emit("request", navigationOf(fake)); await advance(clock, CEILING_MS); },
      close: async (fake) => { fake.emit("close"); await immediate(); },
      ready: async (_fake, _clock, wait) => { wait.answer.resolve("ready"); await immediate(); },
      rejection: async (_fake, _clock, wait) => { wait.answer.reject(new Error("Waiting failed")); await immediate(); },
      stall: async (_fake, clock) => { await advance(clock, STALL_MS); }
    };

    for(const [ label, exit ] of Object.entries(exits)) {

      const clock = new TestClock();
      const fake = makeFakePage();
      const controller = new AbortController();
      const wait = start(fake, clock, { signal: controller.signal, startsNavigation: false });

      // eslint-disable-next-line no-await-in-loop -- Each exit runs its own wait to its end.
      await exit(fake, clock, wait, controller);

      assert.notEqual(wait.outcome().kind, "pending", "precondition: the wait ended on " + label);
      assertTornDown(fake, clock, label);
    }
  });
});

describe("PageWaitError", () => {

  test("reads as no capture fault and no time limit of PrismCast's own, whichever window ran out", () => {

    // The capture classification reads PrismCast's own time limits by their type, so a give-up that was one would be answered as a capture fault, while a page
    // that stopped making progress is the site's failure.
    for(const kind of [ "ceiling", "stalled" ] as const) {

      for(const lastActivity of [ null, { ageMs: 400, url: "https://cdn.test/app.js" } ]) {

        const error = new PageWaitError({ describe: DESCRIBE, elapsedMs: 12000, kind, lastActivity, windowMs: 11000 });

        assert.ok(!isCaptureInfrastructureError(error), "a " + kind + " give-up is no capture fault");
        assert.ok(!(error instanceof TimeLimitError), "and no time limit of PrismCast's own");
        assert.ok(error.message.includes(DESCRIBE), "while naming what was awaited");
      }
    }
  });
});

describe("isPageGiveUp", () => {

  test("reads a wait's give-up, the page wait's or a Puppeteer wait's timeout, as itself or one cause down, and no other failure", () => {

    // The navigate step and a reload read the same give-ups here: one a wait raised, or one a route's own lapse carries, while a failure that only names a time
    // limit, a closed page, or a give-up buried deeper than the route's own cause is none.
    const giveUp = new PageWaitError({ describe: DESCRIBE, elapsedMs: 11000, kind: "stalled", lastActivity: null, windowMs: 11000 });
    const timeout = Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" });

    assert.ok(isPageGiveUp(giveUp), "the page wait's give-up");
    assert.ok(isPageGiveUp(timeout), "a Puppeteer wait's timeout");
    assert.ok(isPageGiveUp(new Error("The route did not land.", { cause: giveUp })), "a route's lapse carrying the page wait's give-up");
    assert.ok(isPageGiveUp(new Error("The route did not land.", { cause: timeout })), "a route's lapse carrying a Puppeteer wait's timeout");
    assert.ok(!isPageGiveUp(new Error("Outer.", { cause: new Error("Inner.", { cause: giveUp }) })), "but no give-up two causes down");
    assert.ok(!isPageGiveUp(new TimeLimitError("The page did not finish loading within 10 seconds.")), "nor a time limit of PrismCast's own");
    assert.ok(!isPageGiveUp(new Error("Protocol error (Page.navigate): Target closed.")), "nor a closed page");
    assert.ok(!isPageGiveUp(undefined), "nor no error at all");
  });
});
