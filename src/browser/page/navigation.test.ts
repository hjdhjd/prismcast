/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * navigation.test.ts: Unit tests for the document-load primitives. Every load and reload issues its navigation once, with Puppeteer's own timer just past the
 * load's ceiling, and waits through the page wait, which holds while the page makes progress and gives up only when the page stalls or the ceiling arrives,
 * before that timer can. What the rows guard is where each readiness ends: the load event; the main frame's own DOMContentLoaded once this navigation has
 * committed, never a goto's lifecycle wait, which also waits on every child frame; and that followed by one bounded network settle, which goes on past a busy
 * network with a warning.
 *
 * The give-ups are what the rows guard most closely. The retry ladder the tune path runs these loads under reads a give-up's type to choose between a fresh
 * attempt and the end of its step, so a load that stopped throwing on a give-up would hand channel selection a page that never loaded, and a settle that
 * started throwing on a busy network would fail a page that rendered its player.
 *
 * The rows that move time hand the load a test clock of the library's and the page double the same clock, so the page wait's windows, which it measures as
 * differences of the clock's monotonic readings, and the double's settle run on one timeline the row advances.
 */

import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS, documentReloadCeilingMs, loadDocument, reloadDocument } from "./navigation.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { assertNoUnhandledRejections, makeDocumentResponse, makeFakePage, makePageRequest, nthOf } from "../../testing.helpers.ts";
import { formatProseDuration, subscribeToLogs } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { FakePage } from "../../testing.helpers.ts";
import type { Nullable } from "../../types/index.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import type { PageWaitError } from "./pageWait.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { isPageWaitError } from "./pageWait.ts";

// The readinesses the rows drive, named once so a row reads as the readiness it is testing rather than as an object literal.
const LOAD_WAIT = { readiness: "load" } as const;
const PARSED_WAIT = { readiness: "domcontentloaded" } as const;
const SETTLE_WAIT = { readiness: "networkIdle" } as const;

// A Puppeteer timeout carries its identity in the error's name rather than in its message, which is what the settle's tolerance branches on.
const TIMEOUT_ERROR = Object.assign(new Error("Navigation timeout of 30000 ms exceeded"), { name: "TimeoutError" });

// The URL the rows load.
const PAGE_URL = "https://plain.test/watch";

/**
 * Moves the row's clock and lets every continuation the move released run.
 * @param clock - The row's clock.
 * @param ms - How far to move it.
 */
async function tick(clock: TestClock, ms: number): Promise<void> {

  clock.advance(ms);

  await settle();
}

/**
 * Lets every continuation already released run, without moving any clock.
 */
async function settle(): Promise<void> {

  await immediate();
  await immediate();
}

/**
 * Tracks a load's outcome, so a row can move the clock and read whether the load has settled without awaiting it.
 * @param load - The load.
 * @returns A reader answering "pending" while the load runs, "resolved" once it resolves, and its error once it rejects.
 */
function track(load: Promise<unknown>): () => unknown {

  let outcome: unknown = "pending";

  load.then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

  return (): unknown => outcome;
}

/**
 * Emits the main frame's navigation request on the page double, as the browser does once a goto or a reload is under way.
 * @param fake - The page double.
 */
function emitNavigation(fake: FakePage): void {

  fake.emit("request", makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url: PAGE_URL }));
}

/**
 * Commits the navigation and parses the main frame's document, as the browser does for a page whose document arrives.
 * @param fake - The page double.
 */
function parseMainDocument(fake: FakePage): void {

  fake.commitNavigation(PAGE_URL);
  fake.reportLifecycle("domcontentloaded");
}

/**
 * Builds a clock whose reading the row sets and whose timers never fire, so a load can reach its ceiling's last millisecond with no give-up arming there.
 * @returns The clock and the setter for its reading.
 */
function makeStillClock(): { clock: Clock; setNow: (ms: number) => void } {

  let now = 0;

  const clock = {

    delay: async (): Promise<void> => { /* The loads never sleep. */ },
    monotonic: (): number => now,
    now: (): number => now,
    schedule: (): Disposable => ({ [Symbol.dispose]: (): void => { /* Nothing was armed. */ } })
  } as unknown as Clock;

  return { clock, setNow: (ms: number): void => { now = ms; } };
}

// Every warn line emitted during a row, captured off the same emitter the web UI's log stream reads.
let warnings: string[] = [];
let unsubscribe: Nullable<() => void> = null;

beforeEach(() => {

  warnings = [];
  unsubscribe = subscribeToLogs((entry) => {

    if(entry.level === "warn") {

      warnings.push(entry.message);
    }
  });
});

afterEach(() => {

  unsubscribe?.();
  unsubscribe = null;
});

describe("loadDocument - the load event", () => {

  test("issues the navigation once with Puppeteer's own timer past the ceiling, and resolves once the page has loaded", async () => {

    // The page wait, never Puppeteer's own timer, decides how long the load may take, so the goto's timer runs past the ceiling and it carries no other wait
    // option.
    const fake = makeFakePage({ onGoto: (call) => { call.resolve(makeDocumentResponse(200)); } });

    await loadDocument(fake.page, PAGE_URL, LOAD_WAIT);

    assert.equal(fake.navigations.length, 1, "one navigation was issued");
    assert.deepEqual(fake.navigations[0]?.args, [ PAGE_URL, { timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS } ],
      "with the URL and the timer past the default ceiling");
    assert.equal(fake.networkIdleWaits.length, 0, "with no settle after it");
    assert.equal(fake.listeners.length, 0, "and the wait left nothing on the page");
  });

  test("propagates a failure of the navigation unchanged", async () => {

    // A timeout-named error is a failure on this path like any other, since the load tolerates nothing of Puppeteer's.
    const fake = makeFakePage({ onGoto: (call) => { call.reject(TIMEOUT_ERROR); } });

    await assert.rejects(loadDocument(fake.page, PAGE_URL, LOAD_WAIT), /Navigation timeout/, "the failure reaches the caller unchanged");

    assert.deepEqual(warnings, [], "and nothing is warned about");
  });

  test("a load still loading past the navigation timeout waits while it progresses, to its ceiling", async () => {

    const clock = new TestClock();
    const fake = makeFakePage({ clock });
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...LOAD_WAIT, clock }));

    emitNavigation(fake);
    await tick(clock, CONFIG.streaming.navigationTimeout + 1500);

    assert.equal(outcome(), "pending", "a page loading its document past the navigation timeout is still waited on");

    await tick(clock, DOCUMENT_LOAD_CEILING_MS - CONFIG.streaming.navigationTimeout - 1501);

    assert.equal(outcome(), "pending", "up to its ceiling");

    await tick(clock, 1);

    assert.equal((outcome() as PageWaitError).kind, "ceiling", "where the ceiling a load with no budget inherits gives up on it");
    assert.equal(fake.navigations.length, 1, "on the one navigation it issued");
  });

  test("a load whose navigation never shows gives up as stalled at the video timeout", async () => {

    const clock = new TestClock();
    const fake = makeFakePage({ clock });
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...LOAD_WAIT, clock }));

    await tick(clock, CONFIG.streaming.videoTimeout - 1);

    assert.equal(outcome(), "pending", "the stall window binds until the navigation's request shows");

    await tick(clock, 1);

    assert.equal((outcome() as PageWaitError).kind, "stalled", "and a load whose request never shows stalls once it runs out");
  });

  test("a load gives up at the ceiling its caller hands it, held at or under the page wait limit", async () => {

    const clock = new TestClock();
    const handed = makeFakePage({ clock });
    const handedOutcome = track(loadDocument(handed.page, PAGE_URL, { ...LOAD_WAIT, ceilingMs: 12000, clock }));

    emitNavigation(handed);
    await tick(clock, 12000);

    assert.equal((handedOutcome() as PageWaitError).kind, "ceiling", "a handed ceiling is where the load gives up");

    const capped = makeFakePage({ clock });
    const cappedOutcome = track(loadDocument(capped.page, PAGE_URL, { ...LOAD_WAIT, ceilingMs: PAGE_WAIT_LIMIT_MS * 2, clock }));

    emitNavigation(capped);
    await tick(clock, PAGE_WAIT_LIMIT_MS - 1);

    assert.equal(cappedOutcome(), "pending", "precondition: the capped load is still waited on");

    await tick(clock, 1);

    assert.equal((cappedOutcome() as PageWaitError).kind, "ceiling", "a ceiling past the limit gives up at the limit, short of the protocol timeout");
    assert.equal(capped.navigations.length, 1, "on one navigation, raced whole");
  });

  test("hands a goto that never settles Puppeteer's own timer past the ceiling, the page wait still giving the load up at the ceiling", async () => {

    // Puppeteer releases a navigation's lifecycle watcher only once the navigation settles, and this double's goto never does, as on a page that never fires
    // load. The goto's own timer lets Puppeteer settle it, and running past the ceiling it never decides the give-up, held ceiling or handed one.
    const clock = new TestClock();
    const handed = makeFakePage({ clock });
    const handedOutcome = track(loadDocument(handed.page, PAGE_URL, { ...LOAD_WAIT, ceilingMs: 12000, clock }));

    emitNavigation(handed);
    await tick(clock, 12000);

    const handedTimeout = (nthOf(handed.navigations, 0, "handed goto").args[1] as { timeout: number }).timeout;
    const handedGiveUp = handedOutcome();

    assert.ok(handedTimeout > 12000, "the goto's own timer runs past the load's ceiling");
    assert.equal(handedTimeout, 12000 + NAVIGATION_RELEASE_MARGIN_MS, "by the release margin");
    assert.ok(isPageWaitError(handedGiveUp) && (handedGiveUp.kind === "ceiling") && (handedGiveUp.elapsedMs === 12000),
      "and the load gives up at its ceiling with the page wait's own give-up");

    const capped = makeFakePage({ clock });

    void track(loadDocument(capped.page, PAGE_URL, { ...LOAD_WAIT, ceilingMs: PAGE_WAIT_LIMIT_MS * 2, clock }));
    await settle();

    assert.equal((nthOf(capped.navigations, 0, "capped goto").args[1] as { timeout: number }).timeout, PAGE_WAIT_LIMIT_MS + NAVIGATION_RELEASE_MARGIN_MS,
      "a ceiling held at the page wait limit sets the goto's timer past the limit it is held to");

    await tick(clock, PAGE_WAIT_LIMIT_MS);
  });

  test("a goto that fails after its wait gave up raises nothing", async () => {

    const restore = assertNoUnhandledRejections();

    try {

      const clock = new TestClock();
      const abandoned = makeFakePage({ clock });
      const outcome = track(loadDocument(abandoned.page, PAGE_URL, { ...LOAD_WAIT, clock }));

      await tick(clock, CONFIG.streaming.videoTimeout);

      assert.equal((outcome() as PageWaitError).kind, "stalled", "precondition: the load gave up with its goto still out");

      nthOf(abandoned.navigations, 0, "abandoned goto").reject(new Error("net::ERR_ABORTED"));

      await settle();
    } finally {

      restore();
    }
  });

  test("runs its waits on the clock it is handed", async () => {

    // The tune's own clock reaches a load through its budget, so a load the tune bounds is bounded on the tune's timeline.
    const clock = new TestClock();
    const fake = makeFakePage();
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...LOAD_WAIT, ceilingMs: 12000, clock }));

    emitNavigation(fake);

    assert.ok(clock.requested.includes(12000), "the ceiling is armed on the handed clock");

    clock.advance(12000);
    await settle();

    assert.equal((outcome() as PageWaitError).kind, "ceiling", "and gives up when that clock reaches it");
    assert.equal(clock.pending, 0, "leaving no timer on it");
  });
});

describe("loadDocument - the main frame's DOMContentLoaded", () => {

  test("ends at the main frame's own DOMContentLoaded while a child frame withholds its own", async () => {

    // A goto's lifecycle wait also waits on every child frame that has started loading, and one of Hulu's hub frames never reports DOMContentLoaded, so a load
    // that waited on the goto would hold to its ceiling. The double holds every goto whose wait names an event a frame has not reported, as Puppeteer does.
    const fake = makeFakePage({ childFrames: 1 });
    const outcome = track(loadDocument(fake.page, PAGE_URL, PARSED_WAIT));

    parseMainDocument(fake);
    await settle();

    assert.equal(outcome(), "resolved", "the load ends at the main frame's event");
    assert.deepEqual(fake.navigations[0]?.args, [ PAGE_URL, { timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS } ],
      "after one goto, its Puppeteer timer past the ceiling");
    assert.equal(fake.listeners.length, 0, "and every listener it added has left");
  });

  test("counts a DOMContentLoaded only once this navigation has committed", async () => {

    // The previous document can still fire its own DOMContentLoaded while the navigation is in flight, and a same-document route raises the main frame's
    // frame-navigated with no navigation request; neither has committed this navigation.
    const fake = makeFakePage();
    const outcome = track(loadDocument(fake.page, PAGE_URL, PARSED_WAIT));

    fake.reportLifecycle("domcontentloaded");
    fake.emit("framenavigated", fake.page.mainFrame());
    fake.reportLifecycle("domcontentloaded");
    await settle();

    assert.equal(outcome(), "pending", "a DOMContentLoaded before the navigation commits ends nothing");

    parseMainDocument(fake);
    await settle();

    assert.equal(outcome(), "resolved", "and the first one after the commit ends the load");
  });

  test("waits for the commit again when the main frame requests another navigation while its document parses", async () => {

    // A script redirect in the committed document requests a second main-frame navigation before that document reaches DOMContentLoaded, so its event says
    // nothing about the page the load ends on; the redirect's own commit and DOMContentLoaded do.
    const redirectUrl = "https://plain.test/redirected";
    const fake = makeFakePage();
    const outcome = track(loadDocument(fake.page, PAGE_URL, PARSED_WAIT));

    fake.commitNavigation(PAGE_URL);
    fake.emit("request", makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url: redirectUrl }));
    fake.reportLifecycle("domcontentloaded");
    await settle();

    assert.equal(outcome(), "pending", "the redirecting document's DOMContentLoaded ends nothing once the main frame requested the redirect");

    fake.commitNavigation(redirectUrl);
    fake.reportLifecycle("domcontentloaded");
    await settle();

    assert.equal(outcome(), "resolved", "and the redirect's own DOMContentLoaded, after its commit, ends the load");
  });

  test("ends at the load event when the page reaches it first", async () => {

    // The goto resolves at the load event, which a page only fires once its document has parsed, so its resolution ends the readiness as well.
    const fake = makeFakePage({ onGoto: (call) => { call.resolve(null); } });

    await loadDocument(fake.page, PAGE_URL, PARSED_WAIT);

    assert.equal(fake.listeners.length, 0, "the load ended on the goto's resolution, leaving nothing on the page");
  });

  test("propagates a navigation that fails before its document parses", async () => {

    const fake = makeFakePage({ onGoto: (call) => { call.reject(new Error("net::ERR_NAME_NOT_RESOLVED")); } });

    await assert.rejects(loadDocument(fake.page, PAGE_URL, SETTLE_WAIT), /ERR_NAME_NOT_RESOLVED/, "the failure reaches the caller unchanged");

    assert.equal(fake.networkIdleWaits.length, 0, "with no settle after it");
    assert.deepEqual(warnings, [], "and nothing warned");
  });

  test("a goto that fails after the document parsed raises nothing", async () => {

    const restore = assertNoUnhandledRejections();

    try {

      const fake = makeFakePage();
      const outcome = track(loadDocument(fake.page, PAGE_URL, PARSED_WAIT));

      parseMainDocument(fake);
      await settle();

      assert.equal(outcome(), "resolved", "precondition: the load ended at the main frame's event with its goto still out");

      nthOf(fake.navigations, 0, "abandoned goto").reject(new Error("net::ERR_ABORTED"));

      await settle();
    } finally {

      restore();
    }
  });

  test("takes its listeners off the page when its wait gives up", async () => {

    const clock = new TestClock();
    const fake = makeFakePage({ clock });
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...PARSED_WAIT, clock }));

    await tick(clock, CONFIG.streaming.videoTimeout);

    assert.equal((outcome() as PageWaitError).kind, "stalled", "precondition: a navigation that never showed stalled");
    assert.equal(fake.listeners.length, 0, "and the readiness's listeners left with the wait's");
  });
});

describe("loadDocument - the network settle", () => {

  test("settles the network once the document has parsed, at two requests in flight for 500 ms under the navigation timeout", async () => {

    const fake = makeFakePage({ onWaitForNetworkIdle: (call) => { call.resolve(undefined); } });
    const outcome = track(loadDocument(fake.page, PAGE_URL, SETTLE_WAIT));

    await settle();

    assert.equal(fake.networkIdleWaits.length, 0, "no settle runs before the document parses");

    parseMainDocument(fake);
    await settle();

    assert.equal(outcome(), "resolved", "the load returns once the network settles");
    assert.deepEqual(fake.networkIdleWaits.map((call) => call.args), [[{ concurrency: 2, idleTime: 500, timeout: CONFIG.streaming.navigationTimeout }]],
      "after one settle, bounded at the navigation timeout");
    assert.deepEqual(warnings, [], "and a settled network says nothing");
  });

  test("goes on past a network that never quiets, warning once when the settle lapses, inside the load's ceiling", async () => {

    // The double's settle lapses at its own timeout, as Puppeteer's does. The page parses 2 seconds in and keeps its connections busy from there.
    const clock = new TestClock();
    const fake = makeFakePage({ clock });
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...SETTLE_WAIT, clock }));

    await tick(clock, 2000);
    parseMainDocument(fake);
    await settle();
    await tick(clock, CONFIG.streaming.navigationTimeout - 1);

    assert.equal(outcome(), "pending", "the settle holds the load until its bound");

    await tick(clock, 1);

    assert.equal(outcome(), "resolved", "and the load returns when the bound lapses, 12 seconds in, inside its 30 second ceiling");
    assert.deepEqual(warnings, ["The network on the page at " + PAGE_URL + " did not settle within " + formatProseDuration(CONFIG.streaming.navigationTimeout) +
      ", so the load continues with the page as it stands."], "with one warning naming the page and the window");
  });

  test("bounds the settle at what is left of the ceiling and at the stall window when either is shorter", async (t) => {

    const clock = new TestClock();
    const remainder = makeFakePage({ clock });
    const remainderOutcome = track(loadDocument(remainder.page, PAGE_URL, { ...SETTLE_WAIT, ceilingMs: 12000, clock }));

    await tick(clock, 9000);
    parseMainDocument(remainder);
    await settle();

    assert.equal((nthOf(remainder.networkIdleWaits, 0, "remainder settle").args[0] as { timeout: number }).timeout, 2500,
      "a settle started 9 seconds into a 12 second ceiling is bounded at the 3 seconds left, less one quiet window");

    await tick(clock, 2499);

    assert.equal(remainderOutcome(), "pending", "the settle holds the load to its bound");

    await tick(clock, 1);

    assert.equal(remainderOutcome(), "resolved", "and the load returns there, its settle lapsed one quiet window inside its ceiling");

    const videoTimeout = CONFIG.streaming.videoTimeout;

    CONFIG.streaming.videoTimeout = CONFIG.streaming.navigationTimeout - 2000;
    t.after(() => { CONFIG.streaming.videoTimeout = videoTimeout; });

    const stall = makeFakePage({ clock, onWaitForNetworkIdle: (call) => { call.resolve(undefined); } });
    const stallOutcome = track(loadDocument(stall.page, PAGE_URL, { ...SETTLE_WAIT, clock }));

    parseMainDocument(stall);
    await settle();

    assert.equal((nthOf(stall.networkIdleWaits, 0, "stall settle").args[0] as { timeout: number }).timeout, CONFIG.streaming.videoTimeout,
      "a stall window shorter than the navigation timeout bounds the settle");
    assert.equal(stallOutcome(), "resolved", "and the load returns once that settle answers");
  });

  /* What is left of the ceiling is a difference of the clock's monotonic readings, so a step of the time of day between the load's start and its document's
   * parse moves no part of the settle's bound: a document parsing 9 seconds into a 12 second ceiling settles under the 3 seconds left, less one quiet window, and
   * the load returns at that bound and not a millisecond before.
   */
  const settlesAcrossWallStep = async (stepMs: number): Promise<void> => {

    const clock = new TestClock();
    const fake = makeFakePage({ clock });
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...SETTLE_WAIT, ceilingMs: 12000, clock }));

    await tick(clock, 9000);
    clock.stepWall(stepMs);
    parseMainDocument(fake);
    await settle();

    assert.deepEqual(fake.networkIdleWaits.map((call) => (call.args[0] as { timeout: number }).timeout), [2500],
      "the settle is bounded at the 3 seconds left of the ceiling, less one quiet window");

    await tick(clock, 2499);

    assert.equal(outcome(), "pending", "the settle holds the load a millisecond short of its bound");

    await tick(clock, 1);

    assert.equal(outcome(), "resolved", "and the load returns at its bound");
  };

  test("bounds the settle at what is left of the ceiling when the time of day steps forward an hour", async () => {

    await settlesAcrossWallStep(3600000);
  });

  test("bounds the settle at what is left of the ceiling when the time of day steps back an hour", async () => {

    await settlesAcrossWallStep(-3600000);
  });

  test("skips the settle when no more than one quiet window is left of the ceiling", async () => {

    // Puppeteer reads a settle timeout of 0 as no timeout at all, and the settle's bound stops one quiet window short of the ceiling, so a document that
    // parses with only that window left goes on without one.
    const { clock, setNow } = makeStillClock();
    const fake = makeFakePage();
    const outcome = track(loadDocument(fake.page, PAGE_URL, { ...SETTLE_WAIT, ceilingMs: 12000, clock }));

    setNow(11500);
    parseMainDocument(fake);
    await settle();

    assert.equal(outcome(), "resolved", "the load returns");
    assert.equal(fake.networkIdleWaits.length, 0, "with no settle issued");
  });

  test("propagates a settle that fails other than by its bound", async () => {

    // The settle ends at the page's close by itself, as Puppeteer's raises it, and that failure is the load's.
    const fake = makeFakePage({ onWaitForNetworkIdle: (call) => { call.reject(new Error("Page closed!")); } });
    const outcome = track(loadDocument(fake.page, PAGE_URL, SETTLE_WAIT));

    parseMainDocument(fake);
    await settle();

    assert.match(String(outcome()), /Page closed!/, "the close reaches the caller");
    assert.deepEqual(warnings, [], "with no settle warning");
  });
});

describe("reloadDocument", () => {

  test("reloads once with Puppeteer's own timer past the ceiling, settling the network for a network-idle reload", async () => {

    const plain = makeFakePage({ onReload: (call) => { call.resolve(null); } });

    await reloadDocument(plain.page, LOAD_WAIT);

    assert.deepEqual(plain.reloads[0]?.args, [{ timeout: documentReloadCeilingMs() + NAVIGATION_RELEASE_MARGIN_MS, waitUntil: "load" }],
      "the reload is issued with its timer past the reload's ceiling");
    assert.equal(plain.reloads.length, 1, "once");

    const idle = makeFakePage({ onWaitForNetworkIdle: (call) => { call.resolve(undefined); } });
    const idleOutcome = track(reloadDocument(idle.page, SETTLE_WAIT));

    parseMainDocument(idle);
    await settle();

    assert.equal(idleOutcome(), "resolved", "a network-idle reload returns at its main frame's DOMContentLoaded and its settle");
    assert.equal(idle.networkIdleWaits.length, 1, "after one settle");
  });

  test("a reload that keeps loading gives up at the navigation timeout, the ceiling the first tune's forecast reads", async () => {

    const clock = new TestClock();
    const fake = makeFakePage({ clock });
    const outcome = track(reloadDocument(fake.page, { ...LOAD_WAIT, clock }));

    assert.equal(documentReloadCeilingMs(), CONFIG.streaming.navigationTimeout, "the reload's ceiling is the navigation timeout");

    emitNavigation(fake);
    await tick(clock, documentReloadCeilingMs() - 1);

    assert.equal(outcome(), "pending", "the loading reload is waited on up to that ceiling");

    await tick(clock, 1);

    assert.equal((outcome() as PageWaitError).kind, "ceiling", "where it gives up, leaving the caller to decide what a page that did not reload means");
    assert.deepEqual(warnings, [], "and it warns nothing itself");
  });

  test("propagates the reload's own failure", async () => {

    const failing = makeFakePage({ onReload: (call) => { call.reject(new Error("net::ERR_ABORTED")); } });

    await assert.rejects(reloadDocument(failing.page, SETTLE_WAIT), /ERR_ABORTED/, "the failure reaches the caller unchanged");
    assert.deepEqual(warnings, [], "with no warning");
  });
});
