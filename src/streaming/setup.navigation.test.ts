/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.navigation.test.ts: Setup-tier tests for the tune's navigate step and the native refresh's load. The navigate step runs one retry ladder inside one
 * deadline, the ladder's worst case, whatever route the page takes - the plain load, the network-idle load or a provider's own route - and what the rows guard
 * is how each attempt spends it: an attempt holds while its page makes progress and re-navigates only on a stall, a page still loading at its ceiling ends
 * the step, an attempt that would start past the deadline gives up at once without navigating, and a network-idle load ends at its main frame's
 * DOMContentLoaded and goes on past a network that never quiets. A step that runs out of time leaves with its own lapse naming its deadline, and every other
 * give-up, whichever route met it, leaves as a lapse stating the give-up alone, which names the limit its wait held, each a time limit the stream's failure
 * classification reads as a capture fault by its type. A stream stopped during an attempt or a backoff ends the step at the stop with its own reason,
 * unwarned, with no further attempt and nothing handed to the capture verdict. The failure line a tune logs states each cause behind its failure: the route
 * and the wait the route gave up on, or the load's own give-up. The refresh navigates once, under a ceiling of the navigation timeout, the allowance its
 * observer window is sized from.
 *
 * The establishment runs through the CreatePageWithCaptureDeps collaborators the sibling setup-tier suites use, so no Chrome and no CDP are involved past the
 * page double: the capture acquisition answers the capture stream double, and the page is the general page double, whose navigations the rows hold open and
 * whose request events the rows emit to stand in for a page loading. The step measures its deadline on the clock those collaborators carry, as a difference of
 * its monotonic readings, and runs its backoff and its loads there, so every tune row hands the collaborators and the page double one test clock of the
 * library's and moves it itself. The refresh's load is handed no clock and runs on the system clock, so its rows put the timers on the runner's mock timers,
 * whose timer ends that load at its ceiling.
 */
import type { Browser, NewDocumentScriptEvaluation, Page } from "puppeteer-core";
import { FakeCdpSession, FakeConnection, makeCaptureStreamDouble, makeDocumentResponse, makeFakePage, makePageRequest, nthOf } from "../testing.helpers.ts";
import type { FakePage, FakePageOptions, PendingPageCall } from "../testing.helpers.ts";
import type { HlsPlaylistObserver, HlsPlaylistObserverOptions } from "../browser/hlsPlaylistObserver.ts";
import { LOG, TimeLimitError, formatProseDuration } from "../utils/index.ts";
import type { PixelSize, TuneResult } from "../types/index.ts";
import { createPageWithCapture, reestablishChannelManifest, setupStream } from "./setup.ts";
import { describe, test } from "node:test";
import { CONFIG } from "../config/index.ts";
import type { CaptureStream } from "../browser/tabCapture.ts";
import type { CreatePageWithCaptureDeps } from "./setup.ts";
import { FINALIZE_SETTLE_DELAY } from "../browser/manifestInterceptor.ts";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../browser/navigation.ts";
import { PAGE_WAIT_LIMIT_MS } from "../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { format } from "node:util";
import { setImmediate as immediate } from "node:timers/promises";
import { isCaptureInfrastructureError } from "./recovery.ts";
import { isPageWaitError } from "../browser/pageWait.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { registerStreamController } from "./registry.helpers.ts";

// The URL every row's tune loads. Its profile is the row's own, so nothing about the domain decides the route.
const TUNE_URL = "https://navigate.test/watch";

// The capture surface every establishment is handed and the surface stub answers with. No row reads it; the options require one.
const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The Live TV hub a Hulu tune enters through and its Live link, declared here because the module keeps them private: the route rows observe which URL was loaded
// and which element was waited for rather than which constant produced it.
const HULU_LIVE_TV_HUB_URL = "https://www.hulu.com/hub/live-tv";
const HULU_LIVE_LINK = "a[href=\"/live\"]";

/* What the page answers for a row driving Hulu's route: every load and its settle, the Live link's wait, the pointer chain's reads and click, and the profile
 * screen's read, which finds no screen. The frame wait the route arms before its click never lands, so the route's page wait gives up on it and the route
 * names its own give-up.
 */
const ROUTED_PAGE: FakePageOptions = {

  onElementEvaluate: (call) => { call.resolve(undefined); },
  onEvaluate: (call) => {

    const answers: Record<string, unknown> = { isSelectorAtPoint: true, locateSelectorCoordinate: { x: 640, y: 40 }, readProfilePickerOverlay: { present: false } };
    const name = (call.args[0] as { name?: string }).name ?? "";

    if(name in answers) {

      call.resolve(answers[name]);

      return;
    }

    call.reject(new Error("The route evaluated a page function this double does not answer."));
  },
  onGoto: (call) => { call.resolve(makeDocumentResponse(200)); },
  onMouseClick: (call) => { call.resolve(undefined); },
  onWaitForFunction: (call) => { call.resolve(true); },
  onWaitForNetworkIdle: (call) => { call.resolve(undefined); },
  onWaitForSelector: (call) => { call.resolve({}); }
};

/**
 * Builds the page a row's tune runs on: the page double, with the members the establishment touches ahead of its navigation answered, and with its document
 * loads held open for the row to drive. Closing it raises the page's close event, as a closed page does, which ends every wait still running on it.
 * @param fake - The page double.
 * @returns The page.
 */
function tunePage(fake: FakePage): Page {

  return Object.assign(Object.create(fake.page) as object, {

    close: async (): Promise<void> => {

      fake.setClosed(true);
      fake.emit("close");
    },
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a double. */ }
  }) as unknown as Page;
}

/**
 * Builds the page double a row drives, its new-document scripts answered so the establishment's install reaches the navigation.
 * @param options - What else the row's page answers.
 * @returns The page double.
 */
function makeTuneDouble(options: FakePageOptions = {}): FakePage {

  return makeFakePage({ cdpSession: new FakeCdpSession(new FakeConnection()), onEvaluateOnNewDocument: (call) => { call.resolve({ identifier: "script" }); },
    ...options });
}

/**
 * Builds the establishment's collaborators around the row's page and clock.
 * @param page - The page the tab open hands back.
 * @param clock - The row's clock, which the navigate step runs on.
 * @param verdicts - Where each failure handed to the capture verdict is recorded, for the rows that read which failures were handed on.
 * @returns The collaborators.
 */
function makeDeps(page: Page, clock: TestClock, verdicts: unknown[] = []): CreatePageWithCaptureDeps {

  return {

    acquireCaptureStream: async (): Promise<CaptureStream> => makeCaptureStreamDouble(),
    awaitCaptureVerdict: async (error: unknown): Promise<null> => {

      verdicts.push(error);

      return null;
    },
    clock,
    emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
    getCurrentBrowser: async (): Promise<Browser> => ({ newPage: async (): Promise<Page> => page } as unknown as Browser),
    installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
    installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
    openSharedWindowTab: async (): Promise<Page> => page,
    reaffirmCaptureSurface: async (): Promise<void> => { /* A failing establishment never reaches the re-affirmation. */ },
    startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters on a failing establishment. */ },
    syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
  };
}

/**
 * Sets the ladder's settings for a row and puts them back when it ends.
 * @param t - The row's test context.
 * @param settings - The attempts, the navigation timeout, the backoff ceiling and the jitter the row runs under.
 */
function useLadder(t: TestContext, settings: { attempts: number; jitter: number; maxBackoff: number; navigationTimeout: number }): void {

  const saved = { attempts: CONFIG.streaming.maxNavigationRetries, jitter: CONFIG.recovery.backoffJitter, maxBackoff: CONFIG.recovery.maxBackoffDelay,
    navigationTimeout: CONFIG.streaming.navigationTimeout };
  const apply = (values: typeof settings): void => {

    CONFIG.recovery.backoffJitter = values.jitter;
    CONFIG.recovery.maxBackoffDelay = values.maxBackoff;
    CONFIG.streaming.maxNavigationRetries = values.attempts;
    CONFIG.streaming.navigationTimeout = values.navigationTimeout;
  };

  apply(settings);
  t.after(() => { apply(saved); });
}

/**
 * Tracks a promise's outcome, so a row can move the clock and read whether it has settled without awaiting it.
 * @param promise - The promise.
 * @returns A reader answering "pending" while it runs, "resolved" once it resolves, and its error once it rejects.
 */
function track(promise: Promise<unknown>): () => unknown {

  let outcome: unknown = "pending";

  promise.then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

  return (): unknown => outcome;
}

/**
 * Lets the establishment run on until the page double has received the given number of navigations, without moving the clock.
 * @param fake - The page double.
 * @param count - The navigations to wait for.
 */
async function untilNavigations(fake: FakePage, count: number): Promise<void> {

  for(let turn = 0; (turn < 200) && (fake.navigations.length < count); turn++) {

    // eslint-disable-next-line no-await-in-loop -- Each turn lets the establishment run up to its next wait before the count is read again.
    await immediate();
  }

  assert.equal(fake.navigations.length, count, "precondition: the establishment reached its navigation");
}

/**
 * Lets the establishment run on until its outcome settles, without moving the clock.
 * @param outcome - The establishment's outcome reader.
 */
async function untilSettled(outcome: () => unknown): Promise<void> {

  for(let turn = 0; (turn < 200) && (outcome() === "pending"); turn++) {

    // eslint-disable-next-line no-await-in-loop -- Each turn lets the establishment run up to its next wait before the outcome is read again.
    await immediate();
  }

  assert.notEqual(outcome(), "pending", "precondition: the establishment settled");
}

/**
 * Moves the row's test clock and lets every continuation the move released run.
 * @param clock - The row's clock.
 * @param ms - How far to move it.
 */
async function tick(clock: TestClock, ms: number): Promise<void> {

  clock.advance(ms);

  await immediate();
  await immediate();
}

/**
 * Moves the runner's mock timers, which the refresh's load runs on, and lets every continuation the move released run.
 * @param t - The row's test context.
 * @param ms - How far to move them.
 */
async function tickMocked(t: TestContext, ms: number): Promise<void> {

  t.mock.timers.tick(ms);

  await immediate();
  await immediate();
}

/**
 * Emits the main frame's navigation request on the page double, as the browser does once a goto is under way.
 * @param fake - The page double.
 * @returns The request, for a row that fails it later.
 */
function emitNavigation(fake: FakePage): ReturnType<typeof makePageRequest> {

  const request = makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url: TUNE_URL });

  fake.emit("request", request);

  return request;
}

/**
 * Starts a tune's establishment on a fresh page double, its collaborators and its page double on the row's clock. The tune takes the guide path outright, so no
 * provider's direct-URL resolution runs ahead of the navigate step.
 * @param t - The row's test context.
 * @param clock - The row's clock, from zero.
 * @param profileOverrides - The profile the tune loads under, the plain load unless the row says otherwise.
 * @param pageOptions - What else the row's page answers.
 * @param signal - The stream's own signal, which a row stops the stream through, and which never aborts unless a row hands one in.
 * @returns The page double, the establishment's outcome reader, the failures it handed to the capture verdict and the warnings it logged.
 */
function startTune(t: TestContext, clock: TestClock, profileOverrides: Parameters<typeof makeProfile>[0] = {}, pageOptions: FakePageOptions = {},
  signal: AbortSignal = new AbortController().signal): { fake: FakePage; outcome: () => unknown; verdicts: readonly unknown[]; warnings: () => unknown[][] } {

  const warn = t.mock.method(LOG, "warn", () => { /* The attempts' warnings are read by the rows that measure them. */ });
  const fake = makeTuneDouble({ clock, ...pageOptions });
  const page = tunePage(fake);
  const verdicts: unknown[] = [];
  const establishing = createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile(profileOverrides),
    settings: makeStreamSettings(), signal, skipDirectUrl: true, skipManifestInterception: true, surface: SURFACE, url: TUNE_URL }, makeDeps(page, clock, verdicts));

  return { fake, outcome: track(establishing), verdicts, warnings: (): unknown[][] => warn.mock.calls.map((call) => call.arguments) };
}

describe("createPageWithCapture - the navigate step's deadline", () => {

  test("holds a plain-load attempt whose page keeps loading to the deadline, with no re-navigation at the navigation timeout", async (t) => {

    // Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline the one attempt may spend whole.
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock);

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tick(clock, 10001);

    assert.equal(fake.navigations.length, 1, "the loading page is not re-navigated at the navigation timeout");

    await tick(clock, 12998);

    assert.equal(outcome(), "pending", "and its attempt is held up to the deadline");

    await tick(clock, 1);

    assert.equal((outcome() as Error).message, "The page did not finish loading within 23 seconds.", "where the step gives up with its own lapse, naming its deadline");
    assert.equal(fake.navigations.length, 1, "after the one navigation, the deadline spent with no second attempt");
  });

  test("re-navigates a plain load whose page stalls, the next attempt bounded at what is left of the deadline", async (t) => {

    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome, warnings } = startTune(t, clock);

    await untilNavigations(fake, 1);
    await tick(clock, CONFIG.streaming.videoTimeout);

    assert.equal(warnings().length, 1, "the stall failed the first attempt, warned once");
    assert.ok(String(warnings()[0]?.[3]).startsWith("The page made no progress for"), "naming the page wait's give-up");

    await tick(clock, 1000);
    await untilNavigations(fake, 2);

    assert.equal(nthOf(fake.navigations, 1, "second navigation").at, CONFIG.streaming.videoTimeout + 1000, "the page was re-navigated after the backoff");

    emitNavigation(fake);
    await tick(clock, 23000 - (CONFIG.streaming.videoTimeout + 1000) - 1);

    assert.equal(outcome(), "pending", "the second attempt runs to the deadline");

    await tick(clock, 1);

    assert.equal((outcome() as Error).message, "The page did not finish loading within 23 seconds.", "and the step gives up there with its own lapse");
  });

  /* The step's deadline is a difference of the clock's monotonic readings, so a step of the time of day while its first attempt runs leaves what is left of the
   * deadline where it was. Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline. The first attempt's page stalls
   * at the video timeout, the second starts after the 1 second backoff with what is left, and the step lapses at the deadline and not a millisecond before.
   */
  const lapsesAcrossWallStep = async (t: TestContext, stepMs: number): Promise<void> => {

    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome, warnings } = startTune(t, clock);

    await untilNavigations(fake, 1);
    clock.stepWall(stepMs);
    await tick(clock, CONFIG.streaming.videoTimeout);

    assert.equal(warnings().length, 1, "the stall failed the first attempt, warned once, with the deadline still to run");

    await tick(clock, 1000);
    await untilNavigations(fake, 2);
    emitNavigation(fake);
    await tick(clock, 23000 - (CONFIG.streaming.videoTimeout + 1000) - 1);

    assert.equal(outcome(), "pending", "the second attempt runs a millisecond short of the deadline");

    await tick(clock, 1);

    assert.equal((outcome() as Error).message, "The page did not finish loading within 23 seconds.", "and the step gives up at the deadline with its own lapse");
  };

  test("lapses at its deadline when the time of day steps forward an hour", async (t) => {

    await lapsesAcrossWallStep(t, 3600000);
  });

  test("lapses at its deadline when the time of day steps back an hour", async (t) => {

    await lapsesAcrossWallStep(t, -3600000);
  });

  test("gives up at once on an attempt that would start past the deadline, without navigating, and leaves the ladder there", async (t) => {

    /* Three attempts at a 10 second timeout, a 3 second backoff ceiling and a second of jitter at its top: a 38 second deadline. The first attempt's page
     * loads until its navigation fails at 26.5 seconds and then stalls 11 seconds later, half a second short of the deadline, and the backoff that follows
     * carries the next attempt past it.
     */
    useLadder(t, { attempts: 3, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0.999);

    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock);

    await untilNavigations(fake, 1);

    const navigation = emitNavigation(fake);

    await tick(clock, 26500);
    fake.emit("requestfailed", navigation);
    await tick(clock, CONFIG.streaming.videoTimeout);

    assert.equal(outcome(), "pending", "precondition: the first attempt stalled short of the deadline and the backoff is running");

    // The first backoff is the ladder's one second seed plus the jitter at its top.
    await tick(clock, 1998);

    assert.equal(outcome(), "pending", "the backoff is still running");

    await tick(clock, 1);

    const error = outcome() as Error;
    const finishedAt = 26500 + CONFIG.streaming.videoTimeout + 1999;

    assert.equal(error.message, "The page did not finish loading within 38 seconds.", "the attempt past the deadline gave up at once with the step's own lapse");
    assert.ok((error instanceof TimeLimitError) && (error.cause === undefined), "a time limit of PrismCast's own stating no give-up, since no wait ran");
    assert.equal(fake.navigations.length, 1, "without navigating, and with no attempt after it");
    assert.ok((finishedAt - 38000) <= (CONFIG.recovery.maxBackoffDelay + CONFIG.recovery.backoffJitter), "overrunning the deadline by one backoff at most");
  });

  test("ends the step at a still-loading page's ceiling, the load's cap at the default ladder, on the one navigation", async (t) => {

    // The default ladder, four attempts at a 10 second timeout, a 3 second backoff ceiling and a second of jitter: a 52 second deadline, past the cap every
    // load's ceiling is held under, so the page wait's ceiling arrives with time left on the deadline.
    useLadder(t, { attempts: 4, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0.5);

    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock);

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tick(clock, PAGE_WAIT_LIMIT_MS - 1);

    assert.equal(outcome(), "pending", "the loading page is waited on up to the load's cap");

    await tick(clock, 1);

    const error = outcome() as Error;

    assert.equal(error.message, "The wait for the page at " + TUNE_URL + " to load reached its 50 second limit; the page's last activity was 50 seconds earlier.",
      "where the step gives up stating the page wait's ceiling alone, its last activity at the address the load requested");
    assert.ok(isPageWaitError(error.cause) && (error.cause.kind === "ceiling"), "carrying the page wait's ceiling as its cause");

    await tick(clock, 52000 - PAGE_WAIT_LIMIT_MS);

    assert.equal(fake.navigations.length, 1, "with no second navigation, through the end of the deadline");
  });

  test("gives the navigate lapse when an attempt's own bound lapses ahead of its page wait's ceiling", async (t) => {

    /* The attempt's bound is armed as the attempt starts and its page wait's ceiling only once the page is prepared, so at the same length the bound lapses
     * first. Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline under the load's cap, which the one attempt's
     * bound and its ceiling each take whole. The page never shows its navigation request, but a request every 5 seconds keeps the stall window from running out.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock);

    await untilNavigations(fake, 1);

    for(let at = 5000; at < 23000; at += 5000) {

      // eslint-disable-next-line no-await-in-loop -- Each request lands at its own moment on the clock.
      await tick(clock, 5000);
      fake.emit("request", makePageRequest({ frame: fake.page.mainFrame(), url: "https://navigate.test/beacon" }));
    }

    await tick(clock, 23000 - 20000);

    const error = outcome() as Error;

    assert.equal(error.message, "The page did not finish loading within 23 seconds.", "the step gives up with its own lapse, naming its deadline");
    assert.ok((error instanceof TimeLimitError) && (error.cause === undefined), "as it stands, rather than stating the page wait's give-up");
    assert.equal(fake.navigations.length, 1, "after the one navigation");
  });

  test("holds a network-idle attempt like a plain load, ending at its main frame's DOMContentLoaded and going on past a busy network", async (t) => {

    /* Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline. The page parses its document 12 seconds in, past the
     * navigation timeout, and its connections never quiet, so the load settles for what its bound allows, warns once, and the step completes on its one
     * navigation.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, warnings } = startTune(t, clock, { waitForNetworkIdle: true });

    await untilNavigations(fake, 1);
    fake.commitNavigation(TUNE_URL);
    await tick(clock, 12000);

    assert.equal(fake.navigations.length, 1, "the loading page is not re-navigated at the navigation timeout");
    assert.deepEqual(fake.navigations[0]?.args, [ TUNE_URL, { timeout: 23000 + NAVIGATION_RELEASE_MARGIN_MS } ],
      "its goto carrying Puppeteer's timer past the attempt's ceiling, the whole deadline");

    fake.reportLifecycle("domcontentloaded");
    await tick(clock, 0);

    assert.equal((nthOf(fake.networkIdleWaits, 0, "settle").args[0] as { timeout: number }).timeout, 10000,
      "the parsed page settles under the navigation timeout, the least of its bounds with 11 seconds of the deadline left");

    await tick(clock, 10000);

    assert.deepEqual(warnings().map((args) => args[0]), ["The network on the page at %s did not settle within %s, so the load continues with the page as it stands."],
      "the busy network warned once, and no attempt failed");
    assert.equal(fake.navigations.length, 1, "and the step completed on its one navigation");
  });

  test("goes on past a busy network when the attempt's bound and its load's ceiling are one length, the settle lapsing inside both", async (t) => {

    /* One attempt at a 10 second timeout: a 10 second deadline, which the attempt's bound and its load's ceiling each take whole, the bound armed first. The page
     * parses 2 seconds in and its connections never quiet, so the settle's lapse has to come before that shared moment for the step to go on.
     */
    useLadder(t, { attempts: 1, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome, warnings } = startTune(t, clock, { waitForNetworkIdle: true });

    await untilNavigations(fake, 1);
    fake.commitNavigation(TUNE_URL);
    await tick(clock, 2000);
    fake.reportLifecycle("domcontentloaded");
    await tick(clock, 0);

    assert.equal((nthOf(fake.networkIdleWaits, 0, "settle").args[0] as { timeout: number }).timeout, 7500,
      "the settle is bounded at the 8 seconds left of the ceiling, less one quiet window");

    // The clock moves to the settle's lapse and lets the step finish before it moves on to the deadline, as the event loop runs a timer's continuations
    // before the next timer.
    await tick(clock, 7500);

    assert.deepEqual(warnings().map((args) => args[0]), ["The network on the page at %s did not settle within %s, so the load continues with the page as it stands."],
      "the busy network warned once, and the attempt did not fail");

    await tick(clock, 500);

    assert.equal(outcome(), "pending", "the tune went on past the navigate step rather than lapsing at the deadline");
    assert.equal(fake.navigations.length, 1, "on its one navigation");
  });

  test("goes on past a busy network that parses late in a retry, the settle lapsing inside what is left of the deadline", async (t) => {

    /* Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline. The first attempt stalls at the video timeout and the
     * second starts after the 1 second backoff with 11 seconds left, its bound and its load's ceiling both that remainder. Its page parses 6 seconds in and
     * its connections never quiet.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome, warnings } = startTune(t, clock, { waitForNetworkIdle: true });
    const settleWarning = "The network on the page at %s did not settle within %s, so the load continues with the page as it stands.";

    await untilNavigations(fake, 1);
    await tick(clock, CONFIG.streaming.videoTimeout);
    await tick(clock, 1000);
    await untilNavigations(fake, 2);
    fake.commitNavigation(TUNE_URL);
    await tick(clock, 6000);
    fake.reportLifecycle("domcontentloaded");
    await tick(clock, 0);

    assert.equal((nthOf(fake.networkIdleWaits, 0, "settle").args[0] as { timeout: number }).timeout, 4500,
      "the settle is bounded at the 5 seconds left of the second attempt's ceiling, less one quiet window");

    await tick(clock, 4500);

    assert.deepEqual(warnings().map((args) => args[0]), [ "Attempt %s failed for %s: %s.", settleWarning ],
      "the first attempt's stall warned, then the second's busy network, and the second attempt did not fail");

    await tick(clock, 500);

    assert.equal(outcome(), "pending", "the tune went on past the navigate step rather than lapsing at the deadline");
    assert.equal(fake.navigations.length, 2, "on its second navigation");
  });

  test("leaves a network-idle step whose navigation times itself out as the navigate lapse, every attempt failing on that timeout", async (t) => {

    /* The goto double rejects with a Puppeteer timeout the navigation timeout after it is called, as a goto under Puppeteer's own timer would. Each attempt fails
     * on that timeout rather than tolerating it, and the step leaves with the navigate lapse carrying it. Two attempts at a 10 second timeout and a 3 second
     * backoff ceiling, no jitter: a 23 second deadline.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const timeout = (): Error => Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" });
    const clock = new TestClock();
    const { fake, outcome, warnings } = startTune(t, clock, { waitForNetworkIdle: true },
      { onGoto: (call) => { clock.schedule(() => { call.reject(timeout()); }, 10000); } });

    await untilNavigations(fake, 1);
    await tick(clock, 10000);
    await tick(clock, 1000);
    await untilNavigations(fake, 2);
    await tick(clock, 10000);

    const error = outcome() as Error;
    const failures = warnings().filter((args) => args[0] === "Attempt %s failed for %s: %s.").map((args) => String(args[3]));

    assert.deepEqual(fake.navigations.map((call) => call.at), [ 0, 11000 ], "each attempt navigated once, the second after the backoff");
    assert.deepEqual(failures, [ "Navigation timeout of 10000 ms exceeded", "Navigation timeout of 10000 ms exceeded" ],
      "every attempt failed on the navigation's own timeout");
    assert.equal(error.message, "Navigation timeout of 10000 ms exceeded.", "and the step leaves with a lapse stating the timeout alone");
    assert.equal((error.cause as Error).name, "TimeoutError", "carrying the timeout as its cause");
    assert.ok(isCaptureInfrastructureError(error), "which the stream's failure classification reads as a capture fault, its 503 and its verdict");
  });

  test("leaves a provider route's own lapse as the navigate lapse, carrying the route's lapse as its cause", async (t) => {

    /* Hulu's route names its own give-up when its guide never lands, carrying the page wait's give-up on its frame wait as its cause, which holds the
     * navigation timeout. Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline, and the first backoff is 1 second,
     * so the second attempt starts 11 seconds in with 12 seconds left, past its route's 10 second frame wait. The page answers every load, read and click the
     * route makes, and the frame wait never lands.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const { fake, outcome, warnings } = startTune(t, clock, { channelSelection: { strategy: "guideGrid" } }, ROUTED_PAGE);
    const routeGiveUps = (): unknown[][] => warnings().filter((args) => String(args[3]).startsWith("Hulu's Live TV hub did not route to the live guide"));

    await untilNavigations(fake, 1);
    await tick(clock, 9999);

    assert.equal(routeGiveUps().length, 0, "the first attempt's route holds its frame wait to the navigation timeout");

    await tick(clock, 1);

    assert.equal(routeGiveUps().length, 1, "where its page wait gives up and the route names its own give-up");

    await tick(clock, 1000);
    await untilNavigations(fake, 2);
    await tick(clock, 10000);
    await untilSettled(outcome);

    const error = outcome() as Error;
    const routeLapse = error.cause as Error;

    assert.deepEqual(fake.navigations.map((call) => call.args), [ [ HULU_LIVE_TV_HUB_URL, { timeout: 23000 + NAVIGATION_RELEASE_MARGIN_MS } ],
      [ HULU_LIVE_TV_HUB_URL, { timeout: 12000 + NAVIGATION_RELEASE_MARGIN_MS } ] ], "each attempt loaded the route's hub, its timer past what was left of the deadline");
    assert.equal((nthOf(fake.networkIdleWaits, 0, "hub settle").args[0] as { timeout: number }).timeout, 10000, "and settled it within the deadline");
    const routeGiveUp = "Hulu's Live TV hub did not route to the live guide: The wait for Hulu's route to the live guide reached its 10 second limit; the page " +
      "showed no activity";

    assert.equal(error.message, routeGiveUp + ".", "the step leaves with a lapse stating the route's alone");
    assert.equal(routeLapse.message, routeGiveUp + ".", "carrying the route's own lapse as its cause, which states the frame wait's give-up");
    assert.ok(isPageWaitError(routeLapse.cause), "which carries the page wait's give-up on the frame wait");
    assert.equal(routeLapse.cause.describe, "Hulu's route to the live guide", "named for the route");
    assert.ok(isCaptureInfrastructureError(error), "and the stream's failure classification reads it as a capture fault, its 503 and its verdict");
  });

  test("re-navigates a Hulu hub whose Live link never shows, the route's own lapse carrying the link wait's give-up", async (t) => {

    /* Hulu's route names its own lapse when the hub's Live link never shows, as it does for a route that never lands, so the step navigates the hub again
     * rather than ending at the link wait's give-up. Two attempts at a 10 second timeout and a 3 second backoff ceiling, no jitter: a 23 second deadline. The
     * link wait holds the navigation timeout, and the second attempt starts after the 1 second backoff.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const linkNeverShows = (call: PendingPageCall<unknown>): void => {

      if(String(call.args[0]) !== HULU_LIVE_LINK) {

        call.resolve({});
      }
    };
    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock, { channelSelection: { strategy: "guideGrid" } }, { ...ROUTED_PAGE, onWaitForSelector: linkNeverShows });

    await untilNavigations(fake, 1);
    await tick(clock, 10000);
    await tick(clock, 1000);
    await untilNavigations(fake, 2);
    await tick(clock, 10000);
    await untilSettled(outcome);

    const error = outcome() as Error;
    const routeLapse = error.cause as Error;

    assert.deepEqual(fake.navigations.map((call) => call.at), [ 0, 11000 ], "each attempt navigated to the hub, the second after the backoff");
    const routeGiveUp = "Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 10 second limit; the page showed no activity";

    assert.equal(error.message, routeGiveUp + ".", "the step leaves with a lapse stating the route's alone");
    assert.equal(routeLapse.message, routeGiveUp + ".", "carrying the route's own lapse as its cause, which states the link wait's give-up");
    assert.ok(isPageWaitError(routeLapse.cause) && (routeLapse.cause.describe === "Hulu's Live link"), "which carries the link wait's give-up");
    assert.ok(isCaptureInfrastructureError(error), "and the stream's failure classification reads it as a capture fault, its 503 and its verdict");
  });

  test("hands a provider route the attempt's ceiling, its page still loading at that ceiling ending the step", async (t) => {

    /* HBO Max's navigator loads its page through the load the budget reaches, so the attempt's ceiling is the time left of the deadline, as a plain load's is.
     * The default ladder's 52 second deadline is past the cap every load's ceiling is held under, so the route's page wait gives up at that cap.
     */
    useLadder(t, { attempts: 4, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0.5);

    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock, { channelSelection: { strategy: "hboGrid" } });

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tick(clock, PAGE_WAIT_LIMIT_MS - 1);

    assert.equal(outcome(), "pending", "the route's loading page is waited on up to the load's cap");

    await tick(clock, 1);

    const error = outcome() as Error;

    assert.equal(error.message, "The wait for the page at " + TUNE_URL + " to load reached its 50 second limit; the page's last activity was 50 seconds earlier.",
      "where the step gives up stating the route's page wait alone, its last activity at the address the load requested");
    assert.ok(isPageWaitError(error.cause) && (error.cause.kind === "ceiling") && (error.cause.elapsedMs === PAGE_WAIT_LIMIT_MS),
      "carrying the route's page wait, given up at the ceiling the step handed it");
    assert.ok(isCaptureInfrastructureError(error), "which the stream's failure classification reads as a capture fault, its 503 and its verdict");
    assert.equal(fake.navigations.length, 1, "on the route's one navigation");
  });
});

describe("createPageWithCapture - a navigate step whose stream is stopped", () => {

  test("ends the step at the stop with the stream's reason, unwarned, unretried and handed to no verdict, when its stream is stopped during a stalled attempt",
    async (t) => {

      /* Two attempts, so a stalled first attempt would warn and re-navigate on a stream still live. The stream is stopped while the first attempt's page shows
       * no progress, before the stall would fail it, and the attempt's wait ends there with the stream's own reason, which passes through unwarned and
       * unretried. That reason is no capture fault, so the setup answers 500, and it is no evidence about the browser, so the verdict is handed nothing. The
       * step's failure closes the page, which ends the load still running on it.
       */
      useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

      const stream = new AbortController();
      const clock = new TestClock();
      const { fake, outcome, verdicts, warnings } = startTune(t, clock, {}, {}, stream.signal);

      await untilNavigations(fake, 1);
      await tick(clock, CONFIG.streaming.videoTimeout / 2);

      assert.equal(outcome(), "pending", "precondition: the stalled attempt is still running");

      stream.abort();
      await untilSettled(outcome);

      assert.equal(outcome(), stream.signal.reason, "the step ended at the stop, the clock unmoved, with the stream's own reason");
      assert.ok(!isCaptureInfrastructureError(outcome()), "which is no capture fault, so the setup answers 500");
      assert.deepEqual(verdicts, [], "and which the capture verdict is not handed");
      assert.equal(warnings().length, 0, "the stopped attempt warned nothing");
      assert.ok(fake.page.isClosed(), "the step's failure closed the page");
      assert.deepEqual(fake.listeners.map((registration) => registration.event), [], "and the load still running on it has ended and listens no more");

      await tick(clock, 30000);

      assert.equal(fake.navigations.length, 1, "and no second attempt followed it");
    });

  test("ends the step at the stop with the stream's reason, with no further attempt, when its stream is stopped during the backoff after a failed attempt",
    async (t) => {

      /* Two attempts, no jitter: the first attempt's page stalls on a live stream, which fails the attempt with its one warning, and the stream is stopped half a
       * second into the 1 second backoff that follows. The backoff's wait ends there with the stream's own reason, which leaves the step at once, so no second
       * attempt starts and nothing more is warned.
       */
      useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

      const stream = new AbortController();
      const clock = new TestClock();
      const { fake, outcome, verdicts, warnings } = startTune(t, clock, {}, {}, stream.signal);

      await untilNavigations(fake, 1);
      await tick(clock, CONFIG.streaming.videoTimeout);

      assert.deepEqual(warnings().map((args) => args[0]), ["Attempt %s failed for %s: %s."], "precondition: the stall failed the first attempt, warned once");

      await tick(clock, 500);

      assert.equal(outcome(), "pending", "precondition: the backoff is running");

      stream.abort();
      await untilSettled(outcome);

      assert.equal(outcome(), stream.signal.reason, "the step ended at the stop, the clock unmoved, with the stream's own reason");
      assert.ok(!isCaptureInfrastructureError(outcome()), "which is no capture fault, so the setup answers 500");
      assert.deepEqual(verdicts, [], "and which the capture verdict is not handed");

      await tick(clock, 30000);

      assert.equal(fake.navigations.length, 1, "no attempt followed the stop");
      assert.equal(warnings().length, 1, "and nothing was warned after it");
    });

  test("starts no attempt when its stream is stopped at the moment the backoff after a failed attempt ends", async (t) => {

    /* The stop is armed after the backoff and due on the same instant, so the clock fires it right behind the backoff's end, before anything resumes: the
     * backoff's wait has already ended when the stream's signal aborts, and only the abort gate, which reads that signal before each attempt, stands between
     * the stop and a second navigation.
     */
    useLadder(t, { attempts: 2, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const stream = new AbortController();
    const clock = new TestClock();
    const { fake, outcome } = startTune(t, clock, {}, {}, stream.signal);

    await untilNavigations(fake, 1);
    await tick(clock, CONFIG.streaming.videoTimeout);
    clock.schedule(() => { stream.abort(); }, 1000);
    await tick(clock, 1000);
    await untilSettled(outcome);

    assert.equal(outcome(), stream.signal.reason, "the step ended with the stream's own reason");
    assert.equal(fake.navigations.length, 1, "before a second attempt navigated");
  });
});

describe("createPageWithCapture - a navigate step that gives up", () => {

  test("closes its page, and every wait still running on the page ends with it", async (t) => {

    /* One attempt at a 10 second timeout: a 10 second deadline, the attempt's bound and its load's ceiling alike. Fios prepares its pages before they load, and
     * its installs take a second each here, so the load's page wait arms past the bound's start and, with its page still loading, still runs when the bound ends
     * the step. The step's failure closes the page, and the close alone ends that wait, so nothing is left running on a page nobody is waiting on.
     */
    useLadder(t, { attempts: 1, jitter: 0, maxBackoff: 3000, navigationTimeout: 10000 });

    const clock = new TestClock();
    const slowInstall = (call: PendingPageCall<NewDocumentScriptEvaluation>): void => { clock.schedule(() => { call.resolve({ identifier: "script" }); }, 1000); };
    const { fake, outcome } = startTune(t, clock, { channelSelection: { strategy: "fiosGuide" } }, { onEvaluateOnNewDocument: slowInstall });

    for(let turn = 0; (turn < 200) && (fake.navigations.length === 0); turn++) {

      // eslint-disable-next-line no-await-in-loop -- The clock moves in steps until the load starts.
      await tick(clock, 100);
    }

    emitNavigation(fake);

    for(let turn = 0; (turn < 200) && (outcome() === "pending"); turn++) {

      // eslint-disable-next-line no-await-in-loop -- The clock moves in steps until the step's failure lands.
      await tick(clock, 100);
    }

    assert.equal((outcome() as Error).message, "The page did not finish loading within 10 seconds.", "precondition: the attempt's bound ended the step");
    assert.ok(fake.page.isClosed(), "the step's failure closed the page");
    assert.deepEqual(fake.listeners.map((registration) => registration.event), [], "and the load's wait, still running then, has ended and listens no more");
  });
});

describe("setupStream - the failure line of a tune whose navigate step gave up", () => {

  test("logs a Hulu tune whose Live link never shows with each cause behind its failure, on the default ladder", async (t) => {

    /* The default ladder, four attempts at a 10 second timeout, a 3 second backoff ceiling and a second of jitter: a 52 second deadline. The timing is scripted,
     * the hub answering at once and the jitter drawn at its floor, so each attempt spends its Live link's 10 second window, the backoffs between them are 1, 2
     * and 3 seconds, and the fourth attempt's route gives up 46 seconds in, inside the deadline. The step's failure states the route's lapse with the link
     * wait's give-up after a colon, naming no deadline, and the setup's failure line prints it whole.
     */
    useLadder(t, { attempts: 4, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0);

    const clock = new TestClock();
    const url = "https://www.hulu.com/live";
    const errors = t.mock.method(LOG, "error", () => { /* Read below. */ });

    t.mock.method(LOG, "warn", () => { /* Each failed attempt's warning is not what this row measures. */ });

    const linkNeverShows = (call: PendingPageCall<unknown>): void => {

      if(String(call.args[0]) !== HULU_LIVE_LINK) {

        call.resolve({});
      }
    };

    using stream = registerStreamController("navigation-failure-line");

    const fake = makeTuneDouble({ ...ROUTED_PAGE, clock, onWaitForSelector: linkNeverShows });
    const outcome = track(setupStream({ bitrateMode: "variable", codecString: "avc1.64002A", numericStreamId: 9431,
      probeIdentity: { key: "navigation-failure-line", stamp: "navigation-failure-line" }, settings: makeStreamSettings(),
      signal: stream.controller.signal, startMonotonic: 0, startTime: 0, streamId: "navigation-failure-line", surface: SURFACE, url },
    (): void => { /* No circuit break on this path. */ }, makeDeps(tunePage(fake), clock)));

    // Each attempt reaches its hub load, spends its link window, and waits out the backoff that follows it, which the last attempt has none of.
    const runAttempt = async (attempt: number, backoffMs: number): Promise<void> => {

      await untilNavigations(fake, attempt);
      await tick(clock, 10000);
      await tick(clock, backoffMs);
    };

    for(const [ index, backoffMs ] of [ 1000, 2000, 3000, 0 ].entries()) {

      // eslint-disable-next-line no-await-in-loop -- Each attempt runs on the clock after the one before it.
      await runAttempt(index + 1, backoffMs);
    }

    await untilSettled(outcome);

    assert.deepEqual(fake.navigations.map((call) => call.at), [ 0, 11000, 23000, 36000 ], "every attempt loaded the hub, each after its backoff");
    const line = "Stream setup failed for " + url + ": Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 10 second " +
      "limit; the page showed no activity.";

    assert.deepEqual(errors.mock.calls.map((call) => format(...call.arguments)), [line],
      "and the failure line states the route's lapse and the link wait's give-up, which names the one limit that ended it");
  });

  test("logs a plain tune whose page keeps loading with the load's give-up alone, on the default ladder", async (t) => {

    /* The default ladder's 52 second deadline is past the cap every load's ceiling is held under, so the load's page wait gives up at that cap with time left
     * on the deadline, and the step ends there. The page's last activity is the navigation request to the address the load requested, which the load's
     * description already names, so the failure line names the limit that ended the wait and the tune's address in that description alone. The tune's domain
     * maps to a plain-load profile, so the setup resolves no redirect ahead of the load.
     */
    useLadder(t, { attempts: 4, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0.5);

    const clock = new TestClock();
    const url = "https://www.aetv.com/live";
    const errors = t.mock.method(LOG, "error", () => { /* Read below. */ });

    t.mock.method(LOG, "warn", () => { /* The setup's warnings are not what this row measures. */ });

    using stream = registerStreamController("navigation-load-line");

    const fake = makeTuneDouble({ clock });
    const outcome = track(setupStream({ bitrateMode: "variable", codecString: "avc1.64002A", numericStreamId: 9432,
      probeIdentity: { key: "navigation-load-line", stamp: "navigation-load-line" }, settings: makeStreamSettings(),
      signal: stream.controller.signal, startMonotonic: 0, startTime: 0, streamId: "navigation-load-line", surface: SURFACE, url },
    (): void => { /* No circuit break on this path. */ }, makeDeps(tunePage(fake), clock)));

    await untilNavigations(fake, 1);
    fake.emit("request", makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url }));
    await tick(clock, PAGE_WAIT_LIMIT_MS);
    await untilSettled(outcome);

    const line = "Stream setup failed for " + url + ": The wait for the page at " + url + " to load reached its 50 second limit; the page's last activity " +
      "was 50 seconds earlier.";

    assert.deepEqual(errors.mock.calls.map((call) => format(...call.arguments)), [line],
      "the failure line states the load's give-up alone, the address named in the load's description and not again for its last activity");
    assert.equal(fake.navigations.length, 1, "on the one navigation");
  });
});

describe("reestablishChannelManifest - the refresh's load", () => {

  test("bounds the refresh's load at the navigation timeout, the allowance its observer window is sized from", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const fake = makeTuneDouble();
    const outcome = track(reestablishChannelManifest({ channelName: "Refresh Test", page: tunePage(fake), profile: makeProfile(), streamIdStr: "refresh-test",
      url: TUNE_URL }));

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tickMocked(t, CONFIG.streaming.navigationTimeout - 1);

    assert.equal(outcome(), "pending", "the refresh's loading page is waited on up to the navigation timeout");

    await tickMocked(t, 1);

    assert.equal(outcome(), "resolved", "and the refresh answers once the load gives up there");
    const limit = "reached its " + formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit";

    assert.ok(warn.mock.calls.some((call) => String(call.arguments[2]).includes(limit)), "naming the ceiling it gave up at");
  });

  test("settles the window once, on the refresh's page, when the refresh answers", async (t) => {

    // The load gives up at the navigation timeout as above, which fails the refresh after its page has loaded part of the way, and every exit of the refresh
    // settles the window, a failed one among them.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The refresh's failure line is not what this row measures. */ });

    let passes = 0;
    const fake = makeTuneDouble();
    const page = tunePage(fake);
    const outcome = track(reestablishChannelManifest({ channelName: "Refresh Test", page, profile: makeProfile(), streamIdStr: "refresh-window", url: TUNE_URL },
      { syncWindowVisibility: async (): Promise<void> => { passes++; } }));

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tickMocked(t, CONFIG.streaming.navigationTimeout - 1);

    assert.equal(passes, 0, "no pass runs while the refresh is still loading");

    await tickMocked(t, 1);

    assert.equal(outcome(), "resolved", "precondition: the refresh answered once its load gave up");
    assert.equal(passes, 1, "and one pass ran once the refresh loaded");
  });

  test("settles the window once when the refresh returns at its interceptor's install", async (t) => {

    // A page that cannot open a CDP session installs no interceptor, the refresh's earliest exit, which returns its answer rather than throwing it, so the pass
    // this row reads runs on an exit the catch never sees.
    const warn = t.mock.method(LOG, "warn", () => { /* The refresh's warning is read below. */ });
    let passes = 0;
    const fake = makeFakePage();
    const outcome = await reestablishChannelManifest({ channelName: "Refresh Test", page: fake.page, profile: makeProfile(), streamIdStr: "refresh-uninstalled",
      url: TUNE_URL }, { syncWindowVisibility: async (): Promise<void> => { passes++; } });

    assert.equal(outcome, null, "precondition: the refresh answered that it could not re-establish the channel");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]), ["The channel for %s could not be re-established: the manifest interceptor did not install."],
      "precondition: at its interceptor's install");
    assert.equal(passes, 1, "and one pass ran");
  });

  test("refuses a not-playable guide refresh whose playlist arrived before its selection began", async (t) => {

    /* The refresh's tune ends at its channel with no playable video, so nothing but the interception's timing says the click landed. The observer reports only
     * the page's own master, which arrived before the selection began, so the guide refresh answers nothing rather than the page's default channel.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fenceLine = "The channel for %s could not be re-established: no playlist arrived after its selection began, and its video never became playable.";
    const warn = t.mock.method(LOG, "warn", () => { /* Read below. */ });
    const page = tunePage(makeTuneDouble({ documentReadyState: "complete", onGoto: (call) => { call.resolve(makeDocumentResponse(200)); } }));

    // An observer double that reports the page's own master as it installs, ahead of the navigation and the epoch the establishment stamps after it.
    const observeFactory = async (_page: Page, observerOptions: HlsPlaylistObserverOptions): Promise<HlsPlaylistObserver> => {

      observerOptions.onPlaylist({ childUrls: [], kind: "master", sequence: 1, url: "https://navigate.test/default/master.m3u8" });

      const dispose = (): void => { /* A double holds nothing to release. */ };

      return { currentSequence: (): number => 1, dispose, [Symbol.dispose]: dispose };
    };

    // A tune double that ends at its channel the way a lapse the refresh tolerates does: on the guide route, with no playable video.
    const tolerantTune = async (): Promise<TuneResult> => ({ context: page, directTune: false, playableLapsed: true });
    const pending = reestablishChannelManifest({ channelName: "Refresh Test", page, profile: makeProfile({ channelSelection: { strategy: "spectrumGrid" },
      channelSelector: "ESPN" }), streamIdStr: "refresh-fence", url: TUNE_URL }, { initializePlayback: tolerantTune, observeFactory,
      syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this row measures. */ } });
    const outcome = track(pending);

    // The interception settles its guide tune a settle delay after the establishment finalizes it, so the clock moves in those steps until the refresh answers.
    for(let step = 0; (step < 10) && (outcome() === "pending"); step++) {

      // eslint-disable-next-line no-await-in-loop -- Each step lets the refresh run up to its next timer before the clock moves again.
      await tickMocked(t, FINALIZE_SETTLE_DELAY);
    }

    assert.equal(await pending, null, "the refresh answers nothing");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === fenceLine).length, 1, "and says why once");
  });
});
