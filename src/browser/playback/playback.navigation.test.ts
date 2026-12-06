/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playback.navigation.test.ts: Unit tests for the route navigateToPage picks. Every navigation on the tune path, the re-establishment path, and the recovery route
 * comes through that one function, and what it decides is whether the profile's strategy enters its site for itself or whether the page is simply loaded at the
 * URL it was handed.
 *
 * The rows read the decision off the page double rather than off the function's return, because the function returns nothing either way. A plain load carries the
 * URL with Puppeteer's own timer past the load's ceiling and ends where the profile's wait preference says, a network-idle profile's with a settle after it; a
 * strategy that owns its route supplies its own site's readiness and, when its site needs it, a document load somewhere else entirely. Those shapes cannot be
 * confused for each other, which is what makes them the observation. The caller's budget reaches whichever route the page takes, and a row that moves time
 * hands that budget a test clock of the library's and the page double the same one, so the load's windows, measured on the clock's monotonic readings, run on
 * the timeline the row advances. The monitor's re-tune hands its load no clock, so its row moves time on the runner's mock timers, whose timer ends the load.
 *
 * The guideGrid rows drive the real Hulu provider through the registry rather than a stand-in, because the registry lookup is half of what is under test: a
 * dispatch that found nothing would look exactly like a profile with no navigator.
 *
 * The preparation rows read the same registry. Neither strategy they drive declares a preparer of its own, and the registry has no registration call, so each row
 * sets a stub preparer on the entry the registry already holds for the row's duration and removes it on the way out. What the stub records is how many calls the
 * page double had received when it ran, which is what tells a preparer that ran first from one that ran after the route began.
 */

import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "../page/navigation.ts";
import { describe, test } from "node:test";
import { loadedUrlsOf, makeDocumentResponse, makeFakePage, makePageRequest } from "../../testing.helpers.ts";
import { navigateToPage, tuneToChannel } from "./playback.ts";
import type { ChannelStrategyEntry } from "../../types/index.ts";
import type { FakePage } from "../../testing.helpers.ts";
import { LOG } from "../../utils/index.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../page/profilePicker.ts";
import { StreamLimitError } from "../page/streamLimit.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { huluProvider } from "../../providers/hulu/tuning.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { isPageWaitError } from "../page/pageWait.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { thumbnailRowStrategy } from "../tuning/thumbnailRow.ts";

// The Live TV hub a Hulu tune enters through, declared here because the module keeps it private: the rows observe which URL was requested rather than which
// constant produced it.
const HULU_LIVE_TV_HUB_URL = "https://www.hulu.com/hub/live-tv";

// The guide URL a Hulu tune asks to be put on.
const HULU_LIVE_URL = "https://www.hulu.com/live";

/**
 * Builds a page double that answers every call the Hulu route makes, with every document load answering success.
 * @returns The double.
 */
function makeRoutedPage(): FakePage {

  return makeFakePage({

    onElementEvaluate: (call) => call.resolve(undefined),
    onEvaluate: (call) => {

      /* The Hulu route clicks through the pointer chain, which asks the page where its target sits and whether that target is what paints there, and its
       * waits read whether the "Who's Watching?" screen shows. Each is answered by the page function's own name, so the click completes, no screen shows, and the
       * route runs on; an evaluate this double does not know rejects, naming itself.
       */
      const pageFunction = call.args[0] as { name?: string };

      switch(pageFunction.name) {

        case "locateSelectorCoordinate":

          call.resolve({ x: 640, y: 40 });

          break;

        case "isSelectorAtPoint":

          call.resolve(true);

          break;

        case "readProfilePickerOverlay":

          call.resolve({ present: false });

          break;

        default:

          call.reject(new Error("The route evaluated a page function this double does not answer."));

          break;
      }
    },
    onEvaluateOnNewDocument: (call) => call.resolve({ identifier: "script" }),
    onGoto: (call) => call.resolve(makeDocumentResponse(200)),
    onMouseClick: (call) => call.resolve(undefined),
    onWaitForFrame: (call) => call.resolve(undefined),
    onWaitForFunction: (call) => call.resolve(true),
    onWaitForNetworkIdle: (call) => call.resolve(undefined),
    onWaitForSelector: (call) => call.resolve({})
  });
}

/**
 * Counts every call a page double has received, of every kind it records.
 * @param fake - The page double to read.
 * @returns The total of its recorded calls.
 */
function receivedCalls(fake: FakePage): number {

  return fake.elementEvaluations.length + fake.evaluations.length + fake.frameWaits.length + fake.functionWaits.length + fake.mouseClicks.length +
    fake.navigations.length + fake.reloads.length + fake.selectorWaits.length;
}

/**
 * Runs a body with a stub preparer set on a registered strategy entry, and removes the stub on the way out whether the body returns or throws.
 * @param entry - The strategy entry the registry holds.
 * @param fake - The page double the body drives, read when the stub runs.
 * @param body - The navigation under test.
 * @returns Each preparer run, with the page it was handed and the calls the double had received when it ran.
 */
async function withStubPreparer(entry: ChannelStrategyEntry, fake: FakePage, body: () => Promise<void>): Promise<{ page: Page; priorCalls: number }[]> {

  const runs: { page: Page; priorCalls: number }[] = [];

  entry.prepare = async (page: Page): Promise<void> => {

    runs.push({ page, priorCalls: receivedCalls(fake) });
  };

  try {

    await body();
  } finally {

    delete entry.prepare;
  }

  return runs;
}

describe("navigateToPage - the route a profile takes", () => {

  test("loads the URL plainly for a profile whose strategy declares no navigator", async () => {

    // The generic path: a profile that does not wait for network idle gets the plain load, its goto carrying only Puppeteer's own timer, past the load's ceiling.
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, waitForNetworkIdle: false });

    await navigateToPage(fake.page, "https://plain.test/watch", profile);

    assert.equal(fake.navigations.length, 1, "one document load");
    assert.deepEqual(fake.navigations[0]?.args, [ "https://plain.test/watch", { timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS } ],
      "carrying the URL and the timer past the ceiling, and no other wait");
  });

  test("hands the plain load the caller's ceiling", async () => {

    const clock = new TestClock();
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, waitForNetworkIdle: false });
    const loading = makeFakePage({ clock });
    let outcome: unknown = "pending";

    navigateToPage(loading.page, "https://plain.test/watch", profile, { ceilingMs: 12000, clock }).then(() => { outcome = "resolved"; }, (error: unknown) => {

      outcome = error;
    });

    await immediate();
    loading.emit("request", makePageRequest({ frame: loading.page.mainFrame(), navigation: true, url: "https://plain.test/watch" }));
    clock.advance(12000);
    await immediate();

    assert.ok(isPageWaitError(outcome) && (outcome.kind === "ceiling") && (outcome.elapsedMs === 12000), "the load gives up at the ceiling it was handed");
  });

  test("loads a network-idle profile to its main frame's DOMContentLoaded, then settles its network", async () => {

    // The flag names the readiness: the load ends at the main frame's own event, never at the load event a busy page may hold back, and one settle follows it.
    const fake = makeFakePage({ onWaitForNetworkIdle: (call) => call.resolve(undefined) });
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, waitForNetworkIdle: true });
    let outcome: unknown = "pending";

    navigateToPage(fake.page, "https://idle.test/watch", profile).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

    await immediate();
    fake.commitNavigation("https://idle.test/watch");
    fake.reportLifecycle("domcontentloaded");
    await immediate();

    assert.equal(outcome, "resolved", "the navigation ends at the main frame's DOMContentLoaded and its settle");
    assert.deepEqual(fake.navigations[0]?.args, [ "https://idle.test/watch", { timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS } ],
      "after one goto, its Puppeteer timer past the ceiling");
    assert.equal(fake.networkIdleWaits.length, 1, "and one settle");
  });

  test("hands a provider's own route the caller's budget", async () => {

    // HBO Max's navigator loads the page through the load the budget reaches, so the ceiling the caller hands the navigation is where that load gives up.
    const clock = new TestClock();
    const profile = makeProfile({ channelSelection: { strategy: "hboGrid" }, waitForNetworkIdle: false });
    const loading = makeFakePage({ clock });
    let outcome: unknown = "pending";

    navigateToPage(loading.page, "https://play.hbomax.com/channel/watch/a/b", profile, { ceilingMs: 12000, clock }).then(() => { outcome = "resolved"; },
      (error: unknown) => { outcome = error; });

    await immediate();
    loading.emit("request", makePageRequest({ frame: loading.page.mainFrame(), navigation: true, url: "https://play.hbomax.com/channel/watch/a/b" }));
    clock.advance(12000);
    await immediate();

    assert.deepEqual(loadedUrlsOf(loading), ["https://play.hbomax.com/channel/watch/a/b"], "the route loaded the address it was handed");
    assert.ok(isPageWaitError(outcome) && (outcome.kind === "ceiling") && (outcome.elapsedMs === 12000), "and gave up at the ceiling the caller handed it");
  });

  test("hands Hulu's route the caller's budget, its hub load giving up at that ceiling", async () => {

    // Hulu's navigator hands its budget to the hub load, the route's one document load, so the ceiling the caller hands the navigation is where the hub gives up.
    const clock = new TestClock();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, waitForNetworkIdle: false });
    const loading = makeFakePage({ clock, onEvaluateOnNewDocument: (call) => call.resolve({ identifier: "script" }) });
    let outcome: unknown = "pending";

    navigateToPage(loading.page, HULU_LIVE_URL, profile, { ceilingMs: 12000, clock }).then(() => { outcome = "resolved"; },
      (error: unknown) => { outcome = error; });

    await immediate();
    loading.emit("request", makePageRequest({ frame: loading.page.mainFrame(), navigation: true, url: HULU_LIVE_TV_HUB_URL }));
    clock.advance(12000);
    await immediate();

    assert.deepEqual(loadedUrlsOf(loading), [HULU_LIVE_TV_HUB_URL], "the route loaded its hub");
    assert.ok(isPageWaitError(outcome) && (outcome.kind === "ceiling") && (outcome.elapsedMs === 12000), "and the hub gave up at the ceiling the caller handed it");
  });

  test("hands a guideGrid profile to the provider's own route, which enters its site where it chooses and supplies its site's wait", async () => {

    /* The dispatch itself, carried all the way through. This profile does not wait for network idle, so the generic path would issue a bare load at the URL it was
     * handed - a document load somewhere the caller never named, under a wait the profile never stated, is therefore proof that the provider's route took over.
     */
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, waitForNetworkIdle: false });

    await navigateToPage(fake.page, HULU_LIVE_URL, profile);

    assert.deepEqual(loadedUrlsOf(fake), [HULU_LIVE_TV_HUB_URL], "one document load, at the hub the provider enters its guide through rather than the URL it was handed");
    assert.equal(fake.networkIdleWaits.length, 1, "settled under the provider's own readiness rather than the profile's");
  });
});

describe("navigateToPage - the preparation that precedes whichever route it takes", () => {

  test("prepares the page for its strategy before the plain load", async () => {

    // A preparer's installs have to be registered before the document that needs them exists, so the stub must run while the double has received nothing.
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, waitForNetworkIdle: false });

    const runs = await withStubPreparer(thumbnailRowStrategy, fake, async () => navigateToPage(fake.page, "https://plain.test/watch", profile));

    assert.equal(runs.length, 1, "the preparer runs once for one navigation");
    assert.equal(runs[0]?.page, fake.page, "on the page being navigated");
    assert.equal(runs[0].priorCalls, 0, "before the page received any call at all");
    assert.deepEqual(loadedUrlsOf(fake), ["https://plain.test/watch"], "and the plain load still follows, at the URL it was handed");
  });

  test("prepares the page for its strategy before the provider's own route takes over", async () => {

    // The Hulu route clicks through its hub, so its first call to the page is the hub load. A preparer that ran after the route began would see that call.
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, waitForNetworkIdle: false });

    const runs = await withStubPreparer(huluProvider.strategy, fake, async () => navigateToPage(fake.page, HULU_LIVE_URL, profile));

    assert.equal(runs.length, 1, "the preparer runs once for one navigation");
    assert.equal(runs[0]?.page, fake.page, "on the page being navigated");
    assert.equal(runs[0].priorCalls, 0, "before the navigator issued any call");
    assert.deepEqual(loadedUrlsOf(fake), [HULU_LIVE_TV_HUB_URL], "and the provider's route still runs, entering at its hub");
  });
});

describe("tuneToChannel - the monitor's re-tune", () => {

  test("bounds a plain load that keeps loading at the ceiling every load with no budget inherits", async (t) => {

    // The monitor's level-3 recovery re-tunes through here with no budget of its own, so its load stops at the default ceiling rather than holding the recovery.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage();
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, waitForNetworkIdle: false });
    let outcome: unknown = "pending";

    tuneToChannel(fake.page, "https://plain.test/watch", profile).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

    await immediate();
    fake.emit("request", makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url: "https://plain.test/watch" }));
    t.mock.timers.tick(DOCUMENT_LOAD_CEILING_MS - 1);
    await immediate();

    assert.equal(outcome, "pending", "the loading page is waited on up to the default ceiling");

    t.mock.timers.tick(1);
    await immediate();

    assert.ok(isPageWaitError(outcome) && (outcome.kind === "ceiling"), "where the re-tune's load gives up");
  });
});

describe("tuneToChannel - a profile screen on the cached-direct attempt", () => {

  test("ends the tune on the pass's error after one navigation, with no fallback through the guide", async (t) => {

    /* The guide route enters the site through the same navigator, and so through the same screen, so the pass's error leaves the tune as it stands rather than
     * falling back. The registry entry's own direct-URL resolver and navigator are replaced for the row's duration, so the attempt runs on a cached URL and its
     * navigator raises the pass's error; the mock restores both on the way out.
     */
    const strategy = huluProvider.strategy as Required<Pick<ChannelStrategyEntry, "navigate" | "resolveDirectUrl">>;
    const screenError = new ProfilePickerError("Hulu's profile selection screen stayed open after its first profile was chosen.");
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    t.mock.method(strategy, "resolveDirectUrl", async (): Promise<string> => Promise.resolve("https://www.hulu.com/watch/cached"));

    const navigate = t.mock.method(strategy, "navigate", async (): Promise<void> => {

      await Promise.resolve();

      throw screenError;
    });

    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: "zulu", waitForNetworkIdle: false });

    await assert.rejects(tuneToChannel(fake.page, HULU_LIVE_URL, profile), (error: unknown) => error === screenError, "the pass's error leaves the tune");

    assert.equal(navigate.mock.calls.length, 1, "one navigation, the cached-direct attempt's");
    assert.deepEqual(loadedUrlsOf(fake), [], "no fallback load through the guide");
    assert.ok(!warn.mock.calls.some((call) => String(call.arguments[0]).startsWith("Cached direct URL failed")), "and no fallback warning");
  });
});

describe("tuneToChannel - a stream limit screen on the cached-direct attempt", () => {

  test("rethrows the limit raw after one navigation, with no fallback through the guide", async (t) => {

    /* A service at its stream limit shows the screen in front of every URL on the site, the guide's included, so the limit leaves the tune as it stands. The
     * registry entry's direct-URL resolver and navigator are replaced for the row's duration, as in the profile screen's row, the navigator raising the limit.
     */
    const strategy = huluProvider.strategy as Required<Pick<ChannelStrategyEntry, "navigate" | "resolveDirectUrl">>;
    const limitError = new StreamLimitError("Hulu");
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    t.mock.method(strategy, "resolveDirectUrl", async (): Promise<string> => Promise.resolve("https://www.hulu.com/watch/cached"));

    const navigate = t.mock.method(strategy, "navigate", async (): Promise<void> => {

      await Promise.resolve();

      throw limitError;
    });

    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: "zulu", waitForNetworkIdle: false });

    await assert.rejects(tuneToChannel(fake.page, HULU_LIVE_URL, profile), (error: unknown) => error === limitError, "the limit leaves the tune raw");

    assert.equal(navigate.mock.calls.length, 1, "one navigation, the cached-direct attempt's");
    assert.deepEqual(loadedUrlsOf(fake), [], "no fallback load through the guide");
    assert.ok(!warn.mock.calls.some((call) => String(call.arguments[0]).startsWith("Cached direct URL failed")), "and no fallback warning");
  });
});
