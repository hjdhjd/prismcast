/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.navigation.test.ts: Unit tests for the route navigateToPage picks. Every navigation on the tune path, the re-establishment path, and the recovery route
 * comes through that one function, and what it decides is whether the profile's strategy enters its site for itself or whether the page is simply loaded at the
 * URL it was handed.
 *
 * The rows read the decision off the page double rather than off the function's return, because the function returns nothing either way. A plain load carries the
 * URL alone under a profile that does not wait for network idle; a strategy that owns its route supplies its own site's wait and, when its site needs it, a second
 * document load somewhere else entirely. Those two shapes cannot be confused for each other, which is what makes them the observation.
 *
 * The guideGrid rows drive the real Hulu provider through the registry rather than a stand-in, because the registry lookup is half of what is under test: a
 * dispatch that found nothing would look exactly like a profile with no navigator.
 *
 * The preparation rows read the same registry. Neither strategy they drive declares a preparer of its own, and the registry has no registration call, so each row
 * sets a stub preparer on the entry the registry already holds for the row's duration and removes it on the way out. What the stub records is how many calls the
 * page double had received when it ran, which is what tells a preparer that ran first from one that ran after the route began.
 */
import { describe, test } from "node:test";
import { makeDocumentResponse, makeFakePage } from "../testing.helpers.ts";
import { navigateToPage, tuneToChannel } from "./video.ts";
import type { ChannelStrategyEntry } from "../types/index.ts";
import type { FakePage } from "../testing.helpers.ts";
import { LOG } from "../utils/index.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "./profilePicker.ts";
import assert from "node:assert/strict";
import { huluProvider } from "./tuning/hulu.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { thumbnailRowStrategy } from "./tuning/thumbnailRow.ts";

// The Hulu hub, declared here because the module keeps it private: the rows observe which URL was requested rather than which constant produced it.
const HULU_HUB_URL = "https://www.hulu.com/hub/home";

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
    onGoto: (call) => call.resolve(makeDocumentResponse(200)),
    onMouseClick: (call) => call.resolve(undefined),
    onWaitForFrame: (call) => call.resolve(undefined),
    onWaitForFunction: (call) => call.resolve(true),
    onWaitForSelector: (call) => call.resolve({})
  });
}

/**
 * Reads back the URL of every document load a page double received.
 * @param fake - The page double to read.
 * @returns The URLs, in issue order.
 */
function loadedUrls(fake: FakePage): string[] {

  return fake.navigations.map((call) => String(call.args[0]));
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

    // The generic path, unchanged: a profile that does not wait for network idle gets a bare load, with no options object to carry a wait or a timeout.
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, waitForNetworkIdle: false });

    await navigateToPage(fake.page, "https://plain.test/watch", profile);

    assert.equal(fake.navigations.length, 1, "one document load");
    assert.deepEqual(fake.navigations[0]?.args, ["https://plain.test/watch"], "carrying the URL and nothing else");
  });

  test("hands a guideGrid profile to the provider's own route, which enters its site where it chooses and supplies its site's wait", async () => {

    /* The dispatch itself, carried all the way through. This profile does not wait for network idle, so the generic path would issue a bare load at the URL it was
     * handed - a document load somewhere the caller never named, under a wait the profile never stated, is therefore proof that the provider's route took over.
     */
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, waitForNetworkIdle: false });

    await navigateToPage(fake.page, HULU_LIVE_URL, profile);

    assert.deepEqual(loadedUrls(fake), [HULU_HUB_URL], "one document load, at the hub the provider enters its guide through rather than the URL it was handed");
    assert.equal((fake.navigations[0]?.args[1] as { waitUntil: string }).waitUntil, "networkidle2", "under the provider's own wait rather than the profile's");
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
    assert.deepEqual(loadedUrls(fake), ["https://plain.test/watch"], "and the plain load still follows, at the URL it was handed");
  });

  test("prepares the page for its strategy before the provider's own route takes over", async () => {

    // The Hulu route clicks through its hub, so its first call to the page is the hub load. A preparer that ran after the route began would see that call.
    const fake = makeRoutedPage();
    const profile = makeProfile({ channelSelection: { strategy: "guideGrid" }, waitForNetworkIdle: false });

    const runs = await withStubPreparer(huluProvider.strategy, fake, async () => navigateToPage(fake.page, HULU_LIVE_URL, profile));

    assert.equal(runs.length, 1, "the preparer runs once for one navigation");
    assert.equal(runs[0]?.page, fake.page, "on the page being navigated");
    assert.equal(runs[0].priorCalls, 0, "before the navigator issued any call");
    assert.deepEqual(loadedUrls(fake), [HULU_HUB_URL], "and the provider's route still runs, entering at its hub");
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
    assert.deepEqual(loadedUrls(fake), [], "no fallback load through the guide");
    assert.ok(!warn.mock.calls.some((call) => String(call.arguments[0]).startsWith("Cached direct URL failed")), "and no fallback warning");
  });
});
