/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the HBO Max provider module. The strategy reads one page, the /channels hub, so what these rows guard is how a page gets there:
 * every navigation and reload of a profile on this strategy goes through the strategy's own navigator, which enters the hub in place of the site's home page and
 * loads every other address as given. The page double records each document load with the arguments it was issued with, so a row reads where the navigator
 * sent the page, and under which wait, rather than inferring them from what happened next.
 *
 * The navigator is driven through the strategy object's own navigate member rather than a module-private function, because that member is what the navigation
 * and reload functions in playback.ts reach for. The cold-cache rows run a cold tune from the home page through the rail read to the watch page: one follows it with
 * the warm tune that loads the cached watch URL, which is what the navigator exists to make work before any discovery has run, one invalidates that URL and reads
 * that it then resolves to nothing, and one tunes again over a rail that lacks a channel the first listed. The discovery rows read the rail twice, each time off a
 * page of its own, because discovery reads the rail on every call whatever the cache holds, and the stopped-walk rows close the second page while its rail read
 * is out.
 *
 * A tune and a discovery walk pause on the clock their entry is handed, the system clock unless a row hands one - the rail read's settle between its tile
 * reads, a press's settle on the profile screen - so a row that reaches a pause and hands none puts its pauses on the runner's mock timers through
 * mockPagePauses and awaits the provider through the settle it returns, which steps the mocked clock until the provider answers. The walk whose guide is still
 * loading runs on a test clock the row hands its entry, because the page wait measures its stall on the monotonic reading, which the mocked timers never move.
 */

import type { ChannelSelectionProfile, Nullable } from "../../types/index.ts";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "../../browser/page/navigation.ts";
import type { FakePage, FakePageOptions, PauseSettle, PendingPageCall } from "../../testing.helpers.ts";
import { LOG, formatProseDuration, initDebugFilter, runWithStreamContext, subscribeToLogs } from "../../utils/index.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { loadedUrlsOf, makeFakePage, mockPagePauses, rowClock, settleOnMockTimers } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { DISCOVERY_WALK_TIMEOUT } from "../../browser/tuning/shared.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../../browser/page/profilePicker.ts";
import assert from "node:assert/strict";
import { hboProvider } from "./tuning.ts";
import { isPageWaitError } from "../../browser/page/pageWait.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";

// The site's home page, which has no channel rail, and the hub the navigator enters in place of it.
const HOME_URL = "https://play.hbomax.com/";
const HUB_URL = "https://play.hbomax.com/channels";

// The relative watch path the rail fixture carries for HBO, and the full watch URL the strategy builds from it.
const WATCH_PATH = "/channel/watch/aaa/bbb";
const WATCH_URL = "https://play.hbomax.com/channel/watch/aaa/bbb";

// A content page a user names as a channel's address with no selector, which plays where it loads and has to load exactly as given.
const CONTENT_URL = "https://play.hbomax.com/video/watch/ccc/ddd";

// A second content page, one whose path carries no watch segment, because a rule keyed on that segment would still load the first one as given.
const SERIES_URL = "https://play.hbomax.com/series/eee";

// An address with no scheme, which the URL parser refuses, so the navigator has no path to read from it.
const UNPARSEABLE_URL = "play.hbomax.com/channels";

// A rail's tiles, for the rows that drive a rail that fills in.
const HITS_TILES = [ { name: "HBO", watchPath: WATCH_PATH }, { name: "HBO Hits", watchPath: "/channel/watch/hits/1" } ];

// The debug line the navigator emits when it enters the hub in place of the home page, which is what a debug log shows of that reroute.
const HUB_ENTRY_LINE = "Entering the HBO Max channel hub in place of the home page.";

// The hub's channel rail. Each page read the strategy makes while reading the rail hands this selector to its page function, which is how a row tells what it read.
const RAIL_SELECTOR = "section[data-testid=\"channels-hub-page-everything-you-love-hbo-rail-us_rail\"]";

// The rail read's page reads, answered in the order the strategy issues them: the scroll that brings the rail into view, then the tile read carrying the HBO tile,
// which the settling read repeats until its count holds, every later read answering as the last one here does.
const RAIL_READ_ANSWERS: readonly unknown[] = [ undefined, [{ name: "HBO", watchPath: WATCH_PATH }] ];

/**
 * Builds a page double whose every document load settles at once with a null response, which the navigator never reads.
 * @returns The page double.
 */
function makeLoadPage(): FakePage {

  return makeFakePage({ onGoto: (call) => { call.resolve(null); } });
}

/**
 * Narrows a neutral profile to what the strategy requires: the HBO Max selection strategy and a non-null channel selector.
 * @param channelSelector - The channel name the strategy looks for on the rail.
 * @returns The narrowed profile.
 */
function makeHboProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector }) as ChannelSelectionProfile;
}

/**
 * Puts a page on a URL through the HBO Max strategy's own navigator, asserting on the way that the strategy registers one.
 * @param page - The page double to navigate.
 * @param url - The address to hand the navigator.
 */
async function navigateHbo(page: Page, url: string): Promise<void> {

  const navigate = hboProvider.strategy.navigate;

  assert.ok(navigate, "the HBO Max strategy registers its own navigator");

  await navigate(page, url, {});
}

// The plain load wait's goto options under the default ceiling: Puppeteer's own timer just past that ceiling, so the page wait decides how long the load may
// take, and no wait option of another kind.
const PLAIN_LOAD = { timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS };

/**
 * Reads back the arguments of every document load a page double received. The navigator loads with the plain load wait, which is a load handed its URL and
 * the options that set Puppeteer's own timer past the load's ceiling and nothing more, so a row reads the whole argument list rather than the URL alone: a
 * wait option beside the URL is a load under another wait.
 * @param fake - The page double to read.
 * @returns Each load's arguments, in issue order.
 */
function loadArguments(fake: FakePage): (readonly unknown[])[] {

  return fake.navigations.map((call) => call.args);
}

afterEach(() => {

  // The channel cache is module state, so every test starts from the empty cache a browser restart produces.
  hboProvider.strategy.clearCache?.();
});

describe("HBO Max navigator", () => {

  test("is registered on the strategy, so every navigation and reload of an HBO Max profile goes through it", () => {

    assert.ok(hboProvider.strategy.navigate, "the HBO Max strategy declares a navigator");
  });

  test("enters the channel hub in place of the home page, with or without the trailing slash, under the plain load wait", async () => {

    // The URL parser normalizes the root path, so the home page's address with no trailing slash takes the same route as the address that carries it.
    const withSlash = makeLoadPage();
    const withoutSlash = makeLoadPage();

    await navigateHbo(withSlash.page, HOME_URL);
    await navigateHbo(withoutSlash.page, "https://play.hbomax.com");

    for(const fake of [ withSlash, withoutSlash ]) {

      assert.deepEqual(loadArguments(fake), [[ HUB_URL, PLAIN_LOAD ]], "one document load, to the hub, under the plain load wait");
    }
  });

  test("loads a watch URL as given", async () => {

    // The warm path: a cached or persisted watch URL is the channel's own page, and sending it to the hub would cost every warm tune its shortcut.
    const fake = makeLoadPage();

    await navigateHbo(fake.page, WATCH_URL);

    assert.deepEqual(loadArguments(fake), [[ WATCH_URL, PLAIN_LOAD ]], "one document load, to the watch URL unchanged, under the plain load wait");
  });

  test("loads the hub as given when handed the hub, which is a reload of a page on the hub", async () => {

    // The reload function hands the navigator the page's own URL, and a page that entered at the hub reloads as the hub.
    const fake = makeLoadPage();

    await navigateHbo(fake.page, HUB_URL);

    assert.deepEqual(loadArguments(fake), [[ HUB_URL, PLAIN_LOAD ]], "one document load, to the hub unchanged, under the plain load wait");
  });

  test("loads a content page a user names as given", async () => {

    // A selector-less channel naming a content page plays where it loads, so only the home page is ever rerouted.
    const fake = makeLoadPage();

    await navigateHbo(fake.page, CONTENT_URL);

    assert.deepEqual(loadArguments(fake), [[ CONTENT_URL, PLAIN_LOAD ]], "one document load, to the content page unchanged, under the plain load wait");
  });

  test("loads a content page whose path carries no watch segment as given", async () => {

    // The navigator tells the home page apart by its path alone, so a content page with no watch segment loads as given just as one with it does.
    const fake = makeLoadPage();

    await navigateHbo(fake.page, SERIES_URL);

    assert.deepEqual(loadArguments(fake), [[ SERIES_URL, PLAIN_LOAD ]], "one document load, to the content page unchanged, under the plain load wait");
  });

  test("loads an address the URL parser refuses as given, rather than throwing before the load", async () => {

    /* The navigator reads a path only from an address the parser accepts, so an address it refuses is not the home page and goes to the document load
     * unchanged, as it would on a strategy with no navigator. The row awaits the navigator, so a parser error thrown ahead of the load fails the row.
     */
    const fake = makeLoadPage();

    await navigateHbo(fake.page, UNPARSEABLE_URL);

    assert.deepEqual(loadArguments(fake), [[ UNPARSEABLE_URL, PLAIN_LOAD ]], "one document load, to the address unchanged, under the plain load wait");
  });
});

describe("HBO Max hub entry log line", () => {

  // The debug lines emitted during a row, captured off the same emitter the web UI's log stream reads. The navigator announces the hub entry only at debug level,
  // so the category has to be on for the line to be observable at all.
  let debugLines: string[] = [];
  let unsubscribe: Nullable<() => void> = null;

  before(() => {

    initDebugFilter("tuning:hbo");
  });

  after(() => {

    initDebugFilter("");
  });

  beforeEach(() => {

    debugLines = [];
    unsubscribe = subscribeToLogs((entry) => {

      if(entry.level === "debug") {

        debugLines.push(entry.message);
      }
    });
  });

  afterEach(() => {

    unsubscribe?.();
    unsubscribe = null;
  });

  test("announces the hub entry for the home page and for nothing else", async () => {

    // Every address but the home page loads as given and has nothing to announce, so the one line the home page emits is the reroute itself.
    await navigateHbo(makeLoadPage().page, WATCH_URL);
    await navigateHbo(makeLoadPage().page, CONTENT_URL);
    await navigateHbo(makeLoadPage().page, HUB_URL);

    assert.deepEqual(debugLines, [], "a watch page, a content page and the hub, each loaded as given, announced nothing");

    await navigateHbo(makeLoadPage().page, HOME_URL);

    assert.deepEqual(debugLines, [HUB_ENTRY_LINE], "the home page announced its entry at the hub exactly once");
  });
});

describe("HBO Max tune from a cold cache", () => {

  // A rail read listing HBO Hits beside HBO, its page reads answered in the rail fixture's order.
  const HITS_RAIL_ANSWERS: readonly unknown[] = [ undefined, [ { name: "HBO", watchPath: WATCH_PATH }, { name: "HBO Hits", watchPath: "/channel/watch/hits/1" } ] ];

  /**
   * Builds a page double that carries a cold tune: every document load and selector wait settles at once unless the row answers the loads itself, and the rail
   * read's page reads answer from the rail answers given in the order the strategy issues them, the settling read's later reads answering as the last one does.
   * @param answers - The rail read's page answers, the rail fixture's unless a row reads another rail.
   * @param onGoto - Answers each document load, settling it at once unless the row hands its own.
   * @returns The page double.
   */
  function makeColdTunePage(answers: readonly unknown[] = RAIL_READ_ANSWERS, onGoto: FakePageOptions["onGoto"] = (call): void => { call.resolve(null); }): FakePage {

    return makeFakePage({

      documentReadyState: "complete",
      onEvaluate: (call, index) => {

        call.resolve(answers[Math.min(index, answers.length - 1)]);
      },
      onGoto,
      onWaitForSelector: (call) => { call.resolve({}); }
    });
  }

  /**
   * Runs a cold tune naming HBO from the home page, which enters the hub, reads the rail and caches HBO's watch URL on the way to loading it.
   * @param fake - The page double the tune runs on.
   * @param settle - The row's settle on its mock timers.
   */
  async function tuneHboCold(fake: FakePage, settle: PauseSettle): Promise<void> {

    await settle(navigateHbo(fake.page, HOME_URL));

    assert.deepEqual(await settle(hboProvider.strategy.execute(fake.page, makeHboProfile("HBO"))), { success: true }, "the cold tune found HBO on the rail");
  }

  test("a tune naming the home page enters the hub, reads the rail and loads the watch page, and the next tune loads the cached watch URL", async (t) => {

    // One page carries the cold tune and the warm one, so the navigations it records are the whole route: the hub, the watch page the cold tune chose, then the
    // warm tune's load.
    const settle = mockPagePauses(t);
    const fake = makeColdTunePage();

    await tuneHboCold(fake, settle);

    assert.deepEqual(loadedUrlsOf(fake), [ HUB_URL, WATCH_URL ], "the page entered at the hub, then loaded the channel's watch page");
    assert.ok(fake.evaluations.every((call) => call.args[1] === RAIL_SELECTOR), "every page read targeted the hub's channel rail: the scroll and the tile reads");

    const resolved = await hboProvider.strategy.resolveDirectUrl?.("HBO", fake.page);

    assert.equal(resolved, WATCH_URL, "the rail read cached the channel's watch URL for the next tune");

    await settle(navigateHbo(fake.page, resolved));

    assert.deepEqual(loadedUrlsOf(fake), [ HUB_URL, WATCH_URL, WATCH_URL ], "the warm tune loaded the cached watch URL as given");

    // The strategy's cache clear, which a browser restart runs, empties the cache this tune filled, since watch URLs cached in one browser session may be stale in
    // the next.
    hboProvider.strategy.clearCache?.();

    assert.equal(await hboProvider.strategy.resolveDirectUrl?.("HBO", fake.page), null, "the cache clear empties the cache the cold tune filled");
  });

  test("resolves a selector typed with a straight apostrophe to a rail name written with a curly one", async (t) => {

    // The rail read files each channel under its normalized name, and the lookup normalizes the selector the same way.
    const settle = mockPagePauses(t);
    const fake = makeColdTunePage([ undefined, [{ name: "HBO Kim\u2019s", watchPath: WATCH_PATH }] ]);

    await settle(navigateHbo(fake.page, HOME_URL));

    assert.deepEqual(await settle(hboProvider.strategy.execute(fake.page, makeHboProfile("HBO Kim's"))), { success: true }, "the tune finds the curly name");
    assert.equal(await hboProvider.strategy.resolveDirectUrl?.("HBO Kim's", fake.page), WATCH_URL, "and the next tune resolves it from the cache");
    assert.equal(await hboProvider.strategy.resolveDirectUrl?.("HBO Kim\u2018s", fake.page), WATCH_URL, "as does a selector typed with a curly apostrophe");
  });

  test("a watch page that never loads gives up at the navigation timeout, its answer keeping its prefix", async (t) => {

    // The watch page loads on the tune path, so its ceiling is the navigation timeout. A page that never loads and shows no progress gives up there, before the
    // stall window, and the answer carries the give-up after its own prefix and the give-up itself as its cause. The rail read's pauses and the load's ceiling
    // together run past the default settle's cap, so the row settles the tune on a longer one.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeColdTunePage(RAIL_READ_ANSWERS, (call): void => {

      if(call.args[0] !== WATCH_URL) {

        call.resolve(null);
      }
    });

    await settleOnMockTimers(navigateHbo(fake.page, HOME_URL), { timers: t.mock.timers });

    const { cause, ...answer } = await settleOnMockTimers(hboProvider.strategy.execute(fake.page, makeHboProfile("HBO")), { maxSteps: 300,
      timers: t.mock.timers });

    assert.deepEqual(answer, { reason: "Failed to navigate to HBO Max watch page: The wait for the page at " + WATCH_URL + " to load reached its " +
      formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity.", success: false },
    "the load gave up at the navigation timeout, answered with its prefix and the give-up");
    assert.ok(isPageWaitError(cause) && (cause.kind === "ceiling"), "and the answer carries the load's give-up as its cause");
  });

  test("after a cold tune, invalidating HBO's direct URL leaves the next tune nothing to resolve", async (t) => {

    // A tune whose cached watch URL failed to play invalidates it, so the tune after it reads the rail again rather than loading the same page.
    const settle = mockPagePauses(t);
    const fake = makeColdTunePage();

    await tuneHboCold(fake, settle);

    assert.equal(await hboProvider.strategy.resolveDirectUrl?.("HBO", fake.page), WATCH_URL, "precondition: the cold tune cached HBO's watch URL");

    hboProvider.strategy.invalidateDirectUrl?.("HBO");

    assert.equal(await hboProvider.strategy.resolveDirectUrl?.("HBO", fake.page), null, "the invalidated watch URL resolves to nothing");
  });

  test("a tune's rail read replaces the cached lineup, dropping a channel the rail lacks", async (t) => {

    const settle = mockPagePauses(t);

    await tuneHboCold(makeColdTunePage(HITS_RAIL_ANSWERS), settle);

    assert.deepEqual(hboProvider.getCachedChannels()?.map((channel) => channel.name), [ "HBO", "HBO Hits" ], "precondition: the first tune cached HBO and HBO Hits");

    await tuneHboCold(makeColdTunePage(), settle);

    assert.deepEqual(hboProvider.getCachedChannels()?.map((channel) => channel.name), ["HBO"], "the second tune's rail replaced the lineup, dropping HBO Hits");
  });
});

/* The profile screen describe drives HBO Max's "Who's watching?" screen through the rail's first wait. The page starts on the screen's route, as a hub load can
 * leave it; the first profile's press lands on the home page, or on the PIN prompt for a locked profile; the hub is loaded back through the strategy's own
 * navigator; and the rail's page reads answer in the order the strategy issues them, as every other row's do, the pass's own reads answered by name apart from
 * them.
 */
describe("HBO Max's profile screen", () => {

  const PICKER_URL = "https://play.hbomax.com/profile-picker";
  const PIN_URL = "https://play.hbomax.com/confirm-pin";
  const HBO_CHOSE = "Automatically chose the first profile on HBO Max's profile selection screen.";
  const HBO_STAYED_OPEN = "HBO Max's profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
    "profile the first one in your HBO Max account, or click any HBO Max channel's login icon in the channel table and choose another profile.";

  let lines: string[] = [];
  let unsubscribe: Nullable<() => void> = null;

  beforeEach(() => {

    lines = [];
    unsubscribe = subscribeToLogs((entry) => { lines.push(entry.message); });
  });

  afterEach(() => {

    unsubscribe?.();
    unsubscribe = null;
    hboProvider.strategy.clearCache?.();
  });

  /**
   * Builds a page double on HBO Max's profile screen.
   * @param pressLandsOn - Where the first profile's press lands.
   * @returns The page double.
   */
  function makeScreenPage(pressLandsOn: string): FakePage {

    let railReads = 0;

    const fake = makeFakePage({

      documentReadyState: "complete",
      onEvaluate: (call) => {

        switch((call.args[0] as { name?: string }).name) {

          case "readProfilePickerTile": {

            call.resolve(fake.page.url().startsWith(PICKER_URL) ? "Alex" : null);

            return;
          }

          case "locateSelectorCoordinate": {

            call.resolve({ x: 10, y: 10 });

            return;
          }

          case "isSelectorAtPoint": {

            call.resolve(true);

            return;
          }

          default: {

            call.resolve(RAIL_READ_ANSWERS[Math.min(railReads++, RAIL_READ_ANSWERS.length - 1)]);
          }
        }
      },
      onGoto: (call) => {

        fake.setUrl(String(call.args[0]));
        call.resolve(null);
      },
      onMouseClick: (call) => {

        fake.setUrl(pressLandsOn);
        call.resolve(undefined);
      },
      onWaitForSelector: (call) => {

        // The rail renders wherever the screen is not showing, and a wait made over the screen is left to the pass, which abandons it.
        if(!fake.page.url().startsWith(PICKER_URL)) {

          call.resolve({});
        }
      },
      url: PICKER_URL
    });

    return fake;
  }

  test("a tune whose hub routed to the screen passes it, loads the hub back, reads the rail and loads the watch page", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeScreenPage(HOME_URL);
    const result = await settle(hboProvider.strategy.execute(fake.page, makeHboProfile("HBO")));

    assert.deepEqual(result, { success: true }, "the tune found HBO on the rail past the screen");
    assert.deepEqual(loadedUrlsOf(fake), [ HUB_URL, WATCH_URL ], "the hub was loaded back from the home page, then the channel's watch page");
    assert.equal((fake.navigations[0]?.args[1] as { timeout?: number } | undefined)?.timeout, CONFIG.streaming.navigationTimeout + NAVIGATION_RELEASE_MARGIN_MS,
      "the load back ran under a ceiling of the navigation timeout, the goto's timer just past it, as a tune's load back does");
    assert.equal(fake.mouseClicks.length, 1, "the first profile was pressed once");
    assert.ok(lines.includes(HBO_CHOSE), "the choice is logged");
  });

  test("a tune whose first profile is locked ends on the pass's own error rather than a missing rail", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeScreenPage(PIN_URL);

    await assert.rejects(settle(hboProvider.strategy.execute(fake.page, makeHboProfile("HBO"))), { constructor: ProfilePickerError, message: HBO_STAYED_OPEN },
      "the pass's own error leaves the strategy");
    assert.ok(lines.includes(HBO_STAYED_OPEN), "the pass's warning is logged");
    assert.deepEqual(loadedUrlsOf(fake), [], "and nothing was loaded back");
  });
});

describe("HBO Max channel discovery", () => {

  // The rail read's calls a row can hold open, and where the double hands the held call: the wait for the rail's first tile, which is the selector wait after the
  // rail's own, or the first tile read, which the settling read follows with reads of its own.
  interface RailHold {

    call: "anchorWait" | "extraction";
    onHeld: (call: PendingPageCall<unknown>) => void;
  }

  // The held rail's tiles, and a later rail over the same account where HBO Family joins and HBO Hits leaves.
  const HELD_TILES = [ { name: "HBO", watchPath: WATCH_PATH }, { name: "HBO Hits", watchPath: "/channel/watch/hits/1" } ];
  const LATE_TILES = [ { name: "HBO", watchPath: WATCH_PATH }, { name: "HBO Family", watchPath: "/channel/watch/family/1" } ];

  /**
   * Builds a page double on the hub whose rail read answers with the tiles given: every selector wait settles, and the rail read's page reads answer the scroll, then
   * each tile read with the tiles. A call a row holds is handed to the row unanswered instead.
   * @param tiles - The tiles the extraction reads.
   * @param hold - The call a row holds open, and where the double hands it.
   * @returns The page double.
   */
  function makeRailPage(tiles: { name: string; watchPath: string }[], hold?: RailHold): FakePage {

    return makeFakePage({

      documentReadyState: "complete",
      onEvaluate: (call, index) => {

        if((hold?.call === "extraction") && (index === 1)) {

          hold.onHeld(call);

          return;
        }

        call.resolve((index === 0) ? undefined : tiles);
      },
      onWaitForSelector: (call, index) => {

        if((hold?.call === "anchorWait") && (index === 1)) {

          hold.onHeld(call);

          return;
        }

        call.resolve({});
      }
    });
  }

  test("reads the rail on every call with a complete lineup cached, and the new read replaces it", async (t) => {

    const settle = mockPagePauses(t);

    await settle(hboProvider.discoverChannels(makeRailPage([{ name: "HBO", watchPath: WATCH_PATH }]).page));

    assert.ok(hboProvider.getCachedChannels(), "precondition: the first read left a complete lineup cached");

    const { channels: second } = await settle(hboProvider.discoverChannels(makeRailPage([{ name: "HBO Hits", watchPath: "/channel/watch/hits/1" }]).page));

    assert.deepEqual(second.map((channel) => channel.name), ["HBO Hits"], "the second call answered what its own read found");
    assert.deepEqual(hboProvider.getCachedChannels()?.map((channel) => channel.name), ["HBO Hits"], "and that read replaced the cached lineup");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    // The page closes while the extraction is out, so the walk finishes that read and fills its draft before it returns: the only rule standing between the
    // draft and the live cache is the closed page.
    const settle = mockPagePauses(t);

    await settle(hboProvider.discoverChannels(makeRailPage(HELD_TILES).page));

    const extraction = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeRailPage(LATE_TILES, { call: "extraction", onHeld: extraction.resolve });
    const walk = hboProvider.discoverChannels(fake.page);

    const heldRead = await settle(extraction.promise);

    fake.setClosed(true);
    heldRead.resolve(LATE_TILES);

    assert.deepEqual((await settle(walk)).channels.map((channel) => channel.name), [ "HBO", "HBO Family" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(hboProvider.getCachedChannels()?.map((channel) => channel.name), [ "HBO", "HBO Hits" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when its read lands after the close", async (t) => {

    // The page closes while the wait for the rail's first tile is out, so the tile counts and the extraction run on a closed page and land in the draft after the
    // close. That wait comes before the rail read's settling reads, so the walk issues it with the mocked clock unmoved.
    const settle = mockPagePauses(t);

    await settle(hboProvider.discoverChannels(makeRailPage(HELD_TILES).page));

    const anchorWait = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeRailPage(LATE_TILES, { call: "anchorWait", onHeld: anchorWait.resolve });
    const walk = hboProvider.discoverChannels(fake.page);
    const heldWait = await anchorWait.promise;

    fake.setClosed(true);
    heldWait.resolve({});

    assert.deepEqual((await settle(walk)).channels.map((channel) => channel.name), [ "HBO", "HBO Family" ], "the walk answers the read it made after the close");
    assert.deepEqual(hboProvider.getCachedChannels()?.map((channel) => channel.name), [ "HBO", "HBO Hits" ], "and the held lineup stands");
  });
});

describe("HBO Max's guide waits", () => {

  test("a rail that fills in is read once the count of tiles the read keeps has held, and marks the whole lineup", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call, index) => { call.resolve((index < 2) ? [] : HITS_TILES); },
      onWaitForSelector: (call) => { call.resolve({}); } });
    const { channels, complete } = await settle(hboProvider.discoverChannels(fake.page));

    assert.deepEqual(channels.map((channel) => channel.name), [ "HBO", "HBO Hits" ], "the read is the rail's last count, a tile with no name reading as no tile");
    assert.equal(complete, true, "and it held, so it claims the whole lineup");
  });

  test("a first tile that never renders gives up at its five-second window, as a missing rail", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call) => { call.resolve(undefined); }, onWaitForSelector: (call, index) => {

      if(index === 0) {

        call.resolve({});
      }
    } });
    const { channels } = await settleOnMockTimers(hboProvider.discoverChannels(fake.page), { maxSteps: 200, timers: t.mock.timers });

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(Date.now(), 5000, "at the first tile's own window");
  });

  test("a rail still changing under a stream answers at the video timeout, unmarked, so a cold cache answers null", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const tilesOf = (count: number): { name: string; watchPath: string }[] => Array.from({ length: count }, (_, row) => ({ name: "Channel " + String(row),
      watchPath: "/channel/watch/" + String(row) }));
    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call, index) => { call.resolve(tilesOf(index)); },
      onWaitForSelector: (call) => { call.resolve({}); } });
    const { complete } = await settleOnMockTimers(runWithStreamContext({ streamId: "hbo-lapse" }, async () => hboProvider.discoverChannels(fake.page)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.ok((Date.now() >= CONFIG.streaming.videoTimeout) && (Date.now() < (CONFIG.streaming.videoTimeout + 1000)),
      "the wait gave up at the tune's window, on the steps' grain");
    assert.equal(complete, false, "the read claims nothing");
    assert.equal(hboProvider.getCachedChannels(), null, "so a cold cache answers nothing");
  });

  test("a tune whose rail is still changing under a stream leaves the held lineup standing", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const tilesOf = (count: number): { name: string; watchPath: string }[] => Array.from({ length: count }, (_, row) => ({ name: "Channel " + String(row),
      watchPath: "/channel/watch/" + String(row) }));
    const settle = async <T>(work: Promise<T>): Promise<T> => settleOnMockTimers(work, { maxSteps: 400, stepMs: 500, timers: t.mock.timers });
    const held = makeFakePage({ documentReadyState: "complete", onEvaluate: (call) => { call.resolve(tilesOf(2)); },
      onWaitForSelector: (call) => { call.resolve({}); } });

    await settle(hboProvider.discoverChannels(held.page));

    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call, index) => { call.resolve(tilesOf(index + 3)); },
      onGoto: (call) => { call.resolve(null); }, onWaitForSelector: (call) => { call.resolve({}); } });

    await settle(runWithStreamContext({ streamId: "hbo-tune-lapse" }, async () => hboProvider.strategy.execute(fake.page, makeHboProfile("Channel 0"))));

    assert.equal(hboProvider.getCachedChannels()?.length, 2, "the tune's unsettled read replaces no complete lineup");
  });

  test("a walk whose guide is still loading holds its rail wait past the video timeout, to the walk's budget", async () => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    const { clock, settle } = rowClock();
    const fake = makeFakePage({ clock, documentReadyState: "interactive" });
    const startedAt = clock.monotonic();
    const { channels } = await settle(hboProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(clock.monotonic() - startedAt, DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its wait, past the video timeout");
  });
});
