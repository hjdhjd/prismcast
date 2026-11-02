/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hulu.test.ts: Unit tests for the Hulu Live TV provider module. The guide is virtualized, so the strategy drives a scroll-and-read loop rather than one big
 * read - which is what makes a page stub worth building here: it serves each evaluate by the source of the function handed to it, and every scroll the strategy
 * asks for is recorded. Those scroll counts are the instrument. A warm tune that scrolls once went straight to the row it remembered; a warm tune that scrolls
 * more than once fell back to searching for it.
 *
 * The describes split by behavior surface rather than by export, following the module's single provider object: the warm-cache shortcut, the fast-path
 * resolution that can end a cold tune before it ever reaches the click, and the opening of the guide's channel list, with the guide entry and the discovery walk
 * each introduced where its describe begins.
 *
 * What the shortcut has to get right is row recognition. It scrolls to a row number it cached, reads what rendered there, and has to decide whether the channel
 * it wants is on screen - and the name it asked for is frequently not the name that row displays. A local affiliate is filed under its network name and renders
 * as its call sign; a channel whose guide name differs from the user's channelSelector by punctuation is filed under the guide's spelling and found through a
 * fuzzy key. Both cases are one cache entry reachable by two names, so entry identity is what recognizes the row, and both are asserted below.
 *
 * A tune and a discovery walk pause on the system clock between their steps - a click's settle, a scroll's, the profile screen's clear poll - and the provider
 * takes no clock, so a row that reaches a pause puts its pauses on the runner's mock timers through mockPagePauses and awaits the provider through the settle
 * it returns, which steps the mocked clock until the provider answers.
 */
import type { ChannelSelectionProfile, DocumentLoadBudget, Nullable } from "../../types/index.ts";
import type { FakePage, PauseSettle, PendingPageCall } from "../../testing.helpers.ts";
import { TimeLimitError, initDebugFilter, registerAbortController, runWithStreamContext, subscribeToLogs, unregisterAbortController } from "../../utils/index.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { findCurrentEabFromPrograms, huluProvider } from "./hulu.ts";
import { flushMicrotasks, isDocumentReadinessRead, loadedUrlsOf, makeDocumentResponse, makeFakePage, mockPagePauses, settleOnMockTimers } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/index.ts";
import { DISCOVERY_WALK_TIMEOUT } from "./shared.ts";
import type { HuluListingProgram } from "./hulu.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../profilePicker.ts";
import assert from "node:assert/strict";
import { isCaptureInfrastructureError } from "../../streaming/recovery.ts";
import { isPageWaitError } from "../pageWait.ts";
import { makeProfile } from "../../config/profiles.helpers.ts";

// One guide row as readRenderedChannels reads it out of the DOM: the lowercased data-testid name it matches on, the original-cased display name, and the
// zero-based row number recovered from the row's screen-reader text.
interface RenderedRow {

  readonly displayName: string;
  readonly name: string;
  readonly rowNumber: number;
}

interface GuidePage {

  // Every coordinate pair clicked, in order.
  readonly clicks: { x: number; y: number }[];

  // Every channel name the strategy asked to locate an on-now cell for, in order. The last one is the row it actually clicked.
  readonly locates: string[];

  // How many times the held playlist was released, which the click path does and a resolved fast path does not.
  readonly releases: () => number;

  // How many times the strategy asked the in-page interceptor whether it had already resolved the tune itself.
  readonly resolveChecks: () => number;

  // Every scroll offset the strategy asked for, in order. Its length is the probe count that separates a shortcut from a search.
  readonly scrolls: number[];

  // Swaps the rows the guide renders, standing in for a different market's lineup.
  readonly setLineup: (rows: RenderedRow[]) => void;

  // Makes the in-page interceptor report that it resolved the tune on its own, which is the fast path a cold tune can end on.
  readonly setSelfResolved: (resolved: boolean) => void;

  // The Page-shaped stub to hand the provider.
  readonly stub: Page;

  // Every selector the strategy waited for, in order.
  readonly waits: string[];
}

// What a guide stub can be told to withhold: selectors whose first wait rejects, and the tab's layout, which leaves the pointer click answering false. It can also
// lay the "Who's Watching?" screen over the guide from the start, which a press on its first profile either clears or leaves standing.
interface GuidePageOptions {

  readonly profileScreen?: "clears" | "stays";
  readonly rejectFirstWaits?: readonly string[];
  readonly tabUnlocated?: boolean;
}

// A guide tall enough to search but short enough to read: the first probe lands on row 9 and the whole lineup renders in one window there.
const TOTAL_ROWS = 20;

// Where the Channels tab sits in the guide fixture's viewport. The strategy resolves the tab's own center before clicking it, so this is the point the click
// lands on and the point a row reads back.
const TAB_CENTER = { x: 120, y: 60 };

// The guide's rows, which the strategy waits for once the Channels tab is open.
const GUIDE_ROW_SELECTOR = "[data-testid=\"live-guide-row\"]";

// Where the on-now cell sits in the guide fixture's viewport, the click that ends a tune's selection.
const ON_NOW_CENTER = { x: 10, y: 20 };

// Where the "Who's Watching?" screen's first profile sits in the guide fixture's viewport, and the name its tile reads as.
const TILE_CENTER = { x: 300, y: 200 };
const PROFILE_NAME = "Switch profile to Alex";

// The lines the profile picker pass logs on Hulu's screen: the choice of its first profile, and the warning for a screen that stays open after it.
const HULU_CHOSE = "Automatically chose the first profile on Hulu's profile selection screen.";
const HULU_STAYED_OPEN = "Hulu's profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked profile " +
  "the first one in your Hulu account, or click any Hulu channel's login icon in the channel table and choose another profile.";

/* An affiliate market. The call sign occupies the DOM position where its network name would sort, which is exactly what position inference reads: "abc" sorts
 * after "aaa" and before "zulu", and the only call-sign-shaped row between those two anchors is the affiliate.
 */
const AFFILIATE_LINEUP: RenderedRow[] = [

  { displayName: "AAA Network", name: "aaa", rowNumber: 4 },
  { displayName: "WXXD", name: "wxxd", rowNumber: 5 },
  { displayName: "Zulu", name: "zulu", rowNumber: 6 }
];

// A lineup carrying a channel whose guide spelling differs from the channelSelector a user would write for it only by punctuation and spacing.
const PUNCTUATED_LINEUP: RenderedRow[] = [

  { displayName: "AAA Network", name: "aaa", rowNumber: 4 },
  { displayName: "C-SPAN 3", name: "c-span 3", rowNumber: 5 },
  { displayName: "Zulu", name: "zulu", rowNumber: 6 }
];

/* makeGuidePage returns a Page-shaped stub for the surfaces guideGridStrategy touches. Every evaluate is dispatched by the source of the page function it was
 * handed, because the strategy's reads are distinguished by what they look for in the DOM rather than by any argument: a marker unique to each read picks the
 * canned answer for it. An evaluate whose source matches nothing throws rather than returning undefined, so a read this stub does not know about surfaces as a
 * failure naming itself instead of as a mystery further down the strategy.
 */
function makeGuidePage(rows: RenderedRow[] = [], options: GuidePageOptions = {}): GuidePage {

  const clicks: { x: number; y: number }[] = [];
  const locates: string[] = [];
  const rejectOnce = new Set(options.rejectFirstWaits);
  const scrolls: number[] = [];
  const waits: string[] = [];

  let lineup = rows;
  let releases = 0;
  let resolveChecks = 0;
  let screenShows = options.profileScreen !== undefined;
  let selfResolved = false;

  const evaluate = async (pageFunction: unknown, ...args: unknown[]): Promise<unknown> => {

    const source = String(pageFunction);

    await Promise.resolve();

    // The page wait's read of the document's readiness, which every guide wait makes as it starts, finds a parsed document.
    if(isDocumentReadinessRead(pageFunction)) {

      return "complete";
    }

    // The profile picker pass's reads, recognized by their names in their source: whether the screen shows, and its first profile's name while it does.
    if(source.includes("readProfilePickerOverlay")) {

      return { present: screenShows };
    }

    if(source.includes("readProfilePickerTile")) {

      return screenShows ? PROFILE_NAME : null;
    }

    // The coordinate resolver behind every pointer click, recognized by the rectangle it re-reads once the element has been scrolled into view. The screen's
    // profile resolves to its own point, and a tab with no layout resolves to nothing, which is the pointer click answering false.
    if(source.includes("scrolled")) {

      if(String(args[0]).includes("ProfileSelectorModal")) {

        return TILE_CENTER;
      }

      return (options.tabUnlocated === true) ? null : TAB_CENTER;
    }

    // The hit test the pointer click runs at those coordinates, recognized by its point lookup. The tab is always what paints there in this fixture.
    if(source.includes("elementFromPoint")) {

      return true;
    }

    // The grid metadata read. A 100px row height makes every scroll offset the row index times a round number.
    if(source.includes("spacerHeight")) {

      return { gridDocTop: 0, rowHeight: 100, totalRows: TOTAL_ROWS };
    }

    // The scroll that brings a row range into the render window.
    if(source.includes("documentElement.scrollTop")) {

      scrolls.push(args[0] as number);

      return undefined;
    }

    // The rendered-row read. Its screen-reader lookup is what distinguishes it from the other reads over the same containers.
    if(source.includes("sr-only")) {

      return lineup;
    }

    // The fast path's two mechanisms: injecting a captured channel into the held playlist request, and asking whether the interceptor got there first.
    if(source.includes("__prismcastResolveDirectTune")) {

      return false;
    }

    if(source.includes("__prismcastIsDirectTuneResolved")) {

      resolveChecks++;

      return selfResolved;
    }

    if(source.includes("__prismcastReleasePlaylist")) {

      releases++;

      return undefined;
    }

    // The post-failure click diagnostics, which only run once every click attempt has been spent.
    if(source.includes("elementsFromPoint")) {

      return { elementStack: [], hydrated: true, onNowFound: true, pageAge: 0 };
    }

    // The on-now cell lookup, keyed by the name the strategy decided to click.
    if(source.includes("LiveGuideProgram--first")) {

      locates.push(String(args[0]));

      return ON_NOW_CENTER;
    }

    throw new Error("Unserved evaluate shape: " + source.slice(0, 160));
  };

  const stub = {

    $eval: async (): Promise<undefined> => {

      await Promise.resolve();

      return undefined;
    },
    evaluate,
    isClosed: (): boolean => false,
    keyboard: {

      press: async (): Promise<undefined> => {

        await Promise.resolve();

        return undefined;
      }
    },
    mouse: {

      // A press on the screen's first profile clears a screen that clears, and leaves one that stays.
      click: async (x: number, y: number): Promise<undefined> => {

        clicks.push({ x, y });

        if((x === TILE_CENTER.x) && (y === TILE_CENTER.y) && (options.profileScreen === "clears")) {

          screenShows = false;
        }

        await Promise.resolve();

        return undefined;
      }
    },

    // The guide waits run through the page wait, which listens to the page while it runs; the stub delivers no page events, so each wait answers when its
    // selector does.
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },

    // Every wait is logged, and a selector on the reject list fails its first wait the way a lapsed wait does, answering every later one.
    waitForSelector: async (selector: string): Promise<null> => {

      waits.push(selector);

      await Promise.resolve();

      if(rejectOnce.delete(selector)) {

        throw new Error("Waiting failed for " + selector + ".");
      }

      return null;
    }
  } as unknown as Page;

  return {

    clicks,
    locates,
    releases: (): number => releases,
    resolveChecks: (): number => resolveChecks,
    scrolls,
    setLineup: (next: RenderedRow[]): void => {

      lineup = next;
    },
    setSelfResolved: (resolved: boolean): void => {

      selfResolved = resolved;
    },
    stub,
    waits
  };
}

// makeHuluProfile narrows a neutral profile to what the strategy requires. It carries no play selector, so the tune completes on the on-now cell click rather
// than waiting for a play button that this fixture's page would never render.
function makeHuluProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { listSelector: "#CHANNELS", strategy: "guideGrid" }, channelSelector }) as ChannelSelectionProfile;
}

// Every log line emitted during a test, captured off the same emitter the web UI's log stream reads.
let captured: string[] = [];
let unsubscribe: Nullable<() => void> = null;

before(() => {

  // The shortcut announces itself only at debug level, so the category has to be on for the branch to be observable at all.
  initDebugFilter("tuning:hulu");
});

after(() => {

  initDebugFilter("");
});

beforeEach(() => {

  captured = [];
  unsubscribe = subscribeToLogs((entry) => { captured.push(entry.message); });
});

afterEach(() => {

  unsubscribe?.();
  unsubscribe = null;

  // The channel cache is module state, so every test starts from the empty cache a browser restart produces.
  huluProvider.strategy.clearCache?.();
});

describe("warm guide cache shortcut", () => {

  test("scrolls straight to a local affiliate's row and clicks its call sign", async (t) => {

    /* The first tune has to find the affiliate the hard way: the search converges on the window where "abc" would sort, position inference names the call sign
     * sitting there, and the cross-reference files the network name against the affiliate's own cache entry. That alias is what the second tune resolves, and
     * the row it lands on renders as "WXXD" rather than as anything named "abc" - so recognizing it is a question about which entry the row belongs to.
     */
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP);

    const cold = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("abc")));

    assert.equal(cold.success, true, "the cold tune finds the affiliate through position inference");
    assert.equal(guide.scrolls.length, 1, "the first tune converges on the affiliate's window in a single probe");

    const coldScrolls = guide.scrolls.length;

    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("abc")));

    assert.ok(captured.some((message) => message.includes("Guide cache hit")), "the second tune enters the shortcut rather than searching from cold");
    assert.equal(guide.scrolls.length - coldScrolls, 1, "the shortcut scrolls once to the remembered row and stops there");
    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.equal(guide.locates.at(-1), "wxxd", "the row that was clicked is the affiliate's call sign, which is what the guide actually renders");
  });

  test("scrolls straight to a row whose guide spelling differs from the channel selector", async (t) => {

    /* The other way one entry answers to two names: a channelSelector written without the guide's spacing resolves through the fuzzy key lookup. The entry the
     * shortcut trusted is filed under the guide's spelling, so the rendered row never carries the name that was asked for.
     */
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(PUNCTUATED_LINEUP);

    const seed = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("C-SPAN 3")));

    assert.equal(seed.success, true, "tuning by the guide's own spelling caches the row");

    const seedScrolls = guide.scrolls.length;

    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("C-SPAN3")));

    assert.ok(captured.some((message) => message.includes("Guide cache hit")), "the fuzzy key resolves to the cached entry and enters the shortcut");
    assert.equal(guide.scrolls.length - seedScrolls, 1, "the shortcut scrolls once to the remembered row and stops there");
    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.equal(guide.locates.at(-1), "c-span 3", "the row that was clicked is the one the guide renders, not the spelling the request used");
  });

  test("opens the Channels tab with a pointer click at the tab's own coordinates", async (t) => {

    /* The guide populates its rows for a page that has seen a pointer, so the tab that opens it is clicked the way the on-now cell is: at a point the page
     * resolved, through the full pointer chain. The order is the other half of the assertion, because the tab click is what makes the rows the on-now click
     * needs exist at all.
     */
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP);

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    assert.equal(result.success, true, "the tune succeeds");
    assert.equal(guide.clicks.length, 2, "the tab and the on-now cell, each clicked once");
    assert.deepEqual(guide.clicks[0], TAB_CENTER, "the tab first, at the point it was located at");
  });

  test("clicks the requested name when the row renders under it", async (t) => {

    // The ordinary case, where the cached entry's key and the rendered row's name are the same string. Nothing about recognizing an aliased row may change what
    // this one does.
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP);

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    const coldScrolls = guide.scrolls.length;

    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.equal(guide.scrolls.length - coldScrolls, 1, "the shortcut scrolls once to the remembered row");
    assert.equal(guide.locates.at(-1), "zulu", "the row clicked is the one that was asked for");
  });
});

describe("cold tune fast path", () => {

  test("returns as soon as the interceptor resolves the tune, skipping the release and the click", async (t) => {

    /* When the in-page interceptor has already swapped the playlist request for the inferred affiliate, the tune is done: there is nothing left to release, no
     * second resolution to attempt, and no cell to click. Each of those three is asserted by its absence, because a resolution that fell through to them would
     * still report success while doing the work twice.
     */
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP);

    guide.setSelfResolved(true);

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("abc")));

    assert.equal(result.success, true, "the resolved fast path is the tune's result");
    assert.equal(guide.resolveChecks(), 1, "the tune stops at the resolution rather than asking again after the search");
    assert.equal(guide.releases(), 0, "a resolved playlist is never released back to the click flow");
    assert.deepEqual(guide.locates, [], "no on-now cell is looked up once the tune is resolved");
    assert.deepEqual(guide.clicks, [TAB_CENTER], "the tab that opened the guide is the only click; no cell click follows the resolution");
  });
});

describe("fetch interceptor install", () => {

  test("removes an interceptor whose install lands after its bound gave up, by the identifier it lands with", async (t) => {

    /* An install the bound gave up on was never recorded for the next replace to remove, so a script that lands afterward would run beside the one a later tune
     * installs, a second patch of window.fetch carrying other tokens. The bound arms on the system clock, so the row drives it through the timer mock.
     */
    const BOUND_MS = 15000;
    const installs: { resolve: (evaluation: { identifier: string }) => void }[] = [];
    const removed: string[] = [];
    const fake = makeFakePage({ onEvaluateOnNewDocument: (call): void => { installs.push(call); } });

    (fake.page as unknown as { removeScriptToEvaluateOnNewDocument: (id: string) => Promise<void> }).removeScriptToEvaluateOnNewDocument =
      async (id: string): Promise<void> => { removed.push(id); };

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const resolving = huluProvider.strategy.resolveDirectUrl?.("Late Network", fake.page);

    for(let turn = 0; (turn < 20) && (installs.length === 0); turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn has to settle before the install count is read again.
      await Promise.resolve();
    }

    assert.equal(installs.length, 1, "precondition: the install is in flight");

    t.mock.timers.tick(BOUND_MS);

    assert.equal(await resolving, null, "the install given up at its bound resolves no direct URL");
    assert.deepEqual(removed, [], "precondition: nothing has landed to remove");

    installs[0]?.resolve({ identifier: "late-interceptor" });

    for(let turn = 0; (turn < 20) && (removed.length === 0); turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn has to settle before the removals are read again.
      await Promise.resolve();
    }

    assert.deepEqual(removed, ["late-interceptor"], "the script that landed late is removed by its own identifier");
  });
});

/* The channel-list describe drives how a tune opens the guide's channel list: the tab's visible wait and its click, then the rows' wait under a short first
 * window and the full one. The tune's policy is that nothing in the list's opening is fatal on its own - a tab that will not open is warned about, and the row
 * wait decides - so each row withholds one step and reads, off the wait log, that the row wait still ran.
 */
describe("guide channel list", () => {

  test("clicks the tab once more when the rows miss their first window", async (t) => {

    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP, { rejectFirstWaits: [GUIDE_ROW_SELECTOR] });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    assert.equal(result.success, true, "the tune succeeds once the rows render");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR, GUIDE_ROW_SELECTOR ], "the tab's wait, the first row window, then the full row wait");
    assert.deepEqual(guide.clicks, [ TAB_CENTER, TAB_CENTER, ON_NOW_CENTER ], "the tab clicked twice before the on-now cell");
    assert.ok(captured.some((message) => message.includes("Retrying tab click for #CHANNELS")), "the retry announces itself");
  });

  test("warns when the tab will not open, and still waits for the rows", async (t) => {

    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP, { rejectFirstWaits: ["#CHANNELS"] });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    assert.equal(result.success, true, "the tune carries on to the rows, which render");
    assert.ok(captured.some((message) => message.includes("Could not click channel list selector #CHANNELS: Waiting failed for #CHANNELS.")),
      "the tab's failure is warned about");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "the row wait runs after the tab's wait failed");
    assert.deepEqual(guide.clicks, [ON_NOW_CENTER], "and no tab click was made, only the on-now cell's");
  });

  test("reaches the row wait when the tab click lands nowhere", async (t) => {

    // The click's answer is not read: a tab with no layout to click answers false, and the list's opening settles and hands over to the row wait as a landed
    // click does, with nothing warned.
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP, { tabUnlocated: true });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    assert.equal(result.success, true, "the tune succeeds on the rows that rendered");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "the tab's wait, then the row wait");
    assert.ok(!captured.some((message) => message.includes("Could not click channel list selector")), "nothing is warned about the click");
    assert.deepEqual(guide.clicks, [ON_NOW_CENTER], "and the on-now cell is the only pointer click");
  });

  test("passes a profile screen over the guide, then opens the channel list", async (t) => {

    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP, { profileScreen: "clears" });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu")));

    assert.equal(result.success, true, "the tune succeeds past the screen");
    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.deepEqual(guide.waits, [ "#CHANNELS", "#CHANNELS", GUIDE_ROW_SELECTOR ], "the tab was waited for again once the screen was passed");
    assert.deepEqual(guide.clicks, [ TILE_CENTER, TAB_CENTER, ON_NOW_CENTER ], "the first profile, the tab, then the on-now cell");
  });

  test("ends the tune on the pass's own error when the profile screen stays, with no tab warning and no row wait", async (t) => {

    // The screen stands over every control in the guide, so a tab that cannot be opened behind it is not warned about and waited past: the tune ends on the
    // sentence the pass logged.
    const settle = mockPagePauses(t);
    const guide = makeGuidePage(AFFILIATE_LINEUP, { profileScreen: "stays" });

    await assert.rejects(settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"))), { constructor: ProfilePickerError, message: HULU_STAYED_OPEN },
      "the pass's own error leaves the strategy");

    assert.ok(captured.includes(HULU_STAYED_OPEN), "the pass's warning is the one logged");
    assert.ok(!captured.some((message) => message.includes("Could not click channel list selector")), "nothing is warned about the tab");
    assert.deepEqual(guide.waits, ["#CHANNELS"], "and no row wait ran");
  });
});

describe("findCurrentEabFromPrograms", () => {

  /* Two back-to-back airings, so the row set covers the inside of a window, the boundary where one hands off to the next, and the gap past both. The windows are
   * built as ISO strings because that is what the listing API returns and what the lookup parses, and the instants are handed in rather than read from the wall
   * clock, so the comparison is exact instead of dependent on when the row runs.
   */
  const programs: HuluListingProgram[] = [

    { airingEnd: new Date(2000).toISOString(), airingStart: new Date(1000).toISOString(), eab: "first" },
    { airingEnd: new Date(3000).toISOString(), airingStart: new Date(2000).toISOString(), eab: "second" }
  ];

  test("answers the program whose window brackets the instant", () => {

    assert.equal(findCurrentEabFromPrograms(programs, 1500), "first", "an instant inside the first window answers the first program");
  });

  test("treats a window's start as inclusive and its end as exclusive", () => {

    // The handoff instant belongs to the airing that starts there, not to the one that ends there, so a boundary read never reports the program just finished.
    assert.equal(findCurrentEabFromPrograms(programs, 2000), "second", "the boundary instant answers the program whose window starts on it");
  });

  test("answers null when nothing is airing", () => {

    assert.equal(findCurrentEabFromPrograms(programs, 3000), null, "an instant past both windows answers null");
    assert.equal(findCurrentEabFromPrograms([], 1500), null, "an empty schedule answers null");
  });
});

/* The guide-entry describe drives the module's one route into the live guide - load the home hub, click the header's Live link, wait for the route to land - which
 * is the one part of this file that observes Hulu's application rather than Hulu's DOM.
 *
 * One instrument carries the rows: the ordered event log records every page call in issue order, so "the hub was loaded before the profile probe ran" is an
 * observation rather than two separate counts.
 */

// The hub the module enters the guide through. It is declared here rather than imported because the module keeps it private: the rows observe which URL was
// requested, which is the behavior, not which constant produced it.
const HULU_HUB_URL = "https://www.hulu.com/hub/home";

// The live guide's own URL, which is what a tune and a discovery walk both ask to be put on.
const HULU_LIVE_URL = "https://www.hulu.com/live";

// The header's Live link, identified by its route because it carries no test id.
const HULU_LIVE_NAV_SELECTOR = "a[href=\"/live\"]";

// Where the Live link sits in the entry fixture's viewport. The route resolves the link's own center and clicks that point, so this is what a row reads back
// off the recorded click.
const LIVE_LINK_CENTER = { x: 640, y: 40 };

// The page double plus the ordered log of what the module asked it to do.
interface EntryPage {

  // Every page call the entry made, in issue order, each naming what it asked for.
  readonly events: string[];

  // The underlying double, for the rows that read a call's recorded arguments directly.
  readonly fake: FakePage;
}

// What a guide-entry row varies about its page double.
interface EntryPageOptions {

  readonly holdSelectors?: readonly string[];
  readonly linkAfterMs?: number;
  readonly loading?: boolean;
  readonly profileScreen?: "clears" | "stays";
  readonly rejectSelectors?: readonly string[];
  readonly routeNeverLands?: boolean;
  readonly routeWaitError?: Error;
  readonly settleMs?: number;
}

/**
 * Builds the page double the guide-entry rows run against. Every asynchronous member is answered as it is issued, so the entry runs to completion without the row
 * driving it, and each answer is logged in issue order first.
 * @param options - The selectors whose waits stay open, a document still loading, the selectors whose waits reject, a route that never lands, which holds the
 *   frame wait open, the error the frame wait rejects with when a row wants it to fail, a "Who's Watching?" screen over the hub from the start, which a press on
 *   its first profile clears or leaves standing, and how long the hub's network takes to settle and the Live link to show once each is waited on, on the
 *   runner's mock timers, each answering at once when unset.
 * @returns The double and its event log.
 */
function makeEntryPage(options: EntryPageOptions = {}): EntryPage {

  const events: string[] = [];
  const rejectSelectors = options.rejectSelectors ?? [];

  // The selector the last pointer click was resolved for, and whether the screen shows.
  let located = "";
  let screenShows = options.profileScreen !== undefined;

  const fake = makeFakePage({

    documentReadyState: (options.loading === true) ? "interactive" : "complete",
    onElementEvaluate: (call) => {

      events.push("$eval:" + String(call.args[0]));
      call.resolve(undefined);
    },
    onEvaluate: (call) => {

      // The entry's evaluates are told apart by which page function was handed over, so each is answered by that function's own name.
      const pageFunction = call.args[0] as { name?: string };

      switch(pageFunction.name) {

        case "locateSelectorCoordinate": {

          located = String(call.args[1]);
          events.push("locate:" + located);
          call.resolve(LIVE_LINK_CENTER);

          break;
        }

        case "isSelectorAtPoint": {

          // The hit test is handed the selector and the point together, and the link is always what paints there in this fixture.
          const input = call.args[1] as { selector: string };

          events.push("hit:" + input.selector);
          call.resolve(true);

          break;
        }

        case "readProfilePickerOverlay": {

          events.push("probe");
          call.resolve({ present: screenShows });

          break;
        }

        case "readProfilePickerTile": {

          events.push("tile");
          call.resolve(screenShows ? PROFILE_NAME : null);

          break;
        }

        default: {

          events.push("evaluate");
          call.reject(new Error("The entry evaluated a page function this double does not answer."));

          break;
        }
      }
    },
    onGoto: (call) => {

      events.push("goto:" + String(call.args[0]));
      call.resolve(makeDocumentResponse(200));
    },
    onMouseClick: (call) => {

      events.push("click");

      // A press on the screen's first profile clears a screen that clears, and leaves one that stays.
      if(located.includes("ProfileSelectorModal") && (options.profileScreen === "clears")) {

        screenShows = false;
      }

      call.resolve(undefined);
    },
    onWaitForFrame: (call) => {

      events.push("waitForFrame");

      if(options.routeNeverLands === true) {

        return;
      }

      if(options.routeWaitError) {

        call.reject(options.routeWaitError);

        return;
      }

      // The route reads nothing from the frame it waited for, so what the wait answers with is never observed.
      call.resolve(undefined);
    },
    onWaitForNetworkIdle: (call) => {

      events.push("settle");

      if(options.settleMs !== undefined) {

        setTimeout(() => { call.resolve(undefined); }, options.settleMs);

        return;
      }

      call.resolve(undefined);
    },
    onWaitForSelector: (call) => {

      const selector = String(call.args[0]);

      events.push("wait:" + selector);

      if(options.holdSelectors?.includes(selector) === true) {

        return;
      }

      if((selector === HULU_LIVE_NAV_SELECTOR) && (options.linkAfterMs !== undefined)) {

        setTimeout(() => { call.resolve({}); }, options.linkAfterMs);

        return;
      }

      if(rejectSelectors.includes(selector)) {

        call.reject(new Error("Waiting failed for " + selector + "."));

        return;
      }

      call.resolve({});
    }
  });

  return { events, fake };
}

/**
 * Puts a page on a URL through the Hulu strategy's own navigator, asserting on the way that the strategy registers one at all. Every row drives the entry through
 * this hook rather than through a module-private function, because the hook is what the navigation and reload paths in video.ts reach for.
 * @param page - The page double to navigate.
 * @param url - The URL to enter.
 * @param budget - The route's budget, none unless the row hands one, as a walk and the monitor's re-tune hand none.
 */
async function navigateHulu(page: Page, url: string, budget: DocumentLoadBudget = {}): Promise<void> {

  const navigate = huluProvider.strategy.navigate;

  assert.ok(navigate, "the Hulu strategy registers its own navigator");

  await navigate(page, url, budget);
}

describe("live guide entry", () => {

  test("enters through the hub: loads and settles it, waits for the Live link past any profile screen, arms the frame wait, then clicks the link", async (t) => {

    /* The whole route, in issue order. The guide's own URL is never requested: the hub is the entry, whatever URL the caller asked to be put on. The Live link's
     * wait races a watch for the "Who's Watching?" screen, whose first read follows the wait's start, and the wait's answer is followed by one more read of the
     * screen, so an account that was never prompted reads the screen twice and presses nothing.
     */
    const settle = mockPagePauses(t);
    const hulu = makeEntryPage();

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL));

    assert.deepEqual(hulu.events, [ "goto:" + HULU_HUB_URL, "settle", "wait:" + HULU_LIVE_NAV_SELECTOR, "probe", "probe", "waitForFrame",
      "locate:" + HULU_LIVE_NAV_SELECTOR, "hit:" + HULU_LIVE_NAV_SELECTOR, "click" ],
    "the entry loaded the hub and settled its network, waited for the Live link past the screen's reads, armed the frame wait, then clicked the link");
    assert.deepEqual(loadedUrlsOf(hulu.fake), [HULU_HUB_URL], "one document load, at the hub rather than the URL the caller named");
  });

  test("passes a profile screen over the hub, then waits for the Live link again and clicks it", async (t) => {

    // The screen arrives with the hub and would swallow the Live link's click, so the wait's answer is followed by the pass, and the link is waited for again on
    // the cleared hub before the route clicks it.
    const settle = mockPagePauses(t);
    const hulu = makeEntryPage({ profileScreen: "clears" });

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL));

    assert.equal(hulu.events.filter((event) => event === "wait:" + HULU_LIVE_NAV_SELECTOR).length, 2, "the Live link was waited for before and after the pass");
    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.equal(hulu.fake.mouseClicks.length, 2, "the first profile, then the Live link");
    assert.equal(hulu.events.at(-1), "click", "the route ends on the Live link's click");
    assert.deepEqual(loadedUrlsOf(hulu.fake), [HULU_HUB_URL], "the hub was loaded once, the screen passed in place");
  });

  test("clicks the Live link with the pointer, at the coordinates the link was located at", async (t) => {

    /* What a bare DOM click withholds is the pointer's arrival at the link. Hulu's live page reveals its guide on pointer activity, so the route clicks the way
     * a viewer's mouse does: resolve where the link sits, confirm the link is what paints there, and click that point. A click dispatched at the element
     * instead routes the application and leaves the guide empty.
     */
    const settle = mockPagePauses(t);
    const hulu = makeEntryPage();

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL));

    assert.equal(hulu.fake.mouseClicks.length, 1, "the Live link was clicked once, with the mouse");
    assert.deepEqual(hulu.fake.mouseClicks[0]?.args, [ LIVE_LINK_CENTER.x, LIVE_LINK_CENTER.y ], "at the coordinates the link was located at");
    assert.equal(hulu.fake.elementEvaluations.length, 0, "and nothing was clicked inside the page");
  });

  test("asks the frame wait for the main frame on the guide's path and nothing else", async (t) => {

    /* The predicate is what the whole route turns on, so it is read back off the recorded call and exercised directly rather than inferred from the wait having
     * been made at all. The frame of another identity carries an empty URL, which is what a just-attached child frame reports: the predicate has to answer on
     * identity before it parses anything, because parsing an empty URL throws inside Puppeteer's own filter.
     */
    const settle = mockPagePauses(t);
    const hulu = makeEntryPage();

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL));

    const routeWait = hulu.fake.frameWaits[0];

    assert.ok(routeWait, "the route waited on a frame");

    const options = routeWait.args[1] as { signal?: unknown; timeout?: number };
    const predicate = routeWait.args[0] as (frame: unknown) => boolean;

    assert.equal(options.timeout, 0, "the wait's own timer is off, so the page wait around it bounds it");
    assert.ok(options.signal instanceof AbortSignal, "and ends it through its signal");

    hulu.fake.setUrl(HULU_HUB_URL);

    assert.equal(predicate(hulu.fake.page.mainFrame()), false, "the main frame still on the hub has not routed");

    hulu.fake.setUrl(HULU_LIVE_URL);

    assert.equal(predicate(hulu.fake.page.mainFrame()), true, "the main frame on the guide's path is what the wait is for");
    assert.equal(predicate({ url: (): string => "" }), false, "and a frame of another identity is answered without its URL being read");
  });

  test("enters the guide through the hub on a discovery walk as well", async (t) => {

    // Discovery and the tune share the one route, so a walk's first document load is the hub, and the walk reaches the guide's Channels tab wait from there.
    const settle = mockPagePauses(t);
    const walk = makeEntryPage({ rejectSelectors: ["#CHANNELS"] });
    const discovered = await settle(huluProvider.discoverChannels(walk.fake.page));

    assert.deepEqual(discovered, [], "the walk stops where this row withholds the Channels tab");
    assert.deepEqual(loadedUrlsOf(walk.fake), [HULU_HUB_URL], "having entered through the hub");
    assert.ok(walk.events.includes("wait:#CHANNELS"), "and reached the Channels tab wait");
  });

  test("fails the navigation when the hub will not route to the guide", async () => {

    // A hub that renders without its Live link is a failed navigation, not a quiet success: the callers' own retry and failure handling decide what happens next,
    // and a page handed back as tuned would send a broken surface into channel selection instead.
    const hulu = makeEntryPage({ rejectSelectors: [HULU_LIVE_NAV_SELECTOR] });

    await assert.rejects(navigateHulu(hulu.fake.page, HULU_LIVE_URL), /Waiting failed for a\[href="\/live"\]/,
      "the Live link's wait rejects the whole entry");
  });

  test("fails the navigation in the route's own words when the route never lands, its frame wait given up at the navigation timeout", async (t) => {

    /* The frame wait runs through the page wait, which gives it up at the navigation timeout. The page wait's give-up names only the frame wait, so the route
     * names what did not happen and states the give-up after its own sentence, carrying it as the cause, as a plain failure the capture-fault classifier reads
     * as the site's rather than as a time limit of PrismCast's own. The hub's document is still loading, as Hulu's documents always are, so the ceiling alone
     * ends the wait. The clock steps past the navigation timeout, so the settle takes twice its default steps.
     */
    mockPagePauses(t);

    const hulu = makeEntryPage({ loading: true, routeNeverLands: true });

    await assert.rejects(settleOnMockTimers(navigateHulu(hulu.fake.page, HULU_LIVE_URL), { maxSteps: 200, timers: t.mock.timers }), (error: unknown) => {

      assert.ok(error instanceof Error, "the failure is an Error");
      assert.ok(isPageWaitError(error.cause), "which carries the page wait's give-up as the cause");
      assert.equal(error.message, "Hulu's home hub did not route to the live guide: " + error.cause.message,
        "the route names what did not happen and states the page wait's give-up after it, which names the one limit that ended it");
      assert.ok(!(error instanceof TimeLimitError), "a plain failure rather than a time limit of PrismCast's own");
      assert.ok(!isCaptureInfrastructureError(error), "which the capture-fault classifier reads as the site's failure");
      assert.equal(error.cause.describe, "Hulu's route to the live guide", "named for the route");
      assert.equal(error.cause.elapsedMs, CONFIG.streaming.navigationTimeout, "which gave the frame wait up at the navigation timeout");

      return true;
    });

    assert.ok(hulu.events.includes("locate:" + HULU_LIVE_NAV_SELECTOR), "the click was issued before the wait was given up on");
  });

  test("gives the route up at the navigation timeout when the Live link never shows, naming its own lapse over the page wait's give-up", async (t) => {

    // Handed no budget, as on a walk, the link wait runs through the page wait with the navigation timeout as its ceiling and its stall window, and the route
    // words its give-up as its own lapse, as it does the frame wait's, so the navigate step retries the hub. The hub's document is still loading, as Hulu's
    // documents always are, so the ceiling alone ends the wait.
    mockPagePauses(t);

    const hulu = makeEntryPage({ holdSelectors: [HULU_LIVE_NAV_SELECTOR], loading: true });

    await assert.rejects(settleOnMockTimers(navigateHulu(hulu.fake.page, HULU_LIVE_URL), { maxSteps: 200, timers: t.mock.timers }), (error: unknown) => {

      assert.ok(!isPageWaitError(error), "the route fails with its own lapse rather than the page wait's give-up");

      const giveUp = (error as Error).cause;

      assert.ok(isPageWaitError(giveUp), "carrying the page wait's give-up as its cause");
      assert.equal((error as Error).message, "Hulu's home hub did not route to the live guide: " + giveUp.message,
        "worded as the route's, stating the link wait's give-up after it");
      assert.equal(giveUp.describe, "Hulu's Live link", "named for the link");
      assert.equal(giveUp.elapsedMs, CONFIG.streaming.navigationTimeout, "at the navigation timeout");

      return true;
    });

    assert.equal(hulu.events.includes("waitForFrame"), false, "and the route never armed its frame wait");
  });

  test("propagates a frame-wait rejection that is not the page wait's give-up unchanged", async () => {

    // Only the page wait's give-up is reworded. A page closed under the wait - an aborted walk, or a browser that went away - is the caller's to read as it
    // stands, so it travels back by reference rather than being described as a route that did not land.
    const routeWaitError = Object.assign(new Error("Page closed."), { name: "TargetCloseError" });
    const hulu = makeEntryPage({ routeWaitError });

    await assert.rejects(navigateHulu(hulu.fake.page, HULU_LIVE_URL), (error: unknown) => {

      assert.equal(error, routeWaitError, "the rejection the frame wait raised is the one that propagates");

      return true;
    });
  });

  test("completes a route inside its budget when the hub settles 2.8 seconds into a 10 second ceiling and the Live link shows after it", async (t) => {

    // A reload's budget is its ceiling, and a hub that spends some of it settling leaves the route's waits the rest, which a link that shows in time fits. The
    // link shows 6.8 seconds in, and the click's own pauses follow it.
    mockPagePauses(t);

    const hulu = makeEntryPage({ linkAfterMs: 4000, settleMs: 2800 });
    const startedAt = Date.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000 }).then(() => Date.now() - startedAt);
    const at = await settleOnMockTimers(entered, { maxSteps: 200, timers: t.mock.timers });

    assert.ok((at >= 6800) && (at < 10000), "the route landed after the link showed and inside its ceiling");
    assert.equal(hulu.events.at(-1), "click", "on the Live link's click");
  });

  test("gives the route up at its budget's ceiling when the Live link never shows, the link's window what the hub's load left", async (t) => {

    // The hub settles 2.8 seconds into a 10 second ceiling, so the link's wait holds the 7.2 seconds left rather than the navigation timeout, and the link
    // wait's give-up names that window: the route ends inside the ceiling it was handed.
    mockPagePauses(t);

    const hulu = makeEntryPage({ holdSelectors: [HULU_LIVE_NAV_SELECTOR], settleMs: 2800 });
    const startedAt = Date.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000 }).then(() => 0, (error: unknown) => ({ at: Date.now() - startedAt, error }));
    const { at, error } = await settleOnMockTimers(entered, { maxSteps: 200, timers: t.mock.timers }) as { at: number; error: Error };

    assert.equal(at, 10000, "the route gave up at its ceiling");
    assert.equal(error.message, "Hulu's home hub did not route to the live guide: The wait for Hulu's Live link reached its 7.2 second limit; the page showed no " +
      "activity.", "naming the window the hub's load left");
  });

  test("restarts a wait the profile screen's pass superseded with only what the pass left of the budget", async (t) => {

    // The screen shows over the hub, so the pass supersedes the link's first wait, answers the screen in half a second, and the link is waited on again with what
    // is left of a 10 second ceiling, read as the wait restarts, so the route still gives up at its ceiling.
    mockPagePauses(t);

    const hulu = makeEntryPage({ holdSelectors: [HULU_LIVE_NAV_SELECTOR], profileScreen: "clears" });
    const startedAt = Date.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000 }).then(() => 0, (error: unknown) => ({ at: Date.now() - startedAt, error }));
    const { at, error } = await settleOnMockTimers(entered, { maxSteps: 200, timers: t.mock.timers }) as { at: number; error: Error };

    assert.equal(at, 10000, "the route gave up at its ceiling, the pass inside it");
    assert.equal(error.message, "Hulu's home hub did not route to the live guide: The wait for Hulu's Live link reached its 9.5 second limit; the page showed no " +
      "activity.", "the restarted wait holding the 9.5 seconds the pass left");
  });

  test("gives the route up at once when the profile screen's pass spent the whole budget, naming the budget it ran out of", async (t) => {

    // The pass runs outside the budget, so a pass that answers the screen half a second into a 300 millisecond ceiling leaves the link nothing, and the restarted
    // wait gives up at once as a wait whose ceiling ran out rather than starting a wait it has no time for.
    mockPagePauses(t);

    const hulu = makeEntryPage({ holdSelectors: [HULU_LIVE_NAV_SELECTOR], profileScreen: "clears" });
    const startedAt = Date.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 300 }).then(() => 0, (error: unknown) => ({ at: Date.now() - startedAt, error }));
    const { at, error } = await settleOnMockTimers(entered, { timers: t.mock.timers }) as { at: number; error: Error };

    assert.equal(at, 500, "the route gave up as the pass ended");
    assert.equal(error.message, "Hulu's home hub did not route to the live guide: The wait for Hulu's Live link reached its 300ms limit; the page showed no " +
      "activity.", "naming the budget it ran out of");
    assert.ok(isPageWaitError(error.cause) && (error.cause.kind === "ceiling") && (error.cause.elapsedMs === 0), "its give-up a ceiling that spent no time waiting");
    assert.equal(hulu.events.filter((event) => event === "wait:" + HULU_LIVE_NAV_SELECTOR).length, 1, "with no second wait on the link");
  });

  test("ends the route at once with the tune's stream, with the stream's reason", async (t) => {

    // The route's waits run on the stream's page, so they end with the tune's stream as every such wait does, rather than holding a hub nobody is waiting on.
    mockPagePauses(t);

    const stream = new AbortController();
    const hulu = makeEntryPage({ holdSelectors: [HULU_LIVE_NAV_SELECTOR] });

    registerAbortController("hulu-route-stream", stream);
    t.after(() => { unregisterAbortController("hulu-route-stream"); });

    const entered = runWithStreamContext({ streamId: "hulu-route-stream" }, async () => navigateHulu(hulu.fake.page, HULU_LIVE_URL));

    await flushMicrotasks();
    stream.abort();

    await assert.rejects(settleOnMockTimers(entered, { maxSteps: 5, timers: t.mock.timers }), (error: unknown) => error === stream.signal.reason,
      "the route left on the stream's reason at once");
  });
});

/* The discovery describe drives whole walks, from the hub entry through the Channels tab and the linear scan, on the general page double. Each walk's page
 * answers the entry's named page functions by name and the scan's reads by the marker each carries in its source, as the shortcut stub above does, and the
 * guide's details API responses arrive through the page's own response event, which is how Puppeteer hands them to the provider.
 *
 * The rows hold a lineup and then run a walk, because what discovery has to get right is what happens to a held lineup: a walk that reads the guide replaces it
 * whole, and a walk that fails, is stopped, or throws leaves it in place. A tune leaves the live cache unmarked, so the rows that hold a tune's entries read
 * them back through the direct-URL resolver, which answers the live guide's URL only for a channel whose identifier the live cache holds.
 */

// One details API item as the guide's details response carries it: the channel's identifier and its name.
interface DetailsItem {

  readonly "channel_info": { readonly id: string; readonly name: string };
}

/**
 * Builds a guide details API response as Puppeteer hands it to a response listener.
 * @param channels - The channels the response names, each with its identifier.
 * @returns The response double.
 */
function detailsResponse(channels: readonly { id: string; name: string }[]): unknown {

  const items: DetailsItem[] = channels.map((channel) => ({ "channel_info": channel }));

  return {

    json: async (): Promise<unknown> => ({ items }),
    status: (): number => 200,
    url: (): string => "https://guide.hulu.com/guide/details?batch=1"
  };
}

/**
 * Builds the rendered guide rows a scan reads, one per channel name, numbered in order.
 * @param names - The channels' display names.
 * @returns The rows.
 */
function guideRows(names: readonly string[]): RenderedRow[] {

  return names.map((displayName, rowNumber) => ({ displayName, name: displayName.toLowerCase(), rowNumber }));
}

// The lineup a first walk reads, and the lineup a later read finds: one channel kept, one dropped, one added.
const FIRST_GUIDE = guideRows([ "Alpha Network", "Bravo Network" ]);
const SECOND_GUIDE = guideRows([ "Alpha Network", "Charlie Network" ]);

// A guide carrying a local affiliate under its call sign. "aaa network" and "alpha network" bracket only "abc" among the broadcast networks, so position
// inference reads the call sign between them as that one network's affiliate and no other's.
const AFFILIATE_GUIDE = guideRows([ "AAA Network", "WXXD", "Alpha Network" ]);

// A whole walk's page double, with the read it holds open for the row to settle.
interface WalkPage extends FakePage {

  // The read the page holds open, resolving as the walk issues it. It never resolves on a page that holds no read.
  readonly held: Promise<PendingPageCall<unknown>>;
}

/**
 * Builds a page double for a whole discovery walk over the rows given. The entry's waits, loads, settles and clicks settle at once, the scan's grid read reports one
 * screenful of rows, and each scan read answers the rows.
 * @param rows - The guide rows the scan reads.
 * @param options - A selector whose waits reject on the page's first walk, which is the walk's fast exit; the page reads a row holds open to settle itself,
 *   the grid read or the row read; a "Who's Watching?" screen laid over the hub from the start or over the guide at the Channels tab's wait, which a press on
 *   its first profile clears or leaves standing; a document still loading; and guide rows that never render, whose waits stay open.
 * @returns The page double.
 */
function makeWalkPage(rows: readonly RenderedRow[], options: { hold?: "grid" | "rows"; loading?: boolean; profileScreen?: { at: "hub" | "tab"; clears: boolean };
  rejectFirstWalkAt?: string; rowsNeverRender?: boolean; } = {}): WalkPage {

  const held = Promise.withResolvers<PendingPageCall<unknown>>();

  let located = "";
  let rejected = false;
  let screenShown = options.profileScreen?.at === "hub";
  let screenShows = screenShown;

  const fake = makeFakePage({

    documentReadyState: (options.loading === true) ? "interactive" : "complete",
    onEvaluate: (call) => {

      const source = String(call.args[0]);

      switch((call.args[0] as { name?: string }).name) {

        case "locateSelectorCoordinate": {

          located = String(call.args[1]);
          call.resolve(LIVE_LINK_CENTER);

          return;
        }

        case "readProfilePickerOverlay": {

          call.resolve({ present: screenShows });

          return;
        }

        case "readProfilePickerTile": {

          call.resolve(screenShows ? PROFILE_NAME : null);

          return;
        }

        case "isSelectorAtPoint": {

          call.resolve(true);

          return;
        }

        default: {

          break;
        }
      }

      if(source.includes("spacerHeight")) {

        if(options.hold === "grid") {

          held.resolve(call);
        } else {

          call.resolve({ gridDocTop: 0, rowHeight: 100, totalRows: rows.length });
        }
      } else if(source.includes("documentElement.scrollTop")) {

        call.resolve(undefined);
      } else if(source.includes("sr-only")) {

        if(options.hold === "rows") {

          held.resolve(call);
        } else {

          call.resolve(rows);
        }
      } else {

        call.reject(new Error("The walk evaluated a page function these rows do not answer."));
      }
    },
    onEvaluateOnNewDocument: (call, index) => { call.resolve({ identifier: "script-" + String(index) }); },
    onGoto: (call) => { call.resolve(makeDocumentResponse(200)); },
    onMouseClick: (call) => {

      // A press on the screen's first profile clears a screen that clears, and leaves one that stays.
      if(located.includes("ProfileSelectorModal") && (options.profileScreen?.clears === true)) {

        screenShows = false;
      }

      call.resolve(undefined);
    },
    onWaitForFrame: (call) => { call.resolve(undefined); },
    onWaitForNetworkIdle: (call) => { call.resolve(undefined); },
    onWaitForSelector: (call) => {

      // A screen laid over the guide arrives with the Channels tab's first wait.
      if((call.args[0] === "#CHANNELS") && (options.profileScreen?.at === "tab") && !screenShown) {

        screenShown = true;
        screenShows = true;
      }

      if((options.rowsNeverRender === true) && (call.args[0] === GUIDE_ROW_SELECTOR)) {

        return;
      }

      if(!rejected && (call.args[0] === options.rejectFirstWalkAt)) {

        rejected = true;
        call.reject(new Error("Waiting failed for " + String(call.args[0]) + "."));

        return;
      }

      call.resolve({});
    }
  });

  return { ...fake, held: held.promise };
}

/**
 * Steps the row's mock timers until the walk reaches the read its page double holds open, so the row can act while the walk is held at that read. The walk's
 * pauses run on the mocked clock, so the clock has to move for the walk to get there.
 * @param walkPage - The walk's page double, holding the grid read or the row read.
 * @param settle - The row's settle on its mock timers.
 * @returns The read, still pending.
 */
async function heldRead(walkPage: WalkPage, settle: PauseSettle): Promise<PendingPageCall<unknown>> {

  return settle(walkPage.held);
}

/**
 * Reads whether the live cache holds a channel's identifier, through the direct-URL resolver, which answers the live guide's URL only for such a channel.
 * @param name - The channel name.
 * @returns True when the live cache holds the channel's identifier.
 */
async function liveHoldsIdentifier(name: string): Promise<boolean> {

  return (await huluProvider.strategy.resolveDirectUrl?.(name, makeWalkPage([]).page)) === HULU_LIVE_URL;
}

/**
 * Projects a lineup down to the names it reports.
 * @param channels - The lineup.
 * @returns The names, in the order the lineup holds them.
 */
function lineupNames(channels: Nullable<{ name: string }[]>): string[] {

  return (channels ?? []).map((channel) => channel.name);
}

describe("Hulu channel discovery", () => {

  test("a walk that reads the guide replaces the held lineup whole, which serves readers until the read lands", async (t) => {

    const settle = mockPagePauses(t);

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE).page));

    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "precondition: the first walk left its lineup cached");

    const fake = makeWalkPage(SECOND_GUIDE, { hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "the held lineup answers while the walk reads the guide");

    read.resolve(SECOND_GUIDE);

    assert.deepEqual(lineupNames(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the walk answers its own read");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Charlie Network" ],
      "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose guide entry fails keeps the held lineup", async (t) => {

    const settle = mockPagePauses(t);

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE).page));

    const failed = await settle(huluProvider.discoverChannels(makeWalkPage(SECOND_GUIDE, { rejectFirstWalkAt: HULU_LIVE_NAV_SELECTOR }).page));

    assert.deepEqual(failed, [], "the failed walk answers an empty list");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk its caller stops keeps the held lineup, even with the complete read it made", async (t) => {

    // The page closes while the scan's last read is out, so the walk finishes that read, fills its draft and marks it complete before it returns: the only rule
    // standing between the draft and the live cache is the closed page.
    const settle = mockPagePauses(t);

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE).page));

    const fake = makeWalkPage(SECOND_GUIDE, { hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    fake.setClosed(true);
    read.resolve(SECOND_GUIDE);

    assert.deepEqual(lineupNames(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the stopped walk still answers the read it made");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when the guide answers after the close", async (t) => {

    const settle = mockPagePauses(t);

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE).page));

    const fake = makeWalkPage(SECOND_GUIDE, { hold: "grid" });
    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    fake.setClosed(true);
    read.resolve({ gridDocTop: 0, rowHeight: 100, totalRows: SECOND_GUIDE.length });

    assert.deepEqual(lineupNames(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the walk answers the read it made after the close");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk that throws keeps the entries a tune filled, even with the details it read", async (t) => {

    // The tune's entries leave the live cache unmarked, which any read would replace, and the walk's details response lands before its grid read rejects.
    const settle = mockPagePauses(t);
    const tunePage = makeWalkPage([]);

    assert.equal(await huluProvider.strategy.resolveDirectUrl?.("Tuned Network", tunePage.page), null, "a cold tune resolves no direct URL");

    tunePage.emit("response", detailsResponse([{ id: "uuid-tuned", name: "Tuned Network" }]));

    const fake = makeWalkPage(SECOND_GUIDE, { hold: "grid" });
    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    fake.emit("response", detailsResponse([{ id: "uuid-walked", name: "Walked Network" }]));

    await flushMicrotasks();

    read.reject(new Error("The grid read failed."));

    await assert.rejects(settle(walk), /The grid read failed/, "the walk rejects");
    assert.equal(await liveHoldsIdentifier("Tuned Network"), true, "the tune's entry stands");
    assert.equal(await liveHoldsIdentifier("Walked Network"), false, "and none of the walk's read reached the live cache");
  });

  test("a walk that finds no guide grid keeps the entries a tune filled, even with the details it read", async (t) => {

    // The tune's entries leave the live cache unmarked, which any committed read would replace, and the walk's details response lands before its grid read
    // finds no grid. The walk returns nothing, so its draft never commits, whatever its listeners filed in it.
    const settle = mockPagePauses(t);
    const tunePage = makeWalkPage([]);

    assert.equal(await huluProvider.strategy.resolveDirectUrl?.("Tuned Network", tunePage.page), null, "a cold tune resolves no direct URL");

    tunePage.emit("response", detailsResponse([{ id: "uuid-tuned", name: "Tuned Network" }]));

    const fake = makeWalkPage(SECOND_GUIDE, { hold: "grid" });
    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    fake.emit("response", detailsResponse([{ id: "uuid-walked", name: "Walked Network" }]));

    await flushMicrotasks();

    read.resolve(null);

    assert.deepEqual(await settle(walk), [], "the walk answers an empty list");
    assert.equal(await liveHoldsIdentifier("Tuned Network"), true, "the tune's entry stands");
    assert.equal(await liveHoldsIdentifier("Walked Network"), false, "and none of the walk's read reached the live cache");
  });

  test("a walk files a local affiliate under its network's name and tags it, and the commit carries the alias and the tag to the live cache", async (t) => {

    // The walk's affiliate inference writes an alias and a tag on the affiliate's entry in its draft, which reach the live cache only through the commit.
    // The details response gives the affiliate the identifier the direct-URL resolver answers from, so finding it by the network's name reads the alias.
    const settle = mockPagePauses(t);
    const fake = makeWalkPage(AFFILIATE_GUIDE, { hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    fake.emit("response", detailsResponse([{ id: "uuid-wxxd", name: "WXXD" }]));

    await flushMicrotasks();

    read.resolve(AFFILIATE_GUIDE);

    assert.deepEqual(lineupNames(await settle(walk)), [ "AAA Network", "Alpha Network", "WXXD" ], "the walk answers its own read");
    assert.equal(await liveHoldsIdentifier("ABC"), true, "the live cache resolves the affiliate by its network's name");
    assert.deepEqual(huluProvider.getCachedChannels()?.find((channel) => channel.name === "WXXD"), { affiliate: "ABC", channelSelector: "ABC", name: "WXXD" },
      "and its cached lineup tags the affiliate with its network");
  });

  test("a retry on the same page reads into a draft of its own, which commits", async (t) => {

    // The empty-walk retry reruns discovery on the page the first walk used. The first walk's listeners are gone with that walk, so the retry's details response
    // has to reach the retry's own draft, which the identifier it carries shows.
    const settle = mockPagePauses(t);
    const fake = makeWalkPage(FIRST_GUIDE, { hold: "rows", rejectFirstWalkAt: HULU_LIVE_NAV_SELECTOR });

    assert.deepEqual(await settle(huluProvider.discoverChannels(fake.page)), [], "the first walk on the page found nothing");

    const walk = huluProvider.discoverChannels(fake.page);
    const read = await heldRead(fake, settle);

    fake.emit("response", detailsResponse([{ id: "uuid-alpha", name: "Alpha Network" }]));

    await flushMicrotasks();

    read.resolve(FIRST_GUIDE);

    assert.deepEqual(lineupNames(await settle(walk)), [ "Alpha Network", "Bravo Network" ], "the retry answers its own read");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "its draft committed");
    assert.equal(await liveHoldsIdentifier("Alpha Network"), true, "carrying the identifier the retry's own listener read");
    assert.equal(fake.listeners.length, 0, "and neither walk left a listener on the page");
  });

  test("a tune's details response lands in the live cache", async () => {

    const tunePage = makeWalkPage([]);

    assert.equal(await huluProvider.strategy.resolveDirectUrl?.("Tuned Network", tunePage.page), null, "a cold tune resolves no direct URL");

    tunePage.emit("response", detailsResponse([{ id: "uuid-tuned", name: "Tuned Network" }]));

    await flushMicrotasks();

    assert.equal(await liveHoldsIdentifier("Tuned Network"), true, "the tune's own listener filed the channel's identifier in the live cache");
  });

  test("a walk clicks the tab once more when the rows miss their first window", async (t) => {

    // The walk opens the channel list through the tune's own tab click and row wait, so a first row window that lapses gets the same second tab click, announced
    // the same way.
    const settle = mockPagePauses(t);
    const fake = makeWalkPage(FIRST_GUIDE, { rejectFirstWalkAt: GUIDE_ROW_SELECTOR });
    const tabLocates = (): number => fake.evaluations.filter((call) => ((call.args[0] as { name?: string }).name === "locateSelectorCoordinate") &&
      (call.args[1] === "#CHANNELS")).length;

    assert.deepEqual(lineupNames(await settle(huluProvider.discoverChannels(fake.page))), [ "Alpha Network", "Bravo Network" ],
      "the walk reads the guide once the rows render");
    assert.deepEqual(fake.selectorWaits.map((call) => call.args[0]), [ HULU_LIVE_NAV_SELECTOR, "#CHANNELS", GUIDE_ROW_SELECTOR, GUIDE_ROW_SELECTOR ],
      "the Live link's wait, the tab's wait, the first row window, then the full row wait");
    assert.equal(tabLocates(), 2, "the tab was clicked twice");
    assert.ok(captured.some((message) => message.includes("Retrying tab click for #CHANNELS")), "and the walk announces its retry as the tune does");
  });

  test("a walk passes a profile screen over the guide and reads the lineup", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeWalkPage(FIRST_GUIDE, { profileScreen: { at: "tab", clears: true } });

    assert.deepEqual(lineupNames(await settle(huluProvider.discoverChannels(fake.page))), [ "Alpha Network", "Bravo Network" ],
      "the walk reads the guide past the screen");
    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.equal(fake.selectorWaits.filter((call) => call.args[0] === "#CHANNELS").length, 2, "the tab was waited for again once the screen was passed");
  });

  test("a walk whose hub shows a profile screen the pass cannot answer ends on the pass's error rather than finding nothing", async (t) => {

    // Finding nothing would earn the walk its empty-walk retry, which would enter through the same screen, so the pass's own error ends the walk at the hub.
    const settle = mockPagePauses(t);
    const fake = makeWalkPage(FIRST_GUIDE, { profileScreen: { at: "hub", clears: false } });

    await assert.rejects(settle(huluProvider.discoverChannels(fake.page)), { constructor: ProfilePickerError, message: HULU_STAYED_OPEN },
      "the pass's own error leaves the walk");
    assert.ok(!fake.selectorWaits.some((call) => call.args[0] === "#CHANNELS"), "before the walk reached the Channels tab");
  });

  test("a walk whose guide shows a profile screen the pass cannot answer ends on the pass's error rather than finding nothing", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeWalkPage(FIRST_GUIDE, { profileScreen: { at: "tab", clears: false } });

    await assert.rejects(settle(huluProvider.discoverChannels(fake.page)), { constructor: ProfilePickerError, message: HULU_STAYED_OPEN },
      "the pass's own error leaves the walk");
    assert.ok(!fake.selectorWaits.some((call) => call.args[0] === GUIDE_ROW_SELECTOR), "before the walk waited for any row");
  });
});

describe("Hulu's guide waits", () => {

  test("a walk whose guide is still loading probes its rows for the short window, then holds the full rows wait to the walk's budget", async (t) => {

    /* The first rows wait is a short probe ahead of a second click of the tab, on a walk as on a tune, and the full wait after it takes the walk's path, so a
     * guide still loading holds it to the walk's budget. The Channels tab's wait runs through the shared guide wait as well. The clock steps in tenths of a second
     * past the walk's budget, so the settle takes more steps than its default.
     */
    mockPagePauses(t);

    const walkPage = makeWalkPage([], { loading: true, rowsNeverRender: true });
    const channels = await settleOnMockTimers(huluProvider.discoverChannels(walkPage.page), { maxSteps: 800, timers: t.mock.timers });
    const rowWaits = walkPage.selectorWaits.filter((call) => call.args[0] === GUIDE_ROW_SELECTOR);
    const tabWait = walkPage.selectorWaits.find((call) => call.args[0] === "#CHANNELS");
    const probe = (rowWaits[1]?.at ?? 0) - (rowWaits[0]?.at ?? 0);
    const full = Date.now() - (rowWaits[1]?.at ?? 0);

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(rowWaits.length, 2, "the rows were waited for twice, around the tab's second click");
    assert.ok((probe >= 5000) && (probe < CONFIG.streaming.videoTimeout), "the first for the short window alone, " + String(probe) + "ms");
    assert.ok((full >= DISCOVERY_WALK_TIMEOUT) && (full < (DISCOVERY_WALK_TIMEOUT + 100)), "the second to the walk's budget, " + String(full) + "ms");
    assert.equal((tabWait?.args[1] as { timeout?: number }).timeout, 0, "and the tab's wait ran through the shared guide wait, its own timer off");
  });
});
