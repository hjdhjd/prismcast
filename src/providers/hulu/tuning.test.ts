/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the Hulu Live TV provider module. The guide is virtualized, so the strategy drives a scroll-and-read loop rather than one big
 * read - which is what makes a page stub worth building here: it serves each evaluate by the source of the function handed to it, and every scroll the strategy
 * asks for is recorded. Those scroll counts are the instrument. A warm tune that scrolls once went straight to the row it remembered; a warm tune that scrolls
 * more than once fell back to searching for it.
 *
 * The describes split by behavior surface rather than by export, following the module's single provider object: the warm-cache shortcut, the fast-path
 * resolution that can end a cold tune before it ever reaches the click, the opening of the guide's channel list, the guide's scrolls and the wait before the
 * play click, with the guide entry and the discovery walk each introduced where its describe begins.
 *
 * What the shortcut has to get right is row recognition. It scrolls to a row number it cached, reads what rendered there, and has to decide whether the channel
 * it wants is on screen - and the name it asked for is frequently not the name that row displays. A local affiliate is filed under its network name and renders
 * as its call sign; a channel whose guide name differs from the user's channelSelector by punctuation is filed under the guide's spelling and found through a
 * fuzzy key. Both cases are one cache entry reachable by two names, so entry identity is what recognizes the row, and both are asserted below.
 *
 * A tune and a discovery walk run every wait, poll, pause and load between their steps - a click's settle, the profile screen's clear poll - on the clock their
 * entry is handed, so a row hands the provider a test clock of its own, which the page doubles read too, and awaits the provider through the settle rowClock
 * answers, which steps that clock from deadline to deadline until the provider answers. The page functions a row runs against a synthetic document arm timers
 * of their own, as a page does in Chrome, so a row that drives one of those bounds puts it on the runner's mock timers.
 */
import type { ChannelSelectionProfile, DocumentLoadBudget, Nullable } from "../../types/index.ts";
import { DISCOVERY_WALK_TIMEOUT, normalizeChannelName } from "../../browser/tuning/shared.ts";
import type { FakePage, PendingPageCall } from "../../testing.helpers.ts";
import { LOG, TimeLimitError, initDebugFilter, registerAbortController, retryOperation, runWithStreamContext, subscribeToLogs,
  unregisterAbortController } from "../../utils/index.ts";
import { TestClock, advanceUntil, settle as settleQueue } from "homebridge-plugin-utils/testing";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { findCurrentEabFromPrograms, huluProvider, readStatedRowTotal } from "./tuning.ts";
import { flushMicrotasks, isDocumentReadinessRead, loadedUrlsOf, makeDocumentResponse, makeFakePage, withDocument } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { HuluListingProgram } from "./tuning.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../../browser/profilePicker.ts";
import type { Window } from "happy-dom";
import assert from "node:assert/strict";
import { isCaptureInfrastructureError } from "../../streaming/recovery.ts";
import { isPageWaitError } from "../../browser/pageWait.ts";
import { makeProfile } from "../../config/profiles.helpers.ts";
import { systemClock } from "homebridge-plugin-utils";

// One guide row as readRenderedChannels reads it out of the DOM: the lowercased data-testid name it matches on, the original-cased display name, and the
// zero-based row number recovered from the row's screen-reader text.
interface RenderedRow {

  readonly displayName: string;
  readonly name: string;
  readonly rowNumber: number;
}

interface GuidePage {

  // The row clock's reading at each pointer click, in the same order as clicks.
  readonly clickTimes: number[];

  // Every coordinate pair clicked, in order.
  readonly clicks: { x: number; y: number }[];

  // Every wait after the guide's dismissal for the guide to leave the center of the viewport, with the page function it handed the page and its arguments,
  // which a row runs against a synthetic document.
  readonly dismissCalls: readonly { readonly args: readonly unknown[]; readonly pageFunction: unknown }[];

  // Every frame wait before the play click, with the page function it handed the page and its arguments, which a row runs with the page's frame and timer
  // globals stood in.
  readonly frameWaitCalls: readonly { readonly args: readonly unknown[]; readonly pageFunction: unknown }[];

  // Every grid metadata read, with the page function it handed the page and its arguments, which a row runs against a synthetic document.
  readonly gridMetaCalls: readonly { readonly args: readonly unknown[]; readonly pageFunction: unknown }[];

  // The bound on each read of an on-now cell, in the same order as locates.
  readonly locateBounds: number[];

  // Every channel name the strategy asked to locate an on-now cell for, in order. The last one is the row it actually clicked.
  readonly locates: string[];

  // Every key press, with the row clock's reading as it was pressed.
  readonly presses: readonly { readonly at: number; readonly key: string }[];

  // Every read of whether the tab's panel holds no rows, with the page function it handed the page and its arguments, which a row runs against a synthetic
  // document.
  readonly panelReadCalls: readonly { readonly args: readonly unknown[]; readonly pageFunction: unknown }[];

  // How many times the strategy read whether the tab's panel holds no rows.
  readonly panelReads: () => number;

  // How many times the held playlist was released, which the click path does and a resolved fast path does not.
  readonly releases: () => number;

  // How many times the strategy asked the in-page interceptor whether it had already resolved the tune itself.
  readonly resolveChecks: () => number;

  // Every scroll with the page function it handed the page and its arguments: the channel the tune looks for, or null for none, and the scroll, its offset,
  // the scrolled-to row, the last row the read after it needs and the wait's bound. A row runs the function against a synthetic document.
  readonly scrollCalls: readonly { readonly args: readonly unknown[]; readonly pageFunction: unknown }[];

  // The row clock's reading at each scroll and at each read of the rendered rows, in the order the strategy made them.
  readonly scrollReads: readonly { readonly at: number; readonly kind: "read" | "scroll" }[];

  // Every scroll offset the strategy asked for, in order. Its length is the probe count that separates a shortcut from a search.
  readonly scrolls: number[];

  // Every wait for the tab to read selected after its click, with the page function it handed the page and its arguments, which a row runs against a
  // synthetic document.
  readonly selectionReadCalls: readonly { readonly args: readonly unknown[]; readonly pageFunction: unknown }[];

  // The releases of the held playlist, the on-now cell lookups by name and the mouse clicks by point, in the order the strategy made them.
  readonly sequence: string[];

  // Swaps the rows the guide renders, standing in for a different market's lineup.
  readonly setLineup: (rows: RenderedRow[]) => void;

  // Makes the in-page interceptor report that it resolved the tune on its own, which is the fast path a cold tune can end on.
  readonly setSelfResolved: (resolved: boolean) => void;

  // The Page-shaped stub to hand the provider.
  readonly stub: Page;

  // The row clock's reading as each wait in waits began, in the same order.
  readonly waitedAt: number[];

  // Every selector the strategy waited for, in order.
  readonly waits: string[];
}

// What a guide stub can be told to withhold: selectors whose first wait rejects, the tab's layout, which leaves the pointer click answering false, reads of the
// interceptor's resolution that fail before one answers, the rows, which render that long after their wait starts on the row's clock, or never at an
// infinite delay, the tab's panel standing empty until they do when the stub is told so, and the tab's selection after its click, which reads selected that
// long after the wait for it starts, and at once otherwise, unless the stub is told to fail that read. It can also lay the "Who's Watching?" screen over the
// guide from the start, which a press on its first profile either clears or leaves standing.
interface GuidePageOptions {

  // The row's clock, which the double's stamps read and its delayed answers run on.
  readonly clock: TestClock;

  readonly panelEmpty?: boolean;
  readonly playNeverShows?: boolean;

  // What the interceptor saw of the page's playlist requests, which the click path's confirmation reads. Without it the page answers as one with no interceptor.
  readonly playlistChannels?: { readonly opening: Nullable<string>; readonly sent: Nullable<string> };
  readonly profileScreen?: "clears" | "stays";
  readonly rejectFirstWaits?: readonly string[];
  readonly resolveReadFailures?: number;
  readonly rowsAfterMs?: number;
  readonly selectedAfterMs?: number;
  readonly selectionReadFails?: boolean;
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

// The play button the provider profile declares, which a row's profile carries when its tune goes on past the on-now click, and where it sits in the fixture.
const PLAY_SELECTOR = "[data-testid=\"generic-tile-thumbnail\"]";
const PLAY_CENTER = { x: 400, y: 300 };

// The bound the provider hands the frame wait before the play click, its PLAY_FRAME_BOUND_MS, which the module keeps to itself, so a row reads the argument against
// this value.
const PLAY_FRAME_BOUND_MS = 100;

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

// The wall reading a row's clock starts at, an ordinary time of day.
const ROW_CLOCK_START_MS = Date.UTC(2026, 0, 1);

// How many of the clock's deadlines a settle steps through before it fails: past what the longest row here meets, a walk held to its budget.
const ROW_CLOCK_STEPS = 2000;

/**
 * A row's clock and the settle it awaits the provider through.
 */
interface RowClock {

  // The clock the row hands the provider's entry and its page doubles, on which every wait, poll, pause and load the provider starts runs.
  readonly clock: TestClock;

  // Steps the clock from deadline to deadline until the promise settles, at most the steps given, and answers it, a rejection passing through unchanged. A
  // settle handed no steps reads the promise settled with no time passing.
  readonly settle: <T>(promise: Promise<T>, steps?: number) => Promise<T>;
}

/**
 * Builds a row's clock, seeded at an ordinary time of day, and the settle the row awaits each provider call through.
 * @returns The clock and its settle.
 */
function rowClock(): RowClock {

  const clock = new TestClock(ROW_CLOCK_START_MS);

  const settle = async <T>(promise: Promise<T>, steps = ROW_CLOCK_STEPS): Promise<T> => {

    let settled = false;

    void promise.then(() => { settled = true; }, () => { settled = true; });

    await advanceUntil(clock, () => settled, { description: "the provider to answer", steps });

    return promise;
  };

  return { clock, settle };
}

// The step of the time of day the wall-step rows take, forward and back.
const HOUR_MS = 3600000;

// The steps of the time of day each wall-step row is run across, forward and back, with the word its name carries.
const WALL_STEPS = [ { direction: "forward", stepMs: HOUR_MS }, { direction: "back", stepMs: -HOUR_MS } ] as const;

/**
 * Steps a row's clock from deadline to deadline up to an instant on its monotonic timeline and lands on it, letting the queue come to rest at each step, so a
 * row reads a decision at a point no deadline falls on.
 * @param clock - The row's clock.
 * @param instant - The monotonic reading to land on.
 */
async function advanceTo(clock: TestClock, instant: number): Promise<void> {

  for(;;) {

    // eslint-disable-next-line no-await-in-loop -- Each step has to come to rest before the clock is asked for its next deadline.
    await settleQueue();

    const next = clock.nextDeadline;

    if((next === null) || (next > instant)) {

      clock.advance(Math.max(0, instant - clock.monotonic()));

      // eslint-disable-next-line no-await-in-loop -- The landing step comes to rest before the walk returns.
      await settleQueue();

      return;
    }

    clock.advance(Math.max(0, next - clock.monotonic()));
  }
}

/* makeGuidePage returns a Page-shaped stub for the surfaces guideGridStrategy touches. Every evaluate is dispatched by the source of the page function it was
 * handed, because the strategy's reads are distinguished by what they look for in the DOM rather than by any argument: a marker unique to each read picks the
 * canned answer for it. An evaluate whose source matches nothing throws rather than returning undefined, so a read this stub does not know about surfaces as a
 * failure naming itself instead of as a mystery further down the strategy.
 */
function makeGuidePage(rows: RenderedRow[], options: GuidePageOptions): GuidePage {

  const { clock } = options;
  const clickTimes: number[] = [];
  const clicks: { x: number; y: number }[] = [];
  const dismissCalls: { args: readonly unknown[]; pageFunction: unknown }[] = [];
  const frameWaitCalls: { args: readonly unknown[]; pageFunction: unknown }[] = [];
  const gridMetaCalls: { args: readonly unknown[]; pageFunction: unknown }[] = [];
  const locateBounds: number[] = [];
  const locates: string[] = [];
  const panelReadCalls: { args: readonly unknown[]; pageFunction: unknown }[] = [];
  const presses: { at: number; key: string }[] = [];
  const rejectOnce = new Set(options.rejectFirstWaits);
  const scrollCalls: { args: readonly unknown[]; pageFunction: unknown }[] = [];
  const scrollReads: { at: number; kind: "read" | "scroll" }[] = [];
  const scrolls: number[] = [];
  const selectionReadCalls: { args: readonly unknown[]; pageFunction: unknown }[] = [];
  const sequence: string[] = [];
  const waitedAt: number[] = [];
  const waits: string[] = [];

  let lineup = rows;
  let releases = 0;
  let resolveChecks = 0;
  let resolveReadFailures = options.resolveReadFailures ?? 0;
  let rowsRendered = options.rowsAfterMs === undefined;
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

    // The wait after the guide's dismissal for the guide to leave the center of the viewport, recognized by the viewport it reads the center of, which answers
    // at once. It reads a point as the hit test below does, so it is told apart first.
    if(source.includes("innerWidth")) {

      dismissCalls.push({ args, pageFunction });

      return undefined;
    }

    // The hit test the pointer click runs at those coordinates, recognized by its point lookup. The tab is always what paints there in this fixture.
    if(source.includes("elementFromPoint")) {

      return true;
    }

    // The grid metadata read. A 100px row height makes every scroll offset the row index times a round number.
    if(source.includes("spacerHeight")) {

      gridMetaCalls.push({ args, pageFunction });

      return { gridDocTop: 0, rowHeight: 100, totalRows: TOTAL_ROWS };
    }

    // The guide's one step, routed by its kind. A scroll brings a row range into the render window and answers at once, the rows it waits for rendered; a
    // cell read is the on-now cell lookup, keyed by the name the strategy decided to click.
    if(source.includes("documentElement.scrollTop")) {

      const step = args[0] as GuideStep;

      if(step.kind === "cell") {

        locates.push(step.target);
        locateBounds.push(step.boundMs);
        sequence.push("locate " + step.target);

        return { ...ON_NOW_CENTER, hydrated: true };
      }

      scrollCalls.push({ args, pageFunction });
      scrollReads.push({ at: clock.now(), kind: "scroll" });
      scrolls.push(step.top);

      return null;
    }

    // The rendered-row read. Its screen-reader lookup is what distinguishes it from the other reads over the same containers.
    if(source.includes("sr-only")) {

      scrollReads.push({ at: clock.now(), kind: "read" });

      return lineup;
    }

    // The fast path's two mechanisms: injecting a captured channel into the held playlist request, and asking whether the interceptor got there first.
    if(source.includes("__prismcastResolveDirectTune")) {

      return false;
    }

    if(source.includes("__prismcastIsDirectTuneResolved")) {

      if(resolveReadFailures > 0) {

        resolveReadFailures--;

        throw new Error("Execution context was destroyed.");
      }

      resolveChecks++;

      return selfResolved;
    }

    if(source.includes("__prismcastReleasePlaylist")) {

      releases++;
      sequence.push("release");

      return undefined;
    }

    // The click path's confirmation, recognized by the interceptor's record it asks for: the channels the stub was told the interceptor saw, or nothing, which
    // is a page with no interceptor to ask.
    if(source.includes("__prismcastPlaylistChannels")) {

      return options.playlistChannels ?? null;
    }

    // The frame wait before the play click, recognized by the frame request it makes, which answers at once.
    if(source.includes("requestAnimationFrame")) {

      frameWaitCalls.push({ args, pageFunction });
      sequence.push("frames");

      return undefined;
    }

    // The wait after the tab's click for the tab to read selected, recognized by the attribute it reads, which answers once the tab reads selected, or fails
    // when the stub is told so.
    if(source.includes("aria-selected")) {

      selectionReadCalls.push({ args, pageFunction });

      if(options.selectionReadFails === true) {

        throw new Error("Execution context was destroyed.");
      }

      if(options.selectedAfterMs !== undefined) {

        await clock.delay(options.selectedAfterMs);
      }

      return undefined;
    }

    // The read of whether the tab's panel holds no rows, recognized by the tab attribute that names the panel. It stands empty until the rows render when the
    // stub is told so, and holds them otherwise.
    if(source.includes("aria-controls")) {

      panelReadCalls.push({ args, pageFunction });

      return (options.panelEmpty === true) && !rowsRendered;
    }

    // The post-failure click diagnostics, which only run once every click attempt has been spent.
    if(source.includes("elementsFromPoint")) {

      return { elementStack: [], hydrated: true, onNowFound: true, pageAge: 0 };
    }

    // The play button's point, read once the button shows, recognized by the play selector it is handed, the button rendering at once.
    if(source.includes("getBoundingClientRect") && (args[0] === PLAY_SELECTOR)) {

      return PLAY_CENTER;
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

      press: async (key: string): Promise<undefined> => {

        presses.push({ at: clock.now(), key });

        await Promise.resolve();

        return undefined;
      }
    },
    mouse: {

      // A press on the screen's first profile clears a screen that clears, and leaves one that stays.
      click: async (x: number, y: number): Promise<undefined> => {

        clickTimes.push(clock.now());
        clicks.push({ x, y });
        sequence.push("click " + String(x) + "," + String(y));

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

    // Every wait is logged, and a selector on the reject list fails its first wait the way a lapsed wait does, answering every later one. A rows wait the
    // options delay answers once the rows render, and ends on its signal as Puppeteer's wait does when the page wait around it ends first.
    waitForSelector: async (selector: string, waitOptions?: { signal?: AbortSignal }): Promise<null> => {

      waits.push(selector);
      waitedAt.push(clock.now());

      await Promise.resolve();

      if(rejectOnce.delete(selector) || ((options.playNeverShows === true) && (selector === PLAY_SELECTOR))) {

        throw new Error("Waiting failed for " + selector + ".");
      }

      if((selector === GUIDE_ROW_SELECTOR) && (options.rowsAfterMs !== undefined)) {

        const rendered = Promise.withResolvers<null>();
        const signal = waitOptions?.signal;
        const timer = clock.schedule(() => {

          rowsRendered = true;
          rendered.resolve(null);
        }, options.rowsAfterMs);

        signal?.addEventListener("abort", () => {

          timer[Symbol.dispose]();
          rendered.reject(signal.reason);
        }, { once: true });

        return rendered.promise;
      }

      return null;
    }
  } as unknown as Page;

  return {

    clickTimes,
    clicks,
    dismissCalls,
    frameWaitCalls,
    gridMetaCalls,
    locateBounds,
    locates,
    panelReadCalls,
    panelReads: (): number => panelReadCalls.length,
    presses,
    releases: (): number => releases,
    resolveChecks: (): number => resolveChecks,
    scrollCalls,
    scrollReads,
    scrolls,
    selectionReadCalls,
    sequence,
    setLineup: (next: RenderedRow[]): void => {

      lineup = next;
    },
    setSelfResolved: (resolved: boolean): void => {

      selfResolved = resolved;
    },
    stub,
    waitedAt,
    waits
  };
}

// makeHuluProfile narrows a neutral profile to what the strategy requires. It carries no play selector unless a row hands it one, so a tune completes on the
// on-now cell click, and a row that hands it the play selector the guide fixture renders goes on to the play button's wait and click.
function makeHuluProfile(channelSelector: string, playSelector?: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { listSelector: "#CHANNELS", playSelector, strategy: "guideGrid" }, channelSelector }) as ChannelSelectionProfile;
}

/**
 * Runs a page function one of the guide's waits handed the page against a synthetic document, with the document's MutationObserver standing as the page's own
 * global, so a function that observes the document runs as it does in the page. The row reads whether the function has answered at each step it takes, and
 * the global and the document are released once the function settles.
 * @param html - The document's body.
 * @param run - Starts the page function, handed the synthetic window, and answers its settlement.
 * @returns Whether the function has answered, read at each call, and the run's settlement.
 */
function runInDocument(html: string, run: (window: Window) => Promise<unknown>): { answered: () => boolean; done: Promise<void> } {

  const slots = globalThis as { MutationObserver?: unknown };

  let answered = false;

  const done = withDocument(html, async (window): Promise<void> => {

    // The page's observer, and the shared normalizer the strategy's page preparation installs in every document of a Hulu page.
    slots.MutationObserver = window.MutationObserver;
    Object.assign(window, { __prismcastNormalizeChannelName: normalizeChannelName });

    try {

      await run(window);

      answered = true;
    } finally {

      delete slots.MutationObserver;
    }
  });

  return { answered: (): boolean => answered, done };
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

  test("scrolls straight to a local affiliate's row and clicks its call sign", async () => {

    /* The first tune has to find the affiliate the hard way: the search converges on the window where "abc" would sort, position inference names the call sign
     * sitting there, and the cross-reference files the network name against the affiliate's own cache entry. That alias is what the second tune resolves, and
     * the row it lands on renders as "WXXD" rather than as anything named "abc" - so recognizing it is a question about which entry the row belongs to.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    const cold = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("abc"), { clock }));

    assert.equal(cold.success, true, "the cold tune finds the affiliate through position inference");
    assert.equal(guide.scrolls.length, 1, "the first tune converges on the affiliate's window in a single probe");

    const coldScrolls = guide.scrolls.length;

    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("abc"), { clock }));

    assert.ok(captured.some((message) => message.includes("Guide cache hit")), "the second tune enters the shortcut rather than searching from cold");
    assert.equal(guide.scrolls.length - coldScrolls, 1, "the shortcut scrolls once to the remembered row and stops there");
    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.equal(guide.locates.at(-1), "wxxd", "the row that was clicked is the affiliate's call sign, which is what the guide actually renders");
  });

  test("scrolls straight to a row whose guide spelling differs from the channel selector", async () => {

    /* The other way one entry answers to two names: a channelSelector written without the guide's spacing resolves through the fuzzy key lookup. The entry the
     * shortcut trusted is filed under the guide's spelling, so the rendered row never carries the name that was asked for.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(PUNCTUATED_LINEUP, { clock });

    const seed = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("C-SPAN 3"), { clock }));

    assert.equal(seed.success, true, "tuning by the guide's own spelling caches the row");

    const seedScrolls = guide.scrolls.length;

    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("C-SPAN3"), { clock }));

    assert.ok(captured.some((message) => message.includes("Guide cache hit")), "the fuzzy key resolves to the cached entry and enters the shortcut");
    assert.equal(guide.scrolls.length - seedScrolls, 1, "the shortcut scrolls once to the remembered row and stops there");
    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.equal(guide.locates.at(-1), "c-span 3", "the row that was clicked is the one the guide renders, not the spelling the request used");
  });

  test("opens the Channels tab with a pointer click at the tab's own coordinates", async () => {

    /* The guide populates its rows for a page that has seen a pointer, so the tab that opens it is clicked the way the on-now cell is: at a point the page
     * resolved, through the full pointer chain. The order is the other half of the assertion, because the tab click is what makes the rows the on-now click
     * needs exist at all.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds");
    assert.equal(guide.clicks.length, 2, "the tab and the on-now cell, each clicked once");
    assert.deepEqual(guide.clicks[0], TAB_CENTER, "the tab first, at the point it was located at");
  });

  test("clicks the requested name when the row renders under it", async () => {

    // The ordinary case, where the cached entry's key and the rendered row's name are the same string. Nothing about recognizing an aliased row may change what
    // this one does.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    const coldScrolls = guide.scrolls.length;

    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.equal(guide.scrolls.length - coldScrolls, 1, "the shortcut scrolls once to the remembered row");
    assert.equal(guide.locates.at(-1), "zulu", "the row clicked is the one that was asked for");
    assert.equal(guide.locateBounds.at(-1), 200, "and its read waits to the step's bound");
  });

  test("warns of a click that never opens the play button with the on-now cell as the click's own read finds it", async () => {

    // Every click attempt misses, so the tune reads the page's state for the warning: the point's stack in one read, and the cell through the read the click made.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, playNeverShows: true });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    assert.equal(result.success, false, "the tune ends on the play button that never showed");
    assert.deepEqual(guide.locates, [ "zulu", "zulu", "zulu", "zulu" ], "each click attempt reads the cell, and the diagnostics read it once more");
    assert.ok(captured.some((message) => message.includes("onNowCell=present") && message.includes("reactHydrated=yes")), "the warning reports what that read found");
  });

  test("fails a tune whose clicks drew no playlist request for the row's channel, after every click attempt", async () => {

    /* The release that precedes the clicks sends the page's own request for the channel it opened on, so clicks Hulu swallows leave that channel playing under
     * the tune's name. The interceptor's record still names the opening channel as the last one sent, so each attempt counts as a miss and the tune ends on a
     * failure that names it, where a tune that trusted the click would report the wrong channel as a success.
     */
    const { clock, settle } = rowClock();

    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, playlistChannels: { opening: "opening-channel", sent: "opening-channel" } });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    assert.equal(result.success, false, "the tune ends on the channel Hulu never switched to");
    assert.match(String(result.reason), /did not switch to zulu/, "and its reason names the switch that never came");
    assert.deepEqual(guide.locates, [ "zulu", "zulu", "zulu", "zulu" ], "each click attempt reads the cell, and the diagnostics read it once more");
  });

  test("accepts clicks that drew a playlist request for a channel other than the one the page opened on", async () => {

    // The row's channel was never identified, so the request the clicks drew is known only as one the page did not make on its own.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, playlistChannels: { opening: "opening-channel", sent: "clicked-channel" } });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    assert.equal(result.success, true, "the tune ends on the click's own request");
    assert.deepEqual(guide.locates, ["zulu"], "after a single click attempt");
  });

  test("accepts an identified row that is the channel the page opened on, by the row's own identifier", async () => {

    // The guide's data named the row's channel, and the page opened on that same channel, so the click draws no request of its own and the request the release
    // sent on already carries the row's identifier. Read against the opening channel alone, this tune would be refused while its channel plays.
    await fileIdentifier("Zulu", "uuid-zulu");

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, playlistChannels: { opening: "uuid-zulu", sent: "uuid-zulu" } });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    assert.equal(result.success, true, "the tune ends on the request that carries the row's identifier");
    assert.deepEqual(guide.locates, ["zulu"], "after a single click attempt");
  });

  test("fails a tune whose clicks drew a request for a channel other than the identified row's", async () => {

    // The guide's data named the row's channel, and the request the clicks drew carries another channel that is not the one the page opened on, which is a
    // click that landed on the wrong row. Read against the opening channel alone, that channel would play under the tune's name.
    await fileIdentifier("Zulu", "uuid-zulu");

    const { clock, settle } = rowClock();

    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, playlistChannels: { opening: "opening-channel", sent: "uuid-other" } });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    assert.equal(result.success, false, "the tune ends on the channel its row never got");
    assert.match(String(result.reason), /did not switch to zulu/, "and its reason names the switch that never came");
  });

  test("releases the held playlist before the remembered row's click", async () => {

    // A tune that finds its channel at its remembered position ends as a searched tune does: the fast path first, then the held playlist released, then the
    // on-now cell's click, so the request the click draws is not held behind a playlist nothing will swap.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    const warmFrom = guide.sequence.length;
    const warm = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(warm.success, true, "the warm tune succeeds");
    assert.ok(captured.some((message) => message.includes("Guide cache hit")), "through the remembered row");
    assert.deepEqual(guide.sequence.slice(warmFrom), [ "click " + String(TAB_CENTER.x) + "," + String(TAB_CENTER.y), "release", "locate zulu",
      "click " + String(ON_NOW_CENTER.x) + "," + String(ON_NOW_CENTER.y) ], "the tab, then the release, then the on-now cell's lookup and click");
  });
});

describe("cold tune fast path", () => {

  test("returns as soon as the interceptor resolves the tune, skipping the release and the click", async () => {

    /* The interceptor matches a channel by its name in the guide's own data, so a channel that is not an affiliate resolves on its own, and once it has swapped
     * the playlist request the tune is done: there is no guide to search, nothing left to release and no cell to click. Each of those is asserted by its
     * absence, because a resolution that fell through to them would still report success while doing the work twice.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    guide.setSelfResolved(true);

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the resolved fast path is the tune's result");
    assert.deepEqual(guide.scrolls, [], "the tune stops at the resolution rather than searching the guide");
    assert.equal(guide.releases(), 0, "a resolved playlist is never released back to the click flow");
    assert.deepEqual(guide.locates, [], "no on-now cell is looked up once the tune is resolved");
    assert.deepEqual(guide.clicks, [TAB_CENTER], "the tab that opened the guide is the only click; no second tab click and no cell click follow the resolution");
  });

  test("waits for the interceptor to identify a found row's channel, skipping the release and the click", async () => {

    /* The rows render from the guide's listing before the details response that names each channel arrives, so a row is found while the interceptor still holds
     * the page's request for the channel it opened on. A release at that moment plays that channel unless the clicks land, so the tune asks the fast path again
     * until the interceptor has swapped the request. Here the interceptor resolves only once a read of it has missed after the search's scroll, wherever on
     * the row's clock that falls, so the tune that ends resolved asked again after a miss, and the release and the click are asserted by their absence.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    let readsAtScroll: number | undefined;

    const resolveAfterMiss = (): void => {

      if(guide.scrolls.length > 0) {

        readsAtScroll ??= guide.resolveChecks();

        if(guide.resolveChecks() > readsAtScroll) {

          guide.setSelfResolved(true);

          return;
        }
      }

      clock.schedule(resolveAfterMiss, 1);
    };

    resolveAfterMiss();

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune ends on the interceptor's resolution");
    assert.ok(guide.scrolls.length > 0, "the search found the row before the interceptor resolved");
    assert.equal(guide.releases(), 0, "the held playlist is never released while its channel can still be identified");
    assert.deepEqual(guide.locates, [], "and no on-now cell is looked up for a tune the interceptor resolved");
  });

  test("releases the held playlist and clicks once a found row's channel stays unidentified to the bound", async () => {

    // A channel the guide's data never names is still tuned by its row's click, after the wait for its identification has run its full bound.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));
    const foundAt = guide.scrollReads.at(-1)?.at ?? assert.fail("the search read the guide");

    assert.equal(result.success, true, "the tune ends on the row's click");
    assert.equal(guide.releases(), 1, "the held playlist is released once");
    assert.ok((guide.clickTimes.at(-1) ?? assert.fail("the tune clicked")) - foundAt >= 3000, "and the click follows the row's finding by the whole bound");
  });

  test("ends a found row's wait at once with the tune's stream, with no release and no click after it", async (t) => {

    // The wait for a found row's channel runs on the stream's page, so it ends with the tune's stream, and a stopped tune releases nothing and clicks nothing.
    const { clock, settle } = rowClock();

    const stream = new AbortController();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    registerAbortController("hulu-identify-stream", stream);
    t.after(() => { unregisterAbortController("hulu-identify-stream"); });

    const tuned = runWithStreamContext({ streamId: "hulu-identify-stream" }, async () => huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    // The clock steps until the search has scrolled to the row, and then half a second into the wait that follows it.
    await advanceUntil(clock, () => guide.scrolls.length > 0, { description: "the search to scroll to the row" });

    assert.ok(guide.scrolls.length > 0, "precondition: the search found the row");

    await flushMicrotasks();
    clock.advance(500);
    await flushMicrotasks();
    stream.abort();

    await assert.rejects(settle(tuned, 0), (error: unknown) => error === stream.signal.reason,
      "the tune left on the stream's reason at once");
    assert.equal(guide.releases(), 0, "the held playlist is not released for a stopped tune");
    assert.deepEqual(guide.locates, [], "and no on-now cell is looked up");
  });

  test("hands the page the guide and its bound after the Escape that dismisses it, and ends the tune with no pause of its own", async () => {

    // The guide's leaving the player is waited for in the page, which answers once the center of the viewport is uncovered, here at once, so the tune ends
    // after the Escape short of the 300 ms a pause of its own would hold.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    guide.setSelfResolved(true);

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));
    const escape = guide.presses.find((press) => (press.key === "Escape")) ?? assert.fail("the tune pressed Escape");
    const sinceEscape = clock.now() - escape.at;

    assert.equal(result.success, true, "the resolved fast path is the tune's result");
    assert.deepEqual(guide.dismissCalls.map((call) => call.args), [[ "[data-testid^=\"live-guide\"]", 300 ]],
      "one wait for the guide to leave, handed the guide's selector and its bound");
    assert.ok((sinceEscape >= 0) && (sinceEscape < 300), "and the tune ends with no pause after the Escape, " + String(sinceEscape) + "ms");
  });

  test("waits in the page for the guide to leave the center of the viewport: at once, on the change that uncovers it, or at its bound", async (t) => {

    /* The wait runs in the page, so the row takes the page function the tune handed the page and runs it against a synthetic document, the observer it arms
     * being the document's own and its bound on the runner's mock timers. The synthetic document lays nothing out, so its point lookup is stood in by one that
     * answers the guide's cell while the guide stands unhidden and the player once it is gone or hidden: a guide already gone, one the page removes, one the
     * page hides by an attribute, and one that stays.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    guide.setSelfResolved(true);

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { args, pageFunction } = guide.dismissCalls[0] ?? assert.fail("the tune waited for the guide to leave");
    const page = (withGuide: boolean): string => (withGuide ? "<div data-testid=\"live-guide-grid\" id=\"guide\"><div id=\"cell\"></div></div>" : "") +
      "<video id=\"player\"></video>";
    const waitForDismissal = async (window: Window): Promise<unknown> => {

      Object.defineProperty(window.document, "elementFromPoint", { configurable: true,
        value: (): unknown => window.document.querySelector("#guide:not([hidden]) #cell") ?? window.document.getElementById("player") });

      return (pageFunction as (selector: string, boundMs: number) => Promise<void>)(String(args[0]), Number(args[1]));
    };
    const already = runInDocument(page(false), waitForDismissal);

    await flushMicrotasks();

    assert.equal(already.answered(), true, "a guide already gone answers at once");

    await already.done;

    const changed = runInDocument(page(true), async (window) => {

      const waiting = waitForDismissal(window);

      window.document.getElementById("guide")?.remove();

      return waiting;
    });

    await flushMicrotasks();

    assert.equal(changed.answered(), true, "a guide the page removes answers on that change, with no time passing");

    await changed.done;

    const hidden = runInDocument(page(true), async (window) => {

      const waiting = waitForDismissal(window);

      window.document.getElementById("guide")?.setAttribute("hidden", "");

      return waiting;
    });

    await flushMicrotasks();

    assert.equal(hidden.answered(), true, "a guide the page hides by an attribute answers on that change, with no time passing");

    await hidden.done;

    const never = runInDocument(page(true), waitForDismissal);

    await flushMicrotasks();
    t.mock.timers.tick(299);
    await flushMicrotasks();

    assert.equal(never.answered(), false, "a guide that stays is still waited for just short of the bound");

    t.mock.timers.tick(1);
    await flushMicrotasks();

    assert.equal(never.answered(), true, "and answers at the bound");

    await never.done;
  });

  test("a resolution that lands before the rows render tunes the channel, with no scroll and no second click of the tab", async () => {

    // The details response the guide's data request draws can identify the channel while the rows are still to render, so the rows wait answers on the
    // interceptor's resolution: the tune ends there, with no row rendered, no search and no second click of the tab.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, rowsAfterMs: Number.POSITIVE_INFINITY });

    guide.setSelfResolved(true);

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the resolution is the tune's result");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "one rows wait, which the resolution answered");
    assert.deepEqual(guide.scrolls, [], "no scroll");
    assert.deepEqual(guide.clicks, [TAB_CENTER], "and no second click of the tab");
    assert.equal(guide.releases(), 0, "nor a release of the playlist the interceptor swapped");
  });

  test("a resolution read that fails leaves the rows wait waiting for the rows", async () => {

    // A read of the resolution can fail on a context the guide's route destroyed, and that says nothing about the rows, so the wait reads the failure as an
    // unresolved tune and goes on: the rows render a second in, and the tune searches and clicks with no second click of the tab.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, resolveReadFailures: 1, rowsAfterMs: 1000 });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds through the guide");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "one rows wait, which the rows answered");
    assert.deepEqual(guide.clicks, [ TAB_CENTER, ON_NOW_CENTER ], "the tab once and then the on-now cell, with no second click of the tab between them");
    assert.ok(guide.scrolls.length > 0, "after a search of the rows");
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

/* The channel-list describe drives how a tune opens the guide's channel list: the tab's visible wait, its click and the wait for it to read selected, then the
 * rows' one wait, which clicks the tab again while the panel it controls holds no rows. The tune's policy is that nothing in the list's opening is fatal on its
 * own - a tab that will not open is warned about, and the row wait decides - so each row withholds one step and reads, off the wait log, that the row wait
 * still ran.
 */
describe("guide channel list", () => {

  test("clicks the tab again a second after its click while its panel holds no rows, and ends the rows wait as they show", async (t) => {

    // A first click can select the tab and leave its panel empty, which a click on the selected tab fills, so the one rows wait clicks the tab again while the
    // panel stands empty, a second after the tab's click rather than after the wait's start, which the tab's selection holds back a fifth of a second, and
    // answers when the rows show after that.
    const { clock, settle } = rowClock();
    const announced: number[] = [];
    const stop = subscribeToLogs((entry) => {

      if(entry.message.includes("panel showed no guide rows")) {

        announced.push(clock.now());
      }
    });

    t.after(stop);

    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, panelEmpty: true, rowsAfterMs: 1500, selectedAfterMs: 200 });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));
    const clickedAt = guide.clickTimes[0] ?? 0;

    assert.equal(result.success, true, "the tune succeeds once the rows render");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "the tab's wait, then one rows wait");
    assert.deepEqual(guide.clicks, [ TAB_CENTER, TAB_CENTER, ON_NOW_CENTER ], "the tab clicked twice before the on-now cell");
    assert.equal(announced.length, 1, "the second click announces itself once");
    assert.ok(((announced[0] ?? 0) - clickedAt >= 1000) && ((announced[0] ?? 0) - clickedAt < 1250), "a second after the tab's click");
    assert.ok(captured.includes("Hulu's #CHANNELS panel showed no guide rows a second after its click, so the tab is clicked again."), "in the ruled words");
  });

  for(const { direction, stepMs } of WALL_STEPS) {

    test("clicks the tab again a second after its click when the time of day steps " + direction + " an hour", async () => {

      /* The time of day steps an hour once the tab's click has landed, and the second the click is let stand is elapsed time, so the step moves no click: the
       * rows wait's reads fall a fifth of a second after the click and every quarter second on, and the last read short of a second after the click leaves
       * the tab alone while the first read past it clicks the tab again.
       */
      const { clock, settle } = rowClock();
      const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, panelEmpty: true, rowsAfterMs: 1500, selectedAfterMs: 200 });
      const reclicks = (): number => captured.filter((message) => message.includes("panel showed no guide rows")).length;
      const tuned = huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock });

      await advanceUntil(clock, () => guide.clicks.length > 0, { description: "the tab's click" });

      const clickedAt = clock.monotonic();

      clock.stepWall(stepMs);

      await advanceTo(clock, clickedAt + 950);

      assert.equal(reclicks(), 0, "the last read short of a second after the click leaves the tab alone");

      await advanceTo(clock, clickedAt + 1200);

      assert.equal(reclicks(), 1, "and the first read past it clicks the tab again");
      assert.equal((await settle(tuned)).success, true, "the tune succeeds once the rows render");
    });
  }

  test("draws no second click of the tab from rows that show within a second of its click", async () => {

    // The tab reads selected a fifth of a second after its click and the rows show seven tenths of a second into their wait, so they show nine tenths of a
    // second after the click, inside the second the click is let stand.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, panelEmpty: true, rowsAfterMs: 700, selectedAfterMs: 200 });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds once the rows render");
    assert.ok(!captured.some((message) => message.includes("panel showed no guide rows")), "no second click was started");
    assert.deepEqual(guide.clicks, [ TAB_CENTER, ON_NOW_CENTER ], "the tab once, then the on-now cell");
  });

  test("hands the page the tab and its bound after a landed click, and goes on to the rows with no pause of its own", async () => {

    // The tab's selection is waited for in the page, which answers once the tab reads selected, here at once, so the rows wait starts after the click short
    // of the 300 ms a pause of its own would hold.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));
    const sinceClick = (guide.waitedAt[guide.waits.indexOf(GUIDE_ROW_SELECTOR)] ?? 0) - (guide.clickTimes[0] ?? 0);

    assert.equal(result.success, true, "the tune succeeds");
    assert.deepEqual(guide.selectionReadCalls.map((call) => call.args), [[ "#CHANNELS", 300 ]], "one wait for the selection, handed the tab and its bound");
    assert.ok((sinceClick >= 0) && (sinceClick < 300), "and the rows wait starts with no pause after the tab's click, " + String(sinceClick) + "ms");
  });

  test("waits in the page for the tab to read selected: at once, on the change that selects it, or at its bound", async (t) => {

    // The wait runs in the page, so the row takes the page function the tune handed the page and runs it against a synthetic document, the observer it arms
    // being the document's own and its bound on the runner's mock timers: a tab already selected, one the page selects, and one never selected.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { args, pageFunction } = guide.selectionReadCalls[0] ?? assert.fail("the tune waited for the tab's selection");
    const waitForSelection = async (): Promise<unknown> => (pageFunction as (selector: string, boundMs: number) => Promise<void>)(String(args[0]),
      Number(args[1]));
    const tab = (selected: boolean): string => "<button id=\"CHANNELS\" aria-selected=\"" + String(selected) + "\"></button>";
    const already = runInDocument(tab(true), waitForSelection);

    await flushMicrotasks();

    assert.equal(already.answered(), true, "a tab already selected answers at once");

    await already.done;

    const changed = runInDocument(tab(false), async (window) => {

      const waiting = waitForSelection();

      window.document.querySelector("#CHANNELS")?.setAttribute("aria-selected", "true");

      return waiting;
    });

    await flushMicrotasks();

    assert.equal(changed.answered(), true, "a tab the page selects answers on that change, with no time passing");

    await changed.done;

    const never = runInDocument(tab(false), waitForSelection);

    await flushMicrotasks();
    t.mock.timers.tick(299);
    await flushMicrotasks();

    assert.equal(never.answered(), false, "a tab never selected is still waited for just short of the bound");

    t.mock.timers.tick(1);
    await flushMicrotasks();

    assert.equal(never.answered(), true, "and answers at the bound");

    await never.done;
  });

  test("drops a second click of the tab still in its settle when the rows show, sending no pointer", async (t) => {

    // The second click starts at the first panel read a second past the tab's click and settles for a fifth of a second, and the rows show partway into that
    // settle, a tenth of a second in, so the rows wait answers and its end drops the click before its pointer goes out. The row reads the click's start and asserts
    // the rows did show inside its settle.
    const { clock, settle } = rowClock();
    const announced: number[] = [];
    const stop = subscribeToLogs((entry) => {

      if(entry.message.includes("panel showed no guide rows")) {

        announced.push(clock.now());
      }
    });

    t.after(stop);

    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, panelEmpty: true, rowsAfterMs: 1100 });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));
    const rowsAt = (guide.waitedAt[guide.waits.indexOf(GUIDE_ROW_SELECTOR)] ?? 0) + 1100;

    assert.equal(result.success, true, "the tune succeeds once the rows render");
    assert.equal(announced.length, 1, "the second click was started");
    assert.ok((rowsAt > (announced[0] ?? 0)) && (rowsAt < ((announced[0] ?? 0) + 200)), "and the rows showed inside its settle");
    assert.deepEqual(guide.clicks, [ TAB_CENTER, ON_NOW_CENTER ], "and its pointer never went out: the tab once, then the on-now cell");
  });

  test("leaves a tab whose panel holds rows alone while the rows wait waits for them to show", async () => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, rowsAfterMs: 3000 });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds once the rows show");
    assert.ok(guide.panelReads() > 0, "the panel was read while the rows wait ran");
    assert.deepEqual(guide.clicks, [ TAB_CENTER, ON_NOW_CENTER ], "and the tab was clicked once, the on-now cell after it");
  });

  test("reads a tab's panel as empty in the page only while the panel the tab names stands in the document with no guide row", async () => {

    // The read runs in the page, so the row takes the page function the rows wait handed the page and runs it against a synthetic document: a tab naming an
    // empty panel, a tab naming a panel that holds a row, a tab naming no panel, and a tab naming a panel the document does not hold yet.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, panelEmpty: true, rowsAfterMs: 1500 });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    const { args, pageFunction } = guide.panelReadCalls[0] ?? assert.fail("the rows wait read the tab's panel");
    const tab = "<button id=\"CHANNELS\" aria-controls=\"channels-panel\"></button>";
    const readIn = (html: string): boolean => withDocument(html, () => (pageFunction as (selector: string, rowSelector: string) => boolean)(String(args[0]),
      String(args[1])));

    assert.deepEqual(args, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "the read is handed the tab and the guide row's selector");
    assert.equal(readIn(tab + "<div id=\"channels-panel\"></div>"), true, "a panel with no row reads empty");
    assert.equal(readIn(tab + "<div id=\"channels-panel\"><div data-testid=\"live-guide-row\"></div></div>"), false, "a panel holding a row does not");
    assert.equal(readIn("<button id=\"CHANNELS\"></button>"), false, "nor does a tab that names no panel");
    assert.equal(readIn(tab), false, "nor a tab whose panel the document does not hold yet");
  });

  test("warns when the tab will not open, and still waits for the rows", async () => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, rejectFirstWaits: ["#CHANNELS"] });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune carries on to the rows, which render");
    assert.ok(captured.some((message) => message.includes("Could not click channel list selector #CHANNELS: Waiting failed for #CHANNELS.")),
      "the tab's failure is warned about");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "the row wait runs after the tab's wait failed");
    assert.deepEqual(guide.clicks, [ON_NOW_CENTER], "and no tab click was made, only the on-now cell's");
  });

  test("reaches the row wait when the tab click lands nowhere", async () => {

    // A tab with no layout to click answers false, and the list's opening hands over to the row wait at once, waiting for no selection a click never made, with
    // nothing warned.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, tabUnlocated: true });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds on the rows that rendered");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "the tab's wait, then the row wait");
    assert.ok(!captured.some((message) => message.includes("Could not click channel list selector")), "nothing is warned about the click");
    assert.deepEqual(guide.selectionReadCalls, [], "no wait for the tab's selection ran");
    assert.deepEqual(guide.clicks, [ON_NOW_CENTER], "and the on-now cell is the only pointer click");
  });

  test("reaches the row wait when the read of the tab's selection fails", async () => {

    // A selection read that fails after a click that landed is let go, so the list's opening hands over to the row wait with nothing warned.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, selectionReadFails: true });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds on the rows that rendered");
    assert.equal(guide.selectionReadCalls.length, 1, "precondition: the wait for the tab's selection ran, and failed");
    assert.ok(!captured.some((message) => message.includes("Could not click channel list selector")), "nothing is warned about the channel list");
    assert.deepEqual(guide.waits, [ "#CHANNELS", GUIDE_ROW_SELECTOR ], "and the tab's wait was followed by the row wait");
  });

  test("passes a profile screen over the guide, then opens the channel list", async () => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, profileScreen: "clears" });

    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.equal(result.success, true, "the tune succeeds past the screen");
    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.deepEqual(guide.waits, [ "#CHANNELS", "#CHANNELS", GUIDE_ROW_SELECTOR ], "the tab was waited for again once the screen was passed");
    assert.deepEqual(guide.clicks, [ TILE_CENTER, TAB_CENTER, ON_NOW_CENTER ], "the first profile, the tab, then the on-now cell");
  });

  test("ends the tune on the pass's own error when the profile screen stays, with no tab warning and no row wait", async () => {

    // The screen stands over every control in the guide, so a tab that cannot be opened behind it is not warned about and waited past: the tune ends on the
    // sentence the pass logged.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock, profileScreen: "stays" });

    await assert.rejects(settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock })),
      { constructor: ProfilePickerError, message: HULU_STAYED_OPEN },
      "the pass's own error leaves the strategy");

    assert.ok(captured.includes(HULU_STAYED_OPEN), "the pass's warning is the one logged");
    assert.ok(!captured.some((message) => message.includes("Could not click channel list selector")), "nothing is warned about the tab");
    assert.deepEqual(guide.waits, ["#CHANNELS"], "and no row wait ran");
  });
});

// A step as a guide step's page function takes it: a scroll, its offset and the first and last rows the read after it needs, or a read of the named channel's
// on-now cell, each with its wait's bound.
type GuideStep = { boundMs: number; firstRow: number; kind: "scroll"; lastRow: number; top: number } | { boundMs: number; kind: "cell"; target: string };

// What every guide step's page function is handed after the step: the prefix of a channel container's test id and the guide row's selector.
const STEP_ARGS = [ "live-guide-channel-kyber-", GUIDE_ROW_SELECTOR ] as const;

// The page function a guide step hands the page, typed as the page runs it: the step, the container prefix and the guide row's selector.
type GuideCellStep = (step: GuideStep, prefix: string, rowSelector: string) => Promise<Nullable<{ hydrated: boolean; x: number; y: number }>>;

/**
 * Builds the channel container of one guide row a scroll's wait reads, named "channel N" for its zero-based row, whose button carries the screen-reader text the
 * guide renders, "row N of" counting from 1.
 * @param row - The zero-based row.
 * @returns The container's markup.
 */
function guideChannelMarkup(row: number, total = TOTAL_ROWS): string {

  return "<div data-testid=\"live-guide-channel-kyber-channel " + String(row) + "\"><button data-testid=\"live-guide-channel-button\">" +
    "<span class=\"sr-only\">Channel " + String(row) + " Details, row " + String(row + 1) + " of " + String(total) + ".</span></button></div>";
}

/**
 * Builds the guide rows a scroll's wait reads, each a channel container as guideChannelMarkup builds it.
 * @param rows - The zero-based rows to render.
 * @returns The rows' markup.
 */
function guideRowsMarkup(rows: readonly number[]): string {

  return rows.map((row) => guideChannelMarkup(row)).join("");
}

/* The scroll describe drives each step on the guide: the rows a scroll's wait is handed, which the read after it needs, and the wait itself, which runs in the
 * page and answers once those rows render, so no pause of the tune's own stands between a scroll and its read, and the click's read of a channel's on-now cell,
 * which waits in the page for that cell.
 */
describe("guide scrolls", () => {

  test("hands each search scroll its offset, its own row as the last its read needs, and its bound, and reads at once", async () => {

    // A cold tune's search probes the middle row, and a warm tune's shortcut scrolls to the row it remembers, and each read needs that one row.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.deepEqual(guide.scrollCalls.map((call) => call.args), [[ { boundMs: 200, firstRow: 9, kind: "scroll", lastRow: 9, top: 900 }, ...STEP_ARGS ]],
      "the search's one probe, at the middle row, waiting on rows alone");

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    assert.deepEqual(guide.scrollCalls.at(-1)?.args, [ { boundMs: 200, firstRow: 6, kind: "scroll", lastRow: 6, top: 600 }, ...STEP_ARGS ],
      "and the shortcut's scroll, at the remembered row");

    for(const [ index, entry ] of guide.scrollReads.entries()) {

      const next = guide.scrollReads.at(index + 1);

      if(entry.kind === "scroll") {

        assert.equal(next?.kind, "read", "each scroll is followed by its read");
        assert.ok((next.at - entry.at) < 200, "with no pause between them");
      }
    }
  });

  test("hands each step of a scan the last row of its step", async () => {

    // A channel the search cannot find falls through to the linear scan, whose steps each need the whole step's rows: the rows the guide holds come in two
    // steps, the second ending on the guide's last row.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zzz"), { clock }));

    assert.equal(result.success, false, "a channel the guide does not hold is not found");
    assert.deepEqual(guide.scrollCalls.slice(-2).map((call) => call.args), [ [ { boundMs: 200, firstRow: 0, kind: "scroll", lastRow: 9, top: 0 }, ...STEP_ARGS ],
      [ { boundMs: 200, firstRow: 10, kind: "scroll", lastRow: 19, top: 1000 }, ...STEP_ARGS ] ], "the scan's two steps");
  });

  test("hands a walk's scan step the last row of its step, held to the guide's last row", async () => {

    const { clock, settle } = rowClock();
    const walkPage = makeWalkPage(FIRST_GUIDE, { clock });

    await settle(huluProvider.discoverChannels(walkPage.page, { clock }));

    // The grid metadata read also reads the document's scroll offset, so the scroll is told apart from it by the metadata read's own marker.
    const scrolls = walkPage.evaluations.map((call) => call.args).filter((args) => String(args[0]).includes("documentElement.scrollTop") &&
      !String(args[0]).includes("spacerHeight")).map((args) => args.slice(1));

    assert.deepEqual(scrolls, [[ { boundMs: 200, firstRow: 0, kind: "scroll", lastRow: FIRST_GUIDE.length - 1, top: 0 }, ...STEP_ARGS ]],
      "one step over a guide shorter than a step, ending on its last row");
  });

  test("waits in the page for the rows its read needs: at once when they stand, on the change that renders the last, or at its bound", async (t) => {

    // The wait runs in the page, so the row takes the page function the tune handed the page and runs it against a synthetic document, the observer it arms
    // being the document's own and its bound on the runner's mock timers: a step's rows all rendered, a step holding only its first row, which a wait for the
    // scrolled-to row alone would answer on at once, and a step whose last row renders before the bound.
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { pageFunction } = guide.scrollCalls[0] ?? assert.fail("the tune scrolled the guide");
    const scrollStep = async (): Promise<unknown> => (pageFunction as GuideCellStep)({ boundMs: 200, firstRow: 0, kind: "scroll", lastRow: 9, top: 0 },
      ...STEP_ARGS);
    const stepRows = Array.from({ length: 10 }, (_, row) => row);
    const rendered = runInDocument(guideRowsMarkup(stepRows), scrollStep);

    await flushMicrotasks();

    assert.equal(rendered.answered(), true, "a step whose rows all stand answers at once");

    await rendered.done;

    const firstOnly = runInDocument(guideRowsMarkup([0]), scrollStep);

    await flushMicrotasks();
    t.mock.timers.tick(199);
    await flushMicrotasks();

    assert.equal(firstOnly.answered(), false, "a step holding only its first row is still waited for just short of the bound");

    t.mock.timers.tick(1);
    await flushMicrotasks();

    assert.equal(firstOnly.answered(), true, "and answers at the bound");

    await firstOnly.done;

    const appended = runInDocument(guideRowsMarkup(stepRows.slice(0, -1)), async (window) => {

      const waiting = scrollStep();

      window.document.body.insertAdjacentHTML("beforeend", guideRowsMarkup([9]));

      return waiting;
    });

    await flushMicrotasks();

    assert.equal(appended.answered(), true, "a step whose last row renders before the bound answers on it, with no time passing");

    await appended.done;
  });

  test("waits in the page for the on-now cell of the channel the click reads: at once when it stands, on its arrival, or at the bound with none", async (t) => {

    /* The click's read waits for the on-now cell of the channel it is aimed at, because the guide can render a row's channel before its programs, and the
     * wait is keyed on the name the click reads, whatever name the tune asked for. The row runs the page function the tune handed the page against a synthetic
     * document holding guide rows, channel 3's container standing in a guide row of its own, and the bound on the runner's mock timers: a cell that stands, the
     * channel's row before its cell, a cell with no box, and rows without the channel. The synthetic document lays nothing out, so a cell with a box is one
     * whose rectangle the row stands in.
     */
    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { pageFunction } = guide.scrollCalls[0] ?? assert.fail("the tune scrolled the guide");
    const cellRead = async (target: string): Promise<unknown> => (pageFunction as GuideCellStep)({ boundMs: 200, kind: "cell", target }, ...STEP_ARGS);
    const stepRows = Array.from({ length: 10 }, (_, row) => row);
    const withTargetRow = (cell: string): string => guideRowsMarkup(stepRows.filter((row) => (row !== 3))) + "<div data-testid=\"live-guide-row\" id=\"target\">" +
      guideChannelMarkup(3) + cell + "</div>";
    const standBox = (cell: unknown): void => {

      Object.defineProperty(cell as object, "getBoundingClientRect", { value: (): { height: number; width: number; x: number; y: number } => ({ height: 40,
        width: 120, x: 0, y: 0 }) });
    };

    const standing = runInDocument(withTargetRow("<div class=\"LiveGuideProgram--first\"></div>"), async (window) => {

      standBox(window.document.querySelector(".LiveGuideProgram--first"));

      assert.deepEqual(await cellRead("channel 3"), { hydrated: false, x: 60, y: 20 }, "a cell that stands answers its center at once");
    });

    await flushMicrotasks();

    assert.equal(standing.answered(), true, "with no time passing");

    await standing.done;

    const arrivalPage: { window?: Window } = {};
    const arriving = runInDocument(withTargetRow(""), async (window) => {

      arrivalPage.window = window;

      return cellRead("channel 3");
    });

    await flushMicrotasks();
    t.mock.timers.tick(199);
    await flushMicrotasks();

    assert.equal(arriving.answered(), false, "the channel's row with no on-now cell is still waited for just short of the bound");

    const arrivalWindow = arrivalPage.window ?? assert.fail("the arrival's document stands");
    const cell = arrivalWindow.document.createElement("div");

    cell.className = "LiveGuideProgram--first";
    standBox(cell);
    arrivalWindow.document.getElementById("target")?.append(cell);

    await flushMicrotasks();

    assert.equal(arriving.answered(), true, "and answers on the arrival of its cell, with no more time passing");

    await arriving.done;

    // A cell that never gets a box, or a channel the rows never hold, is waited for to the bound and answers no cell to click.
    const neverClickable = async (markup: string, what: string): Promise<void> => {

      const answers: unknown[] = [];
      const never = runInDocument(markup, async () => { answers.push(await cellRead("channel 3")); });

      await flushMicrotasks();
      t.mock.timers.tick(199);
      await flushMicrotasks();

      assert.equal(never.answered(), false, what + " is still waited for just short of the bound");

      t.mock.timers.tick(1);
      await flushMicrotasks();

      assert.equal(never.answered(), true, "and " + what + " answers at the bound");
      assert.deepEqual(answers, [null], "with no cell to click");

      await never.done;
    };

    await neverClickable(withTargetRow("<div class=\"LiveGuideProgram--first\"></div>"), "an on-now cell with no box");
    await neverClickable(guideRowsMarkup(stepRows.filter((row) => (row !== 3))), "rows without the channel");
  });

  test("reads the grid's metadata from the first row the selector it hands the page finds", async () => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    const { args, pageFunction } = guide.gridMetaCalls[0] ?? assert.fail("the tune read the grid's metadata");

    assert.deepEqual(args, [GUIDE_ROW_SELECTOR], "the read is handed the guide row's selector");
    assert.deepEqual(withDocument("<div><div><div data-testid=\"live-guide-row\"></div></div></div>", (window) => {

      const row = window.document.querySelector(GUIDE_ROW_SELECTOR) as unknown as HTMLElement;

      Object.defineProperty(row, "getBoundingClientRect", { value: (): { height: number } => ({ height: 100 }) });
      Object.defineProperty(row.parentElement, "offsetHeight", { value: 2000 });
      Object.defineProperty(row.parentElement?.parentElement, "getBoundingClientRect", { value: (): { top: number } => ({ top: 0 }) });

      return (pageFunction as (rowSelector: string) => unknown)(String(args[0]));
    }), { gridDocTop: 0, rowHeight: 100, totalRows: 20 }, "and measures that row, its spacer and its viewport");
  });

  test("the click's read matches a channel the guide writes with a curly apostrophe to the name typed with a straight one", async (t) => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu"), { clock }));

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { pageFunction } = guide.scrollCalls[0] ?? assert.fail("the tune scrolled the guide");
    const markup = "<div data-testid=\"live-guide-row\"><div data-testid=\"live-guide-channel-kyber-Kim\u2019s Corner\"></div>" +
      "<div class=\"LiveGuideProgram--first\"></div></div>";
    const read = runInDocument(markup, async (window) => {

      const cell = window.document.querySelector(".LiveGuideProgram--first") as object;

      Object.defineProperty(cell, "getBoundingClientRect", { value: (): { height: number; width: number; x: number; y: number } => ({ height: 40, width: 120,
        x: 0, y: 0 }) });

      assert.deepEqual(await (pageFunction as GuideCellStep)({ boundMs: 200, kind: "cell", target: "kim's corner" }, ...STEP_ARGS), { hydrated: false, x: 60, y: 20 },
        "the curly-apostrophe row's cell answers the straight-apostrophe name");
    });

    // A read that matched nothing ends at its bound, so a failure here reads as the wrong answer rather than a wait.
    await flushMicrotasks();
    t.mock.timers.tick(200);
    await flushMicrotasks();
    await read.done;
  });
});

/**
 * Stands in the page's frame and timer globals for a run of the frame wait a tune handed the page: requestAnimationFrame queues each callback for the row to
 * draw, never drawing one of its own, as a page Chrome does not draw, and clearTimeout records each handle it is handed before clearing it. The release puts
 * the globals back.
 * @returns The handles cleared, the row's frame draw, and the release.
 */
function standInFramePage(): { cleared: unknown[]; drawFrame: () => void; release: () => void } {

  const slots = globalThis as unknown as { clearTimeout: (handle: unknown) => void; requestAnimationFrame?: (callback: () => void) => number };
  const clear = slots.clearTimeout;
  const cleared: unknown[] = [];
  const queued: (() => void)[] = [];

  slots.requestAnimationFrame = (callback): number => queued.push(callback);
  slots.clearTimeout = (handle): void => {

    cleared.push(handle);
    clear(handle);
  };

  return {

    cleared,
    drawFrame: (): void => {

      for(const callback of queued.splice(0)) {

        callback();
      }
    },
    release: (): void => {

      slots.clearTimeout = clear;
      delete slots.requestAnimationFrame;
    }
  };
}

/* The wait before the play click answers on the second animation frame, which gives React time to commit the selection the on-now click made, and at its own
 * bound in a page Chrome does not draw, where no frame comes. It runs in the page, so the rows after the first take the page function the tune handed the page
 * and run it with the page's frame and timer globals stood in, its bound on the runner's mock timers.
 */
describe("the wait before the play click", () => {

  test("waits for frames between the play button's wait and its click, handing the page its frame bound", async () => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });
    const result = await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    assert.equal(result.success, true, "the tune clicks the play button and succeeds");
    assert.deepEqual(guide.frameWaitCalls.map((call) => call.args), [[PLAY_FRAME_BOUND_MS]], "the frame wait is handed its bound");
    assert.deepEqual(guide.sequence.slice(-3), [ "click " + String(ON_NOW_CENTER.x) + "," + String(ON_NOW_CENTER.y), "frames",
      "click " + String(PLAY_CENTER.x) + "," + String(PLAY_CENTER.y) ], "between the on-now click and the play click");
    assert.equal(guide.waits.at(-1), PLAY_SELECTOR, "after the wait for the play button");
  });

  test("answers at its bound when no frame comes, as in a page Chrome does not draw", async (t) => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    const { pageFunction } = guide.frameWaitCalls[0] ?? assert.fail("the tune waited for frames before the play click");

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const page = standInFramePage();

    try {

      let answered = false;
      const waiting = (pageFunction as (boundMs: number) => Promise<void>)(PLAY_FRAME_BOUND_MS).then(() => { answered = true; });

      await flushMicrotasks();
      t.mock.timers.tick(PLAY_FRAME_BOUND_MS - 1);
      await flushMicrotasks();

      assert.equal(answered, false, "the wait holds just short of its bound");

      t.mock.timers.tick(1);
      await flushMicrotasks();

      assert.equal(answered, true, "and answers at the bound, no frame having come");

      await waiting;
    } finally {

      page.release();
    }
  });

  test("answers on the second frame, short of its bound, and clears its bound's timer", async () => {

    const { clock, settle } = rowClock();
    const guide = makeGuidePage(AFFILIATE_LINEUP, { clock });

    await settle(huluProvider.strategy.execute(guide.stub, makeHuluProfile("zulu", PLAY_SELECTOR), { clock }));

    const { pageFunction } = guide.frameWaitCalls[0] ?? assert.fail("the tune waited for frames before the play click");
    const page = standInFramePage();

    try {

      let answered = false;
      const waiting = (pageFunction as (boundMs: number) => Promise<void>)(PLAY_FRAME_BOUND_MS).then(() => { answered = true; });

      page.drawFrame();
      await flushMicrotasks();

      assert.equal(answered, false, "the first frame alone does not answer");

      page.drawFrame();
      await flushMicrotasks();

      assert.equal(answered, true, "the second answers, with no time passing");
      assert.equal(page.cleared.length, 1, "and clears the timer its bound armed");

      await waiting;
    } finally {

      page.release();
    }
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

/* The guide-entry describe drives the module's one route into the live guide - load a hub, click the header's Live link, wait for the route to land - which is
 * the one part of this file that observes Hulu's application rather than Hulu's DOM.
 *
 * One instrument carries the rows: the ordered event log records every page call in issue order, so "the hub was loaded before the profile probe ran" is an
 * observation rather than two separate counts.
 */

// The hubs the module enters the guide through: the Live TV hub on a tune and the home hub on a discovery walk. They are declared here rather than imported
// because the module keeps them private: the rows observe which URL was requested, which is the behavior, not which constant produced it.
const HULU_LIVE_TV_HUB_URL = "https://www.hulu.com/hub/live-tv";
const HULU_HOME_HUB_URL = "https://www.hulu.com/hub/home";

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

  readonly clock?: Clock;
  readonly holdSelectors?: readonly string[];
  readonly linkAfterMs?: number;
  readonly loading?: boolean;
  readonly profileDrawnAfterMs?: number;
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
 *   its first profile clears or leaves standing, and how long the screen takes to draw that profile, the hub's network to settle and the Live link to show once
 *   each is waited on, on the row's clock, the system clock unless the row hands one, each answering at once when unset.
 * @returns The double and its event log.
 */
function makeEntryPage(options: EntryPageOptions = {}): EntryPage {

  const { clock = systemClock } = options;
  const events: string[] = [];
  const rejectSelectors = options.rejectSelectors ?? [];

  // The selector the last pointer click was resolved for, whether the screen shows, and whether it has drawn its first profile.
  let located = "";
  let screenShows = options.profileScreen !== undefined;
  let profileDrawn = options.profileDrawnAfterMs === undefined;

  if(options.profileDrawnAfterMs !== undefined) {

    clock.schedule(() => { profileDrawn = true; }, options.profileDrawnAfterMs);
  }

  const fake = makeFakePage({

    clock,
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
          call.resolve((screenShows && profileDrawn) ? PROFILE_NAME : null);

          break;
        }

        default: {

          events.push("evaluate");
          call.reject(new Error("The entry evaluated a page function this double does not answer."));

          break;
        }
      }
    },

    // A discovery walk installs the fetch interceptor before it enters the guide, and the install lands at once.
    onEvaluateOnNewDocument: (call, index) => {

      events.push("install");
      call.resolve({ identifier: "entry-script-" + String(index) });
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

        clock.schedule(() => { call.resolve(undefined); }, options.settleMs);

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

        clock.schedule(() => { call.resolve({}); }, options.linkAfterMs);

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

  test("enters through the hub: loads and settles it, waits for the Live link past any profile screen, arms the frame wait, then clicks the link", async () => {

    /* The whole route, in issue order. The guide's own URL is never requested: the hub is the entry, whatever URL the caller asked to be put on. The Live link's
     * wait races a watch for the "Who's Watching?" screen, whose first read follows the wait's start, and the wait's answer is followed by one more read of the
     * screen, so an account that was never prompted reads the screen twice and presses nothing.
     */
    const { clock, settle } = rowClock();
    const hulu = makeEntryPage({ clock });

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock }));

    assert.deepEqual(hulu.events, [ "goto:" + HULU_LIVE_TV_HUB_URL, "settle", "wait:" + HULU_LIVE_NAV_SELECTOR, "probe", "probe", "waitForFrame",
      "locate:" + HULU_LIVE_NAV_SELECTOR, "hit:" + HULU_LIVE_NAV_SELECTOR, "click" ],
    "the entry loaded the hub and settled its network, waited for the Live link past the screen's reads, armed the frame wait, then clicked the link");
    assert.deepEqual(loadedUrlsOf(hulu.fake), [HULU_LIVE_TV_HUB_URL], "one document load, at the hub rather than the URL the caller named");
  });

  test("passes a profile screen over the hub, then waits for the Live link again and clicks it", async () => {

    // The screen arrives with the hub and would swallow the Live link's click, so the wait's answer is followed by the pass, and the link is waited for again on
    // the cleared hub before the route clicks it.
    const { clock, settle } = rowClock();
    const hulu = makeEntryPage({ clock, profileScreen: "clears" });

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock }));

    assert.equal(hulu.events.filter((event) => event === "wait:" + HULU_LIVE_NAV_SELECTOR).length, 2, "the Live link was waited for before and after the pass");
    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.equal(hulu.fake.mouseClicks.length, 2, "the first profile, then the Live link");
    assert.equal(hulu.events.at(-1), "click", "the route ends on the Live link's click");
    assert.deepEqual(loadedUrlsOf(hulu.fake), [HULU_LIVE_TV_HUB_URL], "the hub was loaded once, the screen passed in place");
  });

  test("clicks the Live link with the pointer, at the coordinates the link was located at", async () => {

    /* What a bare DOM click withholds is the pointer's arrival at the link. Hulu's live page reveals its guide on pointer activity, so the route clicks the way
     * a viewer's mouse does: resolve where the link sits, confirm the link is what paints there, and click that point. A click dispatched at the element
     * instead routes the application and leaves the guide empty.
     */
    const { clock, settle } = rowClock();
    const hulu = makeEntryPage({ clock });

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock }));

    assert.equal(hulu.fake.mouseClicks.length, 1, "the Live link was clicked once, with the mouse");
    assert.deepEqual(hulu.fake.mouseClicks[0]?.args, [ LIVE_LINK_CENTER.x, LIVE_LINK_CENTER.y ], "at the coordinates the link was located at");
    assert.equal(hulu.fake.elementEvaluations.length, 0, "and nothing was clicked inside the page");
  });

  test("asks the frame wait for the main frame on the guide's path and nothing else", async () => {

    /* The predicate is what the whole route turns on, so it is read back off the recorded call and exercised directly rather than inferred from the wait having
     * been made at all. The frame of another identity carries an empty URL, which is what a just-attached child frame reports: the predicate has to answer on
     * identity before it parses anything, because parsing an empty URL throws inside Puppeteer's own filter.
     */
    const { clock, settle } = rowClock();
    const hulu = makeEntryPage({ clock });

    await settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock }));

    const routeWait = hulu.fake.frameWaits[0];

    assert.ok(routeWait, "the route waited on a frame");

    const options = routeWait.args[1] as { signal?: unknown; timeout?: number };
    const predicate = routeWait.args[0] as (frame: unknown) => boolean;

    assert.equal(options.timeout, 0, "the wait's own timer is off, so the page wait around it bounds it");
    assert.ok(options.signal instanceof AbortSignal, "and ends it through its signal");

    hulu.fake.setUrl(HULU_LIVE_TV_HUB_URL);

    assert.equal(predicate(hulu.fake.page.mainFrame()), false, "the main frame still on the hub has not routed");

    hulu.fake.setUrl(HULU_LIVE_URL);

    assert.equal(predicate(hulu.fake.page.mainFrame()), true, "the main frame on the guide's path is what the wait is for");
    assert.equal(predicate({ url: (): string => "" }), false, "and a frame of another identity is answered without its URL being read");
  });

  test("enters the guide through the home hub on a discovery walk", async () => {

    // Discovery and the tune share the one route, and a walk loads the home hub where a tune loads the Live TV hub, because a login that left no profile chosen
    // meets the "Who's Watching?" screen at the home hub alone. The walk reaches the guide's Channels tab wait from there.
    const { clock, settle } = rowClock();
    const walk = makeEntryPage({ clock, rejectSelectors: ["#CHANNELS"] });
    const { channels: discovered } = await settle(huluProvider.discoverChannels(walk.fake.page, { clock }));

    assert.deepEqual(discovered, [], "the walk stops where this row withholds the Channels tab");
    assert.deepEqual(loadedUrlsOf(walk.fake), [HULU_HOME_HUB_URL], "having entered through the home hub");
    assert.ok(walk.events.includes("wait:#CHANNELS"), "and reached the Channels tab wait");
  });

  test("passes a profile screen at the home hub on a discovery walk, then goes on into the guide", async () => {

    // The guide read after a login is where the account's first profile gets chosen, so the walk that meets the screen at the home hub chooses it and carries on
    // to the Live link and the guide's Channels tab rather than stopping there.
    const { clock, settle } = rowClock();
    const walk = makeEntryPage({ clock, profileScreen: "clears", rejectSelectors: ["#CHANNELS"] });

    await settle(huluProvider.discoverChannels(walk.fake.page, { clock }));

    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.equal(walk.events.filter((event) => event === "wait:" + HULU_LIVE_NAV_SELECTOR).length, 2, "the Live link was waited for before and after the pass");
    assert.deepEqual(loadedUrlsOf(walk.fake), [HULU_HOME_HUB_URL], "the home hub was loaded once, and the pass loaded nothing back");
    assert.ok(walk.events.includes("wait:#CHANNELS"), "and the walk reached the Channels tab wait past the screen");
  });

  test("fails the navigation when the hub will not route to the guide", async () => {

    // A hub that renders without its Live link is a failed navigation, not a quiet success: the callers' own retry and failure handling decide what happens next,
    // and a page handed back as tuned would send a broken surface into channel selection instead.
    const hulu = makeEntryPage({ rejectSelectors: [HULU_LIVE_NAV_SELECTOR] });

    await assert.rejects(navigateHulu(hulu.fake.page, HULU_LIVE_URL), /Waiting failed for a\[href="\/live"\]/,
      "the Live link's wait rejects the whole entry");
  });

  test("fails the navigation in the route's own words when the route never lands, its frame wait given up at the navigation timeout", async () => {

    /* The frame wait runs through the page wait, which gives it up at the navigation timeout. The page wait's give-up names only the frame wait, so the route
     * names what did not happen and states the give-up after its own sentence, carrying it as the cause, as a plain failure the capture-fault classifier reads
     * as the site's rather than as a time limit of PrismCast's own. The hub's document is still loading, as Hulu's documents always are, so the ceiling alone
     * ends the wait.
     */
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, loading: true, routeNeverLands: true });

    await assert.rejects(settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock })), (error: unknown) => {

      assert.ok(error instanceof Error, "the failure is an Error");
      assert.ok(isPageWaitError(error.cause), "which carries the page wait's give-up as the cause");
      assert.equal(error.message, "Hulu's Live TV hub did not route to the live guide: " + error.cause.message,
        "the route names what did not happen and states the page wait's give-up after it, which names the one limit that ended it");
      assert.ok(!(error instanceof TimeLimitError), "a plain failure rather than a time limit of PrismCast's own");
      assert.ok(!isCaptureInfrastructureError(error), "which the capture-fault classifier reads as the site's failure");
      assert.equal(error.cause.describe, "Hulu's route to the live guide", "named for the route");
      assert.equal(error.cause.elapsedMs, CONFIG.streaming.navigationTimeout, "which gave the frame wait up at the navigation timeout");

      return true;
    });

    assert.ok(hulu.events.includes("locate:" + HULU_LIVE_NAV_SELECTOR), "the click was issued before the wait was given up on");
  });

  test("gives the route up at the navigation timeout when the Live link never shows, naming its own lapse over the page wait's give-up", async () => {

    // Handed no budget, as on a walk, the link wait runs through the page wait with the navigation timeout as its ceiling and its stall window, and the route
    // words its give-up as its own lapse, as it does the frame wait's, so the navigate step retries the hub. The hub's document is still loading, as Hulu's
    // documents always are, so the ceiling alone ends the wait.
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR], loading: true });

    await assert.rejects(settle(navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock })), (error: unknown) => {

      assert.ok(!isPageWaitError(error), "the route fails with its own lapse rather than the page wait's give-up");

      const giveUp = (error as Error).cause;

      assert.ok(isPageWaitError(giveUp), "carrying the page wait's give-up as its cause");
      assert.equal((error as Error).message, "Hulu's Live TV hub did not route to the live guide: " + giveUp.message,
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

  test("completes a route inside its budget when the hub settles 2.8 seconds into a 10 second ceiling and the Live link shows after it", async () => {

    // A reload's budget is its ceiling, and a hub that spends some of it settling leaves the route's waits the rest, which a link that shows in time fits. The
    // link shows 6.8 seconds in, and the click's own pauses follow it.
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, linkAfterMs: 4000, settleMs: 2800 });
    const startedAt = clock.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000, clock }).then(() => clock.now() - startedAt);
    const at = await settle(entered);

    assert.ok((at >= 6800) && (at < 10000), "the route landed after the link showed and inside its ceiling");
    assert.equal(hulu.events.at(-1), "click", "on the Live link's click");
  });

  test("gives the route up at its budget's ceiling when the Live link never shows, the link's window what the hub's load left", async () => {

    // The hub settles 2.8 seconds into a 10 second ceiling, so the link's wait holds the 7.2 seconds left rather than the navigation timeout, and the link
    // wait's give-up names that window: the route ends inside the ceiling it was handed.
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR], settleMs: 2800 });
    const startedAt = clock.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000, clock }).then(() => 0, (error: unknown) => ({ at: clock.now() - startedAt, error }));
    const { at, error } = await settle(entered) as { at: number; error: Error };

    assert.equal(at, 10000, "the route gave up at its ceiling");
    assert.equal(error.message, "Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 7.2 second limit; the page showed no " +
      "activity.", "naming the window the hub's load left");
  });

  for(const { direction, stepMs } of WALL_STEPS) {

    test("gives the route up at its budget's ceiling when the time of day steps " + direction + " an hour", async () => {

      // The time of day steps an hour a second into the hub's 2.8 second settle, and what the route has spent of its 10 second ceiling is elapsed time, so the
      // step moves no window: the Live link's wait holds what the hub's load left, and the route holds a millisecond short of its ceiling and gives up at it.
      const { clock } = rowClock();
      const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR], settleMs: 2800 });
      const startedAt = clock.monotonic();

      let result: unknown = null;
      const ended = (): unknown => result;

      clock.schedule(() => { clock.stepWall(stepMs); }, 1000);
      void navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000, clock }).then(() => { result = "routed"; }, (error: unknown) => { result = error; });

      await advanceTo(clock, startedAt + 9999);

      assert.equal(ended(), null, "the route holds a millisecond short of its ceiling");

      await advanceTo(clock, startedAt + 10000);

      assert.equal((ended() as Error).message, "Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 7.2 second " +
        "limit; the page showed no activity.", "and gives up at it, the link's window what the hub's load left");
    });
  }

  test("restarts a wait the profile screen's pass superseded with only what the pass left of the budget", async () => {

    // The screen shows over the hub, so the pass supersedes the link's first wait, answers the screen at its press's settle, and the link is waited on again with what
    // is left of a 10 second ceiling, read as the wait restarts, so the route still gives up at its ceiling.
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR], profileScreen: "clears" });
    const startedAt = clock.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 10000, clock }).then(() => 0, (error: unknown) => ({ at: clock.now() - startedAt, error }));
    const { at, error } = await settle(entered) as { at: number; error: Error };

    assert.equal(at, 10000, "the route gave up at its ceiling, the pass inside it");
    assert.equal(error.message, "Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 9.8 second limit; the page showed no " +
      "activity.", "the restarted wait holding the 9.8 seconds the pass left");
  });

  test("gives the route up at once when the profile screen's pass spent the whole budget, naming the budget it ran out of", async () => {

    /* The pass runs outside the budget, its waits holding their own ceilings, so a screen that draws its first profile only a second into a 300 millisecond
     * ceiling is still answered, the profile pressed as it draws and the screen cleared by the press 1.2 seconds in, after the click's settle. The restarted
     * wait then gives up at once as a wait whose ceiling ran out rather than starting a wait it has no time for. The settle steps from deadline to deadline, so
     * the route's end reads at the instant the pass's own sleeps put it at.
     */
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR], profileDrawnAfterMs: 1000, profileScreen: "clears" });
    const startedAt = clock.now();
    const entered = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 300, clock }).then(() => 0, (error: unknown) => ({ at: clock.now() - startedAt, error }));
    const { at, error } = await settle(entered) as { at: number; error: Error };

    assert.ok((at >= 1200) && (at < 1250), "the route gave up as the pass ended, once the profile drawn a second in was chosen, " + String(at) + "ms");
    assert.equal(error.message, "Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 300ms limit; the page showed no " +
      "activity.", "naming the budget it ran out of");
    assert.ok(isPageWaitError(error.cause) && (error.cause.kind === "ceiling") && (error.cause.elapsedMs === 0), "its give-up a ceiling that spent no time waiting");
    assert.equal(hulu.events.filter((event) => event === "wait:" + HULU_LIVE_NAV_SELECTOR).length, 1, "with no second wait on the link");
    assert.ok(captured.includes(HULU_CHOSE), "the pass chose the first profile past the budget");
    assert.ok(!captured.some((message) => message.startsWith("Hulu's profile selection screen")), "and gave neither of its warnings");
  });

  test("leaves a navigate attempt bounded at the route's ceiling on its bound, the route failing after it on the pass's own error", async () => {

    /* The navigate step runs the route as a retry attempt bounded at what is left of its deadline, the ceiling it hands the route, and a failure once the
     * deadline is spent passes through unwarned. The pass runs outside the route's budget, its waits holding their own ceilings, so the attempt leaves on its
     * bound, and the route, which the attempt's wait leaves running, fails a whole clear after the press on the pass's error and warning.
     */
    const { clock, settle } = rowClock();

    const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR], profileScreen: "stays" });
    const stepLapse = new TimeLimitError("The page did not finish loading within 300ms.");
    const startedAt = clock.now();
    const entering = navigateHulu(hulu.fake.page, HULU_LIVE_URL, { ceilingMs: 300, clock });
    const routeEnded = entering.then(() => null, (error: unknown) => ({ at: clock.now() - startedAt, error }));
    const attemptEnded = retryOperation({ clock, description: "Hulu's route", maxAttempts: 1, operation: async (): Promise<void> => entering,
      shouldPassThrough: (): boolean => true, timeoutMs: 300, timeoutReason: stepLapse }).then(() => null, (error: unknown) => ({ at: clock.now() - startedAt, error }));
    const attempt = await settle(attemptEnded);

    assert.equal(attempt?.error, stepLapse, "the attempt leaves on its bound's own lapse");
    assert.equal(attempt.at, 300, "at the route's ceiling");
    assert.ok(!captured.includes(HULU_STAYED_OPEN), "before the pass has warned");

    const route = await settle(routeEnded);

    assert.ok((route?.error instanceof ProfilePickerError) && (route.error.message === HULU_STAYED_OPEN), "the route fails after it on the pass's own error");
    assert.equal(route.at, 5200, "a whole clear after the press, which its settle put a fifth of a second in");
    assert.equal(captured.filter((message) => message === HULU_STAYED_OPEN).length, 1, "and the pass warns once");
  });

  test("ends the route at once with the tune's stream, with the stream's reason", async (t) => {

    // The route's waits run on the stream's page, so they end with the tune's stream as every such wait does, rather than holding a hub nobody is waiting on.
    const { clock, settle } = rowClock();

    const stream = new AbortController();
    const hulu = makeEntryPage({ clock, holdSelectors: [HULU_LIVE_NAV_SELECTOR] });

    registerAbortController("hulu-route-stream", stream);
    t.after(() => { unregisterAbortController("hulu-route-stream"); });

    const entered = runWithStreamContext({ streamId: "hulu-route-stream" }, async () => navigateHulu(hulu.fake.page, HULU_LIVE_URL, { clock }));

    await flushMicrotasks();
    stream.abort();

    await assert.rejects(settle(entered, 0), (error: unknown) => error === stream.signal.reason,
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
 * Builds the items of a guide details API response, one per channel.
 * @param channels - The channels the items name, each with its identifier.
 * @returns The items.
 */
function detailsItems(channels: readonly { id: string; name: string }[]): DetailsItem[] {

  return channels.map((channel) => ({ "channel_info": channel }));
}

/**
 * Builds the page's answer to a guide read's details read that names channels.
 * @param channels - The channels the answer names, each with its identifier.
 * @returns The answer.
 */
function detailsAnswer(channels: readonly { id: string; name: string }[]): { readonly items: DetailsItem[]; readonly outcome: "items" } {

  return { items: detailsItems(channels), outcome: "items" };
}

/**
 * Builds a guide details API response as Puppeteer hands it to a response listener.
 * @param channels - The channels the response names, each with its identifier.
 * @returns The response double.
 */
function detailsResponse(channels: readonly { id: string; name: string }[]): unknown {

  const items = detailsItems(channels);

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

  // How many scripts the page had been handed for its new documents as each document load was asked for, in load order.
  readonly installsAtLoads: readonly number[];
}

/**
 * Builds a page double for a whole discovery walk over the rows given. The entry's waits, loads, settles and clicks settle at once, the scan's grid read reports one
 * screenful of rows, and each scan read answers the rows.
 * @param rows - The guide rows the scan reads.
 * @param options - How the read of every channel's details after the scan is answered, which answers nothing unless a row answers, rejects or holds it; a
 *   selector whose waits reject on the page's first walk, which is the walk's fast exit; the page reads a row holds open to settle itself, the grid read or the
 *   row read; a "Who's Watching?" screen laid over the hub from the start or over the guide at the Channels tab's wait, which a press on its first profile
 *   clears or leaves standing; a document still loading; guide rows that never render, whose waits stay open, or that render that long after their wait starts
 *   on the row's clock; a tab panel that stands empty until the rows render, which it holds otherwise; and a tab that reads selected that long after
 *   the wait for its selection starts, at once otherwise.
 * @returns The page double.
 */
function makeWalkPage(rows: readonly RenderedRow[], options: { clock?: Clock; detailsRead?: (call: PendingPageCall<unknown>) => void; gridTotal?: number;
  hold?: "grid" | "rows";
  installFails?: boolean; loading?: boolean; panelEmpty?: boolean; profileScreen?: { at: "hub" | "tab"; clears: boolean };
  readOf?: (step: number) => Nullable<readonly RenderedRow[]>;
  rejectFirstWalkAt?: string; rowsAfterMs?: number; rowsNeverRender?: boolean; selectedAfterMs?: number;
  statedTotal?: (read: number) => Nullable<number>; } = {}): WalkPage {

  const { clock = systemClock } = options;
  const held = Promise.withResolvers<PendingPageCall<unknown>>();
  const installsAtLoads: number[] = [];

  let installs = 0;
  let located = "";
  let rowReads = 0;
  let totalReads = 0;
  let rejected = false;
  let rowsRendered = options.rowsAfterMs === undefined;
  let screenShown = options.profileScreen?.at === "hub";
  let screenShows = screenShown;

  const fake = makeFakePage({

    clock,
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

          call.resolve({ gridDocTop: 0, rowHeight: 100, totalRows: options.gridTotal ?? rows.length });
        }
      } else if(source.includes("documentElement.scrollTop")) {

        call.resolve(undefined);
      } else if(source.includes("aria-selected")) {

        if(options.selectedAfterMs === undefined) {

          call.resolve(undefined);
        } else {

          clock.schedule(() => { call.resolve(undefined); }, options.selectedAfterMs);
        }
      } else if(source.includes("aria-controls")) {

        call.resolve((options.panelEmpty === true) && !rowsRendered);
      } else if(call.args[0] === readStatedRowTotal) {

        // The real page read runs over a row stating the total, and over no row at all when the row gives none.
        const total = options.statedTotal ? options.statedTotal(totalReads++) : rows.length;

        call.resolve(withDocument((total === null) ? "" : guideChannelMarkup(0, total), () => readStatedRowTotal(String(call.args[1]))));
      } else if(source.includes("sr-only")) {

        if(options.hold === "rows") {

          held.resolve(call);
        } else {

          call.resolve(options.readOf ? options.readOf(rowReads++) : rows);
        }
      } else if(source.includes("__prismcastFetchFullDetails")) {

        // The read of every channel's details after the scan, recognized by the interceptor endpoint it asks, which names no channel unless the row answers it,
        // answering as a page whose guide made no listing request does.
        if(options.detailsRead) {

          options.detailsRead(call);
        } else {

          call.resolve({ outcome: "noListing" });
        }
      } else {

        call.reject(new Error("The walk evaluated a page function these rows do not answer."));
      }
    },
    onEvaluateOnNewDocument: (call, index) => {

      // An install the page refuses, when the row asks for one, which leaves the page with no interceptor.
      if(options.installFails === true) {

        call.reject(new Error("The page refused the script."));

        return;
      }

      installs = index + 1;
      call.resolve({ identifier: "script-" + String(index) });
    },
    onGoto: (call) => {

      installsAtLoads.push(installs);
      call.resolve(makeDocumentResponse(200));
    },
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

      if((options.rowsAfterMs !== undefined) && (call.args[0] === GUIDE_ROW_SELECTOR)) {

        clock.schedule(() => {

          rowsRendered = true;
          call.resolve({});
        }, options.rowsAfterMs);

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

  return { ...fake, held: held.promise, installsAtLoads };
}

/**
 * Steps the row's clock until the walk reaches the read its page double holds open, so the row can act while the walk is held at that read. The walk's
 * pauses run on that clock, so the clock has to move for the walk to get there.
 * @param walkPage - The walk's page double, holding the grid read or the row read.
 * @param settle - The row's settle on its clock.
 * @returns The read, still pending.
 */
async function heldRead(walkPage: WalkPage, settle: RowClock["settle"]): Promise<PendingPageCall<unknown>> {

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
 * Files a channel's identifier in the live cache the way a tune's page does: through the details response the tune's own listener reads.
 * @param name - The channel's name as the guide's details name it.
 * @param id - The channel's identifier.
 */
async function fileIdentifier(name: string, id: string): Promise<void> {

  const tunePage = makeWalkPage([]);

  await huluProvider.strategy.resolveDirectUrl?.(name, tunePage.page);

  tunePage.emit("response", detailsResponse([{ id, name }]));

  await flushMicrotasks();
}

/**
 * Projects a lineup down to the names it reports.
 * @param channels - The lineup.
 * @returns The names, in the order the lineup holds them.
 */
function lineupNames(channels: Nullable<{ name: string }[]>): string[] {

  return (channels ?? []).map((channel) => channel.name);
}

describe("Hulu's walk against the rows its guide counts", () => {

  afterEach(() => {

    huluProvider.strategy.clearCache?.();
  });

  // A guide of the count given, numbered from its first row.
  const guideOf = (count: number): RenderedRow[] => Array.from({ length: count }, (_, rowNumber) => ({ displayName: "Channel " + String(rowNumber).padStart(3, "0"),
    name: "channel " + String(rowNumber).padStart(3, "0"), rowNumber }));

  // The rows one scan step renders: the step's ten and the three past them the virtualizer keeps in view, so a read overlaps the next one's.
  const windowOf = (guide: readonly RenderedRow[]) => (step: number): readonly RenderedRow[] => guide.slice(step * 10, (step * 10) + 13);

  test("a total growing from 9 to 130 scans all of them and claims the whole lineup", async () => {

    const { clock, settle } = rowClock();
    const guide = guideOf(130);
    const fake = makeWalkPage(guide, { clock, gridTotal: 9, readOf: windowOf(guide), statedTotal: (read) => ((read === 0) ? 9 : 130) });
    const { channels, complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.equal(channels.length, 130, "the walk read every row the guide came to state");
    assert.equal(complete, true, "and claims the whole lineup");
    assert.equal(huluProvider.getCachedChannels()?.length, 130, "which the cache serves");

    const scrolls = fake.evaluations.map((call) => call.args[1] as undefined | { kind?: string; lastRow?: number }).filter((step) => step?.kind === "scroll");

    assert.equal(scrolls.at(-1)?.lastRow, 129, "and its last step waits for the last row the guide stated, past the nine the grid measured");
  });

  test("a step missing rows leaves the draft unmarked, and overlapping windows count each row once", async () => {

    const { clock, settle } = rowClock();
    const guide = guideOf(20);

    // The windows hold 13 and 8 rows, 21 reads over 18 rows, so a count of reads would pass the 20 the guide states.
    const fake = makeWalkPage(guide, { clock, readOf: (step) => ((step === 1) ? guide.slice(10, 18) : guide.slice(0, 13)) });
    const { channels, complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.equal(channels.length, 18, "the walk answers what it read");
    assert.equal(complete, false, "short of the rows its guide counts");
    assert.equal(huluProvider.getCachedChannels(), null, "so no reader is served it as the whole lineup");
  });

  test("a read that finds no rows at a step leaves the draft unmarked", async () => {

    const { clock, settle } = rowClock();
    const guide = guideOf(20);
    const fake = makeWalkPage(guide, { clock, readOf: (step) => ((step === 1) ? null : guide.slice(0, 10)) });
    const { complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.equal(complete, false, "the rows of the step that read nothing are missing");
  });

  test("a row with no number counts toward no total", async () => {

    const { clock, settle } = rowClock();
    const guide = guideOf(10).map((row) => ((row.rowNumber === 4) ? { ...row, rowNumber: -1 } : row));
    const { channels, complete } = await settle(huluProvider.discoverChannels(makeWalkPage(guide, { clock }).page, { clock }));

    assert.equal(channels.length, 10, "the row's channel is still read");
    assert.equal(complete, false, "and nine numbered rows fall short of the ten the guide states");
  });

  test("two rows sharing a name still count as two rows, so a walk that read every row claims the whole lineup", async () => {

    const { clock, settle } = rowClock();
    const guide = guideOf(10).map((row) => ((row.rowNumber === 5) ? { ...row, displayName: "Channel 004", name: "channel 004" } : row));
    const { channels, complete } = await settle(huluProvider.discoverChannels(makeWalkPage(guide, { clock }).page, { clock }));

    assert.equal(channels.length, 9, "the walk answers one channel for the shared name");
    assert.equal(complete, true, "and every row the guide states was read");
  });

  test("a stated total that falls from 20 to 10 with 15 rows read leaves the draft unmarked and warns with the counts", async (t) => {

    const { clock, settle } = rowClock();
    const warn = t.mock.method(LOG, "warn", () => { /* The line is read from the mock's calls. */ });
    const guide = guideOf(20);
    // The page answers the walk's details read, so the walk's one warning is the count's.
    const fake = makeWalkPage(guide, { clock, detailsRead: (call) => { call.resolve(FIRST_GUIDE_DETAILS); },
      readOf: (step) => ((step === 1) ? guide.slice(10, 15) : guide.slice(0, 10)), statedTotal: (read) => ((read === 0) ? 20 : 10) });
    const { complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.equal(complete, false, "the largest total the guide stated stands");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments.slice(1)), [[ 15, 20 ]], "the warning names the rows read and that total");
  });

  test("a guide that states no total leaves the draft unmarked, whatever the walk read", async (t) => {

    const { clock, settle } = rowClock();
    const warn = t.mock.method(LOG, "warn", () => { /* The line is read from the mock's calls. */ });
    // The page answers the walk's details read, so the walk's one warning is the count's.
    const { channels, complete } = await settle(huluProvider.discoverChannels(makeWalkPage(guideOf(5),
      { clock, detailsRead: (call) => { call.resolve(FIRST_GUIDE_DETAILS); }, statedTotal: () => null }).page, { clock }));

    assert.equal(channels.length, 5, "the walk answers what it read");
    assert.equal(complete, false, "and no total read means no claim");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments.slice(1)), [[ 5, "none" ]], "and the warning says the guide stated none");
  });
});

describe("Hulu channel discovery", () => {

  test("a walk that reads the guide replaces the held lineup whole, which serves readers until the read lands", async () => {

    const { clock, settle } = rowClock();

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock }).page, { clock }));

    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "precondition: the first walk left its lineup cached");

    const fake = makeWalkPage(SECOND_GUIDE, { clock, hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "the held lineup answers while the walk reads the guide");

    read.resolve(SECOND_GUIDE);

    assert.deepEqual(lineupNames((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the walk answers its own read");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Charlie Network" ],
      "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose guide entry fails keeps the held lineup", async () => {

    const { clock, settle } = rowClock();

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock }).page, { clock }));

    const refused = makeWalkPage(SECOND_GUIDE, { clock, rejectFirstWalkAt: HULU_LIVE_NAV_SELECTOR });
    const { channels: failed } = await settle(huluProvider.discoverChannels(refused.page, { clock }));

    assert.deepEqual(failed, [], "the failed walk answers an empty list");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk its caller stops keeps the held lineup, even with the complete read it made", async () => {

    // The page closes while the scan's last read is out, so the walk finishes that read, fills its draft and marks it complete before it returns: the only rule
    // standing between the draft and the live cache is the closed page.
    const { clock, settle } = rowClock();

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock }).page, { clock }));

    const fake = makeWalkPage(SECOND_GUIDE, { clock, hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    fake.setClosed(true);
    read.resolve(SECOND_GUIDE);

    assert.deepEqual(lineupNames((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the stopped walk still answers the read it made");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when the guide answers after the close", async () => {

    const { clock, settle } = rowClock();

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock }).page, { clock }));

    const fake = makeWalkPage(SECOND_GUIDE, { clock, hold: "grid" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    fake.setClosed(true);
    read.resolve({ gridDocTop: 0, rowHeight: 100, totalRows: SECOND_GUIDE.length });

    assert.deepEqual(lineupNames((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the walk answers the read it made after the close");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk that throws keeps the entries a tune filled, even with a details response its page drew", async () => {

    // The tune's entries leave the live cache unmarked, which any read would replace, and a details response the walk's page draws lands before its grid read
    // rejects.
    const { clock, settle } = rowClock();
    const tunePage = makeWalkPage([]);

    assert.equal(await huluProvider.strategy.resolveDirectUrl?.("Tuned Network", tunePage.page), null, "a cold tune resolves no direct URL");

    tunePage.emit("response", detailsResponse([{ id: "uuid-tuned", name: "Tuned Network" }]));

    const fake = makeWalkPage(SECOND_GUIDE, { clock, hold: "grid" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    fake.emit("response", detailsResponse([{ id: "uuid-walked", name: "Walked Network" }]));

    await flushMicrotasks();

    read.reject(new Error("The grid read failed."));

    await assert.rejects(settle(walk), /The grid read failed/, "the walk rejects");
    assert.equal(await liveHoldsIdentifier("Tuned Network"), true, "the tune's entry stands");
    assert.equal(await liveHoldsIdentifier("Walked Network"), false, "and none of the walk's read reached the live cache");
  });

  test("a walk that finds no guide grid keeps the entries a tune filled, even with a details response its page drew", async () => {

    // The tune's entries leave the live cache unmarked, which any committed read would replace, and a details response the walk's page draws lands before its
    // grid read finds no grid. The walk returns nothing, so its draft never commits, whatever its listeners filed in it.
    const { clock, settle } = rowClock();
    const tunePage = makeWalkPage([]);

    assert.equal(await huluProvider.strategy.resolveDirectUrl?.("Tuned Network", tunePage.page), null, "a cold tune resolves no direct URL");

    tunePage.emit("response", detailsResponse([{ id: "uuid-tuned", name: "Tuned Network" }]));

    const fake = makeWalkPage(SECOND_GUIDE, { clock, hold: "grid" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    fake.emit("response", detailsResponse([{ id: "uuid-walked", name: "Walked Network" }]));

    await flushMicrotasks();

    read.resolve(null);

    assert.deepEqual((await settle(walk)).channels, [], "the walk answers an empty list");
    assert.equal(await liveHoldsIdentifier("Tuned Network"), true, "the tune's entry stands");
    assert.equal(await liveHoldsIdentifier("Walked Network"), false, "and none of the walk's read reached the live cache");
  });

  test("a walk files a local affiliate under its network's name and tags it, and the commit carries the alias and the tag to the live cache", async () => {

    // The walk's affiliate inference writes an alias and a tag on the affiliate's entry in its draft, which reach the live cache only through the commit.
    // The details read gives the affiliate the identifier the direct-URL resolver answers from, so finding it by the network's name reads the alias.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(AFFILIATE_GUIDE, { clock, detailsRead: (call) => { call.resolve(detailsAnswer([{ id: "uuid-wxxd", name: "WXXD" }])); }, hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    read.resolve(AFFILIATE_GUIDE);

    assert.deepEqual(lineupNames((await settle(walk)).channels), [ "AAA Network", "Alpha Network", "WXXD" ], "the walk answers its own read");
    assert.equal(await liveHoldsIdentifier("ABC"), true, "the live cache resolves the affiliate by its network's name");
    assert.deepEqual(huluProvider.getCachedChannels()?.find((channel) => channel.name === "WXXD"), { affiliate: "ABC", channelSelector: "ABC", name: "WXXD" },
      "and its cached lineup tags the affiliate with its network");
  });

  test("a retry on the same page reads into a draft of its own, which commits", async () => {

    // The incomplete-walk retry reruns discovery on the page the first walk used. The first walk ends before its scan, so the details read is the retry's, and
    // its answer has to reach the retry's own draft, which the identifier it carries shows.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (call) => { call.resolve(FIRST_GUIDE_DETAILS); }, hold: "rows",
      rejectFirstWalkAt: HULU_LIVE_NAV_SELECTOR });

    assert.deepEqual((await settle(huluProvider.discoverChannels(fake.page, { clock }))).channels, [], "the first walk on the page found nothing");

    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    read.resolve(FIRST_GUIDE);

    assert.deepEqual(lineupNames((await settle(walk)).channels), [ "Alpha Network", "Bravo Network" ], "the retry answers its own read");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "its draft committed");
    assert.equal(await liveHoldsIdentifier("Alpha Network"), true, "carrying the identifier the retry's own details read filed");
    assert.equal(fake.listeners.length, 0, "and neither walk left a listener on the page");
  });

  test("a walk's listener leaves a details response its page draws unread, since the walk's details read files every identifier", async () => {

    // Reading a response's body pulls it across from the browser, and a guide read's own details read already carries every channel's identifier, so a
    // details response the guide read's page draws, its own read's included, is never read in Node.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, hold: "rows" });
    const walk = huluProvider.discoverChannels(fake.page, { clock });
    const read = await heldRead(fake, settle);

    let bodyReads = 0;

    fake.emit("response", {

      json: async (): Promise<unknown> => {

        bodyReads++;

        return { items: detailsItems([{ id: "uuid-alpha", name: "Alpha Network" }]) };
      },
      status: (): number => 200,
      url: (): string => "https://guide.hulu.com/guide/details"
    });

    await flushMicrotasks();

    read.resolve(FIRST_GUIDE);
    await settle(walk);

    assert.equal(bodyReads, 0, "the response's body is never read");
    assert.equal(await liveHoldsIdentifier("Alpha Network"), false, "and the channel it names carries no identifier from it");
  });

  test("a tune's details response lands in the live cache", async () => {

    const tunePage = makeWalkPage([]);

    assert.equal(await huluProvider.strategy.resolveDirectUrl?.("Tuned Network", tunePage.page), null, "a cold tune resolves no direct URL");

    tunePage.emit("response", detailsResponse([{ id: "uuid-tuned", name: "Tuned Network" }]));

    await flushMicrotasks();

    assert.equal(await liveHoldsIdentifier("Tuned Network"), true, "the tune's own listener filed the channel's identifier in the live cache");
  });

  test("a walk clicks the tab again while its panel holds no rows, as a tune does", async (t) => {

    // The walk opens the channel list through the tune's own tab click and row wait, so a panel the first click left empty gets the same second click a second
    // after the tab's click, which the tab's selection holds back a fifth of a second, announced the same way, and the walk reads the guide once its rows
    // render.
    const { clock, settle } = rowClock();
    const announced: number[] = [];
    const stop = subscribeToLogs((entry) => {

      if(entry.message.includes("panel showed no guide rows")) {

        announced.push(clock.now());
      }
    });

    t.after(stop);

    const fake = makeWalkPage(FIRST_GUIDE, { clock, panelEmpty: true, rowsAfterMs: 1500, selectedAfterMs: 200 });
    const tabLocates = (): number => fake.evaluations.filter((call) => ((call.args[0] as { name?: string }).name === "locateSelectorCoordinate") &&
      (call.args[1] === "#CHANNELS")).length;

    assert.deepEqual(lineupNames((await settle(huluProvider.discoverChannels(fake.page, { clock }))).channels), [ "Alpha Network", "Bravo Network" ],
      "the walk reads the guide once the rows render");
    assert.deepEqual(fake.selectorWaits.map((call) => call.args[0]), [ HULU_LIVE_NAV_SELECTOR, "#CHANNELS", GUIDE_ROW_SELECTOR ],
      "the Live link's wait, the tab's wait, then one rows wait");
    assert.equal(tabLocates(), 2, "the tab was clicked twice");
    assert.ok(captured.includes("Hulu's #CHANNELS panel showed no guide rows a second after its click, so the tab is clicked again."),
      "and the walk announces its second click as the tune does");

    const tabClickedAt = fake.mouseClicks[1]?.at ?? 0;

    assert.ok(((announced[0] ?? 0) - tabClickedAt >= 1000) && ((announced[0] ?? 0) - tabClickedAt < 1250), "a second after the tab's click");
  });

  test("a walk passes a profile screen over the guide and reads the lineup", async () => {

    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, profileScreen: { at: "tab", clears: true } });

    assert.deepEqual(lineupNames((await settle(huluProvider.discoverChannels(fake.page, { clock }))).channels), [ "Alpha Network", "Bravo Network" ],
      "the walk reads the guide past the screen");
    assert.ok(captured.includes(HULU_CHOSE), "the choice of the first profile is logged");
    assert.equal(fake.selectorWaits.filter((call) => call.args[0] === "#CHANNELS").length, 2, "the tab was waited for again once the screen was passed");
  });

  test("a walk whose hub shows a profile screen the pass cannot answer ends on the pass's error rather than finding nothing", async () => {

    // Finding nothing would earn the walk its incomplete-walk retry, which would enter through the same screen, so the pass's own error ends the walk at the hub.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, profileScreen: { at: "hub", clears: false } });

    await assert.rejects(settle(huluProvider.discoverChannels(fake.page, { clock })), { constructor: ProfilePickerError, message: HULU_STAYED_OPEN },
      "the pass's own error leaves the walk");
    assert.ok(!fake.selectorWaits.some((call) => call.args[0] === "#CHANNELS"), "before the walk reached the Channels tab");
  });

  test("a walk whose guide shows a profile screen the pass cannot answer ends on the pass's error rather than finding nothing", async () => {

    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, profileScreen: { at: "tab", clears: false } });

    await assert.rejects(settle(huluProvider.discoverChannels(fake.page, { clock })), { constructor: ProfilePickerError, message: HULU_STAYED_OPEN },
      "the pass's own error leaves the walk");
    assert.ok(!fake.selectorWaits.some((call) => call.args[0] === GUIDE_ROW_SELECTOR), "before the walk waited for any row");
  });
});

/* The identifier describe drives what a walk learns of each channel's identifier. A walk installs the fetch interceptor in the guide read's mode before it
 * enters the guide, and after its scan reads every on-air channel's details from it once, filing each channel's identifier in its draft, so once the draft
 * commits the direct-URL resolver answers the live guide's URL for a channel no tune opened. The walk page double answers that read as each row tells it to,
 * and a read that learns nothing leaves the walk's channels and its completeness mark as its scan made them, which for the first guide is every channel it
 * renders and a claim of the whole lineup.
 */

// What the page answers the details read with when a row has it answer: each channel of the first guide, with its identifier.
const FIRST_GUIDE_DETAILS = detailsAnswer([ { id: "uuid-alpha", name: "Alpha Network" }, { id: "uuid-bravo", name: "Bravo Network" } ]);

// The bound the provider holds a guide read's details read to, its DETAILS_READ_BOUND_MS, which the module keeps to itself, so a row reads the walk's span
// against this value.
const DETAILS_READ_BOUND_MS = 3000;

/**
 * Answers whether a page call is the guide read's details read, by the interceptor endpoint its page function asks.
 * @param call - The evaluate call.
 * @returns True when the call is the details read.
 */
function isDetailsRead(call: PendingPageCall<unknown>): boolean {

  return String(call.args[0]).includes("__prismcastFetchFullDetails");
}

/**
 * Counts the lines a details read that learned nothing logged during the row.
 * @returns The count.
 */
function identifierMisses(): number {

  return captured.filter((message) => message.includes("learned no channel identifiers")).length;
}

describe("Hulu's guide read of every channel's identifier", () => {

  test("a walk installs the fetch interceptor before it enters the guide, in the guide read's mode", async () => {

    // The interceptor has to stand in the hub's document before the route to the guide, so the guide's own requests reach it, and a guide read tunes nothing,
    // so its interceptor is handed the mode that leaves the page's playlist requests alone.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock });

    await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.equal(fake.newDocumentScripts.length, 1, "the walk installs one interceptor");
    assert.deepEqual(fake.installsAtLoads, [1], "before the hub's load, the walk's one document load");
    assert.equal(fake.newDocumentScripts[0]?.args.at(-1), "guideRead", "in the guide read's mode");
  });

  test("a walk files every channel's identifier the page answers after its scan, so a channel no tune opened tunes directly", async () => {

    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (call) => { call.resolve(FIRST_GUIDE_DETAILS); } });

    assert.equal(await liveHoldsIdentifier("Bravo Network"), false, "precondition: no tune has filed the channel's identifier");

    const { channels, complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));
    const reads = fake.evaluations.flatMap((call, index) => (isDetailsRead(call) ? [index] : []));
    const lastRowRead = fake.evaluations.findLastIndex((call) => String(call.args[0]).includes("sr-only"));

    assert.deepEqual(lineupNames(channels), [ "Alpha Network", "Bravo Network" ], "the walk answers its scan");
    assert.equal(complete, true, "and claims the whole lineup");
    assert.equal(reads.length, 1, "the walk read every channel's details once");
    assert.ok((reads[0] ?? -1) > lastRowRead, "after its scan's last read");
    assert.equal(await liveHoldsIdentifier("Bravo Network"), true, "and the committed lineup resolves the channel's direct URL");
    assert.equal(await liveHoldsIdentifier("Alpha Network"), true, "as it does every channel the page named");
  });

  test("a walk whose details read learns nothing warns, since nothing else in the log tells a guide read that learned no identifier", async (t) => {

    // A guide read that learns no identifier still reports its lineup, so the miss is a warning, which a log with no debug category on still carries.
    const { clock, settle } = rowClock();
    const levels: string[] = [];
    const stop = subscribeToLogs((entry) => {

      if(entry.message.includes("learned no channel identifiers")) {

        levels.push(entry.level);
      }
    });

    t.after(stop);

    await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock }).page, { clock }));

    assert.deepEqual(levels, ["warn"], "one warning for the read that answered nothing");
  });

  // Each answer the page gives a details read that names no channel, with the reason the warning gives for it.
  for(const { answer, reason } of [
    { answer: { outcome: "noEab" }, reason: "because the guide's listing named no program on air." },
    { answer: { outcome: "noInterceptor" }, reason: "because the page had no fetch interceptor installed." },
    { answer: { outcome: "noItems" }, reason: "because Hulu's answer to its details read named no channel." },
    { answer: { outcome: "noListing" }, reason: "because the guide made no listing request to model its details request on." },
    { answer: { error: "Failed to fetch", outcome: "sendFailed" }, reason: "because the details request it sent to Hulu failed: Failed to fetch." },
    { answer: { outcome: "status", status: 403 }, reason: "because Hulu answered its details read with HTTP status 403." }
  ]) {

    test("a details read the page answers with " + answer.outcome + " warns with that reason", async () => {

      // The warning is the one line a log with no debug category on carries about the read, so it names which part of the read came up empty.
      const { clock, settle } = rowClock();

      await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (call) => { call.resolve(answer); } }).page, { clock }));

      assert.equal(identifierMisses(), 1, "one line for the read that learned nothing");
      assert.ok(captured.some((message) => message.includes(reason)), "naming its reason");
    });
  }

  test("a walk's details read gives a local affiliate its identifier, so the network's name tunes directly", async () => {

    // The details name a local affiliate by its call sign, and the walk's inference files the network's name as an alias of that row. The lineup keeps the
    // alias beside the rows the scan read, so a tune by the network's name finds the identifier the read filed.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(AFFILIATE_GUIDE, { clock, detailsRead: (call) => { call.resolve(detailsAnswer([{ id: "uuid-wxxd", name: "WXXD" }])); } });
    const { channels } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(lineupNames(channels), [ "AAA Network", "Alpha Network", "WXXD" ], "the walk answers its scan");
    assert.equal(await liveHoldsIdentifier("WXXD"), true, "the affiliate's row carries the identifier the read filed");
    assert.equal(await liveHoldsIdentifier("ABC"), true, "and the network's name resolves through its alias");
  });

  test("a walk whose interceptor install fails still reads the lineup, and learns no identifier", async () => {

    // The interceptor only adds the identifiers, so a page that refuses it costs the guide read those and nothing else: the scan's lineup stands.
    const { clock, settle } = rowClock();
    const { channels, complete } = await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock, installFails: true }).page, { clock }));

    assert.deepEqual(lineupNames(channels), [ "Alpha Network", "Bravo Network" ], "the walk answers its scan");
    assert.equal(complete, true, "and claims the whole lineup");
    assert.equal(await liveHoldsIdentifier("Bravo Network"), false, "with no identifier filed");
  });

  test("a walk's lineup holds only the rows its scan read, whatever channels the details name", async () => {

    // The details the page answers can name a channel the guide does not list, and a channel under a spelling its row does not carry. The commit replaces the
    // lineup whole, so neither may enter it: the lineup the walk commits is the scan's own rows, and a channel the guide dropped is not carried on by its name.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (call) => {

      call.resolve(detailsAnswer([ { id: "uuid-alpha", name: "Alpha Network" }, { id: "uuid-bravo", name: "Bravo Net" }, { id: "uuid-delta", name: "Delta Network" } ]));
    } });

    const { channels } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(lineupNames(channels), [ "Alpha Network", "Bravo Network" ], "the walk answers its scan");
    assert.deepEqual(lineupNames(huluProvider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the lineup it commits is those rows alone");
    assert.equal(await liveHoldsIdentifier("Alpha Network"), true, "with the identifier of a row the details named as its row is named");
    assert.equal(await liveHoldsIdentifier("Delta Network"), false, "and no entry for a channel its scan never read");
  });

  test("a tune installs the fetch interceptor in the tune's mode, with the channel's tokens and its name", async () => {

    // The mode decides whether the interceptor holds and swaps the playlist request, so a tune's install is read by its arguments: the tokens the cache holds
    // for the channel, the identifiers it holds for every channel, the target's name, whether the page sends its diagnostic lines, which this file's debug
    // category turns on, and the tune's mode last.
    const cold = makeWalkPage([]);

    await huluProvider.strategy.resolveDirectUrl?.("Bravo Network", cold.page);

    assert.deepEqual(cold.newDocumentScripts[0]?.args.slice(1), [ "", "", [], [], "bravo network", true, "tune" ], "a cold tune's install carries no token");

    await fileIdentifier("Bravo Network", "uuid-bravo");

    const identified = makeWalkPage([]);

    await huluProvider.strategy.resolveDirectUrl?.("Bravo Network", identified.page);

    assert.deepEqual(identified.newDocumentScripts[0]?.args.slice(1), [ "uuid-bravo", "", ["uuid-bravo"], [], "bravo network", true, "tune" ],
      "and an identified channel's install carries its identifier");
  });

  test("an install with the tuning:hulu category off tells the page to send no diagnostic line", async (t) => {

    // Every console message the page sends crosses to Node whether or not it is logged, so a page installed with the category off is told to stay silent.
    initDebugFilter("");
    t.after(() => { initDebugFilter("tuning:hulu"); });

    const fake = makeWalkPage([]);

    await huluProvider.strategy.resolveDirectUrl?.("Bravo Network", fake.page);

    assert.equal(fake.newDocumentScripts[0]?.args.at(-2), false, "the install's diagnostics argument is off");
  });

  test("a details read that answers nothing leaves the walk's channels and its mark as its scan made them", async () => {

    const { clock, settle } = rowClock();
    const { channels, complete } = await settle(huluProvider.discoverChannels(makeWalkPage(FIRST_GUIDE, { clock }).page, { clock }));

    assert.deepEqual(lineupNames(channels), [ "Alpha Network", "Bravo Network" ], "the walk answers its scan");
    assert.equal(complete, true, "and claims the whole lineup");
    assert.equal(identifierMisses(), 1, "logging the read that learned nothing once");
    assert.equal(await liveHoldsIdentifier("Bravo Network"), false, "which filed no identifier");
  });

  test("a details read that fails leaves the walk's channels and its mark as its scan made them", async () => {

    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (call) => { call.reject(new Error("Execution context was destroyed.")); } });
    const { channels, complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(lineupNames(channels), [ "Alpha Network", "Bravo Network" ], "the walk answers its scan rather than the read's failure");
    assert.equal(complete, true, "and claims the whole lineup");
    assert.equal(identifierMisses(), 1, "logging the read that learned nothing once");
    assert.ok(captured.some((message) => message.includes("Execution context was destroyed")), "with the read's own failure");
  });

  test("a details read still out at its bound leaves the walk's channels and its mark as its scan made them, the walk ending at the bound", async () => {

    // The page never answers the read, so its own bound ends it, at most a found row's wait for its channel: the walk pays the bound once and answers what its
    // scan read.
    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (): void => { /* The page never answers the read. */ } });
    const { channels, complete } = await settle(huluProvider.discoverChannels(fake.page, { clock }));
    const read = fake.evaluations.find(isDetailsRead) ?? assert.fail("the walk read every channel's details");
    const span = clock.now() - read.at;

    assert.deepEqual(lineupNames(channels), [ "Alpha Network", "Bravo Network" ], "the walk answers its scan");
    assert.equal(complete, true, "and claims the whole lineup");
    assert.equal(identifierMisses(), 1, "logging the read that learned nothing once");
    assert.ok((span >= DETAILS_READ_BOUND_MS) && (span < (DETAILS_READ_BOUND_MS + 100)), "the walk gave the read up at its bound, " + String(span) + "ms");
  });

  test("a walk after a tune keeps the direct tune for a channel the tune learned", async () => {

    // The tune filed the channel's identifier in the live cache, which the walk's commit replaces whole. The walk's interceptor widens the guide's listing with
    // every identifier the live cache holds, so the page's answer to the details read names the channel again, and the commit carries its identifier.
    await fileIdentifier("Bravo Network", "uuid-bravo");

    assert.equal(await liveHoldsIdentifier("Bravo Network"), true, "precondition: the tune filed the channel's identifier");

    const { clock, settle } = rowClock();
    const fake = makeWalkPage(FIRST_GUIDE, { clock, detailsRead: (call) => { call.resolve(FIRST_GUIDE_DETAILS); } });

    await settle(huluProvider.discoverChannels(fake.page, { clock }));

    assert.ok(fake.newDocumentScripts[0]?.args.some((arg) => Array.isArray(arg) && arg.includes("uuid-bravo")),
      "the walk's interceptor widens the guide's listing with the identifier the tune filed");
    assert.equal(await liveHoldsIdentifier("Bravo Network"), true, "and the committed lineup still resolves the channel's direct URL");
  });
});

describe("Hulu's guide waits", () => {

  test("a walk whose guide is still loading holds its one rows wait to the walk's budget", async () => {

    /* The rows wait is one wait on its path's windows, on a walk as on a tune, so a guide still loading holds it to the walk's budget, its panel holding rows
     * that never show and so drawing no second click. The Channels tab's wait runs through the shared guide wait as well.
     */
    const { clock, settle } = rowClock();
    const walkPage = makeWalkPage([], { clock, loading: true, rowsNeverRender: true });
    const { channels } = await settle(huluProvider.discoverChannels(walkPage.page, { clock }));
    const rowWaits = walkPage.selectorWaits.filter((call) => call.args[0] === GUIDE_ROW_SELECTOR);
    const tabWait = walkPage.selectorWaits.find((call) => call.args[0] === "#CHANNELS");
    const full = clock.now() - (rowWaits[0]?.at ?? 0);

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(rowWaits.length, 2, "the rows were waited for in one wait, as the slices a wait past the protocol's limit runs in");
    assert.equal((rowWaits[1]?.at ?? 0) - (rowWaits[0]?.at ?? 0), PAGE_WAIT_LIMIT_MS, "the second slice starting where the first ended");
    assert.ok((full >= DISCOVERY_WALK_TIMEOUT) && (full < (DISCOVERY_WALK_TIMEOUT + 100)), "to the walk's budget, " + String(full) + "ms");
    assert.equal(walkPage.mouseClicks.length, 2, "with the Live link and the tab its only clicks");
    assert.equal((tabWait?.args[1] as { timeout?: number }).timeout, 0, "and the tab's wait ran through the shared guide wait, its own timer off");
  });

  test("a walk's rows wait reads no resolution, since a walk tunes nothing", async () => {

    const { clock, settle } = rowClock();
    const walkPage = makeWalkPage(FIRST_GUIDE, { clock });
    const resolutionReads = (): number => walkPage.evaluations.filter((call) => String(call.args[0]).includes("__prismcastIsDirectTuneResolved")).length;

    assert.deepEqual(lineupNames((await settle(huluProvider.discoverChannels(walkPage.page, { clock }))).channels), [ "Alpha Network", "Bravo Network" ],
      "the walk reads the guide");
    assert.equal(resolutionReads(), 0, "without asking the interceptor whether a tune resolved");
  });
});
