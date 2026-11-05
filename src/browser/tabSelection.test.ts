/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabSelection.test.ts: Unit tests for the tab-selection primitive in tabSelection.ts. The module's whole world is the capture extension's tabs API plus a page it
 * writes a title into, so what is asserted here is that conversation as an ordered timeline: which reads it takes, in what order it takes them, what it updates,
 * what it announces to its activation subscribers, and what it hands back.
 *
 * Nothing is mocked at the loader. The browser's target wait is the testing layer's target-wait double, and everything else is faked in this file, in the shape
 * tabCapture.test.ts established: a capture extension whose worker evaluate dispatches on the source text of the callback it is handed and runs the create's own function
 * against a chrome double, a page double that records the title token it is given and answers with the title it replaced, and a shared timeline every call appends to. A
 * two-window fixture backs the rows that care which window a read was scoped to.
 */
import type { Browser, Page, Target, WaitForTargetOptions } from "puppeteer-core";
import type { CaptureBrowser, CaptureExtension } from "../capture/index.ts";
import { LoginOnScreenError, OPEN_TARGET_WAIT_MS, TAB_NOT_FOUND_MESSAGE, TAB_NOT_SELECTED_MESSAGE, WINDOW_RESTORE_CEILING_MS, WINDOW_STATE_POLL_MS,
  defaultTabSelectionDeps, getCachedTabId, identifyTab, installStrayOpenTabReaper, minimizeWindow, onTabActivation, openSharedWindowTab, readWindows,
  unminimizeWindow, withTabSelected } from "./tabSelection.ts";
import type { SharedWindowTabDeps, TabSelectionDeps } from "./tabSelection.ts";
import { TestClock, advanceThroughSchedule, drainClock, settle } from "homebridge-plugin-utils/testing";
import { beforeEach, describe, test } from "node:test";
import { formatProseDuration, getStreamId, initDebugFilter, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import { CONFIG } from "../config/index.ts";
import { EventEmitter } from "node:events";
import type { LogEntry } from "../utils/logEmitter.ts";
import type { Nullable } from "../types/index.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { isLoginOnScreen } from "./login.ts";
import { makeTargetWait } from "../testing.helpers.ts";
import { runInNewContext } from "node:vm";
import { subscribeToLogs } from "../utils/logEmitter.ts";

// A tab in the fake browser: what the extension would report for it, plus the mutable selected flag the fake's own updates move.
interface FakeTab {

  active: boolean;
  id: number;
  pendingUrl?: string;
  title?: string;
  url: string;
  windowId: number;
}

// What a chrome.tabs.create is asked for: whether the tab arrives selected, the URL it wears, and the window it lands in.
interface CreateProperties {

  readonly active: boolean;
  readonly url: string;
  readonly windowId: number;
}

// The fixture a row drives: the tabs the extension can see and the shared ordering record.
interface Fixture {

  // The properties each chrome.tabs.create was asked for, in order.
  creates: CreateProperties[];

  extension: CaptureExtension;

  // How many of the identifications to come find no tab wearing their token.
  misses: number;

  // Lands the tab a create asks for and answers with its id. The open world sets it, and a fixture without one lands nothing.
  onCreate: Nullable<(properties: CreateProperties) => { id?: number }>;

  page: Page;
  pageEvaluates: string[];

  // Whether the create's worker function runs a second time, as the launcher runs an evaluate again when the worker's session detaches on a connected browser.
  rerunsCreate: boolean;

  tabs: FakeTab[];
  timeline: string[];

  // The states a read of the windows reports for each window, in order, once the window's own state is set aside. Once a script runs out its last state
  // repeats, so a row that wants an endless state supplies a single-entry script. A window with no script reports the state its last update set.
  windowStates: Map<number, string[]>;

  // The windows the extension reports, each with its state. A window's tabs are the tab table's rows that name it.
  windows: { id: number; state: string }[];
}

/**
 * Runs a body with every emitted log entry captured, and hands back the warnings among them.
 * @param body - The work to run under capture.
 * @returns The warn-level entries emitted while the body ran.
 */
async function captureWarnings(body: () => Promise<void>): Promise<LogEntry[]> {

  const captured: LogEntry[] = [];
  const unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });

  try {

    await body();
  } finally {

    unsubscribe();
  }

  return captured.filter((entry) => entry.level === "warn");
}

/**
 * Builds the fixture: a page double, an extension double over a mutable tab table, and the timeline both write into.
 *
 * The extension's evaluate dispatches on the source text of the callback it receives, which is how one double serves every call in the protocol without the
 * production code needing a test-only branch. Each call records itself with the argument it carried, so a row can assert both the order and the scoping.
 * @param options - The fixture's starting state.
 * @param options.ownTitle - The title the page double reports before the token is written. Defaults to a site-like title.
 * @param options.tabs - The tab table. Defaults to this page's tab alone in window 1, with another tab selected beside it.
 * @returns The fixture.
 */
function makeFixture(options: { ownTitle?: string; tabs?: FakeTab[] } = {}): Fixture {

  const timeline: string[] = [];
  const pageEvaluates: string[] = [];

  const fixture: Fixture = {

    creates: [],
    extension: null as unknown as CaptureExtension,
    misses: 0,
    onCreate: null,
    page: null as unknown as Page,
    pageEvaluates,
    rerunsCreate: false,

    tabs: options.tabs ?? [

      { active: true, id: 7, url: "https://example.test/other", windowId: 1 },
      { active: false, id: 42, url: "https://example.test/live", windowId: 1 }
    ],
    timeline,
    windowStates: new Map(),
    windows: [ { id: 1, state: "minimized" }, { id: 2, state: "normal" } ]
  };

  // The page double. Its evaluate is the identification's own channel: the first call writes the token and answers with the title it replaced, the second writes
  // that title back. Both are recorded, so a row can assert that a second selection of the same page identifies nothing at all.
  fixture.page = {

    browser: (): Browser => ({ connected: true } as unknown as Browser),
    evaluate: async (target: unknown, arg?: unknown): Promise<unknown> => {

      const source = String(target);

      if(source.includes("document.title = marker")) {

        pageEvaluates.push("title:set");
        timeline.push("page:title");

        const tab = fixture.tabs.find((candidate) => candidate.id === 42);

        if(tab) {

          tab.title = String(arg);
        }

        return options.ownTitle ?? "Example Live";
      }

      pageEvaluates.push("title:restore");
      timeline.push("page:restore");

      return undefined;
    }
  } as unknown as Page;

  // The chrome namespace the worker functions read: the create's look through a window's tabs and the create that follows, and the windows and their states.
  const chrome = {

    tabs: {

      create: async (properties: CreateProperties): Promise<{ id?: number }> => {

        timeline.push("create:" + String(properties.windowId));
        fixture.creates.push(properties);

        return fixture.onCreate?.(properties) ?? {};
      },
      query: async (query: { windowId: number }): Promise<FakeTab[]> => {

        timeline.push("look:" + String(query.windowId));

        return fixture.tabs.filter((tab) => tab.windowId === query.windowId);
      }
    },

    windows: {

      getAll: async (query: { populate: boolean }): Promise<{ id: number; state: string; tabs?: { id: number }[] }[]> => {

        timeline.push("windows:read");

        return fixture.windows.map((window) => {

          const script = fixture.windowStates.get(window.id);
          const state = script ? (script.length > 1 ? script.shift() : script[0]) ?? window.state : window.state;

          return { id: window.id, state, ...(query.populate ? { tabs: fixture.tabs.filter((tab) => tab.windowId === window.id).map((tab) => ({ id: tab.id })) } : {}) };
        });
      },
      update: async (id: number, properties: { state: string }): Promise<{ id: number; state: string }> => {

        timeline.push("windows:update:" + String(id) + ":" + properties.state);

        const window = fixture.windows.find((candidate) => candidate.id === id);

        if(!window) {

          throw new Error("No window with id: " + String(id) + ".");
        }

        window.state = properties.state;

        return { ...window };
      }
    }
  };

  fixture.extension = {

    evaluate: async (signal: AbortSignal, target: unknown, arg?: unknown, ...rest: unknown[]): Promise<unknown> => {

      // The real handle issues nothing under a signal already aborted, and neither does the double.
      signal.throwIfAborted();

      const source = String(target);

      // A window read or command runs for real against the namespace above, as the create's function does below, and its answer crosses back by value, as an
      // answer from the real worker does.
      if(source.includes("chrome.windows")) {

        const answer = await (runInNewContext("(" + source + ")", { chrome }) as (...args: unknown[]) => Promise<unknown>)(...([ arg, ...rest ] as unknown[]));

        return (answer === undefined) ? undefined : JSON.parse(JSON.stringify(answer)) as unknown;
      }

      // The create's worker function runs for real, in a context whose one global is the namespace above, which is all the real worker gives it. A function that
      // reached for anything of this module's would fail here as it fails there. This branch comes ahead of the query branches, because the function's source carries
      // a query of its own.
      if(source.includes("chrome.tabs.create")) {

        const run = runInNewContext("(" + source + ")", { chrome }) as (properties: CreateProperties) => Promise<{ id?: number }>;
        const answer = await run(arg as CreateProperties);

        return fixture.rerunsCreate ? run(arg as CreateProperties) : answer;
      }

      if(source.includes("chrome.tabs.query({})")) {

        timeline.push("query:all");

        if(fixture.misses > 0) {

          fixture.misses--;

          return [];
        }

        return fixture.tabs.map((tab) => ({ active: tab.active, id: tab.id, title: tab.title, url: tab.url, windowId: tab.windowId }));
      }

      if(source.includes("chrome.tabs.query")) {

        timeline.push("query:window:" + String(arg));

        return fixture.tabs.filter((tab) => tab.active && (tab.windowId === arg))
          .map((tab) => ({ active: tab.active, id: tab.id, url: tab.url, windowId: tab.windowId }));
      }

      if(source.includes("chrome.tabs.get")) {

        timeline.push("get:" + String(arg));

        const tab = fixture.tabs.find((candidate) => candidate.id === arg);

        if(!tab) {

          throw new Error("No tab with id " + String(arg) + ".");
        }

        return { active: tab.active, id: tab.id, title: tab.title, url: tab.url, windowId: tab.windowId };
      }

      if(source.includes("chrome.tabs.update")) {

        timeline.push("update:" + String(arg));

        for(const tab of fixture.tabs) {

          if(tab.windowId === fixture.tabs.find((candidate) => candidate.id === arg)?.windowId) {

            tab.active = (tab.id === arg);
          }
        }

        return {};
      }

      throw new Error("Unserved evaluate shape: " + source.slice(0, 160));
    },

    // The launch's lifetime the real handle carries. Nothing in these rows ends the browser, so it never aborts.
    lifetime: new AbortController().signal
  } as unknown as CaptureExtension;

  return fixture;
}

/**
 * Wraps an extension double the way the capture module's lookup answers for a browser. This module reads the extension alone, so the browser and the server
 * are left out of the double.
 * @param extension - The extension double.
 * @returns The lookup's answer.
 */
function asCaptureBrowser(extension: CaptureExtension): CaptureBrowser {

  return { extension } as unknown as CaptureBrowser;
}

/**
 * Composes the deps a hold runs against.
 * @param fixture - The fixture whose extension double the hold talks to.
 * @param isLoginOnScreen - What the login read answers at each of the hold's checks. Defaults to no login on screen.
 * @returns The deps.
 */
function makeDeps(fixture: Fixture, isLoginOnScreen = (): boolean => false): TabSelectionDeps {

  return { getCaptureExtension: (): CaptureBrowser => asCaptureBrowser(fixture.extension), isLoginOnScreen };
}

// A tab an open produced: the page behind it, the URL it wears, its id, and whether it has been closed.
interface OpenedTab {

  closed: boolean;
  id: number;
  page: Page;
  url: string;
}

/* The world an open runs in. The extension double and the tab table are the hold rows' own, so a selection left where it was is the same read those rows make; what
 * is new is the window the resolver answers, a browser that reports its pages and resolves the target an open produced, and the dials a row turns to make
 * each degradation happen.
 */
interface OpenWorld {

  // Whether the create answers with no id, which every field of Chrome's own answer allows.
  answersNoId: boolean;

  browser: Browser;

  // The window the resolver answers, and how many times it was asked. Two resolves is the retry.
  window: number | undefined;
  windowResolves: number;

  // Every page the world was asked to close, in order, so a row can count a page's closes rather than only see that one happened.
  closes: Page[];

  // The options each fallback creation was asked for, and the pages it handed back.
  createdOptions: unknown[];
  createdPages: Page[];

  // The emitter the browser's target events travel on: an event a row emits on it reaches the listeners browser.on registers and any target wait that holds.
  emitter: EventEmitter;

  fixture: Fixture;

  // Whether a tab reports the URL it was asked for as pending, the way a tab yet to commit does, rather than as its committed URL.
  landsPending: boolean;

  // Called by pages() once it has built its list, which is where a row places a tab that lands after the scan has looked.
  onPagesScan: Nullable<() => void>;

  // Called by waitForTarget as it is entered, before it parks or resolves, which is where a row places an event inside a pass's own waiting window.
  onTargetWait: Nullable<() => void>;

  // Whether each open throws rather than landing a tab, taken in order. An exhausted list lands its tab the ordinary way.
  openRejects: boolean[];

  // The URL each open was asked for, so a row can read the nonce the tab wears.
  openUrls: string[];

  // The tabs the opens produced, in order.
  opened: OpenedTab[];

  // Whether each create lands its tab in the window it names, taken in order. A create that does not lands it in window 2 and says so in its answer. An
  // exhausted list lands every tab where it was asked for.
  placements: boolean[];

  // Whether the tab an open produced is listed as a target. A tab that is not leaves its wait holding until an announced target matches or the wait's own timeout
  // passes.
  targetAppears: boolean;

  // Whether the target wait hangs, matching no target listed or announced and arming no timeout of its own, so the open's own ceiling is the one thing that
  // cancels it.
  targetHangs: boolean;
}

/**
 * Builds the page behind a tab an open produced: it answers the identification against its own tab, reports the nonce URL a scan looks for, and takes its tab out
 * of the table when it is closed.
 * @param world - The world the tab belongs to.
 * @param id - The tab id the identification should name.
 * @param url - The URL the tab wears.
 * @returns The page double.
 */
function makeOpenedPage(world: OpenWorld, id: number, url: string): Page {

  const fixture = world.fixture;

  let closed = false;

  const page: Page = {

    browser: (): Browser => world.browser,

    close: async (): Promise<void> => {

      world.closes.push(page);
      closed = true;

      fixture.timeline.push("close:" + String(id));
      fixture.tabs = fixture.tabs.filter((tab) => tab.id !== id);

      const entry = world.opened.find((tab) => tab.id === id);

      if(entry) {

        entry.closed = true;
      }
    },

    evaluate: async (target: unknown, arg?: unknown): Promise<unknown> => {

      if(!String(target).includes("document.title = marker")) {

        fixture.timeline.push("opened:restore");

        return undefined;
      }

      fixture.timeline.push("opened:title");

      const tab = fixture.tabs.find((candidate) => candidate.id === id);

      if(tab) {

        tab.title = String(arg);
      }

      return "";
    },
    isClosed: (): boolean => closed,
    url: (): string => url
  } as unknown as Page;

  return page;
}

/**
 * Builds a page double that records every close it is asked for, which is what the rows about the reaper read, and answers nothing else.
 * @param world - The world the page belongs to.
 * @param url - The URL the page reports.
 * @param rejectClose - Whether the close rejects rather than settling, the way one aimed at a target the browser has already dropped does.
 * @returns The page double.
 */
function makeRecordingPage(world: OpenWorld, url: string, rejectClose = false): Page {

  let closed = false;

  const page: Page = {

    close: async (): Promise<void> => {

      world.closes.push(page);

      if(rejectClose) {

        throw new Error("Protocol error (Target.closeTarget): No target with given id found.");
      }

      closed = true;
    },
    isClosed: (): boolean => closed,
    url: (): string => url
  } as unknown as Page;

  return page;
}

/**
 * Lands an opened tab's page in the world, leaving the extension's tab table as it is, for the rows that place one after the pass that asked for it has moved on.
 * @param world - The world to land the tab in.
 * @param url - The URL the tab wears.
 * @returns The tab that landed.
 */
function landOpenedTab(world: OpenWorld, url: string): OpenedTab {

  const landed: OpenedTab = { closed: false, id: 900 + world.opened.length, page: null as unknown as Page, url };

  landed.page = makeOpenedPage(world, landed.id, url);
  world.opened.push(landed);

  return landed;
}

/**
 * Delivers a target event on the world's emitter the way puppeteer delivers one, to the listeners the browser registered and to a target wait that holds.
 * @param world - The world whose emitter carries the event.
 * @param event - The event name to deliver under.
 * @param target - What the target reports: the page behind it, its type, and its URL. A target with no type given is a page.
 */
function emitTarget(world: OpenWorld, event: string, target: { page?: Nullable<Page>; type?: string; url: string }): void {

  const emitted = {

    page: async (): Promise<Nullable<Page>> => target.page ?? null,
    type: (): string => target.type ?? "page",
    url: (): string => target.url
  } as unknown as Target;

  world.emitter.emit(event, emitted);
}

/**
 * Counts the closes a page was asked for, which is what tells a tab nobody closed from one the open closed and from one two parties raced to close.
 * @param world - The world the page belongs to.
 * @param page - The page to count.
 * @returns How many times that page was asked to close.
 */
function closesOf(world: OpenWorld, page: Page): number {

  return world.closes.filter((closed) => closed === page).length;
}

/**
 * Lets the reaper's own chain run to completion: it resolves the target's page and only then closes it, which is two macrotask boundaries past the delivery.
 * Node reports an unhandled rejection only once the macrotask that produced one has ended, so the same two hops are what a row reads that by.
 */
async function settleReaper(): Promise<void> {

  await immediate();
  await immediate();
}

/**
 * Builds the world an open runs in: the extension double from makeFixture, its create landing a tab, a resolver answering window 1, and a browser that reports its
 * pages, resolves the target an open produced, and records the pages the fallback creates. Every dial starts at its healthy setting.
 * @returns The world.
 */
function makeOpenWorld(): OpenWorld {

  const fixture = makeFixture();

  const world: OpenWorld = {

    answersNoId: false,
    browser: null as unknown as Browser,
    closes: [],
    createdOptions: [],
    createdPages: [],
    emitter: new EventEmitter(),
    fixture,
    landsPending: false,
    onPagesScan: null,
    onTargetWait: null,
    openRejects: [],
    openUrls: [],
    opened: [],
    placements: [],
    targetAppears: true,
    targetHangs: false,
    window: 1,
    windowResolves: 0
  };

  let nextOpenedTabId = 100;

  // Lands a tab the way the extension's create does: in the window named, selected only when asked to be, answering with its id, or rejecting when a row's dial
  // says so.
  fixture.onCreate = (properties: CreateProperties): { id: number; windowId: number } => {

    world.openUrls.push(properties.url);

    if(world.openRejects.shift() ?? false) {

      throw new Error("No window with id: " + String(properties.windowId) + ".");
    }

    const id = nextOpenedTabId++;
    const windowId = (world.placements.shift() ?? true) ? properties.windowId : 2;

    // A tab created selected takes its window's selection, as Chrome's own create does, so a row's read of the tab that had the selection can fail for such a create.
    if(properties.active) {

      for(const tab of fixture.tabs.filter((candidate) => candidate.windowId === properties.windowId)) {

        tab.active = false;
      }
    }

    fixture.tabs.push({ active: properties.active, id, ...(world.landsPending ? { pendingUrl: properties.url, url: "" } : { url: properties.url }), windowId });
    world.opened.push({ closed: false, id, page: makeOpenedPage(world, id, properties.url), url: properties.url });

    return { id: world.answersNoId ? undefined : id, windowId } as { id: number; windowId: number };
  };

  /* The browser's target wait, the testing layer's double over the tabs the opens produced and the target events the world's emitter carries. Entering it
   * records the wait in the timeline and runs a row's own hook before the tabs are listed, which is where a row places an event inside a pass's waiting window.
   */
  const targetWait = makeTargetWait({

    emitter: world.emitter,
    event: "targetcreated",
    onEntered: (): void => {

      fixture.timeline.push("waitForTarget");
      world.onTargetWait?.();
    },
    targets: (): Target[] => (world.targetAppears ? world.opened.filter((tab) => !tab.closed) : [])
      .map((tab) => ({ page: async (): Promise<Page> => tab.page, url: (): string => tab.url } as unknown as Target))
  });

  world.browser = {

    newPage: async (options?: unknown): Promise<Page> => {

      const created = makeRecordingPage(world, "about:blank");

      world.createdOptions.push(options);
      world.createdPages.push(created);

      return created;
    },

    on: (event: string, listener: (target: Target) => void): void => {

      world.emitter.on(event, listener);
    },

    pages: async (): Promise<Page[]> => {

      const listed = world.opened.filter((tab) => !tab.closed).map((tab) => tab.page);

      world.onPagesScan?.();

      return listed;
    },

    // A hung wait matches nothing, listed or announced, and holds under a timeout of 0 whatever bound the subject passed, so the ceiling's signal is the one way
    // it ends, which is what makes a row that hangs it a test of that signal being threaded to the wait.
    waitForTarget: async (predicate: (target: Target) => boolean, options?: WaitForTargetOptions): Promise<Target> => {

      return targetWait((target: Target): boolean => !world.targetHangs && predicate(target), world.targetHangs ? { ...options, timeout: 0 } : options);
    }
  } as unknown as Browser;

  return world;
}

/**
 * Composes the deps an open runs against: the extension lookup the hold rows use and the window answer the module cannot resolve for itself.
 * @param world - The world the open runs in.
 * @returns The deps.
 */
function makeOpenDeps(world: OpenWorld): SharedWindowTabDeps {

  return {

    getCaptureExtension: (): CaptureBrowser => asCaptureBrowser(world.fixture.extension),

    resolveWindow: async (): Promise<number | undefined> => {

      world.windowResolves++;

      return world.window;
    }
  };
}

/* Every row runs against the one module-level selection chain, so a row that leaves a hold outstanding would be observed by the next. The rows that lapse a
 * ceiling settle their bodies before they finish for that reason.
 */
describe("withTabSelected", () => {

  let clock: TestClock;

  beforeEach(() => {

    clock = new TestClock();
  });

  test("selects the tab, runs the body, and hands back the tab that was selected before it, in that order", async () => {

    /* The whole protocol as one ordered log. The fresh read comes first because the window a tab sits in can change between holds; the previous-tab read is
     * scoped to that window; the update and its confirmation follow; and only after the body has run does the re-read and the give-back land. Nothing in the log
     * touches a window's focus. An implementation that skipped the confirmation, or gave the tab back before the body, reorders or shortens this log.
     */
    const fixture = makeFixture();

    await withTabSelected(fixture.page, async (): Promise<void> => { fixture.timeline.push("body"); }, { clock, deps: makeDeps(fixture) });

    assert.deepEqual(fixture.timeline,
      [ "page:title", "query:all", "page:restore", "get:42", "query:window:1", "update:42", "get:42", "body", "get:42", "update:7" ],
      "identify, read fresh, read the previous tab in that window, select, confirm, run, then give the tab back");
  });

  test("identifies a page once, by a title token it puts back", async () => {

    /* The extension cannot see CDP target ids and a capture page is a fresh about:blank when it is first identified, so a token in the page's own title is the
     * only thing both sides can see. Two things make it safe: the title is restored, and the answer is cached - a second hold on the same page writes no title at
     * all, which is what the page's own evaluate log proves.
     */
    const fixture = makeFixture();

    await withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) });

    assert.deepEqual(fixture.pageEvaluates, [ "title:set", "title:restore" ], "the token goes in and the page's own title comes back");
    assert.equal(fixture.tabs.find((tab) => tab.id === 42)?.title?.startsWith("prismcast-tab-"), true, "the tab was found wearing the token");

    fixture.pageEvaluates.length = 0;

    await withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) });

    assert.deepEqual(fixture.pageEvaluates, [], "a second hold on the same page touches its title not at all");
  });

  test("identifies a page outside any hold, caching its id and selecting nothing", async () => {

    /* A capture start names its tab by id and takes no hold, so the identification it calls has to stand on its own: it names the page's tab, leaves the id
     * where the activation heal looks it up, and issues no update at all. The timeline is the identification's own steps and nothing after them, which is
     * what tells an identification from a hold that happened to select the tab on the way.
     */
    const fixture = makeFixture();

    assert.equal(getCachedTabId(fixture.page), undefined, "a page never identified has no cached id");
    assert.equal(await identifyTab(fixture.page, fixture.extension, new AbortController().signal), 42, "the identification names the page's own tab");
    assert.equal(getCachedTabId(fixture.page), 42, "and the id it named is the one the cache answers with");
    assert.deepEqual(fixture.timeline, [ "page:title", "query:all", "page:restore" ], "the token goes in, the tab wearing it is found, and the title comes back");
    assert.equal(fixture.timeline.filter((entry) => entry.startsWith("update:")).length, 0, "with no update issued, so nothing was selected");
  });

  test("hands the tab back even when the body throws, and the body's rejection travels unchanged", async () => {

    // The give-back is the user's tab coming back, so it cannot be conditional on the work succeeding. The rejection is the caller's to see, unwrapped.
    const fixture = makeFixture();
    const failure = new Error("The body could not do its work.");

    await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => { throw failure; }, { clock, deps: makeDeps(fixture) }),
      (error: unknown) => error === failure, "the body's own error object reaches the caller");

    assert.equal(fixture.timeline.at(-1), "update:7", "the previous tab was selected again on the way out");
    assert.equal(fixture.tabs.find((tab) => tab.id === 7)?.active, true, "and it is the selected tab once more");
  });

  test("gives nothing back when the tab that was selected before is this page's own, or when nothing was selected", async () => {

    /* Two shapes with the same answer: re-selecting the tab that is already selected is a round trip that changes nothing, and a window with no selected tab has
     * no previous selection to restore. Both would be harmless updates, which is exactly why an implementation could carry them unnoticed.
     */
    for(const tabs of [

      [{ active: true, id: 42, url: "https://example.test/live", windowId: 1 }],
      [{ active: false, id: 42, url: "https://example.test/live", windowId: 1 }]
    ]) {

      const fixture = makeFixture({ tabs });

      // eslint-disable-next-line no-await-in-loop -- Each shape is its own hold and has to settle before the next is set up.
      await withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) });

      assert.equal(fixture.timeline.filter((entry) => entry.startsWith("update:")).length, 1, "exactly one update: the selection itself, and no give-back");
    }
  });

  test("swallows a give-back whose update fails, leaving the body's result intact", async () => {

    // The tab that had the selection may have closed while the hold ran. There is nothing else to hand it to, and the caller's work succeeded either way.
    const fixture = makeFixture();
    const evaluate = fixture.extension.evaluate.bind(fixture.extension);

    let held = false;

    (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        if(held && String(target).includes("chrome.tabs.update") && (arg === 7)) {

          throw new Error("The tab is gone.");
        }

        return evaluate(signal, target as never, arg as never);
      };

    const result = await withTabSelected(fixture.page, async (): Promise<string> => {

      held = true;

      return "the body's answer";
    }, { clock, deps: makeDeps(fixture) });

    assert.equal(result, "the body's answer", "a failed give-back is not the caller's problem");
  });

  test("rejects with the not-found message when no tab wears the token, or the tab that does carries no id", async () => {

    /* The identification is the one step with nothing to fall back on: without a tab id there is no selection to take. Both shapes have to fail before anything
     * is updated, and the page's title has to come back either way - a page left wearing a marker is a visible defect in the browser the user is looking at.
     */
    for(const tabs of [

      [{ active: true, id: 7, url: "https://example.test/other", windowId: 1 }],

      [

        { active: true, id: 7, url: "https://example.test/other", windowId: 1 },
        { active: false, id: 42, url: "https://example.test/live", windowId: 1 }
      ]
    ]) {

      const fixture = makeFixture({ tabs });

      // The second shape has a tab that will wear the token, but the extension reports it without an id.
      if(tabs.length === 2) {

        const evaluate = fixture.extension.evaluate.bind(fixture.extension);

        (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
          async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

            const answer = await evaluate(signal, target as never, arg as never);

            if(String(target).includes("chrome.tabs.query({})")) {

              return (answer as { id?: number }[]).map((tab) => ({ ...tab, id: undefined }));
            }

            return answer;
          };
      }

      // eslint-disable-next-line no-await-in-loop -- Each shape is its own hold and has to settle before the next is set up.
      await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) }),
        { constructor: Error, message: TAB_NOT_FOUND_MESSAGE }, "an unidentifiable tab fails the hold");

      assert.equal(fixture.timeline.filter((entry) => entry.startsWith("update:")).length, 0, "nothing was selected");
      assert.deepEqual(fixture.pageEvaluates, [ "title:set", "title:restore" ], "and the page's own title came back");
    }
  });

  test("rejects with the not-selected message when Chrome does not honor the update, after the give-back has had its say", async () => {

    /* A selection Chrome did not take is a failure to report rather than one to run a fullscreen request against: Chrome refuses the request on a tab that is not
     * its window's selected one. The give-back still runs on this path, and what it does is the interesting half: it re-reads, sees that this page's tab is not
     * the selected one, and leaves the selection where it is - which is right, because a selection that never moved has nothing to restore. The user's tab is
     * untouched throughout.
     */
    const fixture = makeFixture();
    const evaluate = fixture.extension.evaluate.bind(fixture.extension);

    (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        // The update is accepted and then quietly undone, which is how a refusal Chrome does not raise would look from here.
        if(String(target).includes("chrome.tabs.update") && (arg === 42)) {

          fixture.timeline.push("update:42");

          return {};
        }

        return evaluate(signal, target as never, arg as never);
      };

    await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) }),
      { constructor: Error, message: TAB_NOT_SELECTED_MESSAGE }, "an unconfirmed selection fails the hold");

    assert.equal(fixture.timeline.at(-1), "get:42", "the give-back ran, and its re-read is the last thing the hold did");
    assert.equal(fixture.timeline.filter((entry) => entry === "update:7").length, 0, "no redundant update: the tab that had the selection never lost it");
    assert.equal(fixture.tabs.find((tab) => tab.id === 7)?.active, true, "and it is still the selected tab");
  });

  test("leaves the selection alone when something else took it during the hold, and gives it back when the tab is gone", async () => {

    /* Whoever moved the selection during the hold - a user clicking a tab, login mode opening its page - chose more recently, so their choice stands. The
     * complementary case is a tab that cannot be read at all: the page has gone, nothing of ours holds the selection, and the previous tab is where it belongs.
     */
    const moved = makeFixture();

    await withTabSelected(moved.page, async (): Promise<void> => {

      for(const tab of moved.tabs) {

        tab.active = (tab.id === 7);
      }
    }, { clock, deps: makeDeps(moved) });

    assert.equal(moved.timeline.filter((entry) => entry === "update:7").length, 0, "no give-back update was issued over the newer choice");

    const gone = makeFixture();

    await withTabSelected(gone.page, async (): Promise<void> => {

      gone.tabs = gone.tabs.filter((tab) => tab.id !== 42);
    }, { clock, deps: makeDeps(gone) });

    assert.equal(gone.timeline.at(-1), "update:7", "a tab that cannot be read hands the selection back to the tab that had it");
  });

  test("serializes holds: the second begins only after the first has given the tab back, and a failed hold does not stop it", async () => {

    /* A window has one selected tab, so two holders alternating under each other would leave each running against the other's selection. The chain is what makes
     * that unrepresentable, and it has to survive a failure: a rejected hold hands its rejection to its own caller while the chain moves on.
     */
    const first = makeFixture();
    const second = makeFixture();
    const order: string[] = [];

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise, resolve } = Promise.withResolvers<void>();

    const failing = withTabSelected(first.page, async (): Promise<void> => {

      order.push("first:body");

      await promise;

      throw new Error("The first hold's body failed.");
    }, { clock, deps: makeDeps(first) });

    const queued = withTabSelected(second.page, async (): Promise<void> => { order.push("second:body"); }, { clock, deps: makeDeps(second) });

    await Promise.resolve();

    assert.deepEqual(second.timeline, [], "the second hold has not touched the extension while the first is holding");

    resolve();

    await assert.rejects(failing, { constructor: Error, message: "The first hold's body failed." });
    await queued;

    assert.deepEqual(order, [ "first:body", "second:body" ], "the bodies ran one after the other");
    assert.equal(first.timeline.at(-1), "update:7", "the first hold gave its tab back before the second began");
  });

  test("scopes the previous-tab read and the give-back to the window the fresh read named", async () => {

    /* A user can drag a capture tab into another window between holds, which is why the tab id is the only cached identity and the window is read fresh every
     * time. A hold that read the previous tab without scoping it would find the other window's selected tab and hand this window's selection to a tab that is
     * not even in it.
     */
    const fixture = makeFixture({

      tabs: [

        { active: true, id: 3, url: "https://example.test/elsewhere", windowId: 9 },
        { active: true, id: 7, url: "https://example.test/other", windowId: 2 },
        { active: false, id: 42, url: "https://example.test/live", windowId: 2 }
      ]
    });

    await withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) });

    assert.ok(fixture.timeline.includes("query:window:2"), "the previous-tab read is scoped to the window the fresh read reported");
    assert.equal(fixture.timeline.at(-1), "update:7", "and the give-back targets that window's tab, not the other window's selected tab");
    assert.equal(fixture.tabs.find((tab) => tab.id === 3)?.active, true, "the other window's selection was never touched");
  });

  test("leaves the selection on the held tab at its ceiling and moves the chain on, while the body's own result still reaches its caller", async () => {

    /* A body this module does not own can hang - an extension evaluate has no timeout of its own - and a chain wedged by one body would block every later open
     * and fullscreen request for the life of the process, surviving even a browser relaunch. The ceiling ends the HOLD rather than the body: the give-back runs
     * under the same ceiling, so it is skipped and the held tab stays selected, the next tab request goes ahead and selects its own tab, and the caller still
     * receives what its own body eventually produced.
     */
    const fixture = makeFixture();
    const queuedFixture = makeFixture();
    const lapsingClock = new TestClock();

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise, resolve } = Promise.withResolvers<void>();

    const warnings: LogEntry[] = [];
    const unsubscribe = subscribeToLogs((entry) => { warnings.push(entry); });

    const held = withTabSelected(fixture.page, async (): Promise<string> => {

      await promise;

      return "the body's answer";
    }, { clock: lapsingClock, deps: makeDeps(fixture) });

    const queued = withTabSelected(queuedFixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(queuedFixture) });

    await settle();
    assert.equal((lapsingClock.nextDeadline ?? -1) - lapsingClock.now(), CONFIG.streaming.navigationTimeout,
      "a bare call uses the navigation timeout, the bound every page-side wait runs under");

    lapsingClock.advance(CONFIG.streaming.navigationTimeout);

    await queued;

    assert.equal(fixture.timeline.includes("update:7"), false, "the selection was not handed back at the ceiling");
    assert.equal(fixture.tabs.find((tab) => tab.id === 42)?.active, true, "so it stays on the held tab");
    assert.ok(queuedFixture.timeline.includes("update:42"), "the queued hold's own select took the window");
    assert.equal(queuedFixture.timeline.at(-1), "update:7", "and the queued hold ran to completion before the lapsed body settled");

    resolve();

    assert.equal(await held, "the body's answer", "the caller still receives what its body produced");

    unsubscribe();

    const lapseWarnings = warnings.filter((entry) => entry.level === "warn");

    assert.equal(lapseWarnings.length, 1, "the lapse is reported once");
    assert.equal(lapseWarnings[0]?.message, "A tab selection was held past its 10 second limit, so the held tab stays selected and the next tab request goes " +
      "ahead while the slow operation continues.", "naming the limit it was held past and the selection it left");
  });

  test("uses the ceiling its caller names", async () => {

    // The fullscreen path holds a selection for a whole activation sequence and passes a ceiling of its own, so the value has to be the caller's rather than a
    // constant of this module's.
    const fixture = makeFixture();
    const recordingClock = new TestClock();

    await withTabSelected(fixture.page, async (): Promise<void> => undefined, { ceilingMs: 6000, clock: recordingClock, deps: makeDeps(fixture) });

    assert.deepEqual(recordingClock.requested, [6000], "the context's ceiling is the one the bound runs on");
    assert.equal(recordingClock.pending, 0, "and the bound was cancelled once the body settled");
  });

  test("ends a hold whose extension evaluate wedges at the hold's ceiling, and moves the chain on", async () => {

    /* The hold's own calls to the extension run under its ceiling as well as its body, because a wedged worker would otherwise hold the selection chain the same
     * way a wedged body would. The select's update here never answers, the way a wedged worker's evaluate does, and honors its signal the way the real handle
     * does, so the ceiling is the one thing that can end it: the hold rejects with its lapse before the body runs, and the hold queued behind it runs its turn.
     */
    const fixture = makeFixture();
    const queuedFixture = makeFixture();
    const lapsingClock = new TestClock();
    const evaluate = fixture.extension.evaluate.bind(fixture.extension);

    let bodyRan = false;

    (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        if(String(target).includes("chrome.tabs.update") && (arg === 42)) {

          fixture.timeline.push("update:wedged");

          const wedged = Promise.withResolvers<unknown>();

          signal.addEventListener("abort", () => { wedged.reject(signal.reason); }, { once: true });

          return wedged.promise;
        }

        return evaluate(signal, target as never, arg as never);
      };

    const held = withTabSelected(fixture.page, async (): Promise<void> => { bodyRan = true; }, { clock: lapsingClock, deps: makeDeps(fixture) });
    const queued = withTabSelected(queuedFixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(queuedFixture) });

    await settle();

    assert.equal(fixture.timeline.at(-1), "update:wedged", "precondition: the hold is waiting on the select that never answers");

    lapsingClock.advance(CONFIG.streaming.navigationTimeout);

    await assert.rejects(held, { constructor: Error, message: /held longer than/ }, "the hold ends with its own lapse");
    await queued;

    assert.equal(bodyRan, false, "before its body ever ran");
    assert.equal(queuedFixture.timeline.at(-1), "update:7", "and the queued hold ran its turn to completion");
  });

  test("rejects with the not-found message when the fresh read carries no id or no window, before anything is updated", async () => {

    /* A fresh read's id and window are what the selection is scoped by, and the narrowing that requires them sits at the read rather than at the point of use. A
     * read missing either has to fail before an update goes out against a window nobody knows.
     */
    for(const missing of [ "id", "windowId" ]) {

      const fixture = makeFixture();
      const evaluate = fixture.extension.evaluate.bind(fixture.extension);

      (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
        async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

          const answer = await evaluate(signal, target as never, arg as never);

          if(String(target).includes("chrome.tabs.get")) {

            return { ...(answer as object), [missing]: undefined };
          }

          return answer;
        };

      // eslint-disable-next-line no-await-in-loop -- Each shape is its own hold and has to settle before the next is set up.
      await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(fixture) }),
        { constructor: Error, message: TAB_NOT_FOUND_MESSAGE }, "a read missing " + missing + " cannot be selected against");

      assert.equal(fixture.timeline.filter((entry) => entry.startsWith("update:")).length, 0, "nothing was updated");
    }
  });

  test("takes nothing at the turn of a hold aborted before it, settling its caller at the abort and releasing the chain to the hold after it", async () => {

    /* A caller that stopped waiting is answered at once with its signal's reason, while its hold keeps its place in the chain: at its turn the hold reads the
     * abort before it identifies anything, so the page's title is never written and the extension never spoken to, and the hold queued behind it still runs.
     */
    const first = makeFixture();
    const aborted = makeFixture();
    const later = makeFixture();
    const controller = new AbortController();
    const reason = new Error("The caller stopped waiting.");
    const gate = Promise.withResolvers<undefined>();

    const holding = withTabSelected(first.page, async (): Promise<void> => { await gate.promise; }, { clock, deps: makeDeps(first) });
    const abandoned = withTabSelected(aborted.page, async (): Promise<void> => { aborted.timeline.push("body"); },
      { clock, deps: makeDeps(aborted), signal: controller.signal });
    const queued = withTabSelected(later.page, async (): Promise<void> => { later.timeline.push("body"); }, { clock, deps: makeDeps(later) });

    controller.abort(reason);

    await assert.rejects(abandoned, (error: unknown) => error === reason, "the caller is rejected with the signal's reason");
    assert.equal(first.timeline.includes("update:7"), false, "at once, while the hold ahead of it still holds");

    gate.resolve(undefined);

    await holding;
    await queued;

    assert.deepEqual(aborted.timeline, [], "the aborted hold identified nothing and selected nothing");
    assert.deepEqual(aborted.pageEvaluates, [], "and never wrote the page's title");
    assert.equal(later.timeline.at(-1), "update:7", "while the hold after it ran its whole turn");
  });

  test("takes nothing for a hold aborted after its reads and before its select, and gives nothing back", async () => {

    // The reads before the select are round trips to the extension, so a caller can stop waiting in the middle of them. The check right before the select reads
    // that abort, and it sits outside the give-back, so the hold neither selects the tab nor issues a give-back read.
    const fixture = makeFixture();
    const after = makeFixture();
    const controller = new AbortController();
    const reason = new Error("The caller stopped waiting.");
    const evaluate = fixture.extension.evaluate.bind(fixture.extension);

    (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        const answer = await evaluate(signal, target as never, arg as never);

        // The caller stops waiting as the previous-tab read answers, the last read before the select.
        if(fixture.timeline.at(-1)?.startsWith("query:window:")) {

          controller.abort(reason);
        }

        return answer;
      };

    await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => { fixture.timeline.push("body"); },
      { clock, deps: makeDeps(fixture), signal: controller.signal }), (error: unknown) => error === reason, "the caller is rejected with the signal's reason");

    // The hold queued behind it runs only once the aborted hold has released the chain, so the aborted hold's whole turn is in its timeline by then.
    await withTabSelected(after.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(after) });

    assert.deepEqual(fixture.timeline, [ "page:title", "query:all", "page:restore", "get:42", "query:window:1" ],
      "the hold read its tab and the window's selected tab, then selected nothing, ran no body and read nothing to give back");
    assert.equal(after.timeline.at(-1), "update:7", "and the hold after it ran its whole turn");
  });

  test("runs the body of a hold aborted after its select, while its caller is settled at the abort", async () => {

    // A body is the caller's work, so a hold aborted once its select has begun runs the body to its end and gives the selection back, while the caller, which
    // has stopped waiting, is settled at the abort with the signal's reason.
    const fixture = makeFixture();
    const after = makeFixture();
    const controller = new AbortController();
    const reason = new Error("The caller stopped waiting.");
    const gate = Promise.withResolvers<undefined>();

    let finished = false;

    const held = withTabSelected(fixture.page, async (): Promise<void> => {

      controller.abort(reason);

      await gate.promise;

      finished = true;
    }, { clock, deps: makeDeps(fixture), signal: controller.signal });

    await assert.rejects(held, (error: unknown) => error === reason, "the caller is settled with the signal's reason at the abort");
    assert.equal(finished, false, "while the body is still running");

    gate.resolve(undefined);

    await withTabSelected(after.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(after) });

    assert.equal(finished, true, "the body ran to its end");
    assert.equal(fixture.timeline.at(-1), "update:7", "and the hold gave the selection back");
  });

  test("refuses a hold whose turn comes while a login is on screen, before it identifies anything, and releases the chain", async () => {

    // The login holds the shared window for the user, so the refusal lands at the turn's start: no title is written, the extension is never spoken to, and the
    // hold queued behind it runs once the login is gone.
    const fixture = makeFixture();
    const later = makeFixture();

    let bodyRan = false;

    await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => { bodyRan = true; }, { clock, deps: makeDeps(fixture, (): boolean => true) }),
      { constructor: LoginOnScreenError, message: "A login is on screen, so PrismCast did not switch tabs." }, "the hold is refused with the login's own error");

    await withTabSelected(later.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(later) });

    assert.equal(bodyRan, false, "its body never ran");
    assert.deepEqual(fixture.pageEvaluates, [], "no title was written");
    assert.deepEqual(fixture.timeline, [], "and the extension was never spoken to");
    assert.equal(later.timeline.at(-1), "update:7", "while the hold after it ran its whole turn");
  });

  test("refuses a hold whose login is claimed between its reads and its select, selecting nothing and giving nothing back", async () => {

    // A login can be claimed while the hold's reads are in flight, so the login is read again right before the select, outside the give-back.
    const fixture = makeFixture();
    const after = makeFixture();
    const evaluate = fixture.extension.evaluate.bind(fixture.extension);

    let login = false;

    (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        const answer = await evaluate(signal, target as never, arg as never);

        // The login is claimed as the previous-tab read answers, the last read before the select.
        if(fixture.timeline.at(-1)?.startsWith("query:window:")) {

          login = true;
        }

        return answer;
      };

    await assert.rejects(withTabSelected(fixture.page, async (): Promise<void> => { fixture.timeline.push("body"); },
      { clock, deps: makeDeps(fixture, (): boolean => login) }), LoginOnScreenError, "the hold is refused");

    await withTabSelected(after.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(after) });

    assert.deepEqual(fixture.timeline, [ "page:title", "query:all", "page:restore", "get:42", "query:window:1" ],
      "the hold read its tab and the window's selected tab, then selected nothing, ran no body and read nothing to give back");
  });

  test("reads login.ts's own login check in its production collaborators", () => {

    assert.equal(defaultTabSelectionDeps.isLoginOnScreen, isLoginOnScreen, "every hold in production reads the login state login.ts owns");
  });

  /* The four rows below subscribe to the activation report, which lives in a module-level set. Each one unsubscribes in a finally for that reason: a subscription
   * left behind would keep recording into a dead row's array while the rows after it ran, and the failure it produced would name the wrong row.
   */

  test("reports every activation it performs, in the order it performs them, naming the tab each one selected", async () => {

    /* A captured page hears nothing when its tab is activated through the extension, so this report is the only announcement of the fact there is. Both of the
     * module's updates make one, and where each lands in the timeline is the assertion: the selection's report sits behind its update and ahead of the
     * confirmation, because the update is what Chrome acted on; the give-back's sits behind its own update, after the body. The bridge from a reported id back to
     * a page is asserted beside them, since an id no subscriber can resolve to a page is an announcement about nothing.
     */
    const fixture = makeFixture();
    const reported: number[] = [];

    const unsubscribe = onTabActivation((tabId: number): void => {

      reported.push(tabId);
      fixture.timeline.push("report:" + String(tabId));
    });

    try {

      await withTabSelected(fixture.page, async (): Promise<void> => { fixture.timeline.push("body"); }, { clock, deps: makeDeps(fixture) });
    } finally {

      unsubscribe();
    }

    assert.deepEqual(fixture.timeline,

      [ "page:title", "query:all", "page:restore", "get:42", "query:window:1", "update:42", "report:42", "get:42", "body", "get:42", "update:7", "report:7" ],
      "each report lands immediately behind the update that earned it, and nowhere else in the protocol");
    assert.deepEqual(reported, [ 42, 7 ], "the selection's activation, then the give-back's");
    assert.equal(getCachedTabId(fixture.page), 42, "and the id the selection reported resolves back to the page it named");
  });

  test("reports nothing for a give-back that yielded, one with nothing to give back, or one whose update was refused", async () => {

    /* A report is a statement that Chrome activated a tab, so every give-back path that issues no update has to be silent. Three of them: one that finds
     * something else selected and leaves the newer choice standing, one whose page already held the selection so there is nothing to restore, and one whose
     * update is refused because the tab it was for has closed. All three still perform the selection's own activation, so the accurate reading of each is exactly
     * one report - which is also what tells a silent give-back from a hold that stopped reporting altogether.
     */
    const reported: number[] = [];
    const unsubscribe = onTabActivation((tabId: number): void => { reported.push(tabId); });

    try {

      // Yielded: something else took the selection while the body ran.
      const yielded = makeFixture();

      await withTabSelected(yielded.page, async (): Promise<void> => {

        for(const tab of yielded.tabs) {

          tab.active = (tab.id === 7);
        }
      }, { clock, deps: makeDeps(yielded) });

      // Nothing to give back: the tab that held the selection before the hold is this page's own.
      const own = makeFixture({ tabs: [{ active: true, id: 42, url: "https://example.test/live", windowId: 1 }] });

      await withTabSelected(own.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(own) });

      // Refused: the tab that held the selection has closed, so the give-back's update activates nothing.
      const refused = makeFixture();
      const evaluate = refused.extension.evaluate.bind(refused.extension);

      let held = false;

      (refused.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
        async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

          if(held && String(target).includes("chrome.tabs.update") && (arg === 7)) {

            throw new Error("The tab is gone.");
          }

          return evaluate(signal, target as never, arg as never);
        };

      await withTabSelected(refused.page, async (): Promise<void> => { held = true; }, { clock, deps: makeDeps(refused) });
    } finally {

      unsubscribe();
    }

    assert.deepEqual(reported, [ 42, 42, 42 ], "three holds, three selection reports, and not one give-back among them");
  });

  test("stops delivering once the subscription is ended, and stands by the reports already taken", async () => {

    // The set outlives every hold, so a subscriber that has gone away has exactly one way to stop being called, and the reports it already took are its own.
    const first = makeFixture();
    const reported: number[] = [];
    const unsubscribe = onTabActivation((tabId: number): void => { reported.push(tabId); });

    try {

      await withTabSelected(first.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(first) });
    } finally {

      unsubscribe();
    }

    assert.deepEqual(reported, [ 42, 7 ], "the hold under the subscription was reported in full");

    const second = makeFixture();

    await withTabSelected(second.page, async (): Promise<void> => undefined, { clock, deps: makeDeps(second) });

    assert.deepEqual(reported, [ 42, 7 ], "and the hold after it added nothing");
    assert.equal(second.timeline.at(-1), "update:7", "though that hold ran its activations all the same");
  });

  test("keeps a failing subscriber away from the hold and from the subscriber beside it", async () => {

    /* A subscriber is somebody else's code, and a hold is the one thing here a caller waits on: a throw reaching the selection step would fail a fullscreen request,
     * and one reaching the give-back would leave the user's tab where it was not. The second subscriber is what proves the swallow is per-listener rather than a
     * bail-out that quietly drops the rest of the walk.
     */
    const fixture = makeFixture();
    const reported: number[] = [];

    const unsubscribeFailing = onTabActivation((): void => {

      throw new Error("The subscriber could not handle the activation.");
    });

    const unsubscribe = onTabActivation((tabId: number): void => { reported.push(tabId); });

    try {

      assert.equal(await withTabSelected(fixture.page, async (): Promise<string> => "the body's answer", { clock, deps: makeDeps(fixture) }),
        "the body's answer", "the hold completed and its body's result reached the caller");
    } finally {

      unsubscribeFailing();
      unsubscribe();
    }

    assert.deepEqual(reported, [ 42, 7 ], "the subscriber behind the failing one received both reports");
    assert.equal(fixture.timeline.at(-1), "update:7", "and the give-back still ran");
  });
});

describe("identifyTab", () => {

  test("ends a second caller at its own lapse while the first caller's identification hangs", async () => {

    const fixture = makeFixture();
    const firstBound = new AbortController();
    const secondBound = new AbortController();
    const lapse = new Error("The second caller's bound passed.");

    (fixture.page as unknown as { evaluate: () => Promise<unknown> }).evaluate = async (): Promise<unknown> => new Promise<unknown>(() => undefined);

    const first = identifyTab(fixture.page, fixture.extension, firstBound.signal);
    const second = identifyTab(fixture.page, fixture.extension, secondBound.signal);

    let firstSettled = false;

    void first.catch(() => undefined).finally(() => { firstSettled = true; });

    secondBound.abort(lapse);

    await assert.rejects(second, (error: unknown) => error === lapse, "the second caller ends with its own bound's reason");
    await settle();

    assert.equal(firstSettled, false, "and the first caller is still waiting");

    firstBound.abort(new Error("The first caller's bound passed."));

    await assert.rejects(first, /The first caller's bound passed\./, "which ends at its own bound");
  });

  test("leaves a second caller to identify the page under its own signal when the first caller lapses", async () => {

    const fixture = makeFixture();
    const firstBound = new AbortController();
    const lapse = new Error("The first caller's bound passed.");
    const evaluate = fixture.page.evaluate.bind(fixture.page);

    let writes = 0;

    (fixture.page as unknown as { evaluate: (target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (target: unknown, arg?: unknown): Promise<unknown> => {

        if(String(target).includes("document.title = marker") && (++writes === 1)) {

          return new Promise<unknown>(() => undefined);
        }

        return evaluate(target as never, arg as never);
      };

    const first = identifyTab(fixture.page, fixture.extension, firstBound.signal);
    const second = identifyTab(fixture.page, fixture.extension, new AbortController().signal);

    firstBound.abort(lapse);

    await assert.rejects(first, (error: unknown) => error === lapse, "the first caller ends at its own lapse");

    assert.equal(await second, 42, "and the second, handed none of it, names the tab itself");
    assert.equal(writes, 2, "through a token of its own");
    assert.equal(getCachedTabId(fixture.page), 42, "which fills the cache");
  });

  test("writes no token under a signal already aborted", async () => {

    // A caller whose bound has already passed has nobody to identify the page for, so nothing goes into the page's title.
    const fixture = makeFixture();
    const reason = new Error("The caller's bound passed.");

    await assert.rejects(identifyTab(fixture.page, fixture.extension, AbortSignal.abort(reason)), (error: unknown) => error === reason,
      "it ends with the signal's reason");

    assert.deepEqual(fixture.pageEvaluates, [], "and the page's title was never touched");
  });

  test("puts back the title of a page that answers after its caller's lapse, once, and never over a later caller's token", async () => {

    /* A page answers its evaluates in the order they were sent, and one that hangs answers them all when it wakes, so the row's page runs each evaluate's own
     * function against a document of its own and holds them while it hangs. The first caller lapses on its title write and the second writes behind it, so the page
     * wakes wearing the second token over the first. Whether the second caller lapses too or names the tab, the page ends on its own title, with one restore for
     * each write.
     */
    for(const secondLapses of [ true, false ]) {

      const fixture = makeFixture();
      const document = { title: "Example Live" };
      const firstBound = new AbortController();
      const secondBound = new AbortController();
      const lapse = new Error("The first caller's bound passed.");
      const held: { answer: (value: unknown) => void; run: () => unknown }[] = [];

      let asleep = true;
      let restores = 0;

      (fixture.page as unknown as { evaluate: (target: unknown, ...args: unknown[]) => Promise<unknown> }).evaluate =
        async (target: unknown, ...args: unknown[]): Promise<unknown> => {

          const run = (): unknown => {

            const answer = (runInNewContext("(" + String(target) + ")", { document }) as (...values: unknown[]) => unknown)(...args);
            const tab = fixture.tabs.find((candidate) => candidate.id === 42);

            if(tab) {

              tab.title = document.title;
            }

            return answer;
          };

          if(!String(target).includes("document.title = marker")) {

            restores++;
          }

          if(!asleep) {

            return run();
          }

          const { promise, resolve } = Promise.withResolvers<unknown>();

          held.push({ answer: resolve, run });

          return promise;
        };

      const first = identifyTab(fixture.page, fixture.extension, firstBound.signal);
      const second = identifyTab(fixture.page, fixture.extension, secondBound.signal);

      firstBound.abort(lapse);

      // eslint-disable-next-line no-await-in-loop -- Each shape runs its own pair of callers in turn.
      await assert.rejects(first, (error: unknown) => error === lapse, "the first caller ends at its own lapse");
      // eslint-disable-next-line no-await-in-loop -- The second caller has to write behind the first before its own bound is read.
      await settle();

      if(secondLapses) {

        secondBound.abort(new Error("The second caller's bound passed."));

        // eslint-disable-next-line no-await-in-loop -- Same shape.
        await assert.rejects(second, /The second caller's bound passed\./, "the second caller ends at its own lapse too");
      }

      // The page wakes: it runs what it was sent in order, and each answer reaches Node on a turn of its own, as each arrives in a message of its own.
      asleep = false;

      for(const { answer, value } of held.splice(0).map((step) => ({ answer: step.answer, value: step.run() }))) {

        answer(value);

        // eslint-disable-next-line no-await-in-loop -- Each answer is delivered before the next.
        await immediate();
      }

      if(!secondLapses) {

        // eslint-disable-next-line no-await-in-loop -- Same shape.
        assert.equal(await second, 42, "the second caller names the tab through its own token, which the first caller's restore left in place");
      }

      // eslint-disable-next-line no-await-in-loop -- Same shape.
      await settle();

      const shape = secondLapses ? "after the second caller lapsed as well" : "after the second caller named the tab";

      assert.equal(document.title, "Example Live", "the page wears its own title again " + shape);
      assert.equal(restores, 2, "with one restore for each write " + shape);
    }
  });

  test("leaves the title a site set while the identification ran", async () => {

    // The site retitles the page while the restore that follows the identification is held in the page, and the restore, finding the site's title where its token
    // was, leaves that title alone.
    const fixture = makeFixture();
    const document = { title: "Show One" };
    const heldRestores: (() => void)[] = [];

    (fixture.page as unknown as { evaluate: (target: unknown, ...args: unknown[]) => Promise<unknown> }).evaluate =
      async (target: unknown, ...args: unknown[]): Promise<unknown> => {

        const run = (): unknown => (runInNewContext("(" + String(target) + ")", { document }) as (...values: unknown[]) => unknown)(...args);

        if(!String(target).includes("document.title = marker")) {

          const { promise, resolve } = Promise.withResolvers<unknown>();

          heldRestores.push(() => { resolve(run()); });

          return promise;
        }

        const answer = run();
        const tab = fixture.tabs.find((candidate) => candidate.id === 42);

        if(tab) {

          tab.title = document.title;
        }

        return answer;
      };

    const identified = identifyTab(fixture.page, fixture.extension, new AbortController().signal);

    await settle();

    assert.equal(heldRestores.length, 1, "precondition: the restore is held");

    document.title = "Show One - Live";

    for(const release of heldRestores) {

      release();
    }

    assert.equal(await identified, 42, "the page is named through its token");
    assert.equal(document.title, "Show One - Live", "and the title the site set stands");
  });

  test("identifies a page as no stream's work, whichever stream started it", async () => {

    /* Later callers join the identification, so the stream that starts it is only the first of them, and nothing it does is that stream's. The doubles read the
     * stream context at each step, which is where a stream's prefix on a log line and a stream's end on a bound read it.
     */
    const fixture = makeFixture();
    const evaluate = fixture.page.evaluate.bind(fixture.page);
    const extensionEvaluate = fixture.extension.evaluate.bind(fixture.extension);
    const seen: (string | undefined)[] = [];

    (fixture.page as unknown as { evaluate: (target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (target: unknown, arg?: unknown): Promise<unknown> => {

        seen.push(getStreamId());

        return evaluate(target as never, arg as never);
      };
    (fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        seen.push(getStreamId());

        return extensionEvaluate(signal, target as never, arg as never);
      };

    await runWithStreamContext({ streamId: "stream-identifying" }, async () => identifyTab(fixture.page, fixture.extension, new AbortController().signal));

    assert.deepEqual(seen, [ undefined, undefined, undefined ], "the title write, the query and the title's return each run outside the stream");
  });
});

// Every degradation ends in the plain create, which is what makes the recorded creation options the evidence that the shared window was given up.
describe("openSharedWindowTab", () => {

  test("opens its tab unselected in the shared window through the extension, seeds its id, and leaves the selection where it is", async () => {

    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    emitTarget(world, "targetchanged", { page, url: world.opened[0]?.url ?? "" });
    await settleReaper();

    assert.deepEqual(world.fixture.timeline, [ "look:1", "create:1", "waitForTarget" ],
      "look in the shared window for its tab, create the tab there and wait for it, the create's answer naming where it landed");
    assert.equal(world.windowResolves, 1, "the window was resolved once");
    assert.deepEqual(world.fixture.creates, [{ active: false, url: world.opened[0]?.url, windowId: 1 }], "one create, unselected, in the shared window");
    assert.match(world.opened[0]?.url ?? "", /^about:blank#prismcast-open-\d+$/, "the tab wears the pass's nonce, which the target wait matched on");
    assert.equal(page, world.opened[0]?.page, "the tab the create produced is what comes back");
    assert.equal(closesOf(world, page), 0, "the claim kept the reaper from closing it");
    assert.equal(getCachedTabId(page), 100, "the create's answer named its tab, so the capture start that follows reads the id without touching the page");
    assert.equal(world.fixture.tabs.find((tab) => tab.id === 7)?.active, true, "the tab that had the selection has it still");
    assert.equal(world.fixture.tabs.find((tab) => tab.id === 100)?.active, false, "and the new tab was never selected");
    assert.equal(world.createdOptions.length, 0, "nothing was created the plain way");
  });

  test("opens its tab selected in the shared window when its caller asks, taking the window's selection from the tab that had it", async () => {

    // A login's tab has to be the tab its window shows once the window sync brings that window on screen, so its create asks for the tab selected.
    const world = makeOpenWorld();

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world), select: true });

    assert.deepEqual(world.fixture.creates, [{ active: true, url: world.opened[0]?.url, windowId: 1 }], "one create, selected, in the shared window");
    assert.equal(page, world.opened[0]?.page, "the tab the create produced is what comes back");
    assert.equal(world.fixture.tabs.find((tab) => tab.id === 100)?.active, true, "the new tab is its window's selected one");
    assert.equal(world.fixture.tabs.find((tab) => tab.id === 7)?.active, false, "and the tab that had the selection gave it up");
    assert.equal(world.createdOptions.length, 0, "nothing was created the plain way");
  });

  test("creates a selecting open's page in the foreground when it falls back for want of a window of PrismCast's own", async () => {

    // A page created the plain way lands where Chrome's rule puts it, and a login's has to be the selected tab there, so it is created in the foreground.
    const world = makeOpenWorld();

    world.window = undefined;

    assert.equal(await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world), select: true }), world.createdPages[0], "the plainly created page comes back");
    assert.deepEqual(world.createdOptions, [{ background: false }], "created in the foreground");
  });

  test("opens beside a hold that holds the selection, leaving the hold's selection alone", async () => {

    const held = makeFixture();
    const world = makeOpenWorld();

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise, resolve } = Promise.withResolvers<void>();

    const holding = withTabSelected(held.page, async (): Promise<void> => { await promise; }, { clock: new TestClock(), deps: makeDeps(held) });

    await settle();

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    assert.equal(page, world.opened[0]?.page, "the open finished while the hold still held");
    assert.equal(held.timeline.includes("update:7"), false, "the hold had not given its tab back");

    resolve();

    await holding;

    assert.equal(held.timeline.at(-1), "update:7", "and it gave the tab back as it would have");
  });

  test("leaves a hold free to run while an open waits for its tab", async () => {

    const queuedFixture = makeFixture();
    const world = makeOpenWorld();
    const ceiling = new TestClock();

    world.targetHangs = true;

    const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

    await settle();

    await withTabSelected(queuedFixture.page, async (): Promise<void> => undefined, { clock: new TestClock(), deps: makeDeps(queuedFixture) });

    assert.equal(queuedFixture.timeline.at(-1), "update:7", "the hold ran its whole course with the open still waiting");

    ceiling.advance(150);

    await opening;
  });

  test("runs opens side by side, landing a tab for each", async () => {

    const world = makeOpenWorld();
    const deps = makeOpenDeps(world);
    const pages = await Promise.all([ openSharedWindowTab(world.browser, { deps }), openSharedWindowTab(world.browser, { deps }) ]);

    assert.equal(world.fixture.pageEvaluates.length, 0, "no page was written into to name a window");
    assert.deepEqual(pages, [ world.opened.find((tab) => tab.url === world.openUrls[0])?.page, world.opened.find((tab) => tab.url === world.openUrls[1])?.page ],
      "each open got the tab its own nonce names");
    assert.notEqual(world.openUrls[0], world.openUrls[1], "under a marker of its own");
    assert.equal(world.createdPages.length, 0, "nothing was created the plain way");
  });

  test("ends each open on a resolve that never answers at its own ceiling, at debug", async () => {

    /* A resolve that never answers holds every open, and each ends at the ceiling it was given. An open that shared another's lapse would spend a pass on it, and
     * a later one would spend its last pass the same way, taking its plain page and the warning ahead of its own ceiling.
     */
    const world = makeOpenWorld();
    const ceiling = new TestClock();
    const ended: string[] = [];

    let resolves = 0;

    const hung: SharedWindowTabDeps = {

      ...makeOpenDeps(world),
      resolveWindow: async (): Promise<number | undefined> => {

        resolves++;

        return new Promise<number | undefined>(() => undefined);
      }
    };

    const warnings = await captureWarnings(async () => {

      const opens = [ [ "first", 150 ], [ "second", 250 ], [ "third", 350 ] ] as const;
      const running = opens.map(async ([ name, ceilingMs ]) => {

        const page = await openSharedWindowTab(world.browser, { ceilingMs, clock: ceiling, deps: hung });

        ended.push(name);

        return page;
      });

      await settle();

      for(const [ elapsed, reading ] of [ [ 150, ["first"] ], [ 100, [ "first", "second" ] ], [ 100, [ "first", "second", "third" ] ] ] as const) {

        ceiling.advance(elapsed);

        // eslint-disable-next-line no-await-in-loop -- Each ceiling's open has to settle before the next ceiling is read.
        await settle();

        assert.deepEqual(ended, reading, "the opens end one at a time, each at its own ceiling");
      }

      await Promise.all(running);
    });

    assert.equal(resolves, 3, "each open resolved a window of its own");
    assert.equal(world.createdPages.length, 3, "each ended on a plain page");
    assert.equal(warnings.length, 0, "and a lapse on a hung resolve spends no pass, so nothing warned");
  });

  test("answers a create that runs twice with the one tab the first run landed, whichever way the tab reports its URL", async () => {

    /* The launcher runs an evaluate again when the worker's session detaches on a connected browser, so a create whose first answer was lost runs a second time. A
     * second tab under one nonce could seed the page of one with the id of the other, and the row's input is the one that tells them apart: a tab already in the
     * named window wearing the URL, committed or still pending.
     */
    for(const landsPending of [ true, false ]) {

      const world = makeOpenWorld();

      world.fixture.rerunsCreate = true;
      world.landsPending = landsPending;

      // eslint-disable-next-line no-await-in-loop -- Each way of reporting the URL is its own open.
      const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });
      const form = landsPending ? "a pending URL" : "a committed URL";

      assert.equal(world.fixture.creates.length, 1, "one create ran, for a tab reporting " + form);
      assert.equal(world.opened.length, 1, "so one tab landed");
      assert.equal(getCachedTabId(page), world.opened[0]?.id, "and the page is seeded with that tab's own id");
    }
  });

  test("falls back to a plain background page at debug when no window of PrismCast's own is open", async () => {

    const world = makeOpenWorld();

    world.window = undefined;

    const warnings = await captureWarnings(async () => {

      assert.equal(await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) }), world.createdPages[0], "the plainly created page comes back");
    });

    assert.deepEqual(world.createdOptions, [{ background: true }], "created behind whatever the window is showing");
    assert.equal(world.opened.length, 0, "no tab was produced to close");
    assert.equal(world.fixture.timeline.includes("waitForTarget"), false, "and no target was waited for");
    assert.equal(warnings.length, 0, "a degradation with nothing left to try is a debug matter");
  });

  test("closes the tab it never found a target for, finding it by the nonce its URL carries, and falls back", async (t) => {

    /* The one failure path holding no page at all: the target never arrived, so the tab is looked up among the browser's pages by its nonce. A tab left behind
     * here is one nothing registered, which means the staleness sweep never judges it and it sits in the window for the life of the browser.
     *
     * The wait ends at the bound the subject hands it and not a millisecond before, and the row proves that bound by spending it on the mock clock: the open
     * still holds a millisecond short of the bound and has ended once it passes. The open's ceiling and every bounded step run on the row's own TestClock, which
     * the row never advances, so the target wait's timer is the one the ticks can fire, and an open that ended at the last tick ended on that timer. The drain
     * after each tick lets a rejection the timer caused travel the open's abandon and fallback before the row reads it. An open the ticks did not end would outlive
     * this row, so the finally spends the ceiling on the way out.
     */
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const world = makeOpenWorld();
    const ceiling = new TestClock();

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const waiting = Promise.withResolvers<void>();

    world.targetAppears = false;
    world.onTargetWait = (): void => { waiting.resolve(); };

    const opening = openSharedWindowTab(world.browser, { clock: ceiling, deps: makeOpenDeps(world) });

    let ended = false;

    void opening.then(() => { ended = true; });

    try {

      await waiting.promise;

      t.mock.timers.tick(OPEN_TARGET_WAIT_MS - 1);
      await immediate();

      assert.equal(ended, false, "the open holds a millisecond short of the target wait's own bound");

      t.mock.timers.tick(1);
      await immediate();

      assert.equal(ended, true, "the open ended at the target wait's own bound, with the ceiling's clock never advanced");

      const page = await opening;

      assert.equal(world.opened.length, 1, "the open did produce a tab");
      assert.equal(world.opened[0]?.closed, true, "which was closed on the way out");
      assert.equal(world.fixture.timeline.includes("close:100"), true, "through the page the nonce scan found");
      assert.equal(page, world.createdPages[0], "and the caller receives a plainly created page instead");
    } finally {

      ceiling.advanceToNext();

      await opening;
    }
  });

  test("resolves the window again when the create finds the one it had gone, and opens on the second pass", async () => {

    /* The window can close between the moment it is resolved and the moment the create lands, which the create answers by naming the window it could not find.
     * That is evidence about the window rather than about the open, so the answer is to resolve again - and the resolve count is what tells a second resolve from
     * a bare retry against the same window.
     */
    const world = makeOpenWorld();

    world.openRejects = [true];

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    assert.equal(world.windowResolves, 2, "the window was resolved again rather than reused");
    assert.equal(page, world.opened[0]?.page, "and the second pass opened the tab");
    assert.equal(world.createdOptions.length, 0, "nothing was created the plain way");
  });

  test("closes a tab that landed in the wrong window, retries once, and gives the shared window up with a warning when the second lands wrong too", async () => {

    /* The window the create's answer names is the whole of what stands between an opened tab and a window other than the shared one, so a tab that landed
     * elsewhere is closed rather than handed over. A wrong window is evidence about the window, which earns exactly one more resolve; giving the guarantee up
     * after that is the one abandonment an operator wants to see, so it is the one reported above debug.
     */
    const world = makeOpenWorld();

    world.placements = [ false, false ];

    const warnings = await captureWarnings(async () => {

      assert.equal(await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) }), world.createdPages[0], "the plainly created page comes back");
    });

    assert.equal(world.opened.length, 2, "two opens, one per pass");
    assert.deepEqual(world.opened.map((tab) => tab.closed), [ true, true ], "and both tabs were closed rather than handed over");
    assert.equal(world.windowResolves, 2, "the window was resolved once per pass");
    assert.equal(warnings.length, 1, "the abandonment is reported once");
    assert.match(warnings[0]?.message ?? "", /Chrome chose the window for it/, "naming what happened in its place");
  });

  test("keeps the tab the second pass placed correctly, and reports nothing", async () => {

    // The other half of the retry: one wrong window is no reason to give the guarantee up, and a pass that lands right hands its tab over exactly as an uncontested
    // open would.
    const world = makeOpenWorld();

    world.placements = [ false, true ];

    const warnings = await captureWarnings(async () => {

      assert.equal(await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) }), world.opened[1]?.page, "the second pass's tab is what comes back");
    });

    assert.equal(world.opened[0]?.closed, true, "the tab that landed in the wrong window was closed");
    assert.equal(world.opened[1]?.closed, false, "the one that landed right was kept");
    assert.equal(world.fixture.tabs.find((tab) => tab.id === 7)?.active, true, "and the tab that had the selection has it still");
    assert.equal(warnings.length, 0, "nothing was abandoned, so nothing is reported");
  });

  test("falls back at debug when the capture extension cannot be reached at all", async () => {

    // Extension trouble must not become a new way for an establishment to fail: the caller needs a page, and a page created the plain way is still a page. The
    // lookup fails first, so nothing is resolved, opened, or reported.
    const world = makeOpenWorld();

    const warnings = await captureWarnings(async () => {

      const deps: SharedWindowTabDeps = {

        ...makeOpenDeps(world),
        getCaptureExtension: (): CaptureBrowser => { throw new Error("The capture extension is not loaded in this browser."); }
      };

      assert.equal(await openSharedWindowTab(world.browser, { deps }), world.createdPages[0], "the plainly created page comes back");
    });

    assert.equal(world.windowResolves, 0, "no window was resolved");
    assert.equal(world.fixture.timeline.length, 0, "and the extension was never spoken to");
    assert.equal(warnings.length, 0, "an unreachable extension degrades quietly");
  });

  test("stops at its ceiling and closes the tab it opened", async () => {

    const world = makeOpenWorld();
    const ceiling = new TestClock();

    world.targetHangs = true;

    const warnings = await captureWarnings(async () => {

      const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

      await settle();
      assert.equal((ceiling.nextDeadline ?? -1) - ceiling.now(), 150, "the ceiling is armed at the ceiling the caller named");

      ceiling.advance(150);

      assert.equal(await opening, world.createdPages[0], "the caller receives a plainly created page");
    });

    assert.equal(world.opened[0]?.closed, true, "the tab the lapsed open produced was closed rather than left in the window");
    assert.equal(warnings.length, 0, "a lapse degrades at debug like every other path with nothing left to try");
  });

  test("ends a create that never answers at the ceiling and falls back, and the reaper closes the tab that lands after", async () => {

    const world = makeOpenWorld();
    const ceiling = new TestClock();
    const evaluate = world.fixture.extension.evaluate.bind(world.fixture.extension);

    installStrayOpenTabReaper(world.browser);

    (world.fixture.extension as unknown as { evaluate: (signal: AbortSignal, target: unknown, arg?: unknown) => Promise<unknown> }).evaluate =
      async (signal: AbortSignal, target: unknown, arg?: unknown): Promise<unknown> => {

        if(!String(target).includes("chrome.tabs.create")) {

          return evaluate(signal, target as never, arg as never);
        }

        world.openUrls.push((arg as CreateProperties).url);

        const wedged = Promise.withResolvers<unknown>();

        signal.addEventListener("abort", () => { wedged.reject(signal.reason); }, { once: true });

        return wedged.promise;
      };

    const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

    await settle();

    ceiling.advance(150);

    assert.equal(await opening, world.createdPages[0], "the caller receives a plainly created page");

    const stray = makeRecordingPage(world, world.openUrls[0] ?? "");

    emitTarget(world, "targetcreated", { page: stray, url: stray.url() });
    await settleReaper();

    assert.equal(closesOf(world, stray), 1, "the tab Chrome landed after the wait ended was closed by the listener");
  });

  test("still closes a tab that landed in the wrong window when the stream that asked for it ends as the tab lands", async (t) => {

    // The open runs as no stream's work, so the stream that asked for the tab ending as the tab lands aborts none of the open's bounded calls: the close of the tab
    // that landed wrong goes out, and the open runs on to its next pass.
    const world = makeOpenWorld();
    const controller = new AbortController();
    const deps = makeOpenDeps(world);
    const land = world.fixture.onCreate!;

    world.fixture.onCreate = (properties: CreateProperties): { id?: number } => {

      const answer = land(properties);

      if(world.opened.length === 1) {

        controller.abort();
      }

      return answer;
    };

    registerAbortController("opening-stream", controller);
    t.after(() => { unregisterAbortController("opening-stream"); });

    world.placements = [ false, true ];

    const page = await runWithStreamContext({ streamId: "opening-stream" }, async () => openSharedWindowTab(world.browser, { deps }));

    assert.equal(controller.signal.aborted, true, "precondition: the stream that asked for the tab ended as the first tab landed");
    assert.equal(world.opened[0]?.closed, true, "the tab that landed in the wrong window was closed all the same");
    assert.equal(page, world.opened[1]?.page, "and the open ran on to its second pass and handed that tab over");
  });

  test("gives up a fallback create that never answers at its bound on the open's clock, and closes the page it hands back later", async () => {

    // A page the fallback creates after its bound gave up carries no open marker for the reaper and no registration for stale page cleanup, so the create's own
    // late cleanup is the one thing that closes it.
    const BOUND_MS = 15000;
    const clock = new TestClock();
    const world = makeOpenWorld();
    const creates: PromiseWithResolvers<Page>[] = [];

    world.window = undefined;
    (world.browser as unknown as { newPage: () => Promise<Page> }).newPage = async (): Promise<Page> => {

      const create = Promise.withResolvers<Page>();

      creates.push(create);

      return create.promise;
    };

    const opening = openSharedWindowTab(world.browser, { clock, deps: makeOpenDeps(world) });

    void opening.catch(() => { /* Read by the assertion below. */ });

    // An open with no window falls back, and the fallback that gives up at its bound is caught by the open, which falls back once more.
    for(let attempt = 0; attempt < 2; attempt++) {

      // eslint-disable-next-line no-await-in-loop -- Each fallback has to be waiting on its create before its bound is spent.
      await settle();
      clock.advance(BOUND_MS);
    }

    await assert.rejects(opening, (error: unknown) => {

      assert.ok(error instanceof Error);
      assert.equal(error.message, "Evaluate timed out after " + formatProseDuration(BOUND_MS) + ".");

      return true;
    }, "the open gives up the create at its bound");

    const late = creates.map((create) => {

      const page = makeRecordingPage(world, "about:blank");

      create.resolve(page);

      return page;
    });

    await settle();

    assert.equal(creates.length, 2, "precondition: each fallback asked for a page of its own");
    assert.deepEqual(late.map((page) => closesOf(world, page)), [ 1, 1 ], "and each page that landed afterward was closed once");
  });

  test("keeps the tab whose target event arrives while its create is still in flight", async () => {

    // Chrome can announce the tab before the create answers, so a pass is waiting for its tab from before it asks, and the reaper leaves a tab somebody waits for.
    const world = makeOpenWorld();
    const land = world.fixture.onCreate!;

    installStrayOpenTabReaper(world.browser);

    world.fixture.onCreate = (properties: CreateProperties): { id?: number } => {

      const answer = land(properties);
      const tab = world.opened.at(-1)!;

      emitTarget(world, "targetcreated", { page: tab.page, url: tab.url });

      return answer;
    };

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    await settleReaper();

    assert.equal(page, world.opened[0]?.page, "the tab comes back");
    assert.equal(closesOf(world, page), 0, "and the reaper left it alone");
  });

  test("leaves the id to the capture start when the create answers with none", async () => {

    const world = makeOpenWorld();

    world.answersNoId = true;

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    assert.equal(page, world.opened[0]?.page, "the tab still comes back");
    assert.equal(getCachedTabId(page), undefined, "with nothing cached for it");
  });
});

/* A marked URL no pass can ever have asked for. The module's counter is read pre-incremented, so its first serial is one and zero is never spent, which is what
 * makes a target wearing this one residue by construction rather than by the order the rows happen to run in.
 */
const UNCLAIMED_NONCE_URL = "about:blank#prismcast-open-0";

/* The reaper's rows. The open's own scan is one net and this listener is another, so what is asserted here is the boundary between them: which tabs the
 * listener takes, which it leaves for the open, and which it must never touch at all.
 */
describe("installStrayOpenTabReaper", () => {

  test("closes a tab that lands after the open lapsed and fell back, and leaves the page the fallback created alone", async () => {

    /* The residue this listener exists for. The evaluate that asked Chrome for the tab keeps running after the open's own wait has ended, so the tab can arrive
     * after the open scanned for one and handed its caller a page created the plain way. Nothing registered it, which is why nothing else would ever close it.
     */
    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    world.targetHangs = true;

    const ceiling = new TestClock();
    const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

    await settle();
    assert.equal((ceiling.nextDeadline ?? -1) - ceiling.now(), 150, "the open's ceiling is armed at the ceiling the caller named");

    ceiling.advance(150);

    const page = await opening;

    assert.equal(page, world.createdPages[0], "the caller received the page the fallback created");

    // The tab the create finally landed, which the open's own scan looked for and never saw.
    const stray = makeRecordingPage(world, world.openUrls[0] ?? "");

    emitTarget(world, "targetcreated", { page: stray, url: stray.url() });
    await settleReaper();

    assert.equal(closesOf(world, stray), 1, "the tab that landed after the open had given up was closed by the listener");
    assert.equal(closesOf(world, world.createdPages[0]!), 0, "and the page the open handed its caller was left alone");
  });

  test("leaves the tab a pass is still waiting for alone, and it is the abandon scan that closes it once the pass gives up", async () => {

    /* The tab a pass is waiting for is that pass's to claim, so the listener has to be able to tell it from residue. The waiting nonce is the whole of that
     * telling: while it is in the set the listener passes the tab by, and the moment the pass gives up the same tab becomes the abandon scan's.
     */
    const world = makeOpenWorld();

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const parked = Promise.withResolvers<void>();

    installStrayOpenTabReaper(world.browser);

    world.targetHangs = true;
    world.onTargetWait = (): void => { parked.resolve(); };

    const ceiling = new TestClock();
    const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

    await parked.promise;

    const tab = world.opened[0]!;

    emitTarget(world, "targetcreated", { page: tab.page, url: tab.url });
    await settleReaper();

    assert.equal(closesOf(world, tab.page), 0, "the tab the parked pass is waiting for was left where that pass could claim it");

    await settle();
    assert.equal((ceiling.nextDeadline ?? -1) - ceiling.now(), 150, "the open's ceiling is armed at the ceiling the caller named");

    ceiling.advance(150);

    await opening;

    assert.equal(closesOf(world, tab.page), 1, "and the abandon scan closed it exactly once the pass had lapsed");
  });

  test("closes a tab that landed after the abandon scan had already looked", async () => {

    /* The gap the ordering closes. The nonce leaves the waiting set before the scan runs, so a tab already in the window is what the scan finds and one that
     * arrives while it is looking is the listener's - and between the two there is nowhere for a tab to hide.
     */
    const world = makeOpenWorld();
    const landed: Page[] = [];

    installStrayOpenTabReaper(world.browser);

    world.targetHangs = true;

    // The scan has built its list by the time this runs, so a tab delivered here is one that list cannot contain.
    world.onPagesScan = (): void => {

      if(landed.length > 0) {

        return;
      }

      const late = makeRecordingPage(world, world.openUrls[0] ?? "");

      landed.push(late);
      emitTarget(world, "targetcreated", { page: late, url: late.url() });
    };

    const ceiling = new TestClock();
    const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

    await settle();
    assert.equal((ceiling.nextDeadline ?? -1) - ceiling.now(), 150, "the open's ceiling is armed at the ceiling the caller named");

    ceiling.advance(150);

    await opening;
    await settleReaper();

    assert.equal(landed.length, 1, "the scan ran once and the tab landed behind it");
    assert.equal(closesOf(world, landed[0]!), 1, "which leaves the listener as the only party that could have closed it, and it did");
  });

  test("never closes the page a pass claimed, whatever its URL still says while its caller holds it", async () => {

    /* A claimed page keeps the marked URL until its caller navigates it, so the URL alone reads exactly like residue. The claim is what tells them apart, and
     * it has to hold for as long as the caller holds the page.
     */
    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    emitTarget(world, "targetchanged", { page, url: world.openUrls[0] ?? "" });
    await settleReaper();

    assert.equal(page, world.opened[0]?.page, "the pass claimed its tab and handed it over");
    assert.equal(closesOf(world, page), 0, "and the event after it did not close the page its caller is holding");
  });

  test("ignores targets that are not pages and pages that carry no marker, and registers one listener per event", async () => {

    /* The judgment is a synchronous read of the target's own type and URL, which is what keeps the events that have nothing to do with an open - nearly all of
     * them - down to a type check and a prefix test. Each half is asserted against a target the other half would let through.
     */
    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    const marked = makeRecordingPage(world, UNCLAIMED_NONCE_URL);
    const unmarked = makeRecordingPage(world, "https://example.test/");

    emitTarget(world, "targetcreated", { page: marked, type: "browser", url: UNCLAIMED_NONCE_URL });
    emitTarget(world, "targetcreated", { page: unmarked, url: unmarked.url() });
    await settleReaper();

    assert.equal(closesOf(world, marked), 0, "a target that is not a page is not a tab, whatever its URL says");
    assert.equal(closesOf(world, unmarked), 0, "and a page that carries no open marker is somebody else's");
    assert.equal(world.emitter.listenerCount("targetcreated"), 1, "one install registers one creation listener");
    assert.equal(world.emitter.listenerCount("targetchanged"), 1, "and one change listener");
  });

  test("absorbs a close that rejects rather than letting it escape as an unhandled rejection", async (t) => {

    /* A stray tab the browser has already dropped rejects the close, and there is nothing anyone would do about that - so the whole chain ends at debug.
     * Without the catch this row surfaces as an unhandled rejection rather than as a clean pass.
     */
    const world = makeOpenWorld();
    const escaped: unknown[] = [];
    const onRejection = (reason: unknown): void => { escaped.push(reason); };

    installStrayOpenTabReaper(world.browser);
    process.on("unhandledRejection", onRejection);
    t.after(() => process.off("unhandledRejection", onRejection));

    const stray = makeRecordingPage(world, UNCLAIMED_NONCE_URL, true);

    emitTarget(world, "targetcreated", { page: stray, url: stray.url() });
    await settleReaper();

    assert.equal(closesOf(world, stray), 1, "the close was attempted");
    assert.deepEqual(escaped, [], "and its rejection never escaped the listener");
  });

  test("keeps the tab the second pass is waiting for when its target event arrives mid-wait", async () => {

    /* Each pass waits under a marker of its own, so the retry's tab is protected exactly as the first pass's was. A listener that only ever knew about the pass
     * that opened first would close the very tab the open is about to hand its caller.
     */
    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    world.placements = [ false, true ];

    let waits = 0;

    world.onTargetWait = (): void => {

      waits++;

      if(waits !== 2) {

        return;
      }

      const tab = world.opened[1]!;

      emitTarget(world, "targetcreated", { page: tab.page, url: tab.url });
    };

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    await settleReaper();

    assert.equal(page, world.opened[1]?.page, "the second pass's tab is what comes back");
    assert.equal(closesOf(world, world.opened[1]!.page), 0, "the tab that pass was waiting for was left alone");
    assert.equal(world.opened[0]?.closed, true, "and the one that landed in the wrong window was closed by the open itself");
  });

  test("closes a tab created at about:blank once the change that gives it the marker arrives", async () => {

    /* A target can take its URL on a change after its creation, so a listener reading only the creation might never see the marker at all, and the tab it names
     * would sit there for the life of the browser.
     */
    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    world.targetHangs = true;

    const ceiling = new TestClock();
    const opening = openSharedWindowTab(world.browser, { ceilingMs: 150, clock: ceiling, deps: makeOpenDeps(world) });

    await settle();
    assert.equal((ceiling.nextDeadline ?? -1) - ceiling.now(), 150, "the open's ceiling is armed at the ceiling the caller named");

    ceiling.advance(150);

    await opening;

    const stray = makeRecordingPage(world, world.openUrls[0] ?? "");

    emitTarget(world, "targetcreated", { page: stray, url: "about:blank" });
    await settleReaper();

    assert.equal(closesOf(world, stray), 0, "the creation carries no marker to judge the tab by");

    emitTarget(world, "targetchanged", { page: stray, url: stray.url() });
    await settleReaper();

    assert.equal(closesOf(world, stray), 1, "and the change that gives it one is what the listener closes on");
  });

  test("reaps the tab a failed pass left behind and never lets the pass that follows claim it", async () => {

    /* Chrome can run an open after the evaluate that asked for it has already failed, so one pass can leave a tab on its way while the next opens another. Two
     * markers are what keep them apart: the abandoned one is the listener's, and the target wait matches only the marker of the pass doing the waiting.
     */
    const world = makeOpenWorld();

    installStrayOpenTabReaper(world.browser);

    world.openRejects = [ true, false ];

    let waits = 0;

    // The first pass's evaluate threw without landing a tab, so the only target wait in this open is the second pass's.
    world.onTargetWait = (): void => {

      waits++;

      if(waits !== 1) {

        return;
      }

      const stale = landOpenedTab(world, world.openUrls[0] ?? "");

      emitTarget(world, "targetcreated", { page: stale.page, url: stale.url });
    };

    const page = await openSharedWindowTab(world.browser, { deps: makeOpenDeps(world) });

    await settleReaper();

    const stale = world.opened.find((tab) => tab.url === world.openUrls[0]);

    assert.equal(world.openUrls.length, 2, "each pass asked Chrome for a URL of its own");
    assert.notEqual(world.openUrls[0], world.openUrls[1], "and the two markers are different");
    assert.equal(page, world.opened.find((tab) => tab.url === world.openUrls[1])?.page, "the tab the second pass opened is what comes back");
    assert.equal(closesOf(world, stale!.page), 1, "and the tab the failed pass left behind was closed by the listener rather than claimed by the pass after it");
  });
});

/**
 * Runs a body with the lifecycle debug category on and every emitted log entry captured, and hands back the debug messages among them.
 * @param body - The work to run under capture.
 * @returns The debug-level messages emitted while the body ran.
 */
async function captureLifecycleLines(body: () => Promise<void>): Promise<string[]> {

  const captured: LogEntry[] = [];
  const unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });

  initDebugFilter("browser:lifecycle");

  try {

    await body();
  } finally {

    initDebugFilter("");
    unsubscribe();
  }

  return captured.filter((entry) => entry.level === "debug").map((entry) => entry.message);
}

/* The window primitives' rows. Every read and every command is the extension's, by the window's own id, so what is asserted here is which window each command
 * names, what each read reports, and the confirmation a restore waits on. Which state the window should be in is decided in windowSync.ts and asserted there.
 */
describe("the window primitives", () => {

  test("reads every window with the state Chrome reports and the ids of the tabs it holds, in one call", async () => {

    // A tab sits wherever the extension lists it, so a page Puppeteer has stopped listing is still counted in the window that holds it.
    const fixture = makeFixture();

    fixture.tabs.push({ active: true, id: 9, url: "https://example.test/elsewhere", windowId: 2 });

    assert.deepEqual(await readWindows(fixture.extension, new AbortController().signal), [ { id: 1, state: "minimized", tabs: [ 7, 42 ] },
      { id: 2, state: "normal", tabs: [9] } ], "each window with its state and its tabs");
    assert.deepEqual(fixture.timeline, ["windows:read"], "read in one call");
  });

  test("with lifecycle debugging off, settles on the clock, minimizes the window its id names and reads no state back", async () => {

    // The read-back's line is its only reader, so with the category off a read here would cost latency on every pass and tell nobody anything.
    const fixture = makeFixture();
    const clock = new TestClock();

    fixture.windows = [ { id: 1, state: "normal" }, { id: 2, state: "normal" } ];

    const running = minimizeWindow(fixture.extension, 1, new AbortController().signal, clock);

    await drainClock(clock);
    await running;

    assert.deepEqual(clock.requested, [100], "the settle ahead of the command runs on the clock the call was handed, and nothing waits after it");
    assert.deepEqual(fixture.timeline, ["windows:update:1:minimized"], "the minimize names the window by its id, and no state is read back");
    assert.equal(fixture.windows.find((window) => window.id === 2)?.state, "normal", "and the other window is left as it was");
  });

  test("with lifecycle debugging on, reads the state back until Chrome reports minimized and logs it with the time it took", async () => {

    // macOS acknowledges the command while the window manager is still working, so the first read can still report the window normal.
    const fixture = makeFixture();
    const clock = new TestClock();

    fixture.windowStates.set(1, [ "normal", "minimized" ]);

    const lines = await captureLifecycleLines(async () => {

      const running = minimizeWindow(fixture.extension, 1, new AbortController().signal, clock);

      await drainClock(clock);
      await running;
    });

    assert.deepEqual(fixture.timeline, [ "windows:update:1:minimized", "windows:read", "windows:read" ], "the command precedes its read-back, read until minimized");
    assert.deepEqual(lines, ["The window reported minimized " + String(WINDOW_STATE_POLL_MS) + "ms after the minimize was sent (2 reads)."],
      "one debug line names the state read and the time it took");
  });

  test("with lifecycle debugging on, gives the read-back up at the ceiling and logs the state the window still reports", async () => {

    // A window that never reports minimized - a fullscreen one, or one on a display with no window manager - ends the read-back at the restore's own ceiling.
    const fixture = makeFixture();
    const clock = new TestClock();

    fixture.windowStates.set(1, ["normal"]);

    const lines = await captureLifecycleLines(async () => {

      const running = minimizeWindow(fixture.extension, 1, new AbortController().signal, clock);

      await drainClock(clock);
      await running;
    });

    const reads = fixture.timeline.filter((step) => step === "windows:read").length;

    assert.equal(reads, Math.floor(WINDOW_RESTORE_CEILING_MS / WINDOW_STATE_POLL_MS) + 1, "the ceiling affords one read plus one per cadence");
    assert.deepEqual(lines, ["The window reported normal " + String(WINDOW_RESTORE_CEILING_MS) + "ms after the minimize was sent (" + String(reads) + " reads)."],
      "one debug line names the state the window still reports at the ceiling");
  });

  test("restores the window its id names and returns after one read when the window already reports normal", async () => {

    /* The confirmation is what makes the restore a state rather than a command, and this is the price it charges on the common path: one read, no sleep. A cadence
     * sleep scheduled ahead of the first read would show up here as a recorded duration.
     */
    const fixture = makeFixture();
    const clock = new TestClock();

    await unminimizeWindow(fixture.extension, 1, new AbortController().signal, clock);

    assert.deepEqual(fixture.timeline, [ "windows:update:1:normal", "windows:read" ], "one restore of the named window and exactly one state read");
    assert.deepEqual(clock.requested, [], "no cadence sleep is paid when the first read already confirms");
  });

  test("polls the window state until Chrome reports normal", async () => {

    // macOS acknowledges the command while the window manager is still working, so the state reads back minimized for a while. The restore is confirmed by asking
    // again on the cadence, and the command is issued once regardless of how many reads the confirmation takes.
    const fixture = makeFixture();
    const clock = new TestClock();

    fixture.windowStates.set(1, [ "minimized", "minimized", "normal" ]);

    const running = unminimizeWindow(fixture.extension, 1, new AbortController().signal, clock);

    await settle();
    assert.equal(clock.pending, 1, "the first read did not confirm, so its cadence is parked on the clock");

    await advanceThroughSchedule(clock, [ WINDOW_STATE_POLL_MS, WINDOW_STATE_POLL_MS ]);
    await running;

    assert.deepEqual(fixture.timeline, [ "windows:update:1:normal", "windows:read", "windows:read", "windows:read" ],
      "the restore is commanded once, ahead of the reads that confirm it");
    assert.deepEqual(clock.requested, [ WINDOW_STATE_POLL_MS, WINDOW_STATE_POLL_MS ], "one cadence sleep between each pair of reads");
  });

  test("stops at the ceiling and warns, leaving the window in its reported state", async () => {

    /* A window that never reports itself restored must not hold capture hostage. The ceiling ends the confirmation, the warning names the state Chrome is
     * actually reporting, and the call returns so the caller proceeds. The read count is derived from the exported constants rather than restated, so the
     * row keeps stating the relationship if one moves.
     */
    const fixture = makeFixture();
    const clock = new TestClock();

    fixture.windowStates.set(1, ["minimized"]);

    const warnings = await captureWarnings(async () => {

      const running = unminimizeWindow(fixture.extension, 1, new AbortController().signal, clock);

      await settle();
      assert.equal(clock.pending, 1, "the first read did not confirm, so its cadence is parked on the clock");

      await drainClock(clock);
      await running;
    });

    assert.equal(clock.now(), WINDOW_RESTORE_CEILING_MS, "virtual time advanced by exactly the cadences the ceiling afforded");
    assert.equal(fixture.timeline.filter((step) => step === "windows:read").length, Math.floor(WINDOW_RESTORE_CEILING_MS / WINDOW_STATE_POLL_MS) + 1,
      "the ceiling affords one read plus one per cadence");
    assert.equal(warnings.length, 1, "exactly one warning");
    assert.match(warnings[0]?.message ?? "", /did not report a completed restore within 2 seconds/, "the warning names the restore and its bound");
    assert.match(warnings[0]?.message ?? "", /minimized/, "the warning carries the state Chrome is reporting");
  });

  test("rejects a command to a window the extension does not list, with the extension's own error, and moves no other window", async () => {

    // A shared window that closed refuses the command, which ends the window pass that issued it, and the window the user opened beside it is never touched.
    const fixture = makeFixture();
    const clock = new TestClock();
    const running = minimizeWindow(fixture.extension, 5, new AbortController().signal, clock);

    void running.catch(() => { /* Read by the assertion below. */ });

    await drainClock(clock);

    await assert.rejects(running, /No window with id: 5\./, "the refusal is the extension's");
    assert.deepEqual(fixture.windows.map((window) => window.state), [ "minimized", "normal" ], "and every window keeps its state");
  });
});
