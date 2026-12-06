/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginMode.test.ts: Unit tests for the login mode state machine in loginMode.ts. The module owns its lifecycle exports plus two injection setters (setLoginDeps for
 * the browser-side dependencies, setLoginModeEndObserver for the composition root's login-end observer). Login mode is module-level singleton state, so each test
 * resets the slot via clearLoginState() and re-installs fresh accessors before running. Both window-presentation calls travel through the injected
 * syncWindowVisibility accessor rather than CDP, so the happy path runs with no real browser, target, or CDP session involved, and the fake accessor is where the
 * order of the transition to the active state against the sync is observed.
 */

import type { Browser, Page } from "puppeteer-core";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "../page/navigation.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginState, endLoginMode, getLoginPage, getLoginStatus, isLoginModeActive, isLoginOnScreen, setLoginDeps, setLoginModeEndObserver,
  startLoginMode } from "./loginMode.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import assert from "node:assert/strict";
import { formatProseDuration } from "../../utils/index.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { subscribeToLogs } from "../../utils/logging/logEmitter.ts";

// The answer of a start whose claim was withdrawn before its tab finished opening. Stated here because the constant is module-private in loginMode.ts.
const WITHDRAWN = "The login page closed before it finished opening. Try logging in again.";

/* A gate holds one stubbed call until the row settles it. reached resolves when the call arrives, so a row lands its end, clear or second start inside that call
 * rather than counting microtask turns, and settled is the held call's own answer, which the row resolves or rejects.
 */
interface Gate<T> {

  readonly reached: PromiseWithResolvers<undefined>;
  readonly settled: PromiseWithResolvers<T>;
}

function makeGate<T>(): Gate<T> {

  return { reached: Promise.withResolvers<undefined>(), settled: Promise.withResolvers<T>() };
}

/* PageStub is the minimal Page surface that startLoginMode and endLoginMode read. We capture the close listeners installed by startLoginMode in onCloseHandlers
 * so tests can dispatch a synthetic "close" event the same way Puppeteer would, without spinning up a real browser. Every page operation the start path issues
 * also appends its name to ops, so a row that cares about the order of those operations has it recorded, and each load records the URL and options it was issued
 * with in loads, so a row can read what the tab was asked to load rather than only that it loaded. Every event a listener is registered for lands in listenedFor,
 * so a row can read which document event the load waits on.
 */
interface PageStub {

  close: () => Promise<void>;
  closeCalls: number;
  closeShouldThrow: boolean;
  goto: (url: string, options?: unknown) => Promise<void>;
  isClosed: () => boolean;
  isClosedReturn: boolean;
  listenedFor: string[];
  loads: { options?: unknown; url: string }[];
  off: (event: string, handler: () => void) => void;
  on: (event: string, handler: () => void) => void;
  onCloseHandlers: (() => void)[];
  ops: string[];
}

/* makePageStub returns a PageStub that satisfies the Page surface loginMode.ts touches. close() bumps a counter so tests can assert on close-once semantics, and an
 * optional throw flag exercises the catch branch in endLoginMode that swallows close errors. The cast through unknown bypasses Puppeteer's broad Page type while
 * still letting tests pass the stub through the production signature.
 *
 * A load gate holds the tab's goto() until the row releases it, so a row can land an end or a clear while a start loads. A stub carrying one closes the way a
 * real tab does: it reads closed from then on, and with closeRejectsLoad set the close rejects the held load, as a closed tab's load rejects in Chrome. Without
 * it the load resolves only when the row releases it, the way a load can settle after the withdrawal that closed its tab.
 */
function makePageStub(overrides: Partial<{ closeRejectsLoad: boolean; closeShouldThrow: boolean; isClosedReturn: boolean; loadGate: Gate<undefined> }> = {}): PageStub {

  const listenedFor: string[] = [];
  const loads: { options?: unknown; url: string }[] = [];
  const onCloseHandlers: (() => void)[] = [];
  const ops: string[] = [];

  const stub: PageStub = {

    close: async function(): Promise<void> {

      this.closeCalls++;

      if(overrides.loadGate) {

        this.isClosedReturn = true;

        if(overrides.closeRejectsLoad) {

          overrides.loadGate.settled.reject(new Error("synthetic load failure: the tab closed"));
        }
      }

      if(this.closeShouldThrow) {

        throw new Error("synthetic close failure");
      }
    },
    closeCalls: 0,
    closeShouldThrow: overrides.closeShouldThrow ?? false,
    goto: async (url: string, options?: unknown): Promise<void> => {

      ops.push("goto");
      loads.push({ options, url });

      if(overrides.loadGate) {

        overrides.loadGate.reached.resolve(undefined);

        await overrides.loadGate.settled.promise;
      }
    },
    isClosed: function(): boolean {

      return this.isClosedReturn;
    },
    isClosedReturn: overrides.isClosedReturn ?? false,
    listenedFor,
    loads,

    // The load's page wait takes its close handler back off as it ends, as an event emitter removes a listener, so the handlers left are the ones still listening.
    off: (event: string, handler: () => void): void => {

      const index = onCloseHandlers.indexOf(handler);

      if((event === "close") && (index >= 0)) {

        onCloseHandlers.splice(index, 1);
      }
    },
    on: (event: string, handler: () => void): void => {

      listenedFor.push(event);

      if(event === "close") {

        onCloseHandlers.push(handler);
      }
    },
    onCloseHandlers,
    ops
  };

  return stub;
}

/* makeBrowserStub returns a minimal Browser whose newPage() yields the supplied PageStub. The connected flag is configurable so tests can exercise the not-connected
 * early-exit branch in startLoginMode. The cast through unknown bypasses Puppeteer's wide Browser interface.
 *
 * A tab gate holds the first newPage() call until the row settles it, handing over the page the row resolves it with or failing with the error it rejects with,
 * so a row can land an end, a clear or a second start while a start waits for its tab; every later call answers at once. The stub counts its newPage() calls,
 * which newPageCalls() reads.
 */
function makeBrowserStub(options: { connected?: boolean; newPageError?: Error; pageStub?: PageStub; tabGate?: Gate<PageStub> } = {}): Browser {

  const connected = options.connected ?? true;

  return {

    connected,
    newPage: async function(this: { newPageCalls: number }): Promise<Page> {

      this.newPageCalls++;

      if(options.newPageError) {

        throw options.newPageError;
      }

      if(options.tabGate && (this.newPageCalls === 1)) {

        options.tabGate.reached.resolve(undefined);

        return await options.tabGate.settled.promise as unknown as Page;
      }

      return options.pageStub as unknown as Page;
    },
    newPageCalls: 0
  } as unknown as Browser;
}

// Reads how many tabs a stub browser has been asked for.
function newPageCalls(browser: Browser): number {

  return (browser as unknown as { newPageCalls: number }).newPageCalls;
}

/* installLoginDeps installs a minimal login dependency set and returns the record of window-sync calls and idle-relaunch requests a caller reads to verify them.
 * The browser reference is captured in a closure so tests can flip its connected flag mid-test by mutating the returned object. A row that drives login's timing
 * passes a clock; the rest pass none and run on the system clock the port defaults to. The relaunch request is counted because the end of a session asks for
 * the idle relaunch of a browser marked unable to start captures, which the session held off, beside the relaunch the mark's other triggers ask for.
 *
 * The fake reads the module's live login state at the instant it is invoked and appends it to loginStateAtSync. That is what lets a test tell "state assigned,
 * then sync" apart from the reverse ordering: a bare call counter is identical under both, whereas the recorded flag is true under one and false under the other.
 *
 * A sync gate holds the first sync, the start's own, until the row releases it, so a row can land an end or a clear while the start syncs. It holds that call
 * only, because an end landing inside the start's sync makes a sync of its own, which has to answer rather than wait on the same gate.
 */
function installLoginDeps(browser: Nullable<Browser>, clock?: Clock,
  syncGate?: Gate<undefined>): { loginStateAtSync: boolean[]; relaunchCalls: number; syncCalls: number } {

  const counters: { loginStateAtSync: boolean[]; relaunchCalls: number; syncCalls: number } = { loginStateAtSync: [], relaunchCalls: 0, syncCalls: 0 };
  let syncHeld = false;

  setLoginDeps({

    clock,
    getBrowserInstance: (): Nullable<Browser> => browser,
    openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
    prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
    restartBrowserIfImpairedAndIdle: async (): Promise<void> => {

      counters.relaunchCalls++;
    },
    syncWindowVisibility: async (): Promise<void> => {

      counters.syncCalls++;
      counters.loginStateAtSync.push(isLoginModeActive());

      if(syncGate && !syncHeld) {

        syncHeld = true;
        syncGate.reached.resolve(undefined);

        await syncGate.settled.promise;
      }
    }
  });

  return counters;
}

describe("isLoginModeActive", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("returns false on a fresh module (no login has started)", () => {

    assert.equal(isLoginModeActive(), false, "default state is inactive");
  });

  test("returns true after startLoginMode succeeds", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    const result = await startLoginMode("https://example.test/login");

    assert.equal(result.success, true, "startLoginMode reported success");
    assert.equal(isLoginModeActive(), true, "active flag reflects the active session");
  });

  test("returns false after endLoginMode resolves", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/login");
    await endLoginMode();

    assert.equal(isLoginModeActive(), false, "ended session reverts the flag");
  });
});

describe("getLoginStatus", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("returns inactive status with null url and startTime when no login is in progress", () => {

    assert.deepEqual(getLoginStatus(), { active: false, startTime: null, url: null }, "default status snapshot");
  });

  test("reports the URL and a populated startTime once login has started", async () => {

    // The start instant comes from the injected clock, so the row states the epoch it seeded rather than mocking the global Date.
    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }), new TestClock(1700000000000));

    await startLoginMode("https://example.test/x");

    const status = getLoginStatus();

    assert.equal(status.active, true, "active");
    assert.equal(status.url, "https://example.test/x", "stored URL surfaces");
    assert.equal(status.startTime, 1700000000000, "startTime captured from the injected clock");
  });

  test("clears all status fields after endLoginMode", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");
    await endLoginMode();

    assert.deepEqual(getLoginStatus(), { active: false, startTime: null, url: null }, "status fully reset after end");
  });
});

describe("getLoginPage", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("returns null when login mode is not active (even if a stale page reference is present internally)", () => {

    // The function gates on the active flag - if login has not started, it returns null regardless of any internal state. Locks the contract that callers do not
    // need to check active themselves before calling getLoginPage.
    assert.equal(getLoginPage(), null, "inactive -> null");
  });

  test("returns the active login page after startLoginMode resolves", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    assert.equal(getLoginPage(), pageStub as unknown as Page, "returned page is the one created by newPage");
  });

  test("returns null after endLoginMode regardless of whether the page reference still exists", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");
    await endLoginMode();

    assert.equal(getLoginPage(), null, "ended session returns null");
  });
});

describe("startLoginMode", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("returns a success result and records URL plus active state on the happy path", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    const result = await startLoginMode("https://example.test/login");

    assert.deepEqual(result, { success: true }, "happy path returns the documented success shape");
    assert.equal(getLoginStatus().active, true, "active flag set");
    assert.equal(getLoginStatus().url, "https://example.test/login", "URL stored");
  });

  test("opens the login's tab through its dependency set's open, creating no page on the browser itself", async () => {

    // The open lands the tab in PrismCast's window as its selected tab, so a page created on the browser directly would land wherever Chrome's rule puts it.
    const pageStub = makePageStub();
    const browser = makeBrowserStub({ pageStub });
    const opened: Browser[] = [];

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => browser,
      openLoginPage: async (target: Browser): Promise<Page> => {

        opened.push(target);

        return pageStub as unknown as Page;
      },
      prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch in this row. */ },
      syncWindowVisibility: async (): Promise<void> => { /* The window is not this row's subject. */ }
    });

    assert.deepEqual(await startLoginMode("https://example.test/login"), { success: true }, "the login starts");
    assert.deepEqual(opened, [browser], "the open was asked once, for the browser login reads");
    assert.equal(newPageCalls(browser), 0, "and no page was created on the browser directly");
    assert.equal(getLoginPage(), pageStub as unknown as Page, "the opened page is the login's page");
  });

  test("sets the login-state fields before asking for the window, so the policy sees the session as active", async () => {

    /* The window-visibility policy reads isLoginModeActive(). If the sync fired before the transition to the active state, the policy would read no reason to be on
     * screen and could minimize the window under the user who is about to authenticate in it. The fake accessor records isLoginModeActive() at invocation, so this
     * assertion fails if the transition moves below the sync call rather than merely counting that both happened.
     */
    const pageStub = makePageStub();
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/login");

    assert.equal(counters.syncCalls, 1, "the start path asks for the window exactly once");
    assert.deepEqual(counters.loginStateAtSync, [true], "login mode was already active when the sync fired");
  });

  test("asks for no relaunch when a session starts", async () => {

    // A relaunch at a session's start would close the tab the user is about to work in.
    const pageStub = makePageStub();
    const relaunches: string[] = [];

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => makeBrowserStub({ pageStub }),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => {

        relaunches.push("relaunch");
      },
      syncWindowVisibility: async (): Promise<void> => { /* The window pass is not what this row reads. */ }
    });

    await startLoginMode("https://example.test/login");

    assert.deepEqual(relaunches, [], "a session's start asks for no relaunch");
  });

  test("prepares the tab with its page and URL before the tab loads, then loads it once at the login URL", async () => {

    /* A preparer's installs have to be registered before the document that needs them exists, so the tab's own operation record has to read the preparation
     * ahead of the load. The load's arguments are read too, because preparing the tab must leave what it loads, and how it waits, exactly as they were: the
     * shared load issues the goto with Puppeteer's own timer just past the load's default ceiling and ends at the main frame's DOMContentLoaded, which it
     * listens for on the page.
     */
    const pageStub = makePageStub();
    const prepared: { page: Page; url: string }[] = [];

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => makeBrowserStub({ pageStub }),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (page: Page, url: string): Promise<void> => {

        prepared.push({ page, url });
        pageStub.ops.push("prepare");
      },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Not measured here. */ }
    });

    await startLoginMode("https://example.test/login");

    assert.equal(prepared.length, 1, "the tab is prepared once");
    assert.equal(prepared[0]?.page, pageStub as unknown as Page, "the preparer received the login tab");
    assert.equal(prepared[0].url, "https://example.test/login", "and the URL the tab is about to load");
    assert.deepEqual(pageStub.ops, [ "prepare", "goto" ], "the preparation precedes the load");
    assert.deepEqual(pageStub.loads, [{ options: { timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS }, url: "https://example.test/login" }],
      "and the tab still loads once, at the login URL, through the shared load");
    assert.ok(pageStub.listenedFor.includes("domcontentloaded"), "which waits for the page's DOMContentLoaded");
  });

  test("holds a login tab still loading past the navigation timeout, giving up at the shared load's default ceiling", async (t) => {

    /* The login tab loads through the shared load under its default ceiling, so a tab still loading holds the start past the navigation timeout. The row sets
     * the stall window past that ceiling, so the ceiling alone ends the load, and the start fails with the give-up.
     */
    const videoTimeout = CONFIG.streaming.videoTimeout;

    CONFIG.streaming.videoTimeout = DOCUMENT_LOAD_CEILING_MS * 2;
    t.after(() => { CONFIG.streaming.videoTimeout = videoTimeout; });
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const loadGate = makeGate<undefined>();
    let outcome: unknown = "pending";

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub({ loadGate }) }));

    void startLoginMode("https://example.test/login").then((value) => { outcome = value; });

    await loadGate.reached.promise;
    t.mock.timers.tick(DOCUMENT_LOAD_CEILING_MS - 1);
    await immediate();

    assert.equal(outcome, "pending", "the tab still loading holds the start past the navigation timeout");

    t.mock.timers.tick(1);
    await immediate();

    assert.deepEqual(outcome, { error: "The wait for the page at https://example.test/login to load reached its " +
      formatProseDuration(DOCUMENT_LOAD_CEILING_MS, { beforeNoun: true }) + " limit; the page showed no activity", success: false },
    "and the start fails with the give-up at the default ceiling");
  });

  test("returns failure when login mode is already active (refuses to start a second session)", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/first");

    const second = await startLoginMode("https://example.test/second");

    assert.equal(second.success, false, "second start returns failure");
    assert.equal(second.error, "Login is already in progress.", "diagnostic reason surfaces");
    assert.equal(getLoginStatus().url, "https://example.test/first", "URL of the first session is preserved");
  });

  test("returns failure when no browser accessors have been installed (browser unavailable)", async () => {

    const relaunches: string[] = [];

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => null,
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No browser, so no tab is ever prepared. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => {

        relaunches.push("relaunch");
      },
      syncWindowVisibility: async (): Promise<void> => Promise.resolve()
    });

    const result = await startLoginMode("https://example.test/x");

    assert.equal(result.success, false, "no browser -> failure");
    assert.equal(result.error, "Chrome is not connected.", "diagnostic reason surfaces");
    assert.equal(isLoginModeActive(), false, "no state was committed");
    assert.deepEqual(relaunches, [], "and a failed start asks for no relaunch");
  });

  test("returns failure when the browser is disconnected", async () => {

    installLoginDeps(makeBrowserStub({ connected: false }));

    const result = await startLoginMode("https://example.test/x");

    assert.equal(result.success, false, "disconnected browser -> failure");
    assert.equal(result.error, "Chrome is not connected.", "same diagnostic regardless of null vs disconnected");
  });

  test("returns failure with the formatted error when newPage rejects", async () => {

    // Negative test: if browser.newPage() rejects, the catch branch surfaces the formatted error and resets state. The page reference must not leak.
    const failure = new Error("synthetic newPage rejection");

    installLoginDeps(makeBrowserStub({ newPageError: failure }));

    const result = await startLoginMode("https://example.test/x");

    assert.equal(result.success, false, "newPage failure -> failure result");
    assert.match(result.error ?? "", /synthetic newPage rejection/, "error message preserved verbatim");
    assert.equal(isLoginModeActive(), false, "no partial state committed");
  });

  test("registers a close listener that triggers endLoginMode when the user closes the tab", async () => {

    // The close handler is fire-and-forget (void endLoginMode()). We capture the registered handler, invoke it, then poll for the active flag to clear since the
    // promise it kicks off resolves on the microtask queue.
    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    assert.equal(pageStub.onCloseHandlers.length, 1, "exactly one close handler registered");

    pageStub.onCloseHandlers[0]?.();

    // Drain the microtask queue so the void endLoginMode() promise can settle. We yield three times: endLoginMode's await chain has two stages (page close +
    // minimize), and a third yield gives margin so the trailing continuation lands before we assert. expectAt-style polling would be heavier than necessary here
    // since the test runs in-process with no real timers.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    assert.equal(isLoginModeActive(), false, "close handler ran endLoginMode and cleared active state");
  });

  test("a superseded session's close listener cannot end the session that replaced it", async () => {

    /* Session A's close listener outlives session A: clearLoginState drops the module's reference to A's page but nothing detaches the listener from it, so a
     * later close of A's tab still fires. The handler must recognize that the page it was registered for is not the one the module now holds and do nothing.
     * Ending session B here would close a login the user is still working through, and the login-end observer firing would tell the composition root that a
     * session it never saw begin had finished.
     */
    const observed: string[] = [];
    const pageA = makePageStub();

    // The observer is installed here rather than in a hook because this describe has none; the finally below restores a no-op the way the observer suite's own
    // afterEach does, so this closure cannot receive notifications from later tests.
    setLoginModeEndObserver(({ url }) => {

      observed.push(url);
    });

    try {

      installLoginDeps(makeBrowserStub({ pageStub: pageA }));

      await startLoginMode("https://example.test/session-a");

      assert.equal(pageA.onCloseHandlers.length, 1, "session A registered exactly one close handler");

      // Drop session A the way a browser crash does, then open session B against a different page.
      clearLoginState();

      const pageB = makePageStub();

      installLoginDeps(makeBrowserStub({ pageStub: pageB }));

      await startLoginMode("https://example.test/session-b");

      assert.equal(isLoginModeActive(), true, "session B is the active session");

      // Fire session A's orphaned listener and drain the microtask queue, so a wrongly-accepted endLoginMode would have completed by the time we assert.
      pageA.onCloseHandlers[0]?.();

      await Promise.resolve();
      await Promise.resolve();
      await Promise.resolve();

      assert.equal(isLoginModeActive(), true, "session B survives the superseded session's close event");
      assert.equal(getLoginPage(), pageB as unknown as Page, "session B's page remains the module's login page");
      assert.deepEqual(observed, [], "the login-end observer stays silent - the composition root is never told a session ended");
    } finally {

      setLoginModeEndObserver(() => { /* No-op between tests. */ });
    }
  });
});

describe("endLoginMode", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("is a no-op when login mode is not active (repeat-safe)", async () => {

    // Negative test: callers may invoke endLoginMode unconditionally during cleanup. The function must tolerate that without throwing or running browser
    // operations against an inactive session.
    const counters = installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    await endLoginMode();

    assert.equal(counters.syncCalls, 0, "no window sync when nothing was active");
  });

  test("closes the login page and settles the window against the policy when an active session exists", async () => {

    const pageStub = makePageStub();
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    // The start path syncs too; these tests are about the end path, so the record starts fresh here.
    counters.syncCalls = 0;

    await endLoginMode();

    assert.equal(pageStub.closeCalls, 1, "page.close called exactly once");
    assert.equal(counters.syncCalls, 1, "the window was settled after the session ended");
  });

  test("skips closing the page when isClosed reports true (avoids redundant close)", async () => {

    const pageStub = makePageStub();
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    counters.syncCalls = 0;
    pageStub.isClosedReturn = true;

    await endLoginMode();

    assert.equal(pageStub.closeCalls, 0, "page.close NOT called on an already-closed page");
    assert.equal(counters.syncCalls, 1, "the window is settled regardless");
  });

  test("swallows page.close errors and still completes the cleanup path", async () => {

    // Negative test: page.close() can throw "Target closed" when the tab is in transition. The catch branch must absorb that and let the rest of the cleanup
    // proceed.
    const pageStub = makePageStub({ closeShouldThrow: true });
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    counters.syncCalls = 0;

    await assert.doesNotReject(() => endLoginMode(), "endLoginMode should swallow page.close errors");

    assert.equal(counters.syncCalls, 1, "the window is still settled despite page.close failure");
    assert.equal(isLoginModeActive(), false, "state still reset");
  });

  test("does not touch the window when the browser disconnected during the session", async () => {

    // Boundary: if the browser dropped between start and end, the sync should not be called - the accessor returns a disconnected browser. This ensures we don't
    // try to drive CDP against a dead connection.
    const pageStub = makePageStub();
    const browser = makeBrowserStub({ connected: true, pageStub });
    const counters = installLoginDeps(browser);

    await startLoginMode("https://example.test/x");

    counters.syncCalls = 0;

    // Simulate the browser losing its connection.
    (browser as unknown as { connected: boolean }).connected = false;

    await endLoginMode();

    assert.equal(counters.syncCalls, 0, "no window sync attempted against a disconnected browser");
    assert.equal(isLoginModeActive(), false, "state still cleared");
  });
});

describe("the fifteen-minute login timeout", () => {

  // Fifteen minutes in milliseconds, the window LOGIN_TIMEOUT_MS names. Stated here because the constant is module-private in loginMode.ts.
  const LOGIN_TIMEOUT = 900000;

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("ends the session and closes the page when the window elapses", async () => {

    const clock = new TestClock();
    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }), clock);

    await startLoginMode("https://example.test/x");

    assert.equal(clock.pending, 1, "the timeout is armed on the injected clock");
    assert.deepEqual(clock.requested, [LOGIN_TIMEOUT], "the window is fifteen minutes");

    clock.advance(LOGIN_TIMEOUT);
    await settle();

    assert.equal(isLoginModeActive(), false, "the timeout ended the session");
    assert.equal(pageStub.closeCalls, 1, "the timeout closed the login page");
  });

  test("disposes the timeout when the session ends first, so no countdown outlives its session", async () => {

    // The disposal keeps a countdown from outliving its session: left armed, it would fire later and end whichever session is active then. The pending count is
    // what tells, because an elapse with no later session finds login mode idle and closes nothing either way.
    const clock = new TestClock();
    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }), clock);

    await startLoginMode("https://example.test/x");
    await endLoginMode();

    assert.equal(clock.pending, 0, "the end disposed the pending timeout");
    assert.equal(pageStub.closeCalls, 1, "the end closed the login page once");

    clock.advance(LOGIN_TIMEOUT);
    await settle();

    assert.equal(pageStub.closeCalls, 1, "the elapsed window closed nothing further");
  });
});

describe("setLoginModeEndObserver / login-end notification", () => {

  let observed: string[];

  beforeEach(() => {

    clearLoginState();

    observed = [];
    setLoginModeEndObserver(({ url }) => {

      observed.push(url);
    });
  });

  afterEach(() => {

    clearLoginState();

    // Leave a no-op observer installed so this suite's counting closure cannot receive notifications from other describes' endLoginMode calls.
    setLoginModeEndObserver(() => { /* No-op between suites. */ });
  });

  test("fires exactly once with the session URL when endLoginMode tears down an active session", async () => {

    /* Traced path: endLoginMode takes the active session out of the state before the page close, so the URL it hands the observer is the ended session's own,
     * and leaving the active state before the close is what keeps the close-handler path asserted below from notifying a second time.
     */
    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/observer");
    await endLoginMode();

    assert.deepEqual(observed, ["https://example.test/observer"], "one notification carrying the session URL");
  });

  test("hands the observer the service a session was opened for, and null for a session opened by URL", async () => {

    /* The check after a login reads the service the session remembers, so the end hands it over beside the URL, read from the active session the end captured
     * before it entered closing. A session started by service carries its tag, and one started with no service carries null, so the check falls back to the
     * record the session page's address resolves to.
     */
    const sessions: { service: Nullable<string>; url: string }[] = [];

    setLoginModeEndObserver((session) => {

      sessions.push({ ...session });
    });

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    await startLoginMode("https://example.test/by-service", "fios");
    await endLoginMode();

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    await startLoginMode("https://example.test/by-url");
    await endLoginMode();

    assert.deepEqual(sessions, [ { service: "fios", url: "https://example.test/by-service" }, { service: null, url: "https://example.test/by-url" } ],
      "each end hands over its session's service and URL");
  });

  test("hands over the service when the user closes the tab and when the timeout ends the session", async () => {

    const sessions: { service: Nullable<string>; url: string }[] = [];

    setLoginModeEndObserver((session) => {

      sessions.push({ ...session });
    });

    const closed = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub: closed }));

    await startLoginMode("https://example.test/closed", "hulu");

    closed.isClosedReturn = true;
    closed.onCloseHandlers[0]?.();

    await settle();

    const clock = new TestClock();

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }), clock);

    await startLoginMode("https://example.test/timed-out", "sling");

    clock.advance(15 * 60 * 1000);

    await settle();

    assert.deepEqual(sessions, [ { service: "hulu", url: "https://example.test/closed" }, { service: "sling", url: "https://example.test/timed-out" } ],
      "the tab-close end and the timeout's end each hand over their session's service");
  });

  test("fires at most once when the tab's close handler runs inside the end's own close", async () => {

    /* Criterion assertion: puppeteer emits the page "close" event while endLoginMode's own close() is in flight. The stub reproduces that by dispatching the
     * registered close handlers synchronously from close(). The end left the active state before its close, so the handler finds no active session and starts no
     * second end. A second notification here means the close handler ended the session a second time.
     */
    const pageStub = makePageStub();

    pageStub.close = async function(this: PageStub): Promise<void> {

      this.closeCalls++;
      this.isClosedReturn = true;

      for(const handler of this.onCloseHandlers) {

        handler();
      }
    };

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/reentrant");
    await endLoginMode();

    // Drain the microtask queue so a second end, had the close handler started one, would settle before asserting.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    assert.deepEqual(observed, ["https://example.test/reentrant"], "exactly one notification although the close handler ran during the close");
  });

  test("fires once when the user closes the tab (the close-handler path)", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/tab-close");

    // Simulate the user closing the tab: puppeteer fires the close handler, which runs void endLoginMode(). That end runs detached, so the row lets it finish,
    // its bounded close included, before reading the observer.
    pageStub.isClosedReturn = true;
    pageStub.onCloseHandlers[0]?.();

    await settle();

    assert.deepEqual(observed, ["https://example.test/tab-close"], "the tab-close path notifies once");
  });

  test("does not fire when endLoginMode runs with no active session (repeat-safe teardown)", async () => {

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    await endLoginMode();

    assert.deepEqual(observed, [], "no session, no notification");
  });

  test("does not fire a second time when endLoginMode is called again after the session ended", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/twice");
    await endLoginMode();
    await endLoginMode();

    assert.equal(observed.length, 1, "the second teardown finds login mode idle and stays silent");
  });

  test("does not fire from clearLoginState (browser crash cleanup leaves nothing to observe against)", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/crash");
    clearLoginState();

    assert.deepEqual(observed, [], "crash cleanup never notifies");
  });

  test("contains a throwing observer so endLoginMode still resolves and resets state", async () => {

    /* The fire-and-forget contract: a synchronous throw inside the observer is caught and logged, never propagated into login teardown. State must still be fully
     * reset afterward.
     */
    setLoginModeEndObserver(() => {

      throw new Error("synthetic observer failure");
    });

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/throws");

    await assert.doesNotReject(() => endLoginMode(), "a throwing observer must not break teardown");
    assert.equal(isLoginModeActive(), false, "state still reset");
  });
});

describe("endLoginMode / the idle relaunch of a marked browser", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("asks for the idle relaunch once when it ends an active session", async () => {

    // A login session holds a marked browser's idle relaunch off, so the session's end is the earliest moment it can run, and the end asks for it there.
    const counters = installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    await startLoginMode("https://example.test/relaunch");
    await endLoginMode();

    assert.equal(counters.relaunchCalls, 1, "the session's end asks for the relaunch once");
  });

  test("asks for it once in total when the tab's close handler runs inside the end's own close", async () => {

    // The re-entrant rig the observer rows use: the stub's close dispatches the close handlers synchronously. The end left the active state before its close, so
    // the handler finds no session to end, and the relaunch is asked for once.
    const pageStub = makePageStub();

    pageStub.close = async function(this: PageStub): Promise<void> {

      this.closeCalls++;
      this.isClosedReturn = true;

      for(const handler of this.onCloseHandlers) {

        handler();
      }
    };

    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/relaunch-reentrant");
    await endLoginMode();

    // Drain the microtask queue so a second end, had the close handler started one, would settle before asserting.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    assert.equal(counters.relaunchCalls, 1, "exactly one request although the close handler ran during the close");
  });

  test("asks for nothing when no session is active", async () => {

    const counters = installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    await endLoginMode();

    assert.equal(counters.relaunchCalls, 0, "no session, no relaunch request");
  });
});

describe("clearLoginState", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("returns false when login mode is not active (no work to do)", () => {

    assert.equal(clearLoginState(), false, "inactive -> false");
  });

  test("returns true and resets state when login mode is active", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    const cleared = clearLoginState();

    assert.equal(cleared, true, "returns true on the active path");
    assert.equal(isLoginModeActive(), false, "active flag cleared");
    assert.deepEqual(getLoginStatus(), { active: false, startTime: null, url: null }, "status fully reset");
  });

  test("does NOT call page.close or sync the window (the browser-crash variant of cleanup)", async () => {

    // The contract distinction between clearLoginState and endLoginMode: clearLoginState assumes the browser is gone, so it must not invoke any browser-touching
    // operations. We assert by counting close calls and window syncs.
    const pageStub = makePageStub();
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    counters.syncCalls = 0;

    clearLoginState();

    assert.equal(pageStub.closeCalls, 0, "page.close not invoked on the crash-cleanup path");
    assert.equal(counters.syncCalls, 0, "no window sync on the crash-cleanup path");
  });

  test("a second call after a successful clear is a no-op (repeat-safe)", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/x");

    assert.equal(clearLoginState(), true, "first call clears");
    assert.equal(clearLoginState(), false, "second call reports no work");
  });
});

describe("startLoginMode / the claim a start holds while it opens", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("refuses a second start while the first waits for its tab, so the browser is asked for one tab", async () => {

    // The claim is taken before the first await, so a second start arriving while the first waits on newPage() finds login mode taken. The browser has a tab
    // for a second call too, so a second start wrongly admitted reads as a session rather than as a missing tab.
    const tabGate = makeGate<PageStub>();
    const browser = makeBrowserStub({ pageStub: makePageStub(), tabGate });

    installLoginDeps(browser);

    const first = startLoginMode("https://example.test/first");

    await tabGate.reached.promise;

    assert.deepEqual(await startLoginMode("https://example.test/second"), { error: "Login is already in progress.", success: false },
      "the second start is refused while the first waits for its tab");
    assert.equal(newPageCalls(browser), 1, "and the browser was asked for the first start's tab alone");

    tabGate.settled.resolve(makePageStub());

    assert.deepEqual(await first, { success: true }, "the first start goes on to its session");
    assert.equal(getLoginStatus().url, "https://example.test/first", "and the session is the first start's");
  });

  test("refuses a second start while the first loads its tab, so the browser is asked for one tab", async () => {

    const loadGate = makeGate<undefined>();
    const browser = makeBrowserStub({ pageStub: makePageStub({ loadGate }) });

    installLoginDeps(browser);

    const first = startLoginMode("https://example.test/first");

    await loadGate.reached.promise;

    assert.deepEqual(await startLoginMode("https://example.test/second"), { error: "Login is already in progress.", success: false },
      "the second start is refused while the first loads its tab");
    assert.equal(newPageCalls(browser), 1, "and the browser was asked for the first start's tab alone");

    loadGate.settled.resolve(undefined);

    assert.deepEqual(await first, { success: true }, "the first start goes on to its session");
  });

  test("a start withdrawn while it waits for its tab leaves the claim a later start made intact", async () => {

    /* The claim is held by identity. An end withdraws the first start while it waits for its tab, and a second start claims login mode and holds at its load, so
     * when the first start's tab arrives the state is an opening claim again, but the second start's. The first start must read that claim as not its own,
     * close its tab and fail, leaving the second start to go on to the session the user asked for last.
     */
    const tabGate = makeGate<PageStub>();
    const loadGate = makeGate<undefined>();
    const firstTab = makePageStub();
    const secondTab = makePageStub({ loadGate });
    const browser = makeBrowserStub({ pageStub: secondTab, tabGate });

    installLoginDeps(browser);

    const first = startLoginMode("https://example.test/first");

    await tabGate.reached.promise;
    await endLoginMode();

    const second = startLoginMode("https://example.test/second");

    await loadGate.reached.promise;

    tabGate.settled.resolve(firstTab);

    assert.deepEqual(await first, { error: WITHDRAWN, success: false }, "the first start fails with the withdrawn sentence");
    assert.equal(firstTab.closeCalls, 1, "and closed the tab that arrived after its withdrawal");

    loadGate.settled.resolve(undefined);

    assert.deepEqual(await second, { success: true }, "the second start succeeds");
    assert.equal(getLoginPage(), secondTab as unknown as Page, "with its own tab as the login page");
    assert.equal(secondTab.closeCalls, 0, "which nothing closed");
    assert.equal(newPageCalls(browser), 2, "and the browser was asked for one tab per start");
  });

  test("a failed preparation releases the claim and closes the tab, so the next start succeeds", async () => {

    const pageStub = makePageStub();

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => makeBrowserStub({ pageStub }),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => {

        throw new Error("synthetic preparation failure");
      },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Not measured here. */ }
    });

    const failed = await startLoginMode("https://example.test/prepare");

    assert.equal(failed.success, false, "the failed preparation fails the start");
    assert.match(failed.error ?? "", /synthetic preparation failure/, "with the preparation's own error");
    assert.equal(pageStub.closeCalls, 1, "and the start closed its tab");

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    assert.deepEqual(await startLoginMode("https://example.test/next"), { success: true }, "the next start succeeds, so the claim was released");
  });

  test("a failed load releases the claim and closes the tab, so the next start succeeds", async () => {

    const pageStub = makePageStub();

    pageStub.goto = async (): Promise<void> => {

      throw new Error("synthetic load failure");
    };

    installLoginDeps(makeBrowserStub({ pageStub }));

    const failed = await startLoginMode("https://example.test/load");

    assert.equal(failed.success, false, "the failed load fails the start");
    assert.match(failed.error ?? "", /synthetic load failure/, "with the load's own error");
    assert.equal(pageStub.closeCalls, 1, "and the start closed its tab");

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    assert.deepEqual(await startLoginMode("https://example.test/next"), { success: true }, "the next start succeeds, so the claim was released");
  });

  test("a refusal for a disconnected browser takes no claim, so a start with a connected browser succeeds", async () => {

    installLoginDeps(makeBrowserStub({ connected: false }));

    assert.deepEqual(await startLoginMode("https://example.test/x"), { error: "Chrome is not connected.", success: false }, "the disconnected browser refuses");

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    assert.deepEqual(await startLoginMode("https://example.test/x"), { success: true }, "a connected browser then starts a session");
  });

  test("the readers answer inactive while a start waits for its tab", async () => {

    // An opening claim is not a session, so every reader answers as if no login were in progress, and the clear, read last because it withdraws the claim,
    // reports that it found no session.
    const tabGate = makeGate<PageStub>();

    installLoginDeps(makeBrowserStub({ tabGate }));

    const pending = startLoginMode("https://example.test/x");

    await tabGate.reached.promise;

    assert.equal(isLoginModeActive(), false, "inactive while the start waits for its tab");
    assert.deepEqual(getLoginStatus(), { active: false, startTime: null, url: null }, "the status reports no session");
    assert.equal(getLoginPage(), null, "no login page is handed out");
    assert.equal(clearLoginState(), false, "and the clear reports no session");

    tabGate.settled.resolve(makePageStub());

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the clear withdrew the start");
  });

  test("the readers answer inactive while a start loads its tab", async () => {

    const loadGate = makeGate<undefined>();

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub({ loadGate }) }));

    const pending = startLoginMode("https://example.test/x");

    await loadGate.reached.promise;

    assert.equal(isLoginModeActive(), false, "inactive while the start loads its tab");
    assert.deepEqual(getLoginStatus(), { active: false, startTime: null, url: null }, "the status reports no session");
    assert.equal(getLoginPage(), null, "no login page is handed out");
    assert.equal(clearLoginState(), false, "and the clear reports no session");

    loadGate.settled.resolve(undefined);

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the clear withdrew the start");
  });
});

describe("endLoginMode / an end that lands while a start opens", () => {

  let observed: string[];

  beforeEach(() => {

    clearLoginState();

    observed = [];
    setLoginModeEndObserver(({ url }) => {

      observed.push(url);
    });
  });

  afterEach(() => {

    clearLoginState();
    setLoginModeEndObserver(() => { /* No-op between suites. */ });
  });

  test("an end during the load closes the tab and withdraws the start when the load rejects on the close", async () => {

    /* In Chrome a tab closed under its load rejects that load, so the start's failure path runs with an error the end caused. The start reads its claim before
     * the error and answers the withdrawal. The end's own effects are read as soon as it resolves, before the start is, so an end that left the tab open fails
     * here rather than leaving the start waiting on a load that never settles.
     */
    const loadGate = makeGate<undefined>();
    const pageStub = makePageStub({ closeRejectsLoad: true, loadGate });
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));
    const pending = startLoginMode("https://example.test/x");

    await loadGate.reached.promise;
    await endLoginMode();

    assert.equal(pageStub.closeCalls, 1, "the end closed the opening start's tab");
    assert.equal(isLoginModeActive(), false, "and login mode reads inactive");

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the start fails with the withdrawn sentence, not the load's error");
    assert.deepEqual(observed, [], "no session ended, so nothing was observed");
    assert.equal(counters.syncCalls, 0, "the window was never synced");
    assert.equal(counters.relaunchCalls, 0, "and no relaunch was asked for");
  });

  test("an end during the load closes the tab and withdraws the start when the load resolves after the end", async () => {

    // A load can settle after the withdrawal that closed its tab, so the start reads its claim after the load as well as in its failure path.
    const loadGate = makeGate<undefined>();
    const pageStub = makePageStub({ loadGate });
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));
    const pending = startLoginMode("https://example.test/x");

    await loadGate.reached.promise;
    await endLoginMode();

    assert.equal(pageStub.closeCalls, 1, "the end closed the opening start's tab");
    assert.equal(isLoginModeActive(), false, "and login mode reads inactive");

    loadGate.settled.resolve(undefined);

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the start fails with the withdrawn sentence");
    assert.equal(pageStub.closeCalls, 1, "and the tab was closed once");
    assert.deepEqual(observed, [], "no session ended, so nothing was observed");
    assert.equal(counters.syncCalls, 0, "the window was never synced");
    assert.equal(counters.relaunchCalls, 0, "and no relaunch was asked for");
  });

  test("an end while the start waits for its tab closes the late tab and withdraws the start when the tab arrives", async () => {

    const tabGate = makeGate<PageStub>();
    const lateTab = makePageStub();
    const counters = installLoginDeps(makeBrowserStub({ tabGate }));
    const pending = startLoginMode("https://example.test/x");

    await tabGate.reached.promise;
    await endLoginMode();

    tabGate.settled.resolve(lateTab);

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the start fails with the withdrawn sentence");
    assert.equal(lateTab.closeCalls, 1, "and closed the tab that arrived after its withdrawal");
    assert.deepEqual(lateTab.ops, [], "without preparing or loading it");
    assert.deepEqual(observed, [], "no session ended, so nothing was observed");
    assert.equal(counters.syncCalls, 0, "the window was never synced");
    assert.equal(counters.relaunchCalls, 0, "and no relaunch was asked for");
  });

  test("an end while the start waits for its tab withdraws the start when the browser fails the tab", async () => {

    const tabGate = makeGate<PageStub>();
    const counters = installLoginDeps(makeBrowserStub({ tabGate }));
    const pending = startLoginMode("https://example.test/x");

    await tabGate.reached.promise;
    await endLoginMode();

    tabGate.settled.reject(new Error("synthetic newPage rejection"));

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the start fails with the withdrawn sentence, not the browser's error");
    assert.deepEqual(observed, [], "no session ended, so nothing was observed");
    assert.equal(counters.syncCalls, 0, "the window was never synced");
    assert.equal(counters.relaunchCalls, 0, "and no relaunch was asked for");
  });
});

describe("endLoginMode / the release before the close", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
    setLoginModeEndObserver(() => { /* No-op between suites. */ });
  });

  test("the tab's close reads login mode as inactive, so its close handler ends and logs nothing", async () => {

    /* Puppeteer emits a tab's "close" event while close() is still in flight, so the handler runs inside the end's own close. The rig dispatches the handlers
     * from the first close, as a tab emits the event once, and records what login mode reads there. The end left the active state before that close, so the
     * handler finds no active session, neither logging the tab-closed line nor starting a second end.
     */
    const activeInsideClose: boolean[] = [];
    const observed: string[] = [];
    const pageStub = makePageStub();

    pageStub.close = async function(this: PageStub): Promise<void> {

      this.closeCalls++;
      activeInsideClose.push(isLoginModeActive());

      if(this.closeCalls === 1) {

        for(const handler of this.onCloseHandlers) {

          handler();
        }
      }
    };

    setLoginModeEndObserver(({ url }) => {

      observed.push(url);
    });

    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/release");

    const messages: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      messages.push(entry.message);
    });

    try {

      await endLoginMode();
      await settle();
    } finally {

      unsubscribe();
    }

    assert.deepEqual(activeInsideClose, [false], "login mode read inactive inside the tab's one close");
    assert.equal(messages.some((message) => message.includes("Login tab was closed.")), false, "the close handler logged nothing");
    assert.equal(messages.filter((message) => message.includes("Login mode ended.")).length, 1, "and the end logged its own line once");
    assert.deepEqual(observed, ["https://example.test/release"], "the observer heard of the session once");
    assert.equal(counters.relaunchCalls, 1, "and the relaunch was asked for once");
  });
});

describe("the fifteen-minute login timeout / an end or a clear during the start's sync", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("an end during the start's sync disposes the countdown with the session, and the start still succeeds", async () => {

    /* The countdown is armed with the active state, before the window sync, so an end landing inside the sync disposes it as it leaves that state. Armed after
     * the sync instead, it would outlive the session it was armed for and later end whichever session is active.
     */
    const clock = new TestClock();
    const syncGate = makeGate<undefined>();

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }), clock, syncGate);

    const pending = startLoginMode("https://example.test/x");

    await syncGate.reached.promise;

    assert.equal(clock.pending, 1, "the countdown is armed before the sync");

    await endLoginMode();

    assert.equal(clock.pending, 0, "the end disposed the countdown with the session");

    syncGate.settled.resolve(undefined);

    assert.deepEqual(await pending, { success: true }, "the start answers success, because its session did begin");
    assert.equal(clock.pending, 0, "and nothing armed a countdown after the sync");
  });

  test("a clear during the start's sync disposes the countdown with the session, and the start still succeeds", async () => {

    const clock = new TestClock();
    const syncGate = makeGate<undefined>();

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }), clock, syncGate);

    const pending = startLoginMode("https://example.test/x");

    await syncGate.reached.promise;

    assert.equal(clearLoginState(), true, "the clear found the session active");
    assert.equal(clock.pending, 0, "and disposed its countdown");

    syncGate.settled.resolve(undefined);

    assert.deepEqual(await pending, { success: true }, "the start answers success, because its session did begin");
    assert.equal(clock.pending, 0, "and nothing armed a countdown after the sync");
  });
});

describe("clearLoginState / a clear while a start opens", () => {

  beforeEach(() => {

    clearLoginState();
  });

  afterEach(() => {

    clearLoginState();
  });

  test("a clear during a load that resolves withdraws the start, so the next start succeeds", async () => {

    // The clear performs no browser operation, so the start closes its own tab when it reads the withdrawal after its load.
    const loadGate = makeGate<undefined>();
    const pageStub = makePageStub({ loadGate });

    installLoginDeps(makeBrowserStub({ pageStub }));

    const pending = startLoginMode("https://example.test/x");

    await loadGate.reached.promise;

    assert.equal(clearLoginState(), false, "an opening claim is not a session, so the clear reports none");
    assert.equal(pageStub.closeCalls, 0, "and the clear closed nothing");

    loadGate.settled.resolve(undefined);

    assert.deepEqual(await pending, { error: WITHDRAWN, success: false }, "the start fails with the withdrawn sentence");
    assert.equal(pageStub.closeCalls, 1, "and closed its own tab");

    installLoginDeps(makeBrowserStub({ pageStub: makePageStub() }));

    assert.deepEqual(await startLoginMode("https://example.test/next"), { success: true }, "the next start succeeds");
  });
});

describe("isLoginOnScreen / an end's closing state", () => {

  // The bound an end waits for the login tab's close, LOGIN_CLOSE_BOUND_MS. Stated here because the constant is module-private in loginMode.ts.
  const LOGIN_CLOSE_BOUND = 5000;

  let observed: string[];

  beforeEach(() => {

    clearLoginState();

    observed = [];
    setLoginModeEndObserver(({ url }) => {

      observed.push(url);
    });
  });

  afterEach(() => {

    clearLoginState();
    setLoginModeEndObserver(() => { /* No-op between suites. */ });
  });

  /**
   * Starts a session and ends it with the tab's close held, so a row lands its own steps while the end is closing.
   * @param clock - The clock login runs on, for a row that spends the close's bound. Defaults to the system clock.
   * @returns The held close, the dependency counters, the end in flight, and the session's tab.
   */
  async function endWithHeldClose(clock?: Clock): Promise<{ close: Gate<undefined>; counters: ReturnType<typeof installLoginDeps>; ending: Promise<void>;
    pageStub: PageStub; }> {

    const pageStub = makePageStub();
    const close = makeGate<undefined>();

    pageStub.close = async function(this: PageStub): Promise<void> {

      this.closeCalls++;
      close.reached.resolve(undefined);

      await close.settled.promise;
    };

    const counters = installLoginDeps(makeBrowserStub({ pageStub }), clock);

    await startLoginMode("https://example.test/closing");

    counters.syncCalls = 0;

    const ending = endLoginMode();

    await close.reached.promise;

    return { close, counters, ending, pageStub };
  }

  test("reads idle as off screen, and a start's opening, the session and an end's closing as on screen", async () => {

    const tabGate = makeGate<PageStub>();
    const pageStub = makePageStub();
    const close = makeGate<undefined>();

    pageStub.close = async function(this: PageStub): Promise<void> {

      this.closeCalls++;
      close.reached.resolve(undefined);

      await close.settled.promise;
    };

    installLoginDeps(makeBrowserStub({ tabGate }));

    assert.equal(isLoginOnScreen(), false, "idle is off screen");

    const starting = startLoginMode("https://example.test/states");

    await tabGate.reached.promise;

    assert.deepEqual([ isLoginOnScreen(), isLoginModeActive() ], [ true, false ], "a start opening its tab is on screen, though no session is active");

    tabGate.settled.resolve(pageStub);

    assert.deepEqual(await starting, { success: true }, "precondition: the session began");
    assert.deepEqual([ isLoginOnScreen(), isLoginModeActive() ], [ true, true ], "the session is on screen and active");

    const ending = endLoginMode();

    await close.reached.promise;

    assert.deepEqual([ isLoginOnScreen(), isLoginModeActive() ], [ true, false ], "an end closing the tab is on screen, though the session is over");

    close.settled.resolve(undefined);
    await ending;

    assert.equal(isLoginOnScreen(), false, "and the end's return to idle is off screen");
  });

  test("holds the login on screen through the end's close and its window sync, and reads idle once the end returns", async () => {

    const pageStub = makePageStub();
    const onScreen: string[] = [];
    const browser = makeBrowserStub({ pageStub });

    pageStub.close = async function(this: PageStub): Promise<void> {

      this.closeCalls++;
      onScreen.push("close:" + String(isLoginOnScreen()));
    };

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => browser,
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No browser to relaunch. */ },
      syncWindowVisibility: async (): Promise<void> => { onScreen.push("sync:" + String(isLoginOnScreen()) + ":" + String(isLoginModeActive())); }
    });

    await startLoginMode("https://example.test/through");
    await endLoginMode();

    assert.deepEqual(onScreen, [ "sync:true:true", "close:true", "sync:true:false" ],
      "the start's sync, then the end's close and its sync, each on screen, the end's sync reading the session over");
    assert.equal(isLoginOnScreen(), false, "and the end's return reads idle");
  });

  test("reaches idle when the tab's close lapses at the end's bound, settling the window without it", async () => {

    const clock = new TestClock();
    const { counters, ending } = await endWithHeldClose(clock);

    assert.equal(isLoginOnScreen(), true, "precondition: the end is closing");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), LOGIN_CLOSE_BOUND, "the close is waited for under the end's bound");

    clock.advance(LOGIN_CLOSE_BOUND);
    await ending;

    assert.equal(counters.syncCalls, 1, "the window was settled once the bound lapsed");
    assert.equal(isLoginOnScreen(), false, "and the end reached idle");
    assert.deepEqual(observed, ["https://example.test/closing"], "the observer heard of the session once");
  });

  test("reaches idle when the end's window sync throws, rejecting with its error and skipping the observer and the relaunch", async () => {

    const pageStub = makePageStub();
    const failure = new Error("synthetic sync failure");
    const browser = makeBrowserStub({ pageStub });

    let syncs = 0;
    let relaunches = 0;

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => browser,
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { relaunches++; },
      syncWindowVisibility: async (): Promise<void> => {

        // The start's own sync answers; the end's is the one that throws.
        if(++syncs === 2) {

          throw failure;
        }
      }
    });

    await startLoginMode("https://example.test/throws");

    await assert.rejects(endLoginMode(), (error: unknown) => error === failure, "the end rejects with the sync's error");
    assert.equal(isLoginOnScreen(), false, "once login mode is idle");
    assert.deepEqual(observed, [], "the observer was skipped");
    assert.equal(relaunches, 0, "and so was the relaunch");
  });

  test("leaves a later start's claim in place when a clear lands during the end's close", async () => {

    // The end's finally returns to idle only while the state is still its own closing state, so a clear and the start made after it are never undone.
    const { close, ending } = await endWithHeldClose();
    const next = makePageStub();

    assert.equal(clearLoginState(), false, "the clear finds no active session to report");
    assert.equal(isLoginOnScreen(), false, "and leaves login mode idle");

    installLoginDeps(makeBrowserStub({ pageStub: next }));

    assert.deepEqual(await startLoginMode("https://example.test/later"), { success: true }, "a later start claims login mode and begins its session");

    close.settled.resolve(undefined);
    await ending;

    assert.equal(isLoginModeActive(), true, "the later session survives the end's finally");
    assert.equal(getLoginPage(), next as unknown as Page, "and it is still the later session's tab");
  });

  test("refuses a start that lands during the end's close with the existing text", async () => {

    const { close, ending } = await endWithHeldClose();

    assert.deepEqual(await startLoginMode("https://example.test/early"), { error: "Login is already in progress.", success: false },
      "the start is refused while the end is closing");

    close.settled.resolve(undefined);
    await ending;
  });

  test("ends nothing on the tab's close event during the end's close", async () => {

    const { close, counters, ending, pageStub } = await endWithHeldClose();

    pageStub.isClosedReturn = true;
    pageStub.onCloseHandlers[0]?.();

    await settle();

    close.settled.resolve(undefined);
    await ending;
    await settle();

    assert.equal(pageStub.closeCalls, 1, "the tab was closed once, by the end");
    assert.equal(counters.syncCalls, 1, "the window settled once");
    assert.deepEqual(observed, ["https://example.test/closing"], "and the observer heard of the session once");
  });

  test("returns at once from a second end that lands during the end's close", async () => {

    const { close, counters, ending, pageStub } = await endWithHeldClose();

    await endLoginMode();

    assert.equal(isLoginOnScreen(), true, "the second end returned while the first is still closing");
    assert.equal(pageStub.closeCalls, 1, "having closed nothing");
    assert.equal(counters.syncCalls, 0, "and settled nothing");

    close.settled.resolve(undefined);
    await ending;

    assert.deepEqual(observed, ["https://example.test/closing"], "the first end alone ran the observer");
  });
});
