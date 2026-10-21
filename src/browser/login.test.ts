/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * login.test.ts: Unit tests for the login mode state machine in login.ts. The module owns its lifecycle exports plus two injection setters (setLoginDeps for
 * the browser-side dependencies, setLoginModeEndObserver for the composition root's login-end observer). Login mode is module-level singleton state, so each test
 * resets the slot via clearLoginState() and re-installs fresh accessors before running. Both window-presentation calls travel through the injected
 * syncWindowVisibility accessor rather than CDP, so the happy path runs with no real browser, target, or CDP session involved, and the fake accessor is where the
 * order of the login-state assignments against the sync is observed.
 */
import type { Browser, Page } from "puppeteer-core";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginState, endLoginMode, getLoginPage, getLoginStatus, isLoginModeActive, setLoginDeps, setLoginModeEndObserver,
  startLoginMode } from "./login.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import assert from "node:assert/strict";

/* PageStub is the minimal Page surface that startLoginMode and endLoginMode read. We capture the close listeners installed by startLoginMode in onCloseHandlers
 * so tests can dispatch a synthetic "close" event the same way Puppeteer would, without spinning up a real browser. Every page operation the start path issues
 * also appends its name to ops, so a row that cares about the order of those operations has it recorded, and each load records the URL and options it was issued
 * with in loads, so a row can read what the tab was asked to load rather than only that it loaded.
 */
interface PageStub {

  close: () => Promise<void>;
  closeCalls: number;
  closeShouldThrow: boolean;
  goto: (url: string, options?: unknown) => Promise<void>;
  isClosed: () => boolean;
  isClosedReturn: boolean;
  loads: { options?: unknown; url: string }[];
  on: (event: string, handler: () => void) => void;
  onCloseHandlers: (() => void)[];
  ops: string[];
}

/* makePageStub returns a PageStub that satisfies the Page surface login.ts touches. close() bumps a counter so tests can assert on close-once semantics, and an
 * optional throw flag exercises the catch branch in endLoginMode that swallows close errors. The cast through unknown bypasses Puppeteer's broad Page type while
 * still letting tests pass the stub through the production signature.
 */
function makePageStub(overrides: Partial<{ closeShouldThrow: boolean; isClosedReturn: boolean }> = {}): PageStub {

  const loads: { options?: unknown; url: string }[] = [];
  const onCloseHandlers: (() => void)[] = [];
  const ops: string[] = [];

  const stub: PageStub = {

    close: async function(): Promise<void> {

      this.closeCalls++;

      if(this.closeShouldThrow) {

        throw new Error("synthetic close failure");
      }
    },
    closeCalls: 0,
    closeShouldThrow: overrides.closeShouldThrow ?? false,
    goto: async (url: string, options?: unknown): Promise<void> => {

      ops.push("goto");
      loads.push({ options, url });
    },
    isClosed: function(): boolean {

      return this.isClosedReturn;
    },
    isClosedReturn: overrides.isClosedReturn ?? false,
    loads,
    on: (event: string, handler: () => void): void => {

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
 */
function makeBrowserStub(options: { connected?: boolean; newPageError?: Error; pageStub?: PageStub } = {}): Browser {

  const connected = options.connected ?? true;

  return {

    connected,
    newPage: async (): Promise<Page> => {

      if(options.newPageError) {

        throw options.newPageError;
      }

      return options.pageStub as unknown as Page;
    }
  } as unknown as Browser;
}

/* installLoginDeps installs a minimal login dependency set and returns the record of window-sync calls and idle-relaunch requests a caller reads to verify them.
 * The browser reference is captured in a closure so tests can flip its connected flag mid-test by mutating the returned object. A row that drives login's timing
 * passes a clock; the rest pass none and run on the system clock the port defaults to. The relaunch request is counted because the end of a session asks for
 * the idle relaunch of a browser marked unable to start captures, which the session held off, beside the relaunch the mark's other triggers ask for.
 *
 * The fake reads the module's live login state at the instant it is invoked and appends it to loginStateAtSync. That is what lets a test tell "state assigned,
 * then sync" apart from the reverse ordering: a bare call counter is identical under both, whereas the recorded flag is true under one and false under the other.
 */
function installLoginDeps(browser: Nullable<Browser>, clock?: Clock): { loginStateAtSync: boolean[]; relaunchCalls: number; syncCalls: number } {

  const counters: { loginStateAtSync: boolean[]; relaunchCalls: number; syncCalls: number } = { loginStateAtSync: [], relaunchCalls: 0, syncCalls: 0 };

  setLoginDeps({

    clock,
    getBrowserInstance: (): Nullable<Browser> => browser,
    prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
    restartBrowserIfImpairedAndIdle: async (): Promise<void> => {

      counters.relaunchCalls++;
    },
    syncWindowVisibility: async (): Promise<void> => {

      counters.syncCalls++;
      counters.loginStateAtSync.push(isLoginModeActive());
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

  test("sets the login-state fields before asking for the window, so the policy sees the session as active", async () => {

    /* The window-visibility policy reads isLoginModeActive(). If the sync fired before the flag was set, the policy would read no reason to be on screen and could
     * minimize the window under the user who is about to authenticate in it. The fake accessor records the live flag at invocation, so this assertion fails if the
     * assignments move below the sync call rather than merely counting that both happened.
     */
    const pageStub = makePageStub();
    const counters = installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/login");

    assert.equal(counters.syncCalls, 1, "the start path asks for the window exactly once");
    assert.deepEqual(counters.loginStateAtSync, [true], "login mode was already active when the sync fired");
  });

  test("hands the login page to the sync so the window command targets the tab the user is working in", async () => {

    // The page argument is what lets the executor prefer this tab's CDP session over an arbitrary open page.
    const pageStub = makePageStub();
    const pages: unknown[] = [];
    const relaunches: string[] = [];

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => makeBrowserStub({ pageStub }),
      prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => {

        relaunches.push("relaunch");
      },
      syncWindowVisibility: async (page?: Page): Promise<void> => {

        pages.push(page);
      }
    });

    await startLoginMode("https://example.test/login");

    assert.deepEqual(pages, [pageStub as unknown as Page], "the sync received the login page");
    assert.deepEqual(relaunches, [], "and a session's start asks for no relaunch");
  });

  test("prepares the tab with its page and URL before the tab loads, then loads it once at the login URL", async () => {

    /* A preparer's installs have to be registered before the document that needs them exists, so the tab's own operation record has to read the preparation
     * ahead of the load. The load's arguments are read too, because preparing the tab must leave what it loads, and how it waits, exactly as they were.
     */
    const pageStub = makePageStub();
    const prepared: { page: Page; url: string }[] = [];

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => makeBrowserStub({ pageStub }),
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
    assert.deepEqual(pageStub.loads, [{ options: { waitUntil: "domcontentloaded" }, url: "https://example.test/login" }],
      "and the tab still loads once, at the login URL, waiting for domcontentloaded");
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
      prepareLoginPage: async (): Promise<void> => { /* No browser, so no tab is ever prepared. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => {

        relaunches.push("relaunch");
      },
      syncWindowVisibility: async (): Promise<void> => Promise.resolve()
    });

    const result = await startLoginMode("https://example.test/x");

    assert.equal(result.success, false, "no browser -> failure");
    assert.equal(result.error, "Browser is not connected.", "diagnostic reason surfaces");
    assert.equal(isLoginModeActive(), false, "no state was committed");
    assert.deepEqual(relaunches, [], "and a failed start asks for no relaunch");
  });

  test("returns failure when the browser is disconnected", async () => {

    installLoginDeps(makeBrowserStub({ connected: false }));

    const result = await startLoginMode("https://example.test/x");

    assert.equal(result.success, false, "disconnected browser -> failure");
    assert.equal(result.error, "Browser is not connected.", "same diagnostic regardless of null vs disconnected");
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
    setLoginModeEndObserver((url) => {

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

  // Fifteen minutes in milliseconds, the window LOGIN_TIMEOUT_MS names. Stated here because the constant is module-private in login.ts.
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

  test("disposes the timeout when the session ends first, so a later elapse closes nothing", async () => {

    // The disposal is what keeps a fired-after-the-fact timeout from reaching into a session that is already over: without it the advance below would run the
    // handler against a cleared slot and close a second page.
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
    setLoginModeEndObserver((url) => {

      observed.push(url);
    });
  });

  afterEach(() => {

    clearLoginState();

    // Leave a no-op observer installed so this suite's counting closure cannot receive notifications from other describes' endLoginMode calls.
    setLoginModeEndObserver(() => { /* No-op between suites. */ });
  });

  test("fires exactly once with the session URL when endLoginMode tears down an active session", async () => {

    /* Traced path: endLoginMode captures loginUrl before the page close, wins the wasActive latch, and invokes the observer inside the latch. Dropping the
     * pre-close capture would deliver null (no invocation); dropping the latch placement would double-fire on the re-entrant path asserted below.
     */
    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/observer");
    await endLoginMode();

    assert.deepEqual(observed, ["https://example.test/observer"], "one notification carrying the session URL");
  });

  test("fires at most once when the page close re-enters endLoginMode through the close handler", async () => {

    /* Criterion assertion: puppeteer emits the page "close" event while endLoginMode's own loginPage.close() is in flight, and that handler calls endLoginMode again
     * (fire-and-forget). The stub reproduces the re-entrancy by dispatching the registered close handlers synchronously from close(). Whichever invocation wins
     * the wasActive latch fires the observer; the other reads the flag as cleared. Two notifications here means the latch no longer guards the observer.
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

    // Drain the microtask queue so the re-entrant void endLoginMode() promise settles before asserting.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    assert.deepEqual(observed, ["https://example.test/reentrant"], "exactly one notification despite the re-entrant close path");
  });

  test("fires once when the user closes the tab (the close-handler path)", async () => {

    const pageStub = makePageStub();

    installLoginDeps(makeBrowserStub({ pageStub }));

    await startLoginMode("https://example.test/tab-close");

    // Simulate the user closing the tab: puppeteer fires the close handler, which runs void endLoginMode().
    pageStub.isClosedReturn = true;
    pageStub.onCloseHandlers[0]?.();

    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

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

    assert.equal(observed.length, 1, "the second teardown finds wasActive false and stays silent");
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

  test("asks for it once in total when the page close re-enters endLoginMode through the close handler", async () => {

    // The re-entrant rig the observer rows use: the stub's close dispatches the close handlers synchronously, which call endLoginMode again. The wasActive latch
    // admits one invocation, so the relaunch is asked for once whichever invocation wins it.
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

    // Drain the microtask queue so the re-entrant void endLoginMode() promise settles before asserting.
    await Promise.resolve();
    await Promise.resolve();
    await Promise.resolve();

    assert.equal(counters.relaunchCalls, 1, "exactly one request despite the re-entrant close path");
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
