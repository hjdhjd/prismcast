/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * login.ts: Login mode management for PrismCast.
 */
import type { Browser, Page } from "puppeteer-core";
import { LOG, formatError } from "../utils/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Login mode allows users to authenticate with TV providers directly from the PrismCast web UI. When login mode is active:
 *
 * - A dedicated login tab is open in the browser showing the channel's URL
 * - The browser window is on screen so the user can interact with it
 * - New stream requests are blocked to prevent interference with the login process
 * - A 15-minute timeout automatically ends login mode if the user forgets
 *
 * The login page is NOT registered as a managed page to exclude it from stale page cleanup. We manage its lifecycle explicitly through startLoginMode/endLoginMode.
 *
 * The workflow:
 *
 * 1. User clicks "Login" on a channel in the web UI
 * 2. startLoginMode() opens a new tab, prepares it for the site the way a tune's page is prepared, loads the channel's URL in it, and brings the browser window
 *    on screen
 * 3. User completes authentication in the visible browser window
 * 4. User clicks "Done" in the web UI, or closes the tab, or the 15-minute timeout fires
 * 5. endLoginMode() closes the login tab (if still open) and settles the window against the visibility policy
 *
 * During login mode, new stream requests are blocked to prevent the browser from navigating away or creating conflicting tabs.
 */

// State.

// Whether login mode is currently active.
let loginModeActive = false;

// The browser page (tab) used for login. Set when login starts, cleared when login ends.
let loginPage: Nullable<Page> = null;

// The URL being used for login. Stored for status reporting.
let loginUrl: Nullable<string> = null;

// Timestamp when login mode started. Used for status reporting and timeout calculation.
let loginStartTime: Nullable<number> = null;

// The clock's one-shot handle for auto-ending login mode after 15 minutes. Disposing it cancels the countdown; a normal end and a crash end both dispose it.
let loginTimeoutHandle: Nullable<Disposable> = null;

// Login timeout duration (15 minutes).
const LOGIN_TIMEOUT_MS = 15 * 60 * 1000;

// Login's injected dependency set, supplied by browser/index.ts via setLoginDeps(). This avoids a circular dependency - login.ts needs getBrowserInstance, the
// page preparer, the window-visibility sync and the idle relaunch of a marked browser from index.ts, which imports login functions. The setter/getter pattern
// matches setChromeUserAgent in chromeFetch.ts and registerProviderModuleProfile in sites.ts.
interface LoginDeps {

  // The clock the login start instant and the fifteen-minute timeout read. Defaults to the system clock, so a caller that holds no clock supplies nothing; a test
  // injects a virtual clock and advances it to fire the timeout.
  readonly clock?: Clock;

  readonly getBrowserInstance: () => Nullable<Browser>;

  // Prepares the login tab for the site its URL names before the tab loads it, the way a tune's page is prepared for its strategy. Required rather than optional,
  // so a composition that leaves the preparer out fails to compile instead of opening an unprepared tab.
  readonly prepareLoginPage: (page: Page, url: string) => Promise<void>;

  // The idle relaunch of a browser marked unable to start captures. A login session holds that relaunch off, so the session's end is the earliest moment it can
  // run, and endLoginMode asks for it there.
  readonly restartBrowserIfImpairedAndIdle: () => Promise<void>;

  readonly syncWindowVisibility: (page?: Page) => Promise<void>;
}

let loginDeps: Nullable<LoginDeps> = null;

/**
 * Registers login's dependency set. Called once by browser/index.ts at module evaluation time after the accessor functions are defined.
 * @param deps - Login's injected dependencies.
 */
export function setLoginDeps(deps: LoginDeps): void {

  loginDeps = deps;
}

/**
 * Reads the clock login's timers and instants run on. The one place the system-clock default is applied, so every time read in this module goes through the same
 * resolution whether or not the injected port carries a clock.
 * @returns The injected clock, or the system clock when none was supplied.
 */
function loginClock(): Clock {

  return loginDeps?.clock ?? systemClock;
}

// Login-end observer injected by the composition root (app.ts) via setLoginModeEndObserver(). Follows the same injected-accessor pattern as setLoginDeps
// above so this module stays free of discovery knowledge. Null until wired.
let loginModeEndObserver: Nullable<(url: string) => void> = null;

/**
 * Registers the observer invoked when login mode ends. The observer fires at most once per login session - from endLoginMode's single-effect teardown, carrying the
 * session's login URL - and never from clearLoginState (a browser crash leaves nothing to observe against). The contract is fire-and-forget: the observer owns its
 * own async failures, and a synchronous throw is contained here so it cannot break login teardown.
 * @param observer - Function to call with the session's login URL when login mode ends.
 */
export function setLoginModeEndObserver(observer: (url: string) => void): void {

  loginModeEndObserver = observer;
}

/**
 * Login status information returned by getLoginStatus().
 */
export interface LoginStatus {

  // Whether login mode is currently active.
  active: boolean;

  // Timestamp when login started (milliseconds since epoch), if active.
  startTime: Nullable<number>;

  // The URL being used for login, if active.
  url: Nullable<string>;
}

/**
 * Resets all login state variables to their initial values. Shared by endLoginMode() (normal cleanup) and clearLoginState() (browser crash cleanup).
 */
function resetLoginState(): void {

  loginModeActive = false;
  loginPage = null;
  loginUrl = null;
  loginStartTime = null;
}

// Functions.

/**
 * Starts login mode by opening a new browser tab with the specified URL and bringing the browser window on screen. The user can then authenticate with their TV
 * provider in the visible browser.
 *
 * Login mode blocks new stream requests until it ends (via endLoginMode, tab close detection, or timeout).
 * @param url - The URL to navigate to for authentication.
 * @returns Object indicating success or failure with optional error message.
 */
export async function startLoginMode(url: string): Promise<{ error?: string; success: boolean }> {

  // Check if login mode is already active.
  if(loginModeActive) {

    return { error: "Login is already in progress.", success: false };
  }

  // Ensure browser is available.
  const browser = loginDeps?.getBrowserInstance() ?? null;

  if(!browser?.connected) {

    return { error: "Browser is not connected.", success: false };
  }

  try {

    /* Create a new page for login. We intentionally do NOT register it as a managed page so stale page cleanup ignores it. The local variable avoids repeated
     * null narrowing on the module-level loginPage reference. Nothing declares a surface on this page, so it renders at the window's own dimensions - which is
     * what a human working inside the real window needs, in contrast to the automated pages that carry a declared surface for capture or for layout.
     */
    const page = await browser.newPage();

    loginPage = page;

    /* Set up handler for tab close detection. If the user closes the tab manually, we should end login mode automatically.
     *
     * The guard compares the page this listener was registered for against the one the module currently holds, so a listener left behind by a superseded
     * session cannot end the session that replaced it. Guarding by identity is preferred to detaching the listener at teardown: a stale listener that compares
     * identity is inert wherever it fires, whereas detachment would have to be remembered at every teardown path, including the browser-crash path that
     * deliberately performs no page operations at all. The loginModeActive conjunct stays alongside it because loginPage is assigned before loginModeActive is
     * set, leaving a window where the page matches but the session has not begun.
     */
    page.on("close", () => {

      if(loginModeActive && (loginPage === page)) {

        LOG.info("Login tab was closed. Ending login mode.");

        // Use void to handle the promise without awaiting (we're in an event handler).
        void endLoginMode();
      }
    });

    // Prepare the tab for the site, then navigate to the login URL, all while loginModeActive is still false, so the close listener above stays inert until there
    // is a session for it to end and a failure in this stretch unwinds through the catch below rather than through login teardown.
    await loginDeps?.prepareLoginPage(page, url);
    await page.goto(url, { waitUntil: "domcontentloaded" });

    // Set login state.
    loginModeActive = true;
    loginUrl = url;
    loginStartTime = loginClock().now();

    /* Bring the window on screen through the policy rather than by issuing the CDP command here, and do it after the state above is set so the policy reads this
     * session as active. Routing through the one executor is what keeps a concurrent pass from deciding "minimize" and landing after this one: a pass already in
     * flight either lands first and is corrected by this one, or re-reads the flag inside its own loop and decides visible.
     */
    await loginDeps?.syncWindowVisibility(page);

    // Set up the 15-minute timeout.
    loginTimeoutHandle = loginClock().schedule(() => {

      LOG.warn("Login mode timed out after 15 minutes. Ending login mode.");

      void endLoginMode();
    }, LOGIN_TIMEOUT_MS);

    LOG.info("Login mode started for %s.", url);

    return { success: true };
  } catch(error) {

    // Clean up on failure.
    if(loginPage && !loginPage.isClosed()) {

      try {

        await loginPage.close();
      } catch(_closeError) {

        // Ignore close errors.
      }
    }

    loginPage = null;

    return { error: formatError(error), success: false };
  }
}

/**
 * Ends login mode by closing the login tab (if still open) and settling the browser window against the visibility policy, which minimizes it. A browser still
 * marked unable to start captures, its mark not yet cleared by a re-check, is then handed to its idle relaunch, which the session held off.
 * This function is safe to call multiple times or when login mode is not active.
 *
 * Called by:
 * - User clicking "Done" in the web UI (POST /auth/done)
 * - Tab close detection (user closes the tab manually)
 * - 15-minute timeout
 *
 * Note: The browser disconnect handler uses clearLoginState() instead of endLoginMode() because the browser is already gone and page close/minimize would fail.
 */
export async function endLoginMode(): Promise<void> {

  // Capture the session's login URL before the page close below. Closing the login page re-enters this function through the page close handler, and whichever
  // invocation wins the wasActive latch must still see the URL that resetLoginState() nulls out.
  const observedUrl = loginUrl;

  // Dispose the timeout if it hasn't fired yet.
  if(loginTimeoutHandle) {

    loginTimeoutHandle[Symbol.dispose]();
    loginTimeoutHandle = null;
  }

  // Close the login page if it's still open.
  if(loginPage && !loginPage.isClosed()) {

    try {

      await loginPage.close();
    } catch(_error) {

      // Ignore close errors - the page may have already been closed.
    }
  }

  // Clear login state.
  const wasActive = loginModeActive;

  resetLoginState();

  // Settle the browser window against the policy now that this session's claim on it is gone.
  if(wasActive) {

    if(loginDeps?.getBrowserInstance()?.connected) {

      await loginDeps.syncWindowVisibility();
    }

    LOG.info("Login mode ended.");

    // Notify the login-end observer. The wasActive latch above is what guarantees at most one invocation per login session - the re-entrant page-close path reads
    // the flag as already cleared. Fire-and-forget: a throwing observer is contained so it cannot break login teardown.
    if(observedUrl && loginModeEndObserver) {

      try {

        loginModeEndObserver(observedUrl);
      } catch(error) {

        LOG.warn("The login-end observer failed: %s.", formatError(error));
      }
    }

    /* A marked browser's idle relaunch skips while a login session is active, so the session's end is the earliest moment it can run. The wasActive latch runs it
     * once per session, and it runs after resetLoginState(), so the relaunch's own login guard reads the session as over. clearLoginState, the disconnect path,
     * has no browser left to relaunch, so it asks for nothing.
     */
    void loginDeps?.restartBrowserIfImpairedAndIdle();
  }
}

/**
 * Returns whether login mode is currently active. Used by the stream handler to block new stream requests during login.
 * @returns True if login mode is active, false otherwise.
 */
export function isLoginModeActive(): boolean {

  return loginModeActive;
}

/**
 * Returns the current login status including whether active, the URL being used, and when login started. Used by the /auth/status API endpoint.
 * @returns Login status object.
 */
export function getLoginStatus(): LoginStatus {

  return {

    active: loginModeActive,
    startTime: loginStartTime,
    url: loginUrl
  };
}

/**
 * Returns the active login page if login mode is currently active. Used by the profile test flow to evaluate CSS selectors against the live page DOM.
 * @returns The login page, or null if login mode is not active.
 */
export function getLoginPage(): Nullable<Page> {

  if(!loginModeActive) {

    return null;
  }

  return loginPage;
}

/**
 * Clears all login state without attempting any browser operations. Used by the browser disconnect handler when the browser has already crashed - calling
 * endLoginMode() would fail because it tries to close the page and minimize the browser, which are impossible when the browser is gone.
 * @returns True if login mode was active and was cleared, false if it was not active.
 */
export function clearLoginState(): boolean {

  if(!loginModeActive) {

    return false;
  }

  if(loginTimeoutHandle) {

    loginTimeoutHandle[Symbol.dispose]();
    loginTimeoutHandle = null;
  }

  resetLoginState();

  return true;
}
