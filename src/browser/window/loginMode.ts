/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginMode.ts: Login mode management for PrismCast.
 */

import type { Browser, Page } from "puppeteer-core";
import { LOG, boundedWait, formatError, tellObserver } from "../../utils/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import { loadDocument } from "../page/navigation.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Login mode allows users to authenticate with TV providers directly from the PrismCast web UI. While a login session is active:
 *
 * - A dedicated login tab is open in the browser showing the login URL
 * - The browser window is on screen so the user can interact with it
 * - New stream requests are blocked to prevent interference with the login process
 * - A 15-minute timeout automatically ends login mode if the user forgets
 *
 * The login page is NOT registered as a managed page to exclude it from stale page cleanup. We manage its lifecycle explicitly through startLoginMode/endLoginMode.
 *
 * The workflow:
 *
 * 1. User starts a login from the web UI, through a channel's "Log in" or any other login entry point
 * 2. startLoginMode() claims login mode, opens a new tab, prepares it for the site the way a tune's page is prepared, loads the login URL in it, and brings the
 *    browser window on screen
 * 3. User completes authentication in the visible browser window
 * 4. User clicks "Done" in the web UI, or closes the tab, or the 15-minute timeout fires
 * 5. endLoginMode() ends the session, closes the login tab (if still open) and settles the window against the visibility policy, and only then returns login mode
 *    to idle, so the login counts as on screen until its window is put away
 *
 * During login mode, new stream requests are blocked to prevent the browser from navigating away or creating conflicting tabs. Login mode is one state that every
 * exported reader derives from, and a start claims it before its first await, so a second start is refused while the first is still opening its tab.
 */

// State.

/* Where login mode is in its lifecycle. Login mode occupies exactly one of these states at a time, and each arm carries only what that state needs.
 *
 * idle - No session and no start in flight, so a start may claim login mode.
 * opening - A start holds its claim while it opens, prepares and loads its tab. The page is null until the browser hands the tab over, and from then on it is the
 *   tab an end closes when it lands in this stretch. The readers answer inactive, because no session has begun for them to report, and a second start is refused.
 *   An end or a browser-loss clear withdraws the claim, and the start reads the withdrawal once its await settles.
 * active - The tab has loaded and the session is the user's: its page, the service it was opened for when a login by service opened it, the instant it began,
 *   the fifteen-minute countdown that ends it, and its URL. Every reader of the session answers from this state.
 * closing - An end has taken the session down and is closing its tab and settling the window. The readers of the session answer inactive and a start is refused,
 *   while the login still counts as on screen, so nothing takes the shared window's selection until the window is put away. Every way out of it reaches idle:
 *   the end's own return, or a browser-loss clear, after which the end finds the state is another's and leaves it.
 *
 * Every assignment goes through transition(), which disposes the countdown of an active state it leaves, so no exit from a session leaves its countdown armed.
 */
type LoginState =
  { readonly kind: "idle" } |
  { readonly kind: "opening"; readonly page: Nullable<Page> } |
  { readonly kind: "active"; readonly page: Page; readonly service: Nullable<string>; readonly startTime: number; readonly timeout: Disposable; readonly url: string } |
  { readonly kind: "closing" };

// Where login mode is in its lifecycle. Only transition() assigns it, which is what gives the countdown a single owner.
let state: LoginState = { kind: "idle" };

// The answer of a start whose claim was withdrawn, by an end or a browser-loss clear, before its tab finished opening. The start closes the tab it opened and gives
// this answer however its own await settled, because the withdrawal has already decided the start's outcome.
const LOGIN_WITHDRAWN_ERROR = "The login page closed before it finished opening. Try logging in again.";

// Login timeout duration (15 minutes).
const LOGIN_TIMEOUT_MS = 15 * 60 * 1000;

// How long an end waits for the login tab to close before it settles the window without it. A close that lapses is left to finish on its own, and the bound keeps a
// close Chrome never acknowledges from holding the login on screen, and every take of the shared window's selection refused, for the life of the process.
const LOGIN_CLOSE_BOUND_MS = 5000;

// Login's injected dependency set, supplied by browser/chrome/browserAdapter.ts via setLoginDeps(). The shared window imports loginMode.ts, and loginTab.ts, which
// holds the login tab's open and the page preparer, imports the shared window, so an import of the window-visibility sync, the open or the preparer here would
// close a cycle and login takes them through this set. getBrowserInstance and the idle relaunch of a marked browser come from browserAccess.ts, which closes no
// cycle, and arrive the same way, in the one set a suite supplies its doubles through. The setter/getter pattern matches setChromeUserAgent in chromeFetch.ts and
// registerProviderModuleProfile in siteProfiles.ts.
interface LoginDeps {

  // The clock the login start instant and the fifteen-minute timeout read. Defaults to the system clock, so a caller that holds no clock supplies nothing; a test
  // injects a virtual clock and advances it to fire the timeout.
  readonly clock?: Clock;

  readonly getBrowserInstance: () => Nullable<Browser>;

  // Opens the login's tab as the selected tab of PrismCast's shared window, the window the window sync brings on screen. Required rather than optional, so a
  // composition that leaves the open out fails to compile instead of opening the login wherever Chrome's rule puts a page.
  readonly openLoginPage: (browser: Browser) => Promise<Page>;

  // Prepares the login tab for the site its URL names before the tab loads it, the way a tune's page is prepared for its strategy. Required rather than optional,
  // so a composition that leaves the preparer out fails to compile instead of opening an unprepared tab.
  readonly prepareLoginPage: (page: Page, url: string) => Promise<void>;

  // The idle relaunch of a browser marked unable to start captures. A login session holds that relaunch off, so the session's end is the earliest moment it can
  // run, and endLoginMode asks for it there.
  readonly restartBrowserIfImpairedAndIdle: () => Promise<void>;

  readonly syncWindowVisibility: () => Promise<void>;
}

let loginDeps: Nullable<LoginDeps> = null;

/**
 * Registers login's dependency set. Called once by browser/chrome/browserAdapter.ts at module evaluation time after the accessor functions are defined.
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

/**
 * The login session an end hands the login-end observer.
 */
export interface EndedLoginSession {

  // The service tag the session was opened for, or null for a login started by channel or by URL.
  readonly service: Nullable<string>;

  // The URL the session's tab loaded.
  readonly url: string;
}

// Login-end observer injected by the composition root (app.ts) via setLoginModeEndObserver(). Follows the same injected-accessor pattern as setLoginDeps
// above so this module stays free of discovery knowledge. Null until wired.
let loginModeEndObserver: Nullable<(session: EndedLoginSession) => void> = null;

/**
 * Registers the observer invoked when login mode ends. The observer fires at most once per login session - from the endLoginMode call that ends it, once the
 * end's closing state has given way, to idle or to a state set meanwhile, carrying the session's service tag and login URL - and never for a start withdrawn
 * before its tab finished opening, for an end whose close or window settling failed, nor from clearLoginState (a browser crash leaves nothing to observe
 * against). The contract is fire-and-forget: the observer owns its own async failures, and a synchronous throw is contained here so it cannot break login
 * teardown.
 * @param observer - Function to call with the ended session when login mode ends.
 */
export function setLoginModeEndObserver(observer: (session: EndedLoginSession) => void): void {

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
 * Moves login mode to its next state. Every assignment goes through here, and this is where the countdown's lifetime is decided: the countdown belongs to the
 * active state, so leaving that state disposes it, whichever exit is leaving.
 * @param next - The state login mode enters.
 */
function transition(next: LoginState): void {

  if(state.kind === "active") {

    state.timeout[Symbol.dispose]();
  }

  state = next;
}

/**
 * Reads whether a step still holds the state it entered: a start its claim on login mode, an end its closing state. The claim is the state object the step last
 * passed to transition(), compared by identity rather than by kind, because a later start's claim, made after an end or a clear withdrew this one, is an opening
 * state too.
 * @param claim - The state the step last entered.
 * @returns True while login mode is still that state.
 */
function holdsClaim(claim: LoginState): boolean {

  return state === claim;
}

/**
 * Closes a login tab that exists and is still open. A close error is swallowed, because a tab in transition can refuse with "Target closed" and every caller is
 * already done with the tab.
 * @param page - The tab to close, or null when the start never received one.
 */
async function closeLoginPage(page: Nullable<Page>): Promise<void> {

  if(!page || page.isClosed()) {

    return;
  }

  try {

    await page.close();
  } catch(_error) {

    // Ignore close errors - the page may have already been closed.
  }
}

/**
 * Answers a start whose claim was withdrawn, after closing the tab it opened when it has one.
 * @param page - The start's tab, or null when the withdrawal landed before the browser handed it over.
 * @returns The withdrawn start's failure.
 */
async function withdrawnStart(page: Nullable<Page>): Promise<{ error: string; success: false }> {

  await closeLoginPage(page);

  return { error: LOGIN_WITHDRAWN_ERROR, success: false };
}

// Functions.

/**
 * Starts login mode by opening the login's tab, selected, in PrismCast's browser window with the specified URL, and bringing that window on screen. The user can
 * then authenticate with their TV provider in the visible browser.
 *
 * The start claims login mode before its first await and reads that claim after each one, so a second start is refused while this one opens, and an end or a
 * browser-loss clear that lands meanwhile withdraws this start, which closes its tab and fails. Once the tab has loaded, login mode is active and blocks new
 * stream requests until it ends (via endLoginMode, tab close detection, or timeout). The session remembers the service it was opened for, which its end hands the
 * login-end observer.
 * @param url - The URL to navigate to for authentication.
 * @param service - The service tag a login by service is opened for, or null for a login by channel or by URL.
 * @returns Object indicating success or failure with optional error message.
 */
export async function startLoginMode(url: string, service: Nullable<string> = null): Promise<{ error?: string; success: boolean }> {

  // A start already opening its tab holds login mode as surely as an active session does, so any state but idle refuses this one.
  if(state.kind !== "idle") {

    return { error: "Login is already in progress.", success: false };
  }

  // Ensure browser is available.
  const browser = loginDeps?.getBrowserInstance() ?? null;

  if(!loginDeps || !browser?.connected) {

    return { error: "Chrome is not connected.", success: false };
  }

  // Claim login mode before the first await, so a start arriving during this one's awaits finds it taken. The claim holds no tab until the browser hands one over.
  let claim: LoginState = { kind: "opening", page: null };
  let page: Nullable<Page> = null;

  transition(claim);

  try {

    /* Open the login's tab as the selected tab of PrismCast's shared window, so the window sync below, which brings that window on screen, shows the login, and a
     * login started with the window gone lands in the window its renewal opens. We intentionally do NOT register it as a managed page so stale page cleanup
     * ignores it. Nothing declares a surface on this page, so it renders at the window's own dimensions - which is what a human working inside the real window
     * needs, in contrast to the automated pages that carry a declared surface for capture or for layout.
     */
    page = await loginDeps.openLoginPage(browser);

    if(!holdsClaim(claim)) {

      return await withdrawnStart(page);
    }

    // The opening state takes the tab, so an end landing during the preparation or the load has it to close.
    claim = { kind: "opening", page };
    transition(claim);

    /* Set up handler for tab close detection. If the user closes the tab manually, we should end login mode automatically.
     *
     * The guard reads the active state's page against the one this listener was registered for, so a listener left behind by a superseded session cannot end
     * the session that replaced it, and a close that lands before this session is active, or after an end has taken it down, finds nothing to end. Guarding by
     * identity is preferred to detaching the listener at teardown: a stale listener that compares identity is inert wherever it fires, whereas detachment would
     * have to be remembered at every teardown path, including the browser-crash path that deliberately performs no page operations at all.
     */
    page.on("close", () => {

      if((state.kind === "active") && (state.page === page)) {

        LOG.info("Login tab was closed. Ending login mode.");

        // Use void to handle the promise without awaiting (we're in an event handler).
        void endLoginMode();
      }
    });

    // Prepare the tab for the site, then navigate to the login URL, reading the claim after each. The state is still opening here, so the close listener stays inert
    // and a failure in this stretch unwinds through the catch below rather than through login teardown.
    await loginDeps.prepareLoginPage(page, url);

    if(!holdsClaim(claim)) {

      return await withdrawnStart(page);
    }

    await loadDocument(page, url, { readiness: "domcontentloaded" });

    if(!holdsClaim(claim)) {

      return await withdrawnStart(page);
    }
  } catch(error) {

    /* The claim is read before the error. A withdrawn start gives the withdrawal's answer however its await settled, because the withdrawal has already decided
     * the start's outcome. A start still holding its claim releases it before the close, so a start or an end landing during that close finds login mode idle.
     */
    if(!holdsClaim(claim)) {

      return await withdrawnStart(page);
    }

    transition({ kind: "idle" });
    await closeLoginPage(page);

    return { error: formatError(error), success: false };
  }

  // The tab has loaded with the claim still held, so the session begins, and its countdown is armed with it before the window sync, so an end or a clear landing
  // during the sync disposes the countdown with the session.
  const clock = loginClock();

  transition({

    kind: "active",
    page,
    service,
    startTime: clock.now(),
    timeout: clock.schedule(() => {

      LOG.warn("Login mode timed out after 15 minutes. Ending login mode.");

      void endLoginMode();
    }, LOGIN_TIMEOUT_MS),
    url
  });

  LOG.info("Login mode started for %s.", url);

  /* Bring the window on screen through the policy rather than by issuing the window command here, and do it after the session is active so the policy reads it as
   * active. Routing through the one executor is what keeps a concurrent pass from deciding "minimize" and landing after this one: a pass already in flight lands
   * first and is corrected by this one, or re-reads login mode inside its own loop and decides visible. The sync sits outside the failure path, and the start
   * answers success even when an end or a clear lands during it, because the session did begin.
   */
  await loginDeps.syncWindowVisibility();

  return { success: true };
}

/**
 * Ends login mode. An end that lands while a start is still opening its tab returns login mode to idle at once and closes that tab, withdrawing the start. An
 * end of an active session moves it to closing, so the readers of the session answer inactive at once while the login still counts as on screen, closes the
 * login tab (if still open) under LOGIN_CLOSE_BOUND_MS, settles the browser window against the visibility policy, which minimizes it, and only then returns to
 * idle, unless a browser-loss clear, or a start made after it, moved the state on meanwhile, which the end leaves standing. The login-end observer runs once
 * the closing state has given way, to idle or to a state set meanwhile, and a browser still marked unable to start captures, its mark not yet cleared by a
 * re-check, is then handed to its idle relaunch, which the session held off. A failing step's error reaches the caller at that same point, the observer and the
 * relaunch skipped. This function is safe to call multiple times or when login mode is not active, and an end that finds another end closing returns at once.
 *
 * Called by:
 * - User clicking "Done" in the web UI (POST /auth/done)
 * - The end of a profile test (POST /config/profiles/test/done)
 * - Tab close detection (user closes the tab manually)
 * - 15-minute timeout
 *
 * Note: The browser disconnect handler uses clearLoginState() instead of endLoginMode() because the browser is already gone and page close/minimize would fail.
 */
export async function endLoginMode(): Promise<void> {

  const ended = state;

  // Nothing to end, or an end already closing the session's tab, which runs its own observer and relaunch.
  if((ended.kind === "idle") || (ended.kind === "closing")) {

    return;
  }

  // An opening claim has no session to settle, observe or relaunch after: the end returns login mode to idle at once, closes the tab, and the start reads the
  // withdrawal once its await settles and answers it.
  if(ended.kind === "opening") {

    transition({ kind: "idle" });
    await closeLoginPage(ended.page);

    return;
  }

  /* Leave the active state before the close. The transition disposes the countdown, and the tab's own close event, which fires while the close below is in
   * flight, finds no active session to end, so this end alone runs the observer and the relaunch for the session it ended. The login stays on screen through
   * the close and the window's settling, and the finally returns to idle only while the state is still this end's own, so a browser-loss clear meanwhile, and a
   * start made after it, are never undone.
   */
  const closing: LoginState = { kind: "closing" };

  transition(closing);

  try {

    await boundedWait(closeLoginPage(ended.page), LOGIN_CLOSE_BOUND_MS, { clock: loginClock() });

    // Settle the browser window against the policy, which reads the session as over.
    if(loginDeps?.getBrowserInstance()?.connected) {

      await loginDeps.syncWindowVisibility();
    }
  } finally {

    if(holdsClaim(closing)) {

      transition({ kind: "idle" });
    }
  }

  LOG.info("Login mode ended.");

  // Notify the login-end observer with the ended session's service and URL, read from the active session this end captured before it entered closing, since
  // the closing state carries neither. Fire-and-forget: a throwing observer is contained so it cannot break login teardown.
  tellObserver("login-end", loginModeEndObserver, { service: ended.service, url: ended.url });

  /* A marked browser's idle relaunch skips while a login session is active, so the session's end is the earliest moment it can run. It runs once the end's
   * closing state has given way, to idle or to a state set meanwhile, as the observer does, so the relaunch's own login guard never meets this session.
   * clearLoginState, the disconnect path, has no browser left to relaunch, so it asks for nothing.
   */
  void loginDeps?.restartBrowserIfImpairedAndIdle();
}

/**
 * Returns whether a login session is active. Used by the stream handler to block new stream requests during login. A start still opening its tab has not begun a
 * session, and an end closing its tab has finished one, so each reads inactive here.
 * @returns True if login mode is active, false otherwise.
 */
export function isLoginModeActive(): boolean {

  return state.kind === "active";
}

/**
 * Returns whether a login is on screen: from a start's claim, through the session, until its end has closed the tab and settled the window. The browser
 * restart's tick and its final guard (browserAdapter.ts) read it, so no relaunch closes the browser under a login that is still opening its tab or closing it, and the
 * automatic login, the cookie carry and precaching's page readings each hold off while it reads true. The readers of the session itself answer from the active
 * state alone.
 * @returns True while login mode is opening, active or closing.
 */
export function isLoginOnScreen(): boolean {

  return state.kind !== "idle";
}

/**
 * Returns the current login status including whether active, the URL being used, and when login started. Used by the /auth/status API endpoint. Only an active
 * session reports a URL and a start time, so a start still opening its tab reads the same as no login at all.
 * @returns Login status object.
 */
export function getLoginStatus(): LoginStatus {

  if(state.kind !== "active") {

    return { active: false, startTime: null, url: null };
  }

  return {

    active: true,
    startTime: state.startTime,
    url: state.url
  };
}

/**
 * Returns the active login page if login mode is currently active. Used by the profile test flow to evaluate CSS selectors against the live page DOM.
 * @returns The login page, or null if login mode is not active.
 */
export function getLoginPage(): Nullable<Page> {

  if(state.kind !== "active") {

    return null;
  }

  return state.page;
}

/**
 * Clears login mode without attempting any browser operations. Used by the browser disconnect handler when the browser has already crashed - calling
 * endLoginMode() would fail because it tries to close the page and minimize the browser, which are impossible when the browser is gone. The clear goes through
 * transition() from any state, so an active session's countdown is disposed with it, a start still opening its tab is withdrawn, closing that tab itself once
 * its await settles, and an end still closing its tab finds the state is another's and leaves it.
 * @returns True if login mode was active and was cleared, false if it was not active.
 */
export function clearLoginState(): boolean {

  const active = (state.kind === "active");

  transition({ kind: "idle" });

  return active;
}
