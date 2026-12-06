/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sharedWindow.ts: PrismCast's shared Chrome window: its recorded identity, its resting tab and reinstatement, the visibility pass and the discovery page it opens.
 */

import type { Browser, Page } from "puppeteer-core";
import { LOG, formatError, isGracefulShutdown, runOutsideStreamContext, timeoutSignal, withDisposingBound, withEvaluateBound } from "../../utils/index.ts";
import { identifyTab, minimizeWindow, openSharedWindowTab, readWindows, unminimizeWindow } from "./tabs.ts";
import type { CaptureExtension } from "../../capture/index.ts";
import type { EvaluateOptions } from "../../utils/index.ts";
import type { Nullable } from "../../types/index.ts";
import type { SharedWindowTabDeps } from "./tabs.ts";
import { createWindowVisibilitySync } from "./windowSync.ts";
import { getBrowserInstance } from "../chrome/browserAccess.ts";
import { getCaptureExtension } from "../../capture/index.ts";
import { isLoginModeActive } from "./loginMode.ts";

/* Which window is the shared one, keyed on the browser that owns it: the capture extension's id for the window, the id every read of the window and every
 * command to it goes through, and the window the open lands each tab in.
 *
 * Keyed on the browser, so an entry dies with the browser holding it and a relaunch records its own. The launch writes it, and so does a renewal once the window
 * it names has closed under a browser that kept running, each reading it from a tab this process created in that window. An id read from a window the user opened
 * is exactly what would place a capture tab in the wrong window, so there is deliberately no way to write one from any other tab. A renewal whose new window cannot
 * be read drops any entry still recorded, the closed window's, and whenever the launch's or a renewal's read fails, the next resolve writes the entry from the
 * resting tab that one kept.
 *
 * The window is gone once the extension's list of windows does not carry its id, which rests on Chrome's documented contract that a window's id is unique within a
 * browser session, so a new window never takes the id of one that closed.
 */
const sharedWindowIds = new WeakMap<Browser, number>();

// The bound one look at the windows runs under: the capture extension's answer to a read or a command, and the identification of the tab a record reads the
// window from. A look the worker has not answered within it fails, rather than holding a resolve, a reinstatement or a window pass on a worker that stopped.
const WINDOW_LOOK_TIMEOUT_MS = 5000;

/**
 * What a browser's shared window is kept through: the lookup its capture extension is reached by, for every look at its windows, and the open a closed resting
 * tab's successor goes through while the windows can be read.
 */
export interface SharedWindowDeps {

  readonly getCaptureExtension: typeof getCaptureExtension;
  readonly open: typeof openSharedWindowTab;
}

// The production collaborators.
const defaultSharedWindowDeps: SharedWindowDeps = { getCaptureExtension, open: openSharedWindowTab };

// A browser's resting tab, what its window is kept through, and whether its close has been heard, which Puppeteer reports before the page reads as closed.
interface RestingTab {

  closed: boolean;
  readonly deps: SharedWindowDeps;
  readonly page: Page;
}

// The resting tab each browser keeps. See keepRestingTab.
const restingTabs = new WeakMap<Browser, RestingTab>();

// The reinstatement under way on each browser, which a close and the resolves and window passes around it share. See reinstateSharedWindow.
const sharedWindowReinstatements = new WeakMap<Browser, Promise<number | undefined>>();

// The shared window a window pass acts on: the browser whose capture extension carries the command, and the window's id there.
interface SharedWindowHandle {

  readonly browser: Browser;
  readonly windowId: number;
}

/**
 * Runs one look at a browser's windows through its capture extension, under the look's own bound.
 * @param browser - The browser whose windows are looked at.
 * @param look - The look, handed the browser's capture extension and the bound's signal.
 * @returns What the look answers.
 * @throws When the browser has no capture extension, the look fails, or the bound lapses first.
 */
async function lookAtWindows<T>(browser: Browser, look: (extension: CaptureExtension, signal: AbortSignal) => Promise<T>): Promise<T> {

  const bound = timeoutSignal(WINDOW_LOOK_TIMEOUT_MS);

  try {

    return await look((restingTabs.get(browser)?.deps ?? defaultSharedWindowDeps).getCaptureExtension(browser).extension, bound.signal);
  } finally {

    bound.cancel();
  }
}

/**
 * Records which window the shared one is, reading it from a tab this process created in it: the extension names the tab, the open's own id for a tab it opened
 * and an identification for any other, and the window is the one the extension lists that tab in. This is the one way an identity is written.
 * @param browser - The browser whose shared window is being recorded.
 * @param page - A tab that sits in that window.
 * @returns True when the window was read and recorded.
 */
async function recordSharedWindow(browser: Browser, page: Page): Promise<boolean> {

  let windowId: number | undefined;

  try {

    windowId = await lookAtWindows(browser, async (extension, signal): Promise<number | undefined> => {

      const tabId = await identifyTab(page, extension, signal);

      return (await readWindows(extension, signal)).find((window) => window.tabs.includes(tabId))?.id;
    });
  } catch(error) {

    LOG.debug("browser:lifecycle", "The shared browser window could not be identified, so capture tabs will open wherever Chrome places them: %s.",
      formatError(error));

    return false;
  }

  if(windowId === undefined) {

    LOG.debug("browser:lifecycle", "The shared browser window could not be identified, so capture tabs will open wherever Chrome places them.");

    return false;
  }

  sharedWindowIds.set(browser, windowId);

  return true;
}

/**
 * Reads whether the window recorded for a browser is still open: whether the capture extension's list of windows carries its id. Puppeteer's page list plays no
 * part, because it can stop listing a tab Chrome still holds, and a window read through it would read as empty while it stands.
 * @param browser - The browser whose recorded window is read.
 * @returns True while the window stands, false once it is gone, and undefined when no window was recorded.
 * @throws When the windows could not be read.
 */
async function isSharedWindowOpen(browser: Browser): Promise<boolean | undefined> {

  const windowId = sharedWindowIds.get(browser);

  if(windowId === undefined) {

    return undefined;
  }

  return lookAtWindows(browser, async (extension, signal): Promise<boolean> => (await readWindows(extension, signal)).some((window) => window.id === windowId));
}

/**
 * Keeps the launch's resting tab and records the window it sits in as the shared one. The launch path calls it with the tab it opened that window with, so
 * every browser this process publishes carries the answer before anything asks for a capture tab. The tab is kept whatever the read answers, because a browser
 * left with no page stops answering, and a window that could not be read here is read from the tab again at the next resolve.
 * @param browser - The browser whose shared window is being recorded.
 * @param page - The launch's resting tab.
 * @param deps - What the window is kept through. Defaults to the production collaborators; a test injects its own.
 */
export async function noteSharedWindow(browser: Browser, page: Page, deps: SharedWindowDeps = defaultSharedWindowDeps): Promise<void> {

  keepRestingTab(browser, page, deps);
  await recordSharedWindow(browser, page);
}

/**
 * Keeps a page as the browser's resting tab, so Chrome always has a page open: when the tab closes, the reinstatement puts another in its place. A browser whose
 * last page closes through a stream's teardown, while it stays connected, stops answering CDP within seconds and ignores SIGTERM (measured 2026-11-03), and a
 * tab that outlives every stream is what keeps a page open.
 * @param browser - The browser the tab belongs to.
 * @param page - The tab to keep.
 * @param deps - What the window is kept through.
 */
function keepRestingTab(browser: Browser, page: Page, deps: SharedWindowDeps): void {

  const kept: RestingTab = { closed: false, deps, page };

  restingTabs.set(browser, kept);
  page.once("close", () => {

    kept.closed = true;
    ensureRestingTab(browser);
  });
}

/**
 * Starts the reinstatement once the browser's resting tab has closed, or joins the one under way, without waiting on it. The tab's close calls this, and so does
 * every resolve and window pass, so a close refused during a shutdown or before the browser was published, and a successor whose open failed, are each made
 * good the next time PrismCast looks for its window. A tab that closed before its listener was attached reads as closed here.
 * @param browser - The browser whose resting tab is checked.
 */
function ensureRestingTab(browser: Browser): void {

  const kept = restingTabs.get(browser);

  if(kept && isRestingTabClosed(kept)) {

    void reinstateSharedWindow(browser);
  }
}

/**
 * Reads whether a resting tab has closed: its close was heard, which Puppeteer reports before the page reads as closed, or its page reads closed, which a tab
 * that closed before its listener was attached does without ever being heard. Every look at whether the resting tab stands goes through it, so what starts or
 * renews a reinstatement and what the resolve records from can never disagree about the tab.
 * @param resting - The resting tab.
 * @returns True once the tab has closed.
 */
function isRestingTabClosed(resting: RestingTab): boolean {

  return resting.closed || resting.page.isClosed();
}

/**
 * Starts the reinstatement of a browser's shared window, or joins the one under way, so one runs per browser at a time. A shutdown and a restart unpublish the
 * browser before Chrome closes its pages, so none starts for a browser that is shutting down or not the published one. The reinstatement is recorded before it
 * starts, so nothing it calls on the way to its first wait can start a second one, and it runs as no stream's work, because the stream whose look starts it
 * is only the first of the callers that rely on it.
 * @param browser - The browser whose shared window is reinstated.
 * @returns The shared window's id once the reinstatement ends, or undefined when it leaves none, or when it could not read the windows and so cannot confirm the
 * id still recorded.
 */
function reinstateSharedWindow(browser: Browser): Promise<number | undefined> {

  const running = sharedWindowReinstatements.get(browser);

  if(running) {

    return running;
  }

  if(!isReinstatable(browser)) {

    return Promise.resolve(undefined);
  }

  const reinstatement = Promise.withResolvers<number | undefined>();

  sharedWindowReinstatements.set(browser, reinstatement.promise);
  reinstatement.resolve(runOutsideStreamContext(async () => runSharedWindowReinstatement(browser)).finally(() => { sharedWindowReinstatements.delete(browser); }));

  return reinstatement.promise;
}

// What a reinstatement's read of the windows found: the recorded window gone or standing, no window recorded to read, or windows that could not be read.
type SharedWindowReading = "gone" | "standing" | "unread" | "unrecorded";

/**
 * Gives a browser back what its shared window needs. A window that is gone gets a window opened in its place with its tab kept as the resting tab, so no
 * successor opens beside it, and so does a browser with none recorded once its resting tab has closed. A resting tab that closed while its window stands gets
 * one successor, and a successor that has closed by the time it is kept gets one of its own in turn, since nothing would hear its close.
 *
 * With none recorded and the resting tab standing, nothing is renewed and no window is answered. Such a reinstatement comes from a resolve that read the window
 * gone just before a renewal whose record failed dropped the id: the next resolve records the window that renewal opened from the tab it kept, where a second
 * renewal would leave that window open, unrecorded and never commanded. Renewing with none recorded only once the resting tab has closed is the exact complement
 * of the resolve's record, which takes a standing tab, so nothing records while a renewal runs.
 *
 * A window that cannot be read renews nothing, since it may still stand, and each closed resting tab gets its successor as a plain page at once, so Chrome keeps
 * a page whatever the capture extension's worker answers. The open would read the windows again first, landing the same plain page on a worker that still fails
 * and the tab in the shared window on one that answers, and that placement is given up so Chrome is never left without a page for a second look, which on a
 * worker that stopped answering waits out its own bound. Such a reinstatement answers no window rather than the id still recorded, which it cannot confirm: that
 * id names the window a waiting resolve read gone, or one a renewal recorded since that resolve's read, and a resolve answered none lapses into one plain page.
 *
 * A shutdown or a restart can begin while it runs, so whether the browser is still the published one, with no shutdown begun, is read again before anything
 * opened is kept.
 * @param browser - The browser whose shared window is reinstated.
 * @returns The shared window's id, or undefined when the reinstatement leaves none, when it could not read the windows, or when it found none recorded beside a
 * standing resting tab.
 */
async function runSharedWindowReinstatement(browser: Browser): Promise<number | undefined> {

  let reading: SharedWindowReading;

  try {

    const open = await isSharedWindowOpen(browser);

    reading = (open === undefined) ? "unrecorded" : (open ? "standing" : "gone");
  } catch(error) {

    LOG.debug("browser:lifecycle", "PrismCast's browser window could not be read to reinstate it: %s.", formatError(error));

    reading = "unread";
  }

  const resting = restingTabs.get(browser);

  if((reading === "gone") || ((reading === "unrecorded") && resting && isRestingTabClosed(resting))) {

    return renewSharedWindow(browser);
  }

  for(let kept = restingTabs.get(browser); kept && isRestingTabClosed(kept); kept = restingTabs.get(browser)) {

    // eslint-disable-next-line no-await-in-loop -- A successor opens only once the one before it was kept and found closed.
    if(!(await openRestingTabSuccessor(browser, kept, (reading === "unread") ? "plain" : "open"))) {

      break;
    }
  }

  return (reading === "standing") ? sharedWindowIds.get(browser) : undefined;
}

/**
 * Reports whether a reinstatement may open or keep anything for a browser: only for the published browser, and never once a shutdown has begun.
 * @param browser - The browser being reinstated.
 * @returns True when the browser is the published one and no shutdown has begun.
 */
function isReinstatable(browser: Browser): boolean {

  return !isGracefulShutdown() && (getBrowserInstance() === browser);
}

// How a closed resting tab's successor is made: through the tab's open, which lands it in the shared window, or as a plain page, wherever Chrome puts it.
type SuccessorCreate = "open" | "plain";

/**
 * Opens one successor of a resting tab that closed while its window stands, or may stand, made the way its caller names. A successor made through the tab's
 * open lands unselected in the shared window, and the open resolves that window by reading alone, so the open a reinstatement makes never starts or waits on a
 * reinstatement of its own. A plain successor, for a window that could not be read, is created at once wherever Chrome puts it, for the reason the
 * reinstatement's comment gives. A successor the open could not place, or a plain one, is kept where Chrome put it, a blank tab there.
 * @param browser - The browser the closed tab belonged to.
 * @param closed - The resting tab that closed.
 * @param create - How the successor is made: through the tab's open, or as a plain page.
 * @returns True when a successor was kept in its place.
 */
async function openRestingTabSuccessor(browser: Browser, closed: RestingTab, create: SuccessorCreate): Promise<boolean> {

  let page: Page;

  try {

    if(create === "plain") {

      page = await createPlainPage(browser);
    } else {

      page = await closed.deps.open(browser, { deps: { getCaptureExtension: closed.deps.getCaptureExtension, resolveWindow: findSharedWindow } });
    }
  } catch(error) {

    LOG.debug("browser:lifecycle", "The resting tab's successor could not be opened: %s.", formatError(error));

    return false;
  }

  if(!isReinstatable(browser)) {

    await closeUnkeptTab(page);

    return false;
  }

  keepRestingTab(browser, page, closed.deps);

  LOG.debug("browser:lifecycle", "The resting tab closed, so another was opened in its place.");

  return true;
}

/**
 * Answers the recorded window while the capture extension lists it, by reading alone, the resolver a successor's open takes, so that open never comes back into the
 * reinstatement that made it.
 * @param browser - The browser to resolve a window in.
 * @returns The window's id, or undefined when the extension does not list it or none was recorded.
 */
async function findSharedWindow(browser: Browser): Promise<number | undefined> {

  return (await isSharedWindowOpen(browser)) ? sharedWindowIds.get(browser) : undefined;
}

/**
 * Creates a window of PrismCast's own and answers its one tab. The window opens minimized, the state the visibility policy rests it in, as a background target,
 * so it neither comes on screen nor takes focus. The launch opens the shared window this way, Chrome having started with none, and so does a renewal once the
 * shared window has closed. A tab that lands after the bound gave up is closed as it arrives.
 * @param browser - The browser to open the window in.
 * @param options - The bound the create waits under.
 * @returns The new window's tab.
 */
export async function createSharedWindow(browser: Browser, options: EvaluateOptions = {}): Promise<Page> {

  return withDisposingBound(() => browser.newPage({ background: true, type: "window", windowBounds: { windowState: "minimized" } }), async (late) => late?.close(),
    options);
}

/**
 * Creates a page the plain way, wherever Chrome's rule puts it, as a background target so it takes no focus. Capability detection takes one when no page is open,
 * and so does a closed resting tab's successor when the windows cannot be read. A page that lands after the bound gave up is closed as it arrives, since nothing
 * else holds it.
 * @param browser - The browser to create the page in.
 * @returns The page.
 */
export async function createPlainPage(browser: Browser): Promise<Page> {

  return withDisposingBound(() => browser.newPage({ background: true }), async (late) => late?.close());
}

/**
 * Opens a window of the browser's own in place of a shared window that is gone, records it, and keeps its tab as the resting tab. The window opens as the
 * launch's does, and the next window pass applies the policy. Its tab is unmanaged, as the launch's is.
 *
 * The tab is kept whether or not its window could be read, because a browser left with no page stops answering and this tab may be the one page Chrome has. A
 * window that could not be read drops any id still recorded, since that id names the window that closed and a pass would command it, which leaves the state a
 * launch whose read failed leaves: the next resolve records the window from the kept tab, and until one can, each open lapses into a plain page. A renewal begun
 * with no id recorded has none to drop. Nothing else records while a renewal runs, so the drop erases no other caller's record. A renewal begun with the closed
 * window's id held runs beside no record, since no resolve records over a held id. One begun with none recorded runs only once the resting tab has closed, since
 * the reinstatement renews with none recorded only then, and no resolve records from a closed tab. Only a browser shutting down or not the published one has the
 * tab closed, read once the record settles, since that browser is on its way out and keeps nothing opened for it.
 * @param browser - The browser to renew the shared window of.
 * @returns The new window's id, or undefined when no window could be opened or kept, or its window could not be read.
 */
async function renewSharedWindow(browser: Browser): Promise<number | undefined> {

  let restingTab: Page;

  try {

    restingTab = await createSharedWindow(browser);
  } catch(error) {

    LOG.debug("browser:lifecycle", "A new browser window could not be opened for PrismCast's tabs: %s.", formatError(error));

    return undefined;
  }

  const recorded = await recordSharedWindow(browser, restingTab);

  if(!isReinstatable(browser)) {

    await closeUnkeptTab(restingTab);

    return undefined;
  }

  if(!recorded) {

    sharedWindowIds.delete(browser);
  }

  keepRestingTab(browser, restingTab, restingTabs.get(browser)?.deps ?? defaultSharedWindowDeps);

  LOG.info("PrismCast opened a new Chrome window of its own, minimized, having none to open its tabs in.");

  return sharedWindowIds.get(browser);
}

/**
 * Closes a tab a reinstatement opened and does not keep. A close that fails is logged at debug and nothing more, since the browser may already have taken the tab
 * with it.
 * @param page - The tab to close.
 */
async function closeUnkeptTab(page: Page): Promise<void> {

  try {

    await withEvaluateBound(() => page.close());
  } catch(error) {

    LOG.debug("browser:lifecycle", "A tab PrismCast opened and did not keep could not be closed: %s.", formatError(error));
  }
}

/**
 * Answers the window a new tab opens in: the one this process recorded while the capture extension lists it, or, once it is gone, the window a reinstatement opens
 * in its place. A window the user opened is never taken for the shared one.
 *
 * Every resolve looks after the resting tab first, starting the reinstatement when it has closed, and records the window from it while none is recorded, which a
 * launch or a renewal whose read failed leaves. A resolve that finds the window gone waits on the reinstatement, and every caller that finds it gone meanwhile
 * joins that one, as does a resolve that finds no window recorded while a closed resting tab's renewal is under way. A record or a read that fails answers no
 * window and starts nothing, since a window that could not be read may still stand.
 * @param browser - The browser to resolve a window in.
 * @returns The window's id, or undefined: when none is recorded and none can be recorded from the resting tab; when its own read of the windows fails; when the
 * window is gone and the browser is shutting down or not the published one, the closed window's id staying recorded, though such a browser is answered its
 * window's id while that window stands; or when the reinstatement it waits on could not read the windows, found the gone window's id dropped beside a standing
 * resting tab, or could not open, record or keep a window in the gone one's place.
 */
export async function resolveSharedWindow(browser: Browser): Promise<number | undefined> {

  ensureRestingTab(browser);

  const resting = restingTabs.get(browser);

  if(!sharedWindowIds.has(browser) && resting && !isRestingTabClosed(resting)) {

    await recordSharedWindow(browser, resting.page);
  }

  let open: boolean | undefined;

  try {

    open = await isSharedWindowOpen(browser);
  } catch(error) {

    LOG.debug("browser:lifecycle", "PrismCast's browser window could not be read to open a tab in: %s.", formatError(error));

    return undefined;
  }

  return (open === false) ? reinstateSharedWindow(browser) : (sharedWindowIds.get(browser) ?? sharedWindowReinstatements.get(browser));
}

/* The window answer an open needs and cannot reach for itself: tabs.ts speaks to the capture extension and does not know which window is PrismCast's, so
 * the resolver arrives from this module, which records and keeps it. One record, referenced by every call site, because every call site wants the identical answer.
 */
export const SHARED_WINDOW_TOPOLOGY: SharedWindowTabDeps = { resolveWindow: resolveSharedWindow };

/* The one window-presentation executor for the process lifetime. Its collaborators are login mode's own flag, the one input the policy reads, the shutdown
 * gate, the capture extension's window commands, and a resolver built on the installed adapter's published browser.
 *
 * A command names the window by the id this process recorded and goes through the browser's capture extension, which acts on that window and no other, so a pass
 * moves PrismCast's own window and never one the user opened, and needs no page in that window to carry it. A browser with no window recorded holds nothing this
 * executor presents, so the pass is skipped, and a recorded window that has closed refuses the command, which ends the pass. Giving the browser its window again
 * is the reinstatement's, which the resting tab's close, a resolve that finds the window gone, and every pass's look at the resting tab each start.
 *
 * The instance stays private to this module and every caller reaches it through the exported function just below. A function declaration is hoisted, so the
 * setLoginDeps call in browserAdapter.ts's module body reads that function whatever order the modules evaluate in, where a bare exported const could leave the
 * reader in the temporal dead zone.
 */
const windowVisibilitySync = createWindowVisibilitySync<SharedWindowHandle>({

  isLoginModeActive,
  isShuttingDown: isGracefulShutdown,
  minimize: async ({ browser, windowId }: SharedWindowHandle): Promise<void> => lookAtWindows(browser, async (extension, signal) => minimizeWindow(extension,
    windowId, signal)),

  resolveWindow: async (): Promise<Nullable<SharedWindowHandle>> => {

    const browser = getBrowserInstance();

    if(!browser?.connected) {

      return null;
    }

    ensureRestingTab(browser);

    const windowId = sharedWindowIds.get(browser);

    return (windowId === undefined) ? null : { browser, windowId };
  },
  unminimize: async ({ browser, windowId }: SharedWindowHandle): Promise<void> => lookAtWindows(browser, async (extension, signal) => unminimizeWindow(extension,
    windowId, signal))
});

/**
 * Brings the shared browser window into agreement with the visibility policy. This is the one entry point every layer uses - streaming, recovery, login and
 * precaching all call it and none of them decide window state themselves. A window PrismCast opens, at a launch or a renewal, opens minimized, the state the
 * policy rests it in. The pass acts on the window this process recorded, so no caller hands it a page.
 * @returns A promise that resolves once a pass that began at or after this call has completed.
 */
export async function syncWindowVisibility(): Promise<void> {

  return windowVisibilitySync();
}

/**
 * Opens a page for a channel guide discovery walk as a background tab of the shared browser window, and presents it for the page's whole life.
 *
 * A document renders only while Chrome presents it: the active tab of a window the desktop is showing, or a page Chrome counts as captured. The shared window
 * rests minimized whenever no sign-in holds it on screen, with its selected tab belonging to the user. A guide walk needs its page to render - an observer-driven
 * channel rail fills its tiles from rendering updates, a virtualized grid re-renders as the walk scrolls it, and every wait the walk makes polls on the page's
 * animation frames - yet it is never captured, so it has no claim on the shared window's presentation and no business moving the user's selection. Focus
 * emulation resolves the presentation: Chrome counts a focus-emulated page as captured and presents it whatever its window's state, and Puppeteer's own
 * emulateFocusedPage carries the mechanism, on the page's own session. A focus-emulated background tab of the minimized shared window delivered 91 animation
 * frames per two seconds against 106 for the same tab with the window restored, while the same tab left as the minimized window's selected tab delivered 2 to 3
 * (measured 2026-10-10 on production).
 *
 * The tabs.ts module opens the tab unselected in the shared window, whatever that window's state, which is what keeps the discovery tab from ever being the
 * window's selected tab. The caller declares the layout surface on the page and owns its registration, and closing the page closes the tab.
 * @param browser - The browser to open the tab in.
 * @param open - The injected open that places the tab. Defaults to the tabs.ts module's own; a test injects a recording one.
 * @returns The page, as a background tab of the shared window, or a page created the plain way when the open could not place the tab there.
 * @throws A refused focus emulation, or what the injected open itself rejects with.
 */
export async function createDiscoveryPage(browser: Browser, open: typeof openSharedWindowTab = openSharedWindowTab): Promise<Page> {

  const page = await open(browser, { deps: SHARED_WINDOW_TOPOLOGY });

  /* The page is presented from before its first load, so every wait a walk makes - a visible selector, a condition polled from inside the page - runs as it
   * would in a window the desktop is showing. Chrome counts a focus-emulated page as captured, which is what presents its document, and Puppeteer keeps the
   * state on the page's own session for as long as the page lives (measured 2026-09-13). A page that refuses the emulation is one no walk can use, and nothing
   * else holds it yet - the caller never receives it and the managed-page sweep never sees it - so the creator closes it before the failure propagates.
   */
  try {

    await page.emulateFocusedPage(true);
  } catch(error) {

    try {

      await page.close();
    } catch {

      // The page is already gone, which is the state the close was asking for.
    }

    throw error;
  }

  LOG.debug("browser:lifecycle", "Opened the discovery page as a background tab of the shared browser window.");

  return page;
}
