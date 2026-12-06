/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabs.ts: PrismCast's conversation with the capture extension about tabs and windows: naming a page's tab, opening tabs in the shared window, and reading
 * and setting the browser's windows.
 *
 * A tab capture needs no selection at all, because its recording names the tab by id, so what a capture start takes from this module is the identification alone.
 * The one tab PrismCast selects is a login's, which its open asks for selected because a human has to see and click it.
 *
 * Every window PrismCast reads or sets goes through this module too, by the extension's own window ids: one read lists every window with its state and the ids
 * of its tabs, so which window a tab sits in and whether a window still stands are each answered from the table Chrome keeps for its extensions, never from
 * Puppeteer's page list, which can stop listing a tab Chrome still holds, and never through a session attached to a page.
 *
 * This module also opens tabs in the shared window, because the extension's chrome.tabs.create is what lands a tab in a named window, selected only as asked. An
 * open's ceiling that lapses leaves more behind than the tab the open can see. The evaluate that asked Chrome for the tab keeps running inside the browser after
 * the local wait has ended, so a worker that was merely slow can land its tab after the open has already scanned for one and created its page the plain way.
 * A tab that arrives then is registered nowhere: the staleness sweep never judges it, and it holds a renderer for as long as the browser lives. A timer would
 * have to guess how long to keep watching for one, so the browser's own target events do the watching instead - every open marks the URL of the tab it asks
 * for, and a marked tab no pass is waiting for belongs to nobody, which is the whole of what installStrayOpenTabReaper closes.
 */

import type { Browser, Page, Target } from "puppeteer-core";
import { LOG, formatError, formatProseDuration, isCategoryEnabled, pollUntil, runOutsideStreamContext, timeoutSignal, waitWithTimeout, withDisposingBound,
  withEvaluateBound } from "../../utils/index.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { CaptureExtension } from "../../capture/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import { TargetType } from "puppeteer-core";
import type { WindowVisibility } from "./windowSync.ts";
import { getCaptureExtension } from "../../capture/index.ts";

/* The capture extension's worker can reach the chrome.* APIs, and this Node program cannot. Declaring the tabs and windows namespaces at module scope rather than in the
 * project's global declarations keeps them spellable in exactly the one file whose evaluate callbacks execute inside that worker, which is the same reason the
 * capture module declares the worker's recording entry points at the module scope of the files that evaluate them.
 */
declare const chrome: {

  tabs: {

    create(properties: { active: boolean; url: string; windowId: number }): Promise<ExtensionTab>;
    query(query: { windowId?: number }): Promise<ExtensionTab[]>;
  };

  windows: {

    getAll(query: { populate: boolean }): Promise<ExtensionWindow[]>;
    update(windowId: number, properties: { state: WindowVisibility }): Promise<ExtensionWindow>;
  };
};

// Constants.

// The failure when the extension cannot name the tab a page is showing in, which fails a capture start before anything is started. It carries the phrase
// "capture extension" on purpose: streaming/recovery/recovery.ts classifies a capture-start failure as capture infrastructure by substring, which is what earns a 503
// back-off and a re-verification of the browser rather than a 500 the client would not retry.
export const TAB_NOT_FOUND_MESSAGE = "The capture extension could not find the page's tab.";

// How long an open waits for the tab it asked for to show up as a target. Chrome has already been told to open it, so this bounds an event arriving rather than
// any work: an open with no target by now is one that produced none.
export const OPEN_TARGET_WAIT_MS = 3000;

// The ceiling on a whole open, its one retry included. It sits under the deadline a capture start already runs under, so an open that lapses still leaves the
// caller that is waiting on it time to get a page the plain way.
const OPEN_CEILING_MS = 8000;

// How many times an open resolves a window and asks for its tab. The second pass is the retry a wrong-window tab and a window that closed before the create landed
// both earn: each is evidence about the window rather than about the open, so resolving again is the only thing worth doing differently.
const OPEN_ATTEMPTS = 2;

// The marker every opened tab wears ahead of its pass's own serial. It is written once here because everything that reasons about a marked tab has to agree on
// it: the open that asks Chrome for the URL, the scan that looks the tab up among the browser's pages, and the reaper that judges a target by its URL alone.
const OPEN_NONCE_PREFIX = "prismcast-open-";

// The whole of the URL prefix a marked tab carries. The reaper tests a target's URL against it and reads the pass's nonce out of what follows.
const OPEN_NONCE_URL_PREFIX = "about:blank#" + OPEN_NONCE_PREFIX;

// The marker every identification's title token wears ahead of its serial, so a write that finds one in a page's title knows a token of ours from the page's own title.
const TITLE_TOKEN_PREFIX = "prismcast-tab-";

// The wait between one read of a window's state and the next while a state change is confirmed. This is a cadence rather than a settle - nothing is being given
// time to happen, Chrome is simply being asked again - and the measured macOS restore completes in roughly a quarter second, so a genuine restore costs about ten
// reads and a window already on screen costs exactly one.
export const WINDOW_STATE_POLL_MS = 25;

// The bound on how long a restore may take to report itself complete. Eight times the measured restore, so a lapse is a genuine fault worth a warning rather than
// a slow-but-healthy transition. Lapsing never blocks the caller: capture proceeds against whatever state Chrome reports.
export const WINDOW_RESTORE_CEILING_MS = 2000;

// Types.

// A tab as the extension reports it. Every field is optional in Chrome's own API, so a read is narrowed before anything depends on it.
interface ExtensionTab {

  readonly id?: number;
  readonly pendingUrl?: string;
  readonly title?: string;
  readonly url?: string;
  readonly windowId?: number;
}

// A window as the extension reports it, its tabs included when the read asks for them. Every field is optional in Chrome's own API, as a tab's are.
interface ExtensionWindow {

  readonly id?: number;
  readonly state?: string;
  readonly tabs?: ExtensionTab[];
}

/**
 * A window as a read of the browser's windows answers it: its id, the state Chrome reports for it, and the ids of the tabs it holds.
 */
export interface WindowReading {

  readonly id: number;
  readonly state: Nullable<string>;
  readonly tabs: readonly number[];
}

/**
 * The collaborators an open runs through: the shared window's resolver and the capture module's lookup this module already talks to. Which window is PrismCast's
 * own is recorded and kept by browser/window/sharedWindow.ts, which this module does not import, so the resolver carries no default at all and arrives from a call site
 * that reads it from browser/window/sharedWindow.ts.
 */
export interface SharedWindowTabDeps {

  // The capture module's lookup for the browser's capture extension. Defaults to the real one.
  readonly getCaptureExtension?: typeof getCaptureExtension;

  // Answers the extension's id of the window to open in, or undefined when the browser has no window of PrismCast's own to open in.
  readonly resolveWindow: (browser: Browser) => Promise<number | undefined>;
}

/**
 * Per-call context for an open: how long it may take, the clock that ceiling runs on, the collaborators it runs through, and whether its tab takes the selection.
 */
export interface OpenSharedWindowTabContext {

  // The ceiling on the whole open. Defaults to this module's own, which sits under the deadline a capture start runs under.
  readonly ceilingMs?: number;

  // The time port the ceiling runs on, what is left of it read as a difference of its monotonic readings. Defaults to the system clock; tests inject a
  // virtual clock.
  readonly clock?: Clock;

  // The shared window's resolver and the capture module's lookup.
  readonly deps: SharedWindowTabDeps;

  // Whether the tab becomes its window's selected tab, as a login's does. Defaults to false, which leaves the window's selection where it is.
  readonly select?: boolean;
}

/* The tab id each page is known by, cached for the page's life from the create that opened it or from an identification. A tab id survives navigation, so one answer
 * per page is enough - while the window that tab sits in can change under us at any time (a user can drag a tab into another window), which is why no window is
 * cached beside the id.
 */
const tabIds = new WeakMap<Page, number>();

// The identification under way on each page. One writes a token into the page's title and puts the title back, so two on one page would overwrite each other's
// token, and callers can ask for the same page's tab at once.
const identifications = new WeakMap<Page, Promise<number>>();

/* Each page's own title, as the latest identification's write learned it. A write whose caller stopped waiting leaves its token in the title until its late restore
 * lands, so a later write can find that token where the page's own title belongs, and takes the page's own title from here instead.
 */
const ownTitles = new WeakMap<Page, string>();

// The counter behind each identification's title token. It only moves forward, so no two identifications in this process can match one another's marker.
let nextTitleToken = 0;

// The counter behind each open's nonce. It only moves forward for the same reason the title token's does: two opens must never be able to wait for one another's
// tab, and the nonce is the whole of what tells them apart.
let nextOpenNonce = 0;

/* The nonces of the passes still waiting for the tab they asked for. A pass enters its own just before it asks Chrome to open and leaves the moment it claims
 * a target or gives the pass up, so a marked tab whose nonce is in here is somebody's and one whose nonce is not belongs to nobody - which is the whole of the
 * test the reaper applies.
 */
const waitingOpens = new Set<string>();

/* The pages passes have claimed. A claimed page keeps its marked URL until its caller navigates it, so the URL alone would read as residue for as long as it
 * sits there, which is why the reaper consults this before it closes anything. A tab that landed in the wrong window is claimed too and closed by the open
 * itself, so nothing here ever needs taking out again.
 */
const claimedOpens = new WeakSet<Page>();

// Identification.

/**
 * Names the tab a page is showing in, caching the answer for the page's life.
 *
 * The id is what every exchange with the extension about a page runs on: a capture start names its tab by it, and the shared window's record finds its window
 * by it. Identifying selects nothing. A tab an open landed is cached from the create's answer, so only a page no create named is ever read here.
 *
 * The extension cannot see CDP target ids, and a capture page is a fresh about:blank when its capture starts - the start precedes its navigation - so there is
 * nothing on the page to match against. A unique token written into the page's own title is something both sides can see: the page sets it, the extension
 * finds the tab wearing it, and the page's own title goes back in a finally so a navigated page is never left carrying the marker. A write that outlives its
 * caller's bound puts the title back itself once the page answers it, so a page that wakes after its caller has gone is not left carrying the marker.
 *
 * Every wait the identification makes runs under its caller's signal, the page's evaluates as well as the extension's query, so an identification ends with its
 * caller's bound rather than outliving it on a page or a worker that stopped answering.
 *
 * One identification runs on a page at a time. A second caller waits for the one under way under its own signal and then starts over: a success answers from the
 * cache, and a failure, which is its first caller's own, leaves the second to identify the page under its own signal rather than share a lapse it had no part in.
 * The slot holds the promise past its finally, so a caller that starts over never finds the identification it just waited for. The identification runs as no
 * stream's work, because the stream that starts it is only the first of the callers that join it.
 * @param page - The page to identify.
 * @param extension - The browser's capture extension, whose worker the calls run in.
 * @param signal - The caller's bound.
 * @returns The page's tab id.
 * @throws When no tab wears the token, or the tab that does carries no id, or the signal's reason when it aborts first.
 */
export async function identifyTab(page: Page, extension: CaptureExtension, signal: AbortSignal): Promise<number> {

  const cached = tabIds.get(page);

  if(cached !== undefined) {

    return cached;
  }

  const running = identifications.get(page);

  if(running) {

    await waitWithSignal(running.catch(() => undefined), signal);

    return identifyTab(page, extension, signal);
  }

  const identification = runOutsideStreamContext(async () => readTabIdentity(page, extension, signal)).finally(() => { identifications.delete(page); });

  identifications.set(page, identification);

  return identification;
}

/**
 * Finds the tab wearing a token written into the page's title.
 * @param page - The page to identify.
 * @param extension - The browser's capture extension.
 * @param signal - The bound of the caller that started this identification.
 * @returns The page's tab id.
 */
async function readTabIdentity(page: Page, extension: CaptureExtension, signal: AbortSignal): Promise<number> {

  // A caller's bound can already have passed when it arrives here, as an open's next pass can after a slow abandon, and such a caller writes nothing, because a
  // token written for nobody would go into the page's title only to come out again.
  signal.throwIfAborted();

  const token = TITLE_TOKEN_PREFIX + String(++nextTitleToken);

  /* The write answers with the title the page wore before the token went in. A token of ours there belongs to an earlier write that landed after its caller
   * stopped waiting and before its late restore did, so the page's own title is the one that earlier write took and kept once that write's answer arrived. A page
   * answers its evaluates in the order they were sent, so that answer, when it arrives at all, arrives ahead of this one.
   */
  const write = page.evaluate((marker: string): string => {

    const previousTitle = document.title;

    document.title = marker;

    return previousTitle;
  }, token).then((previous) => {

    const own = previous.startsWith(TITLE_TOKEN_PREFIX) ? (ownTitles.get(page) ?? previous) : previous;

    ownTitles.set(page, own);

    return own;
  });

  // Puts the page's own title back only while the page still wears this identification's token, so a restore never takes away a later identification's token,
  // the title that identification put back, or a title the site set in the meantime.
  const restore = async (title: string): Promise<void> => page.evaluate((own: string, marker: string): void => {

    if(document.title === marker) {

      document.title = own;
    }
  }, title, token);

  // Restoring the title is housekeeping, and a page that has gone away mid-identification has taken its title with it, so a failed restore is noted at debug and
  // goes no further. Reaching the caller from the finally, it would replace the identification's own verdict with a note about the cleanup, and a late restore has
  // no caller left to reach.
  const noteRestoreFailure = (error: unknown): void => {

    LOG.debug("browser:lifecycle", "The restore of the page's title could not be confirmed: %s.", formatError(error));
  };

  let replaced: string;

  try {

    replaced = await waitWithSignal(write, signal);
  } catch(error) {

    // The caller's bound ends the wait and not the write, which lands whenever the page answers, with nothing else left to take its token out, so the write's own
    // answer puts the title back, once. A write that fails gives back no title to restore, and a page that closed or navigated under it kept no token.
    void write.then(async (own) => restore(own).catch(noteRestoreFailure), () => undefined);

    throw error;
  }

  try {

    const tabs = await extension.evaluate(signal, () => chrome.tabs.query({}));
    const match = tabs.find((tab) => tab.title === token);

    if(match?.id === undefined) {

      throw new Error(TAB_NOT_FOUND_MESSAGE);
    }

    tabIds.set(page, match.id);

    return match.id;
  } finally {

    try {

      await waitWithSignal(restore(replaced), signal);
    } catch(error) {

      noteRestoreFailure(error);
    }
  }
}

// Windows.

/**
 * Reads every window the browser has open in one call to the capture extension: each window's id, the state Chrome reports for it, and the ids of the tabs it
 * holds. Which window a tab sits in and whether a window still stands are each read here, so a tab Puppeteer has stopped listing is still counted where Chrome
 * holds it, and nothing attaches to a page to ask.
 * @param extension - The browser's capture extension, whose worker the read runs in.
 * @param signal - The bound the read runs under.
 * @returns Every window the extension reports, in the order it reports them.
 */
export async function readWindows(extension: CaptureExtension, signal: AbortSignal): Promise<WindowReading[]> {

  return extension.evaluate(signal, async (): Promise<WindowReading[]> => {

    const windows = await chrome.windows.getAll({ populate: true });

    return windows.flatMap((window) => ((window.id === undefined) ? [] : [{ id: window.id, state: window.state ?? null,
      tabs: (window.tabs ?? []).flatMap((tab) => ((tab.id === undefined) ? [] : [tab.id])) }]));
  });
}

/**
 * Reads the state Chrome reports for one window, from a read of every window. A window the read does not list reports no state.
 * @param extension - The browser's capture extension, whose worker the read runs in.
 * @param windowId - The window to read.
 * @param signal - The bound the read runs under.
 * @returns The window's state, or null when the read lists no state for it.
 */
async function readWindowState(extension: CaptureExtension, windowId: number, signal: AbortSignal): Promise<Nullable<string>> {

  return (await readWindows(extension, signal)).find((window) => window.id === windowId)?.state ?? null;
}

/**
 * Moves a window into a presentation state through the capture extension, which acts on the window its id names and on no other.
 * @param extension - The browser's capture extension, whose worker the update runs in.
 * @param windowId - The window to move.
 * @param state - The state to move it into.
 * @param signal - The bound the update runs under.
 */
async function setWindowState(extension: CaptureExtension, windowId: number, state: WindowVisibility, signal: AbortSignal): Promise<void> {

  await extension.evaluate(signal, async (id: number, next: WindowVisibility): Promise<ExtensionWindow> => chrome.windows.update(id, { state: next }), windowId, state);
}

/**
 * Minimizes a window, which keeps the desktop clear and the GPU idle. Only the window-visibility executor should call this: the window has to stay on screen for
 * as long as a login session needs it, and that decision belongs to decideWindowVisibility in windowSync.ts.
 *
 * With lifecycle debugging on, the minimize also reads the window's state back until Chrome reports it minimized or WINDOW_RESTORE_CEILING_MS lapses, and logs
 * what it read and when, which is how a minimize Chrome dropped shows in the log. The read-back runs only then, because its line is its only reader: a tune
 * awaits the pass that closes its establishment, and a window that never reports minimized - a fullscreen one, or one on a display with no window manager to
 * minimize it - would hold every such pass for the whole ceiling.
 * @param extension - The browser's capture extension, whose worker the update and the reads run in.
 * @param windowId - The window to minimize.
 * @param signal - The bound the update and the reads run under.
 * @param clock - Clock driving the settle, the read-back's cadence and its elapsed measurement, a difference of its monotonic readings. Defaults to the system
 *   clock; tests inject a virtual clock.
 */
export async function minimizeWindow(extension: CaptureExtension, windowId: number, signal: AbortSignal, clock: Clock = systemClock): Promise<void> {

  /* Let the window manager settle before asking for the state change. On macOS, NSWindow state transitions run asynchronously relative to Chrome's
   * acknowledgement of a command, and the window may still be mid-transition from a restore that a page load or an earlier pass started. A minimize issued into
   * that unfinished transition can be dropped, leaving the window on screen.
   */
  await clock.delay(100);

  await setWindowState(extension, windowId, "minimized", signal);

  if(!isCategoryEnabled("browser:lifecycle")) {

    return;
  }

  const startedAt = clock.monotonic();
  const outcome = await pollUntil({ cadenceMs: WINDOW_STATE_POLL_MS, ceilingMs: WINDOW_RESTORE_CEILING_MS, clock,
    read: async (): Promise<Nullable<string>> => readWindowState(extension, windowId, signal), until: (state: Nullable<string>): boolean => state === "minimized" });

  LOG.debug("browser:lifecycle", "The window reported %s %dms after the minimize was sent (%d reads).", outcome.value ?? "no state", clock.monotonic() - startedAt,
    outcome.reads);
}

/**
 * Un-minimizes a window, restoring it to its normal state. The window belongs on screen while a user is completing TV provider authentication in it, and every
 * caller goes through the window-visibility executor, which owns the policy.
 *
 * The contract is a confirmed state, not a fired command: this resolves once Chrome reports the window restored, or once the ceiling lapses with a warning and the
 * window left in whatever state it does report. On macOS a restore runs asynchronously against the acknowledgement of the command that asked for it, and a capture
 * requested against a window still mid-restore is the shape of the 2026-08-26 through 08-28 capture-start failures. A window already on screen confirms on its
 * first read, so the confirmation costs one read on the common path.
 * @param extension - The browser's capture extension, whose worker the update and the reads run in.
 * @param windowId - The window to restore.
 * @param signal - The bound the update and the reads run under.
 * @param clock - Clock driving the confirmation cadence and its elapsed measurement, a difference of its monotonic readings. Defaults to the system clock;
 *   tests inject a virtual clock.
 */
export async function unminimizeWindow(extension: CaptureExtension, windowId: number, signal: AbortSignal, clock: Clock = systemClock): Promise<void> {

  await setWindowState(extension, windowId, "normal", signal);

  // Confirm the restore against Chrome's own report rather than against the update's answer, which arrives while the window manager is still working.
  const startedAt = clock.monotonic();
  const outcome = await pollUntil({ cadenceMs: WINDOW_STATE_POLL_MS, ceilingMs: WINDOW_RESTORE_CEILING_MS, clock,
    read: async (): Promise<Nullable<string>> => readWindowState(extension, windowId, signal), until: (state: Nullable<string>): boolean => state === "normal" });

  if(outcome.status === "lapsed") {

    /* A lapse is reported and then stepped past. The window's presentation is the caller's precondition, not its permission: blocking capture on a window that
     * will not report itself restored would convert a presentation fault into a stream failure, which is strictly worse than capturing against a window whose
     * state we have named in the log.
     */
    LOG.warn("The Chrome window did not report a completed restore within %s, so capture continues with the window in its reported state of %s.",
      formatProseDuration(WINDOW_RESTORE_CEILING_MS), outcome.value ?? "unknown");
  } else {

    LOG.debug("browser:lifecycle", "The window reported its restore complete after %dms (%d reads).", clock.monotonic() - startedAt, outcome.reads);
  }
}

// Opening.

/**
 * Opens a page as a tab of the shared browser window, leaving the window's state as it is, and its selection too unless the caller asks for the tab selected.
 *
 * Chrome picks the window for a plain background page by its own rule, which can send it to a window the user opened, so a page created that way takes root
 * wherever that rule sends it rather than in the window the visibility policy manages. So the open asks the capture extension: chrome.tabs.create,
 * named the shared window and asked for an unselected tab, lands the tab there and never selects it (measured 2026-10-23 with the window on screen), and leaves
 * a minimized window minimized (measured 2026-11-03). The tab has no opener, which gives it a renderer of its own: tabs that share an opener share a renderer per
 * site, so a hang or a crash in one reaches the other (measured 2026-11-03).
 *
 * The launcher runs an evaluate a second time when the worker's session detaches on a connected browser, so the worker function looks in the named window for a tab
 * already wearing its URL before it creates one, reading pendingUrl ahead of url because a tab yet to commit reports an empty url. A second tab under one nonce could
 * seed the page of one with the id of the other, and a capture would then record the wrong tab.
 *
 * An open reads no login: its page has to exist whatever the user is doing, and a refusal would also fail the mid-life capture probe's open and mark a healthy
 * browser impaired. A login's open asks for its tab selected, so the window the login brings on screen shows it, and Chrome selects a created tab without
 * focusing its window. Opens run side by side, and each pass marks its tab with a nonce of its own.
 *
 * The window arrives by the capture extension's own id, so the create names it and the create's answer, which reports the window the tab landed in, confirms it
 * from the same table.
 *
 * The open runs as no stream's work: the stream that asked for it can end while it is in flight, and in that stream's context its end would abort the open's bounded
 * calls, leaving a tab it produced unclosed and the fallback's page uncreated, so the caller would never receive a page to close.
 * @param browser - The browser to open the tab in.
 * @param context - The ceiling, the clock it runs on, and the collaborators the open runs through.
 * @returns The opened page, or a page created the plain way when the open could not place its tab in the shared window.
 * @throws Only what the plain creation, or the browser's page listing on the way to it, rejects with.
 */
export async function openSharedWindowTab(browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> {

  return runOutsideStreamContext(async () => openTab(browser, context));
}

/**
 * Asks the extension for the tab and settles, degrading to a plain page whenever the tab cannot be placed in the shared window. The cleanup's and the
 * fallback's calls each wait under the evaluate bound on the open's clock, and a fallback page that lands after its bound gave up is closed as it arrives, because
 * it carries no open marker for the reaper to find and no registration for stale page cleanup to judge.
 * @param browser - The browser to open the tab in.
 * @param context - The ceiling, clock and collaborators.
 * @returns The page, opened as a tab of the shared window or created plainly.
 */
async function openTab(browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> {

  const { ceilingMs = OPEN_CEILING_MS, clock = systemClock, deps, select = false } = context;
  const { getCaptureExtension: lookup = getCaptureExtension, resolveWindow } = deps;

  /* The fragment the opened tab wears, and the whole of what tells it from any other tab. Chrome reports a fragment on the target verbatim, so the target that
   * turns up wearing this one is this pass's and nobody else's. Each pass takes a fresh pair, which is what stops a later pass from claiming the tab an earlier
   * one gave up on, and the scan and the abandon that follow always read whichever pass was the last to run.
   */
  let nonce = "";
  let nonceUrl = "";

  /* The open's one ceiling. It is expressed as a signal because that is the form the target wait and every call to the extension take, and it reaches every
   * other await through the bound below. It cancels rather than detaching, because a detached open could still close a tab or land a page after its caller had
   * a fallback's.
   */
  const lapse = new Error("The capture extension's window did not take a new tab within " + formatProseDuration(ceilingMs) + ".");
  const deadline = clock.monotonic() + ceilingMs;
  const ceiling = timeoutSignal(ceilingMs, { clock, reason: lapse });
  const bounded = async <T>(work: Promise<T>): Promise<T> => waitWithTimeout(work, Math.max(1, deadline - clock.monotonic()), { clock, reason: lapse });

  // The tab this open produced, for as long as there is one that might still need closing.
  let opened: Nullable<Page> = null;

  /* Closes the tab an abandoned open produced. The target-timeout path holds no page at all, so the tab is looked up among the browser's pages by the marked
   * URL it still carries: a tab left behind here is one nothing registered, which means the staleness sweep never judges it and it would sit in the window for
   * the life of the browser.
   */
  const closeOpenedTab = async (): Promise<void> => {

    // An open that failed before its first pass took a marker has nothing to look for, and a page that has yet to navigate reports an empty URL of its own.
    if(!opened && (nonceUrl === "")) {

      return;
    }

    const tab = opened ?? (await withEvaluateBound(() => browser.pages(), { clock })).find((page) => page.url() === nonceUrl) ?? null;

    opened = null;

    if(!tab || tab.isClosed()) {

      return;
    }

    try {

      await withEvaluateBound(() => tab.close(), { clock });
    } catch(error) {

      LOG.debug("browser:lifecycle", "The tab an abandoned open produced could not be closed: %s.", formatError(error));
    }
  };

  /* Gives the current pass's nonce up and then looks for the tab it opened. The order is what covers the gap between the two: a tab already in the window is what
   * the scan finds, and one that lands after the scan has looked carries a nonce nobody is waiting for, which is exactly what the reaper closes.
   */
  const abandonOpen = async (): Promise<void> => {

    waitingOpens.delete(nonce);

    await closeOpenedTab();
  };

  /* Creates the page the plain way, which is where every degradation ends: no window, a spent retry, a lapsed open, or an extension this module could not reach at
   * all. That last one is why the fallback exists rather than a throw - extension trouble must not become a new way for an establishment to fail, because the page
   * still has to exist either way. Giving the guarantee up after the retry was spent is the one case an operator wants to see, so it is the one case reported above
   * debug. A selecting open's page is created in the foreground, so it is the selected tab of whichever window Chrome's rule puts it in.
   */
  const fallback = async (reason: string, retriesSpent: boolean): Promise<Page> => {

    if(retriesSpent) {

      LOG.warn("A tab could not be opened in PrismCast's own Chrome window, so Chrome chose the window for it.");
    } else {

      LOG.debug("browser:lifecycle", "A tab was created the plain way: %s.", formatError(reason));
    }

    return withDisposingBound(() => browser.newPage({ background: !select }), async (late) => late?.close(), { clock });
  };

  try {

    const { extension } = lookup(browser);

    /* Why the shared window was given up, when it was given up before every pass was spent. A reason set inside the loop is a degradation with nothing left to try,
     * so it reports at debug; falling out of the loop with none set means each pass resolved a window and the tab still did not land in the shared window, which is
     * the one abandonment an operator wants to see.
     */
    let declined: Nullable<string> = null;

    for(let attempt = 1; attempt <= OPEN_ATTEMPTS; attempt++) {

      // One counter read per pass, spent on both halves of the pair, so the URL Chrome is asked for and the nonce this module reasons in can never disagree.
      const serial = String(++nextOpenNonce);

      nonce = OPEN_NONCE_PREFIX + serial;
      nonceUrl = OPEN_NONCE_URL_PREFIX + serial;

      // eslint-disable-next-line no-await-in-loop -- Each pass is a fresh resolve and create, and the second only runs because the first told us the window was wrong.
      const windowId = await bounded(resolveWindow(browser));

      if(windowId === undefined) {

        declined = "no window of PrismCast's own was open to place it in";

        break;
      }

      let created: ExtensionTab;

      try {

        // The pass is waiting from the moment Chrome is asked until it has a tab of its own, and a tab somebody is waiting for is one the reaper leaves alone.
        waitingOpens.add(nonce);

        // eslint-disable-next-line no-await-in-loop -- The open is the pass.
        created = await extension.evaluate(ceiling.signal, async (properties: { active: boolean; url: string; windowId: number }): Promise<ExtensionTab> => {

          const tabs = await chrome.tabs.query({ windowId: properties.windowId });

          return tabs.find((tab) => (tab.pendingUrl ?? tab.url) === properties.url) ?? chrome.tabs.create(properties);
        }, { active: select, url: nonceUrl, windowId });
      } catch(error) {

        if(error === lapse) {

          throw error;
        }

        // The window can close between the moment it was resolved and the moment the create lands, which is the one failure another resolve can answer.
        LOG.debug("browser:lifecycle", "An open could not place its tab in PrismCast's window: %s.", formatError(error));

        /* Chrome can have run the create before the failure reached us, so this pass gives its own marker up and looks for a tab before the next pass opens under
         * a new one. A tab already in the window is closed here, and one still on its way is the reaper's.
         */
        // eslint-disable-next-line no-await-in-loop -- The pass that failed clears up before the pass that follows opens.
        await abandonOpen();

        continue;
      }

      // eslint-disable-next-line no-await-in-loop -- The tab this pass opened is what this pass then confirms.
      const target = await browser.waitForTarget((candidate: Target): boolean => candidate.url() === nonceUrl,
        { signal: ceiling.signal, timeout: OPEN_TARGET_WAIT_MS });

      // eslint-disable-next-line no-await-in-loop -- Same pass, same tab.
      const page = await bounded(target.page());

      if(!page) {

        throw new Error("The capture extension's window produced a tab with no page behind it.");
      }

      opened = page;

      // The pass has its tab: the wait is over, and the page itself is exempt from the reaper for as long as it lives, whatever its URL goes on to say.
      waitingOpens.delete(nonce);
      claimedOpens.add(page);

      // The create's answer names the tab, so the open evaluates nothing on its new page: the capture start reads the id from this cache, however hung the page
      // is. A create that answers with no id leaves the naming to the capture start.
      if(created.id !== undefined) {

        tabIds.set(page, created.id);
      }

      // The create's answer also names the window the tab landed in, so a tab Chrome put anywhere but the window it was asked for is closed before the next pass
      // opens another.
      if(created.windowId !== windowId) {

        // eslint-disable-next-line no-await-in-loop -- A tab in the wrong window is closed before the next pass opens another.
        await closeOpenedTab();

        continue;
      }

      opened = null;

      return page;
    }

    await abandonOpen();

    return await fallback(declined ?? "the tab did not open in PrismCast's own browser window", declined === null);
  } catch(error) {

    await abandonOpen();

    return await fallback((error === lapse) ? lapse.message : formatError(error), false);
  } finally {

    ceiling.cancel();
  }
}

/**
 * Installs the listener that closes the tabs abandoned opens leave behind, for the life of the browser it is given.
 *
 * An open's evaluate keeps running inside Chrome after the open's own wait has ended, so a worker that was merely slow can land its tab long after the open
 * scanned for one and created its page the plain way. Nothing registered that tab, so nothing judges it and nothing closes it. The browser's own target events
 * are what make it findable: a page target whose URL carries the open marker, and whose nonce no pass is waiting for, is one nobody asked for. Both target
 * events are read so the tab is judged whichever of them first shows its URL, which leaves the judgment a function of the target's URL and this module's own state
 * and nothing else.
 * @param browser - The browser whose targets to watch.
 */
export function installStrayOpenTabReaper(browser: Browser): void {

  /* The closing itself, entered only for a target the judgment below has already accepted. It resolves the target's page rather than being handed one, because
   * a target event carries no page and the page behind a target that has just been created may not exist yet.
   */
  const reapTab = async (target: Target, nonce: string): Promise<void> => {

    try {

      const page = await target.page();

      // A page the browser has already dropped, or one a pass claimed and handed to its caller, is not this listener's to close.
      if(!page || page.isClosed() || claimedOpens.has(page)) {

        return;
      }

      await page.close();

      LOG.debug("browser:lifecycle", "Closed a stray tab from an abandoned open: %s.", nonce);
    } catch(error) {

      // A stray tab the browser has already dropped is not an error - there is nothing left to close and nothing anyone would do about it - so the whole chain
      // ends here at debug.
      LOG.debug("browser:lifecycle", "A stray tab from an abandoned open could not be closed: %s.", formatError(error));
    }
  };

  /* The judgment every target event in the browser passes through. It is a synchronous read of the target's own type and URL against this module's state, so
   * the events that have nothing to do with an open - which is nearly all of them - cost a type check and a prefix test and nothing more.
   */
  const onTarget = (target: Target): void => {

    const url = target.url();

    if((target.type() !== TargetType.PAGE) || !url.startsWith(OPEN_NONCE_URL_PREFIX)) {

      return;
    }

    const nonce = OPEN_NONCE_PREFIX + url.slice(OPEN_NONCE_URL_PREFIX.length);

    // A pass is still waiting for this tab, so it is that pass's to claim rather than this listener's to close.
    if(waitingOpens.has(nonce)) {

      return;
    }

    void reapTab(target, nonce);
  };

  browser.on("targetcreated", onTarget);
  browser.on("targetchanged", onTarget);
}
