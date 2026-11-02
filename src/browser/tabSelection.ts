/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabSelection.ts: PrismCast's conversation with the capture extension about which tab its window has selected.
 *
 * A site's Fullscreen API request needs a page's tab to be the selected tab of its window for a while, because Chrome grants the request only to its window's
 * selected tab, whether or not that window holds the focus (measured 2026-10-15). The need is momentary, and it ends with the user entitled to the tab they had.
 * A tab capture needs no selection at all, because its recording names the tab by id, so what a capture start takes from this module is the identification alone.
 *
 * This module also announces the activations it performs. A page being captured is held visible for the whole of its capture, so a tab this module activates
 * through the extension raises no event at all inside the page it activates - not focus, not visibilitychange, not pageshow, measured 2026-08-30 across a full
 * deselect-reselect cycle. That leaves the actor as the only party able to report the fact, which is what onTabActivation subscribes to. A subscriber receives a
 * tab id and nothing else, so this module still knows about tabs and windows alone, and what a capture surface owes an activation stays the capture layer's.
 *
 * Puppeteer's own way of selecting a tab, page.bringToFront and the CDP Page.bringToFront command behind it, also activates the window at the operating-system
 * level and pulls Chrome over whatever application the user is working in. The capture extension's chrome.tabs.update selects a tab without touching the window's
 * focus, and nothing in this module raises a window, so no selection here ever moves the operating system's focus. That is why this module speaks to the
 * extension's worker rather than to the page - and why it looks the browser's capture extension up on every hold rather than taking one as a parameter: video.ts
 * consumes this primitive without knowing the extension exists.
 *
 * A window has exactly one selected tab, so this module is also the one place that decides who holds it. Every selection runs through one executor, the shape
 * windowSync.ts gives the window's presentation: holds run one after another, each that goes ahead takes the selection, runs its caller's work, and hands the
 * previous tab back before the next hold begins, so two holders can never alternate the selection under each other. A hold whose caller has stopped waiting
 * takes nothing at its turn, and while a login is on screen, by login.ts's isLoginOnScreen read at every turn, no hold takes the selection at all and an open
 * lands its tab without selecting it, so the user keeps the tab they are logging in through. A hold whose ceiling lapses hands nothing back: the selection
 * stays on its tab until the next holder's own select takes the window. Every hold carries a ceiling, because the work a hold wraps is not this module's: an
 * extension evaluate has no timeout of its own, and one wedged body would otherwise block every later open and fullscreen request for the life of the process, a
 * condition no browser relaunch could clear. The ceiling bounds the hold's own calls to the extension as well as its caller's work.
 *
 * A ceiling that lapses leaves more behind than the tab the turn can see. The evaluate that asked Chrome for the tab keeps running inside the browser after
 * the local wait has ended, so a carrier that was merely slow can land its tab after the turn has already scanned for one and created its page the plain way.
 * A tab that arrives then is registered nowhere: the staleness sweep never judges it, and it holds a renderer for as long as the browser lives. A timer would
 * have to guess how long to keep watching for one, so the browser's own target events do the watching instead - every open marks the URL of the tab it asks
 * for, and a marked tab no pass is waiting for belongs to nobody, which is the whole of what installStrayOpenTabReaper closes.
 */
import type { Browser, Page, Target } from "puppeteer-core";
import { LOG, evaluateWithAbort, formatError, formatProseDuration, runOutsideStreamContext, timeoutSignal, waitWithTimeout, withDisposingBound,
  withEvaluateBound } from "../utils/index.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import { CONFIG } from "../config/index.ts";
import type { CaptureExtension } from "../capture/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import { TargetType } from "puppeteer-core";
import { getCaptureExtension } from "../capture/index.ts";
import { isLoginOnScreen } from "./login.ts";

/* The capture extension's worker can reach the chrome.* APIs, and this Node program cannot. Declaring the tabs namespace at module scope rather than in the
 * project's global declarations keeps it spellable in exactly the one file whose evaluate callbacks execute inside that worker, which is the same reason the
 * capture module declares the worker's recording entry points at the module scope of the files that evaluate them.
 */
declare const chrome: {

  tabs: {

    create(properties: { active: boolean; url: string; windowId: number }): Promise<ExtensionTab>;
    get(tabId: number): Promise<ExtensionTab>;
    query(query: { active?: boolean; windowId?: number }): Promise<ExtensionTab[]>;
    update(tabId: number, properties: { active: boolean }): Promise<ExtensionTab>;
  };
};

// Constants.

// The failure when the extension cannot name the tab a page is showing in, which fails a capture start before anything is started. It carries the phrase
// "capture extension" on purpose: streaming/recovery.ts classifies a capture-start failure as capture infrastructure by substring, which is what earns a 503
// back-off and a re-verification of the browser rather than a 500 the client would not retry.
export const TAB_NOT_FOUND_MESSAGE = "The capture extension could not find the page's tab.";

// The failure when Chrome did not honor the selection. A fullscreen request cannot proceed against a tab that is not its window's selected one, so a hold whose
// selection did not take fails before its body runs, and the message names the capture extension for the same classifier the not-found message is written for.
export const TAB_NOT_SELECTED_MESSAGE = "The capture extension did not select the page's tab.";

/**
 * The refusal of a tab hold whose turn comes while a login is on screen. The login holds the shared window for the user, so the hold takes nothing and its caller
 * answers without the selection: a tune styles its video without the native fullscreen, and a correction declines until the login ends.
 */
export class LoginOnScreenError extends Error {

  constructor() {

    super("A login is on screen, so PrismCast did not switch tabs.");

    this.name = "LoginOnScreenError";
  }
}

// How long an open waits for the tab it asked for to show up as a target. Chrome has already been told to open it, so this bounds an event arriving rather than
// any work: an open with no target by now is one that produced none.
export const OPEN_TARGET_WAIT_MS = 3000;

// The ceiling on a whole open turn, its one retry included. It sits under the deadline a capture start already runs under, so a turn that lapses still leaves the
// caller that is waiting on it time to get a page the plain way.
const OPEN_TURN_CEILING_MS = 8000;

// How many times a turn resolves a carrier and opens against it. The second pass is the retry a wrong-window tab and a carrier that closed under the evaluate
// both earn: each is evidence about the carrier rather than about the open, so resolving again is the only thing worth doing differently.
const OPEN_ATTEMPTS = 2;

// The marker every opened tab wears ahead of its pass's own serial. It is written once here because everything that reasons about a marked tab has to agree on
// it: the open that asks Chrome for the URL, the scan that looks the tab up among the browser's pages, and the reaper that judges a target by its URL alone.
const OPEN_NONCE_PREFIX = "prismcast-open-";

// The whole of the URL prefix a marked tab carries. The reaper tests a target's URL against it and reads the pass's nonce out of what follows.
const OPEN_NONCE_URL_PREFIX = "about:blank#" + OPEN_NONCE_PREFIX;

// Types.

// A tab as the extension reports it. Every field is optional in Chrome's own API, so a read is narrowed before anything depends on it.
interface ExtensionTab {

  readonly active?: boolean;
  readonly id?: number;
  readonly title?: string;
  readonly url?: string;
  readonly windowId?: number;
}

/**
 * The capture module's lookup this module talks to, and login's read of whether a login is on screen, injected so a test can drive a whole hold without a
 * browser or a login.
 */
export interface TabSelectionDeps {

  readonly getCaptureExtension: typeof getCaptureExtension;
  readonly isLoginOnScreen: typeof isLoginOnScreen;
}

/**
 * The collaborators an open runs through: the window topology, the capture module's lookup this module already talks to, and login's read of whether a login is
 * on screen.
 *
 * A sibling of TabSelectionDeps rather than an extension of it, because TabSelectionDeps has to stay satisfiable by its own default for every consumer that takes
 * it that way. The topology functions answer questions about CDP's window table, which this module structurally cannot ask - it speaks to the capture
 * extension and to nothing else - so they carry no default at all and arrive from a call site that can see both modules.
 */
export interface SharedWindowTabDeps {

  // Reports whether a page ended up in the shared window. True when no identity was ever recorded, false when the page's window cannot be read.
  readonly confirmPlacement: (page: Page) => Promise<boolean>;

  // The capture module's lookup for the browser's capture extension. Defaults to the real one.
  readonly getCaptureExtension?: typeof getCaptureExtension;

  // Login's read of whether a login is on screen, which decides how each pass opens its tab. Defaults to the real one.
  readonly isLoginOnScreen?: typeof isLoginOnScreen;

  // Picks the page the open is evaluated on, or null when the browser has none that qualifies.
  readonly resolveCarrier: (browser: Browser) => Promise<Nullable<Page>>;
}

/**
 * Per-call context for an open: how long the whole turn may take, the clock that ceiling runs on, the collaborators it runs through, and the signal its caller
 * stops waiting by.
 */
export interface OpenSharedWindowTabContext {

  // The ceiling on the whole turn. Defaults to this module's own, which sits under the deadline a capture start runs under.
  readonly ceilingMs?: number;

  // The time port the ceiling runs on. Defaults to the system clock; tests inject a virtual clock.
  readonly clock?: Clock;

  // The topology collaborators, the capture module's lookup, and the login read.
  readonly deps: SharedWindowTabDeps;

  // The caller's signal. An abort before the turn begins settles the caller with its reason and leaves the turn to create no tab; once the turn has begun it
  // runs to its end. Defaults to none, so the open runs whatever its caller does.
  readonly signal?: AbortSignal;
}

/**
 * Per-call context for a hold: how long the selection may be held, the clock that bound runs on, the collaborators it talks through, and the signal its caller
 * stops waiting by.
 */
export interface WithTabSelectedContext {

  // The ceiling on this hold. Defaults to the configured navigation timeout, the bound every page-side wait in this process runs under.
  readonly ceilingMs?: number;

  // The time port the ceiling runs on. Defaults to the system clock; tests inject a virtual clock.
  readonly clock?: Clock;

  // The capture module's lookup. Defaults to the real one.
  readonly deps?: TabSelectionDeps;

  // The caller's signal. An abort settles the caller with its reason at once, and the hold, read at its turn, takes nothing unless its select has begun; a body
  // already running is the caller's and runs to its end. Defaults to none, so the hold runs whatever its caller does.
  readonly signal?: AbortSignal;
}

// The production collaborators.
export const defaultTabSelectionDeps: TabSelectionDeps = { getCaptureExtension, isLoginOnScreen };

/* The tab id each page was identified as, cached for the page's life. A tab id survives navigation, so one identification per page is enough - while the window
 * that tab sits in can change under us at any time (a user can drag a tab into another window), which is why the window is read fresh at every hold and never
 * cached beside the id.
 */
const tabIds = new WeakMap<Page, number>();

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
 * sits there, which is why the reaper consults this before it closes anything. A tab that landed in the wrong window is claimed too and closed by the turn
 * itself, so nothing here ever needs taking out again.
 */
const claimedOpens = new WeakSet<Page>();

// The tail of the selection chain. Each hold is queued onto it and replaces it with its own release signal, so the next hold begins when the selection was handed
// back rather than when the caller before it finished reading its result.
let selectionQueue: Promise<void> = Promise.resolve();

// The subscribers the activation report walks. Module-level rather than per-hold, because the fact reported is about the browser's tabs rather than about any one
// hold, and the capture layer subscribes once for the life of the process.
const activationListeners = new Set<(tabId: number) => void>();

// Activation reporting.

/**
 * Subscribes to the activation report: every tab this module activates through the extension, announced by id as soon as the update resolves.
 *
 * A captured page cannot hear its own activation, so the module performing the activation is the one place the fact exists to be announced at all. The report
 * carries the id and stops there, which is what keeps this module's vocabulary to tabs and windows no matter what a subscriber goes on to do with one.
 * @param listener - Called with the id of each tab this module activates.
 * @returns The closure that ends the subscription. A subscriber that has gone away without calling it stays in the set for the life of the process.
 */
export function onTabActivation(listener: (tabId: number) => void): () => void {

  activationListeners.add(listener);

  return (): void => {

    activationListeners.delete(listener);
  };
}

/**
 * Announces an activation to every subscriber.
 *
 * Each listener is called inside a swallow of its own, because a subscriber is somebody else's code and a hold's correctness cannot rest on it: a throw would
 * otherwise fail the selection step a fullscreen request is waiting on, or replace the give-back's own reading of what went wrong with a subscriber's.
 * @param tabId - The tab that was activated.
 */
function reportActivation(tabId: number): void {

  for(const listener of activationListeners) {

    try {

      listener(tabId);
    } catch(error) {

      LOG.debug("browser:lifecycle", "A tab-activation subscriber failed to handle the report: %s.", formatError(error));
    }
  }
}

/**
 * The tab id a page was identified as, when it has one.
 *
 * The report names a tab and a subscriber holds pages, so this is the bridge between them. The answer is only ever an id a completed identification cached, which
 * means a page this module has never identified reads undefined - the right answer for it, because no activation of ours can have named it.
 * @param page - The page to look up.
 * @returns The cached tab id, or undefined when this page has not been identified.
 */
export function getCachedTabId(page: Page): number | undefined {

  return tabIds.get(page);
}

// Selection.

/**
 * Reads a tab's current state from the extension.
 * @param extension - The browser's capture extension, whose worker the calls run in.
 * @param tabId - The tab to read.
 * @param signal - The bound of the turn the read belongs to.
 * @returns The tab as the extension reports it.
 */
async function readTab(extension: CaptureExtension, tabId: number, signal: AbortSignal): Promise<ExtensionTab> {

  return extension.evaluate(signal, (id: number) => chrome.tabs.get(id), tabId);
}

/**
 * Names the tab a page is showing in, caching the answer for the page's life.
 *
 * The id is what every exchange with the extension about a page runs on: a capture start names its tab by it, a hold selects by it, an open's give-back reads the
 * selection through it, and the activation heal resolves a reported tab to its page through the cache this fills. Identifying selects nothing, so it can run
 * outside any hold.
 *
 * The extension cannot see CDP target ids, and a capture page is a fresh about:blank when its capture starts - the start precedes its navigation - so there is
 * nothing on the page to match against. A unique token written into the page's own title is something both sides can see: the page sets it, the extension
 * finds the tab wearing it, and the title it replaced goes back in a finally so a navigated page is never left carrying the marker.
 *
 * Every wait the identification makes runs under its caller's signal, the page's evaluates as well as the extension's query, so an identification inside a turn
 * ends with that turn's bound rather than outliving it on a page or a worker that stopped answering.
 * @param page - The page to identify.
 * @param extension - The browser's capture extension, whose worker the calls run in.
 * @param signal - The bound of the caller's turn.
 * @returns The page's tab id.
 * @throws When no tab wears the token, or the tab that does carries no id, or the signal's reason when it aborts first.
 */
export async function identifyTab(page: Page, extension: CaptureExtension, signal: AbortSignal): Promise<number> {

  const cached = tabIds.get(page);

  if(cached !== undefined) {

    return cached;
  }

  const token = "prismcast-tab-" + String(++nextTitleToken);

  const replaced = await waitWithSignal(page.evaluate((marker: string): string => {

    const previousTitle = document.title;

    document.title = marker;

    return previousTitle;
  }, token), signal);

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

      await waitWithSignal(page.evaluate((title: string): void => { document.title = title; }, replaced), signal);
    } catch(error) {

      // Restoring the title is housekeeping, and a page that has gone away mid-identification has taken its title with it. Letting this reach the caller would
      // replace the identification's own verdict with a note about the cleanup.
      LOG.debug("browser:lifecycle", "The page's title could not be restored after identifying its tab: %s.", formatError(error));
    }
  }
}

/**
 * Hands the selection back to the tab that had it before this module took it.
 *
 * Three readings, three answers: the tab this module selected is still the selected one, so the tab that was selected before gets it back; something else is
 * selected, so whoever moved it since - a user clicking a tab, login mode opening its page - chose more recently and their choice stands; or the tab cannot be
 * read at all, which means it has gone and nothing of ours is holding the selection either way. Every path a selection is taken on comes back through here, so
 * the hold and the open give the tab back on identical terms.
 *
 * The give-back runs under the bound of the turn that took the selection, so a turn whose ceiling has already passed issues it no evaluate that could wait: each
 * rejects at once, and the catches below absorb them as they absorb every give-back failure, leaving the selection on the tab that holds it for the next
 * holder's own select. A give-back never rejects.
 * @param extension - The browser's capture extension, whose worker the calls run in.
 * @param selectedId - The tab this module selected.
 * @param previousId - The tab that was selected before, when the window had one.
 * @param signal - The bound of the turn that took the selection.
 */
async function returnSelection(extension: CaptureExtension, selectedId: number, previousId: number | undefined, signal: AbortSignal): Promise<void> {

  if((previousId === undefined) || (previousId === selectedId)) {

    return;
  }

  let stillSelected = true;

  try {

    stillSelected = (await readTab(extension, selectedId, signal)).active === true;
  } catch(error) {

    // A read past the turn's ceiling is the same skipped give-back the update's catch below reports, so it is reported there alone, once.
    if(error !== signal.reason) {

      LOG.debug("browser:lifecycle", "The capture extension could not re-read the tab before returning the selection: %s.", formatError(error));
    }
  }

  if(!stillSelected) {

    return;
  }

  try {

    await extension.evaluate(signal, (target: number) => chrome.tabs.update(target, { active: true }), previousId);

    // The tab handed the selection back can be another stream's capture tab, which is the activation the report matters most for. It sits inside the try so an
    // update that never happened is never announced.
    reportActivation(previousId);
  } catch(error) {

    // A give-back past the turn's ceiling was never issued, and the selection stays where the turn left it until the next holder's own select takes the window.
    if(error === signal.reason) {

      LOG.debug("browser:lifecycle", "The selection was not handed back, the ceiling of the turn that took it having passed: %s.", formatError(error));

      return;
    }

    // The tab that was selected before may have closed while the selection was held, and there is nothing else to return the selection to.
    LOG.debug("browser:lifecycle", "The capture extension could not return the selection to the tab that had it: %s.", formatError(error));
  }
}

/**
 * Runs a body with a page's tab selected in its window, and hands back the tab that was selected before it afterwards.
 *
 * The selection is all a hold takes: the extension makes the tab its window's selected one without moving the operating system's focus, which is what a site's
 * Fullscreen API request needs, so the request runs against its own tab while the user stays wherever they were working. Holds are serialized: this queues onto
 * the chain, and the hold that follows begins when this one has given the selection back, or left it at its ceiling - not when this caller has finished reading
 * its result, which is what lets a body that outlives its ceiling keep running without holding the queue.
 * @param page - The page whose tab the body needs selected.
 * @param body - The work to run while the tab is selected.
 * @param context - The ceiling, clock, collaborators, and signal. Defaults to the navigation timeout's bound on the system clock with the production collaborators
 *   and no signal.
 * @returns Whatever the body resolves with, even when the hold's ceiling lapsed first.
 * @throws The body's own rejection, a selection failure of this module's own, LoginOnScreenError when the hold's turn comes while a login is on screen, the
 *   hold's lapse when its ceiling passes before the body is running, or the signal's reason when the caller's signal aborts before the hold settles.
 */
export async function withTabSelected<T>(page: Page, body: () => Promise<T>, context: WithTabSelectedContext = {}): Promise<T> {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const released = Promise.withResolvers<void>();

  /* The chain advances on the release signal rather than on this call's own promise. Those are different moments whenever a body outlives the ceiling: chaining
   * the queue on the caller's promise would either hold the selection until the body finally settled, or hand the caller a result the body never produced.
   * hold() settles the release in a finally on every path, including the paths where the selection was never taken, so the chain cannot wedge on a failure.
   */
  const run = selectionQueue.then(async () => hold(page, body, context, released));

  selectionQueue = released.promise;

  /* A caller whose signal aborts is settled at the abort, while its hold keeps its place in the chain: the next hold chains on this one's release, so this one
   * still runs at its turn, reads the abort there and takes nothing. The wait observes the hold's own promise on every path, so a hold that rejects after its
   * caller moved on raises no unhandled rejection.
   */
  return context.signal ? waitWithSignal(run, context.signal) : run;
}

/**
 * Takes the selection, runs the body under it, and gives the previous tab back unless the hold's ceiling has passed.
 * @param page - The page whose tab is selected.
 * @param body - The work to run while it is selected.
 * @param context - The ceiling, clock, collaborators, and signal.
 * @param released - The signal the executor chains the next hold on, settled as soon as the give-back has run or been skipped.
 * @returns Whatever the body resolves with.
 */
async function hold<T>(page: Page, body: () => Promise<T>, context: WithTabSelectedContext, released: PromiseWithResolvers<void>): Promise<T> {

  const { ceilingMs = CONFIG.streaming.navigationTimeout, clock = systemClock, deps = defaultTabSelectionDeps, signal } = context;

  /* The hold's one ceiling, started at its entry and handed to every call it makes: the identification, the reads, the select, the body's wait and the give-back.
   * A wedged extension evaluate anywhere in the hold ends at the ceiling rather than holding the chain, and a slow selection spends the body's budget rather than
   * extending the hold. The lapse error is this hold's own object, so a lapse is told from any other rejection by identity rather than by message.
   */
  const lapse = new Error("The tab selection was held longer than " + formatProseDuration(ceilingMs) + ".");
  const ceiling = timeoutSignal(ceilingMs, { clock, reason: lapse });

  try {

    // A caller that stopped waiting before this turn began takes nothing, and neither does any hold while a login is on screen, a hold queued before the login
    // began included. The checks sit inside the try so the release below still runs, and they land before anything is identified.
    signal?.throwIfAborted();

    if(deps.isLoginOnScreen()) {

      throw new LoginOnScreenError();
    }

    const { extension } = deps.getCaptureExtension(page.browser());
    const id = await identifyTab(page, extension, ceiling.signal);
    const tab = await readTab(extension, id, ceiling.signal);

    // The window is read fresh on every hold, and a read that carries no id or no window names no tab the selection can be scoped to, so it fails here, before
    // anything is updated.
    if((tab.id === undefined) || (tab.windowId === undefined)) {

      throw new Error(TAB_NOT_FOUND_MESSAGE);
    }

    const [previous] = await extension.evaluate(ceiling.signal, (target: number) => chrome.tabs.query({ active: true, windowId: target }), tab.windowId);
    const previousId = previous?.id;

    // The reads above take round trips to the extension, so the abort and the login are read again right before the select. The checks sit outside the try that
    // gives the selection back, because a hold that stops here took nothing and has nothing to give back.
    signal?.throwIfAborted();

    if(deps.isLoginOnScreen()) {

      throw new LoginOnScreenError();
    }

    // Selects this page's tab and confirms Chrome honored it. A selection Chrome did not take is a failure to report rather than one to run a fullscreen request
    // against.
    const selectTab = async (): Promise<void> => {

      await extension.evaluate(ceiling.signal, (target: number) => chrome.tabs.update(target, { active: true }), id);

      // Reported ahead of the confirmation rather than behind it, because the update is what Chrome acted on: a selection that then fails its confirmation was
      // still an activation, and a heal fired for it is a re-issue against a surface that already carries the right values.
      reportActivation(id);

      const confirmed = await readTab(extension, id, ceiling.signal);

      if(confirmed.active !== true) {

        throw new Error(TAB_NOT_SELECTED_MESSAGE);
      }
    };

    try {

      await selectTab();

      // The ceiling is raced against the body rather than enforced by cancelling it, because the body belongs to the caller and this module has no way to stop it.
      const running = body();

      try {

        return await waitWithSignal(running, ceiling.signal);
      } catch(error) {

        if(error !== lapse) {

          throw error;
        }

        LOG.warn("A tab selection was held past its %s limit, so the held tab stays selected and the next tab request goes ahead while the slow operation " +
          "continues.", formatProseDuration(ceilingMs, { beforeNoun: true }));

        /* The body keeps running detached and its result still reaches the caller...what ends here is the hold, so the next open or fullscreen request is not
         * queued behind work this module cannot bound. The promise is returned unawaited on purpose: awaiting it here would put the wait INSIDE the try,
         * so the finally and the release would sit behind the very body the ceiling just gave up on, and the chain would be held for exactly as long as if
         * there were no ceiling at all.
         */
        // eslint-disable-next-line @typescript-eslint/return-await -- Awaiting here would defer the release until the body settles, defeating the ceiling.
        return running;
      }
    } finally {

      // The give-back runs under the same ceiling, so after a lapse its evaluates reject at once and returnSelection absorbs them, leaving the selection on the
      // held tab for the next holder's own select.
      await returnSelection(extension, id, previousId, ceiling.signal);
    }
  } finally {

    // The ceiling is cancelled only here, after the give-back, so the give-back stays bounded on every path.
    ceiling.cancel();
    released.resolve();
  }
}

// Opening.

/**
 * Opens a page as a tab of the shared browser window, leaving the window's selection with the tab that had it.
 *
 * The open belongs here because the open IS a selection change. Chrome picks the window for a plain background page itself and skips a minimized one, so a page
 * created that way while the shared window rests minimized takes root wherever Chrome's own rule sends it rather than in the window the visibility policy
 * manages. The one anchor Chrome honors in every window state is the opener relationship: a window.open evaluated on a page of the shared window opens its tab in
 * that window, minimized or not, and restores the window on the way in (measured 2026-08-31, both window states). That anchor selects the tab it opens, and only
 * the executor that owns the selection can hand it straight back to the tab the user had.
 *
 * While a login is on screen even that momentary switch would land under the user's clicks, so a pass opens its tab through the extension instead:
 * chrome.tabs.create, asked for an unselected tab in the carrier's window, lands the tab there and never selects it (measured 2026-10-23 with the window on
 * screen, where a login holds it). The open is never refused for a login, because its page has to exist all the same, and a refusal would also fail the
 * mid-life capture probe's open and mark a healthy browser impaired.
 *
 * Running it as a turn on this module's executor closes the races an open is exposed to. Overlapping opens on one carrier silently lose all but the first,
 * because a page carries a single transient activation; and the give-back reads which tab is selected before it hands the selection back, a reading a hold or
 * another open running beside it would falsify. Serialized turns make each unrepresentable rather than unlikely.
 *
 * Two id spaces meet at this call and are never compared. The window identity a placement is confirmed against belongs to CDP's table, and this module never sees
 * it - it arrives as an injected answer of true or false. Every id this module reads or writes itself, the tab that was selected and the tab that gets it back,
 * is the capture extension's.
 *
 * The open's side effects belong to somebody else. A tab the anchor opens arrives selected, which is why the selection goes back inside this same turn, while
 * one opened during a login arrives unselected and the give-back finds nothing to hand back. The anchored open restores a minimized window, which the
 * window-visibility policy settles afterwards. And the give-back's activation report re-affirms whichever tab regains the selection, so when that is another
 * stream's capture page its composition wobbles for about a second until the re-affirm ladder lands, the same self-healing wobble a fullscreen hold's give-back
 * causes.
 * @param browser - The browser to open the tab in.
 * @param context - The turn's ceiling, the clock it runs on, the collaborators it runs through, and the signal its caller stops waiting by.
 * @returns The opened page, or a page created the plain way when the open could not place its tab in the shared window.
 * @throws The signal's reason when the caller's signal aborts before the turn begins, the turn then creating no tab; otherwise only what the plain creation, or
 *   the browser's page listing on the way to it, rejects with.
 */
export async function openSharedWindowTab(browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const released = Promise.withResolvers<void>();

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const begun = Promise.withResolvers<void>();

  // The open queues onto the same chain a hold does, and the chain advances on the release signal for the same reason: the next holder begins when this turn has
  // genuinely finished with the selection. The turn marks its own start, which is the one moment an abort's meaning changes.
  const run = selectionQueue.then(async () => {

    begun.resolve();

    return runOutsideStreamContext(async () => openTurn(browser, context, released));
  });

  selectionQueue = released.promise;

  if(!context.signal) {

    return run;
  }

  /* A caller that aborts while the open still waits for its turn is settled at once with the signal's reason, and the turn, reading the same abort at its start,
   * creates nothing. One that aborts after the turn began waits for the turn's page, because the turn may already have asked Chrome for the tab and only its
   * own end knows what it holds; the caller's own cleanup closes the page it receives.
   */
  try {

    await waitWithSignal(begun.promise, context.signal);
  } catch(error) {

    // The turn this caller stopped waiting for rejects with the same reason at its start, which this caller has already been handed.
    void run.catch(() => undefined);

    throw error;
  }

  return run;
}

/**
 * Opens the tab, through the carrier's anchor or, while a login is on screen, unselected through the extension, gives back any selection the open took, and
 * settles - degrading to a plain background page whenever the tab cannot be placed in the shared window.
 *
 * The turn runs as no stream's work, openSharedWindowTab starting it through runOutsideStreamContext. Its start check reads the caller's own signal, which is
 * handed in rather than read from the stream context, and once past that check the turn runs to its end and hands its page over: the opener's stream can end
 * while the turn is in flight, and in that stream's context its end would abort the turn's bounded calls, leaving a tab the open produced unclosed and the
 * fallback's page uncreated, so the caller would never receive a page to close. The cleanup's and the fallback's calls each wait under the evaluate bound on
 * the turn's clock, and a fallback page that lands after its bound gave up is closed as it arrives, because it carries no open marker for the reaper to find
 * and no registration for stale page cleanup to judge.
 * @param browser - The browser to open the tab in.
 * @param context - The turn's ceiling, clock, collaborators, and signal.
 * @param released - The signal the executor chains the next turn on, settled once this turn has genuinely finished.
 * @returns The page, opened as a tab of the shared window or created plainly.
 */
async function openTurn(browser: Browser, context: OpenSharedWindowTabContext, released: PromiseWithResolvers<void>): Promise<Page> {

  const { ceilingMs = OPEN_TURN_CEILING_MS, clock = systemClock, deps, signal } = context;
  const { confirmPlacement, getCaptureExtension: lookup = getCaptureExtension, isLoginOnScreen: loginOnScreen = isLoginOnScreen, resolveCarrier } = deps;

  /* The fragment the opened tab wears, and the whole of what tells it from any other tab. Chrome reports a fragment on the target verbatim, so the target that
   * turns up wearing this one is this pass's and nobody else's. Each pass takes a fresh pair, which is what stops a later pass from claiming the tab an earlier
   * one gave up on, and the scan and the abandon that follow always read whichever pass was the last to run.
   */
  let nonce = "";
  let nonceUrl = "";

  /* The turn's one ceiling. It is expressed as a signal because that is the form the target wait and every call to the extension take, and it reaches every
   * other await through the bound below. It CANCELS rather than detaching, which is the opposite of what a hold's ceiling does and deliberately so: a hold's body
   * belongs to its caller and is left to finish, while a detached open could still land its tab, give the selection back, or close a tab after the queue had
   * already moved on to the next holder - the alternating-holders race this executor exists to make unrepresentable.
   */
  const lapse = new Error("The capture extension's window did not take a new tab within " + formatProseDuration(ceilingMs) + ".");
  const deadline = clock.now() + ceilingMs;
  const ceiling = timeoutSignal(ceilingMs, { clock, reason: lapse });
  const bounded = async <T>(work: Promise<T>): Promise<T> => waitWithTimeout(work, Math.max(1, deadline - clock.now()), { clock, reason: lapse });

  // The tab this turn opened, for as long as there is one that might still need closing.
  let opened: Nullable<Page> = null;

  /* Closes the tab an abandoned open produced. The target-timeout path holds no page at all, so the tab is looked up among the browser's pages by the marked
   * URL it still carries: a tab left behind here is one nothing registered, which means the staleness sweep never judges it and it would sit in the window for
   * the life of the browser.
   */
  const closeOpenedTab = async (): Promise<void> => {

    // A turn that failed before its first pass took a marker has nothing to look for, and a page that has yet to navigate reports an empty URL of its own.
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

  /* Creates the page the plain way, which is where every degradation ends: no carrier, an open Chrome refused, a spent retry, a lapsed turn, or an extension this
   * module could not reach at all. That last one is why the fallback exists rather than a throw - extension trouble must not become a new way for an
   * establishment to fail, because the page still has to exist either way. Giving the guarantee up after the retry was spent is the one case an operator wants to
   * see, so it is the one case reported above debug.
   */
  const fallback = async (reason: string, retriesSpent: boolean): Promise<Page> => {

    if(retriesSpent) {

      LOG.warn("A tab could not be opened in PrismCast's own browser window, so Chrome chose the window for it.");
    } else {

      LOG.debug("browser:lifecycle", "A tab was created without the shared window's opener anchor: %s.", formatError(reason));
    }

    return withDisposingBound(() => browser.newPage({ background: true }), async (late) => late?.close(), { clock });
  };

  try {

    // A caller that stopped waiting before this turn began gets no tab, the plain way included: its reason is thrown here and passes the fallback below by, while
    // the finally still releases the turn. Once past this check the turn runs to its end and hands its page over.
    signal?.throwIfAborted();

    const { extension } = lookup(browser);

    /* Why the anchor was given up, when it was given up before both passes were spent. A reason set inside the loop is a degradation with nothing left to try, so
     * it reports at debug; falling out of the loop with none set means the carrier was resolved twice and the tab still did not land in the shared window, which
     * is the one abandonment an operator wants to see.
     */
    let declined: Nullable<string> = null;

    for(let attempt = 1; attempt <= OPEN_ATTEMPTS; attempt++) {

      // One counter read per pass, spent on both halves of the pair, so the URL Chrome is asked for and the nonce this module reasons in can never disagree.
      const serial = String(++nextOpenNonce);

      nonce = OPEN_NONCE_PREFIX + serial;
      nonceUrl = OPEN_NONCE_URL_PREFIX + serial;

      // eslint-disable-next-line no-await-in-loop -- Each pass is a fresh resolve and open, and the second only runs because the first told us the carrier was wrong.
      const carrier = await bounded(resolveCarrier(browser));

      if(!carrier) {

        declined = "no page of the shared window was available to open from";

        break;
      }

      let previousId: number | undefined;

      try {

        /* The window's own selected tab, read exactly the way a hold reads it: the carrier names its tab, the tab names its window, and the window names the tab
         * that will want the selection back. Every id in this block is the capture extension's, which is the only table this module is ever allowed to reason in.
         */
        // eslint-disable-next-line no-await-in-loop -- The carrier read belongs to the pass that resolved it.
        const carrierTab = await readTab(extension, await identifyTab(carrier, extension, ceiling.signal), ceiling.signal);

        if(carrierTab.windowId === undefined) {

          throw new Error(TAB_NOT_FOUND_MESSAGE);
        }

        // eslint-disable-next-line no-await-in-loop -- The previous selection has to be read before this pass's open, not before the loop.
        const [previous] = await extension.evaluate(ceiling.signal, (target: number) => chrome.tabs.query({ active: true, windowId: target }), carrierTab.windowId);

        previousId = previous?.id;

        // The pass is waiting from the moment Chrome is asked until it has a tab of its own, and a tab somebody is waiting for is one the reaper leaves alone.
        waitingOpens.add(nonce);

        /* The login is read once per pass, right before its open, so a login claimed while the pass's reads were in flight is one this open still leaves the
         * selection to. With a login on screen the marked tab is created unselected in the carrier's window, through the extension and under the turn's ceiling,
         * and everything after the open runs as for any pass: the target wait, the claim, the placement check, and a give-back that finds the login's tab still
         * selected.
         */
        if(loginOnScreen()) {

          // eslint-disable-next-line no-await-in-loop -- The open is the pass.
          await extension.evaluate(ceiling.signal, (properties: { active: boolean; url: string; windowId: number }) => chrome.tabs.create(properties),
            { active: false, url: nonceUrl, windowId: carrierTab.windowId });
        } else {

          // A blocked open answers with a null window rather than throwing, so the return value is read rather than assumed. Chrome runs with popup blocking off,
          // which leaves a null answer as evidence about the carrier's own state.
          // eslint-disable-next-line no-await-in-loop -- The open is the pass.
          if(!(await bounded(evaluateWithAbort(carrier, (target: string): boolean => window.open(target, "_blank") !== null, [nonceUrl])))) {

            declined = "the page the open was evaluated on refused it";

            break;
          }
        }
      } catch(error) {

        if(error === lapse) {

          throw error;
        }

        // A carrier can close between the moment it was resolved and the moment the open is evaluated on it, which is the one failure another resolve can answer.
        LOG.debug("browser:lifecycle", "The page an open was to be evaluated on could not carry it: %s.", formatError(error));

        /* Chrome can have run the open before the failure reached us, so this pass gives its own marker up and looks for a tab before the next pass opens under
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

      // eslint-disable-next-line no-await-in-loop -- The confirmation is what decides whether this pass was the last one.
      if(!(await bounded(confirmPlacement(page)))) {

        // eslint-disable-next-line no-await-in-loop -- A tab in the wrong window is closed before the next pass opens another.
        await closeOpenedTab();

        continue;
      }

      /* A tab the anchor opened arrived selected, and nothing that follows the open would hand the selection back to the tab that had it, so it goes back inside
       * this same turn, while a tab created during a login reads unselected here and the give-back leaves the selection where it is. Identifying the tab first is
       * what makes the give-back's readings exact, and it fills the cache the capture start reads this page's tab id from moments later.
       */
      // eslint-disable-next-line no-await-in-loop -- The give-back closes the pass that took the selection.
      await returnSelection(extension, await identifyTab(page, extension, ceiling.signal), previousId, ceiling.signal);

      // The give-back absorbs a ceiling that passed while it ran, as every give-back does, so the lapse is read here: the turn's ceiling cancels the open at
      // this step as at every other, and the tab it opened is closed on the way to the fallback.
      ceiling.signal.throwIfAborted();

      opened = null;

      return page;
    }

    await abandonOpen();

    return await fallback(declined ?? "the tab did not open in PrismCast's own browser window", declined === null);
  } catch(error) {

    if(signal?.aborted && (error === signal.reason)) {

      throw error;
    }

    await abandonOpen();

    return await fallback((error === lapse) ? lapse.message : formatError(error), false);
  } finally {

    ceiling.cancel();
    released.resolve();
  }
}

/**
 * Installs the listener that closes the tabs abandoned opens leave behind, for the life of the browser it is given.
 *
 * A turn's evaluate keeps running inside Chrome after the turn's own wait has ended, so a carrier that was merely slow can land its tab long after the turn
 * scanned for one and created its page the plain way. Nothing registered that tab, so nothing judges it and nothing closes it. The browser's own target events
 * are what make it findable: a page target whose URL carries the open marker, and whose nonce no pass is waiting for, is one nobody asked for. Both target
 * events are read because a window.open target is created at about:blank and takes its URL on the change that follows, which leaves the judgment a function of
 * the target's URL and this module's own state and nothing else.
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
