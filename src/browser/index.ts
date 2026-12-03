/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: Browser lifecycle management for PrismCast.
 */
import { BYTES_PER_MEGABYTE, EvaluateAbortError, LOG, boundedWait, evaluateWithAbort, formatError, formatErrorChain, formatProseDuration, getPlatform,
  getProcessUptime, isPlainObject, isProcessRunning, listProcesses, runOutsideStreamContext, setChromeUserAgent, startTimer, stripTrailingPunctuation, tellObserver,
  timeoutSignal, withDisposingBound, withEvaluateBound } from "../utils/index.ts";
import type { Browser, CDPSession, Dialog, LaunchOptions, Page } from "puppeteer-core";
import type { BrowserLifecycle, BrowserPurpose, CaptureImpairment } from "./browserSupervisor.ts";
import { CAPTURE_BASELINE_CODEC, PROTOCOL_TIMEOUT_MS } from "../types/index.ts";
import { CONFIG, getCaptureCodecAllowlist, getCustomCaptureCodecAllowlist, getVideoBitrateMode } from "../config/index.ts";
import type { CaptureBrowser, CaptureExtension, HardwareSupport, HardwareSupportQuery, LaunchPort, VideoBitrateMode } from "../capture/index.ts";
import type { CaptureCodec, Config, Nullable, PixelSize } from "../types/index.ts";
import type { ChangeRejection, ConfigChange } from "../config/reactivity.ts";
import type { EvaluateOptions, Platform, ProcessInfo } from "../utils/index.ts";
import { GRACEFUL_CLOSE_BOUND_MS, closeChromeGracefully } from "./gracefulClose.ts";
import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import { clearChannelSelectionCaches, getStrategyPreparer, needsSavedLoginApproval } from "./channelSelection.ts";
import { clearLoginState, isLoginModeActive, isLoginOnScreen, setLoginDeps } from "./login.ts";
import { getAllStreams, getStreamCount, hasEstablishedStreams } from "../streaming/registry.ts";
import { getCaptureCodecString, getEffectiveCaptureCodec, resolveVideoBitrateMode } from "../streaming/codec.ts";
import { getCaptureExtension, launchWithCaptureExtension, readHardwareSupport } from "../capture/index.ts";
import { getChromeDataDir, getDataDir } from "../config/paths.ts";
import { getGpuCapabilities, noteChromeVersion, setGpuCapabilities } from "./display.ts";
import { identifyTab, installStrayOpenTabReaper, minimizeWindow, openSharedWindowTab, readWindows, unminimizeWindow } from "./tabSelection.ts";
import { AsyncLocalStorage } from "node:async_hooks";
import type { Clock } from "homebridge-plugin-utils";
import type { GpuCapabilities } from "./display.ts";
import type { LaunchGovernorPolicy } from "./launchGovernor.ts";
import type { SharedWindowTabDeps } from "./tabSelection.ts";
import type { SystemStatus } from "../streaming/statusEmitter.shared.ts";
import { createBrowserSupervisor } from "./browserSupervisor.ts";
import { createWindowVisibilitySync } from "./windowSync.ts";
import { emitSystemStatusChanged } from "../streaming/statusEmitter.ts";
import { evaluateStalePages } from "./pageStaleness.ts";
import fs from "node:fs";
import { getPresetViewport } from "../config/presets.ts";
import { getProfileForUrl } from "../config/profiles.ts";
import { launch } from "puppeteer-core";
import path from "node:path";
import { registerConfigChangeHandler } from "../config/reactivity.ts";

const { promises: fsPromises } = fs;

/* Global variables maintain the application's runtime state across all operations. We minimize global state where possible, but some values must be shared across
 * the application lifecycle:
 *
 * - installed: The browser adapter the composition root builds from its ports and installs before the warm-up launch. It owns the browser capture-readiness
 *   supervisor, the single source of truth for the shared Chrome instance and its lifecycle (every phase from absent to closing), so all streaming sessions use
 *   one Chrome process through its acquire(). The supervisor holds one discriminated-union lifecycle state that captures the browser reference, its launch
 *   timestamp, and whether a launch is in flight, and routes every relaunch through one loop-safe governor; the adapter beside it holds the instance metadata,
 *   the live Chrome's version.
 *
 * Stream tracking and ID generation live in streaming/registry.ts for unified stream management across all output types (HLS, MPEG-TS, etc.). Filesystem path
 * resolution for persistent data (the Chrome profile and the streaming extension files) is centralized in config/paths.ts and resolved on demand rather than held
 * as module state here; ensureDataDirectory() below creates the data directory at startup.
 */

/* The browser relaunch governor's escalating cooldown ladder: 5 minutes, then 15, then 60. This is the escalation SHAPE - a design constant - rather than an
 * operational tolerance, so it stays in code while the scalar tolerances (failure threshold, window, health hold) are operator-tunable via CONFIG.recovery. Each
 * successive trip cools down for the next-longer rung; the final rung is the ceiling.
 */
const RELAUNCH_COOLDOWN_LADDER_MS: readonly number[] = [ 5 * 60 * 1000, 15 * 60 * 1000, 60 * 60 * 1000 ];

/* How long Chrome is given to exit after SIGTERM, and then after SIGKILL. The teardown shares this pair with the stale-Chrome sweep, so the escalation behaves
 * identically wherever it runs: it is the teardown's fallback once Chrome's own close (gracefulClose.ts) has not ended it, and the whole of the sweep's
 * escalation, since the sweep holds no DevTools connection to close over. On macOS and Linux, SIGTERM ahead of SIGKILL lets Chrome commit its preferences and
 * record its session as ended rather than crashed, and Chrome then ends at once, without the cookie store's final commit. On Windows, SIGTERM is as abrupt as
 * SIGKILL, so Chrome's own close is the only clean stop there. The SIGTERM window is generous because containerized environments with software rendering and
 * shared CPU may need all of it.
 */
const TERM_WAIT_MS = 5000;
const KILL_WAIT_MS = 2000;

/* The worst case a browser teardown can take before the Chrome process is certainly gone: Chrome's own close at its bound, and then the whole ladder. The
 * supervisor's closing state hands this to requests that arrive mid-drain as their retry horizon, so it is derived from the bounds it sums rather than restated:
 * the bound cannot drift from what the teardown actually allows.
 */
const BROWSER_TEARDOWN_DRAIN_BOUND_MS = GRACEFUL_CLOSE_BOUND_MS + TERM_WAIT_MS + KILL_WAIT_MS;

/**
 * Builds the browser relaunch governor's policy from live configuration. The supervisor's policy port is a getter, so this is read fresh at each governor decision -
 * an operator's change to the recovery.relaunch* settings takes effect at the next governor decision without reconstructing the supervisor. The scalar
 * tolerances come from CONFIG.recovery (conservative, biased eager-for-the-first-failure: the first failures cost no cooldown; only
 * repeated failures within the window trip the escalating cooldown); the cooldown ladder is the fixed escalation shape above.
 * @returns The current launch governor policy.
 */
function buildRelaunchPolicy(): LaunchGovernorPolicy {

  return {

    cooldownLadderMs: RELAUNCH_COOLDOWN_LADDER_MS,
    failureThreshold: CONFIG.recovery.relaunchFailureThreshold,
    failureWindowMs: CONFIG.recovery.relaunchFailureWindow,
    healthHoldMs: CONFIG.recovery.relaunchHealthHold
  };
}

/* The installed browser adapter: the one instance the composition root builds from its ports and installs before the warm-up launch. Every exported function of
 * this module reaches the lifecycle through it, so all of them share one supervisor, one launch in flight and one restart chain. The slot holds null until the
 * install, and with nothing installed each read answers as an absent browser would and each entry with nothing to act on returns; only getCurrentBrowser and
 * noteBrowserCaptureImpaired, which would have to launch or mark, refuse by name.
 */
let installed: Nullable<BrowserAdapter> = null;

/**
 * Installs the browser adapter the module's exported functions reach. The composition root calls it once, before anything acquires a browser.
 * @param adapter - The adapter createBrowserAdapter built.
 * @throws When an adapter is already installed, because a second instance would run a lifecycle beside the first: its own disconnect listener on the browser it
 *   launched, and its own restarts relaunching into whichever instance the slot names.
 */
export function installBrowserAdapter(adapter: BrowserAdapter): void {

  if(installed) {

    throw new Error("A browser adapter is already installed, and the composition root installs exactly one.");
  }

  installed = adapter;
}

/**
 * Returns the installed adapter to an entry that has to act on it, since a launch or a mark has no meaningful answer without one.
 * @returns The installed adapter.
 * @throws When nothing is installed.
 */
function requireAdapter(): BrowserAdapter {

  if(!installed) {

    throw new Error("The browser adapter is not installed, and the composition root installs it before any launch.");
  }

  return installed;
}

/**
 * Observes supervisor lifecycle transitions purely for operator-visible signals; it never affects the transition (the supervisor treats it as best-effort, so a
 * throwing logger cannot corrupt the lifecycle). It raises the loud degraded alarm when the relaunch governor trips, the capture-impairment alarm when a published
 * browser is marked as unable to start captures, an info notice when capture readiness is restored after a degraded period, an info notice when a re-check
 * clears a mark on the published browser, and emits the SSE system status whenever a ready browser is published. It reports rather than acts: the caller
 * holding a verdict is what drives any recovery from it, because a restart begun from inside this observer would re-enter the supervisor while the transition
 * that notified it is still on the stack.
 * @param options - The transition and the clock the supervisor stamps on.
 * @param options.clock - The clock whose monotonic reading the supervisor stamps every horizon from, so the degraded line reads the cooldown's `until` against
 *   that same reading and a change of the system clock moves none of its minutes.
 * @param options.next - The state being entered.
 * @param options.previous - The state being left.
 */
function onSupervisorStateChange({ clock, next, previous }: { readonly clock: Clock; readonly next: BrowserLifecycle; readonly previous: BrowserLifecycle }): void {

  // The governor just tripped: relaunches are paused while the browser's capture system cools down. We log loudly at ERROR with the cooldown horizon so the
  // condition is never invisible - the enforceable form of "it is impossible to be silently un-tunable."
  if((next.kind === "degraded") && (previous.kind !== "degraded")) {

    const cooldownMinutes = Math.max(1, Math.round((next.until - clock.monotonic()) / 60000));

    LOG.error("Chrome's capture system has degraded and the relaunch governor has tripped: %s Relaunches are paused for approximately %d minute(s) while it " +
      "cools down; new stream requests will receive a 503 back-off until it recovers.", next.reason, cooldownMinutes);
  } else if((next.kind === "ready") && ((previous.kind === "trialing") || (previous.kind === "degraded"))) {

    // Capture readiness was restored by a successful trial after a degraded period. The ordinary first launch (absent -> launching -> ready) is intentionally
    // silent; only a recovery from trialing/degraded is worth an operator notice.
    LOG.info("Chrome's capture system has recovered and is serving captures again.");
  } else if((next.kind === "ready") && (next.impairment !== null) && ((previous.kind !== "ready") || (previous.impairment === null))) {

    // The published browser has been marked as unable to start captures. The transition carrying a mark happens once per mark, whichever way that mark later ends -
    // a re-check's clear, a relaunch, a readiness loss - so the alarm fires once per mark too, and it says what an operator watching a stalled tune needs: the
    // running captures are unaffected, new requests back off, and the cure arrives on its own, by a re-check that captures or by the relaunch.
    LOG.error("Chrome could not start a capture (%s). Streams already running continue, and new stream requests are refused with a 503 until it " +
      "recovers. PrismCast re-checks it periodically and relaunches it as soon as nothing is using it.", next.impairment.reason);
  } else if((next.kind === "ready") && (next.impairment === null) && (previous.kind === "ready") && (previous.impairment !== null)) {

    // A re-check started a capture on the marked browser and cleared the mark in place. The alarm told the operator tunes were refused, so the clear tells them
    // they are served again, naming the failure the mark recorded.
    LOG.info("Chrome can start captures again: a re-check succeeded after a capture start failed (%s). New stream requests are accepted again, and no " +
      "Chrome relaunch is needed.", previous.impairment.reason);
  }

  // The browser's connectivity is part of the SSE system status, so emit when a ready browser is published. Readiness-loss emits are owned by the adapter's
  // disconnect handler (genuine disconnect) and the shutdown path; emitSystemStatusChanged dedupes, so a redundant emit is a cheap no-op.
  if(next.kind === "ready") {

    void emitCurrentSystemStatus();
  }
}

// The identity of the periodic sweep on the stale-page owner's registry.
const STALE_PAGE_SWEEP_KEY = "sweep";

/**
 * The stale-page owner: the registry its periodic sweep is armed on, which closes browser pages no active stream is using so a long session cannot exhaust
 * resources, and the clock the start received. The clock is kept beside the registry because a re-arm rebuilds the sweep's callback, which reads that clock.
 */
interface StalePageSweep {

  // The clock the sweep's interval arms on and whose monotonic reading each sweep judges staleness against.
  readonly clock: Clock;

  // The registry the sweep's interval lives on, disposed by the stop so the sweep can never outlive the owner.
  readonly timers: TimerRegistry;
}

// The running stale-page sweep. Null until started, and again once stopped.
let stalePageSweep: Nullable<StalePageSweep> = null;

/* Opportunistic browser restart state. Chrome accumulates memory pressure, GPU process issues, and general flakiness over multi-hour sessions with continuous
 * media playback. We proactively restart Chrome after it has been running for BROWSER_MAX_AGE, and once Chrome's saved-login approval moves away from what the
 * running Chrome was launched with, waiting in each case until the system has been free of streams for a quiet period before executing the restart. The approval
 * follows automatic login being in effect for a service whose automatic login asks Chrome for its saved login, so a change to an automatic login switch or to the
 * service list can move it. After the restart, a fresh browser is launched immediately so it is ready for the next stream request.
 */

// Maximum browser uptime before considering a restart (6 hours).
const BROWSER_MAX_AGE = 6 * 60 * 60 * 1000;

// Duration of the quiet period (zero streams) required before executing the restart (5 minutes).
const BROWSER_RESTART_QUIET_PERIOD = 5 * 60 * 1000;

// How often to check whether the browser qualifies for a restart (30 seconds).
const BROWSER_RESTART_CHECK_INTERVAL = 30000;

// Why a restart is running. The maintenance cause is the age-driven one, and the approval cause is the one a moved saved-login approval rule makes due; each
// waits on the restart check's quiet reading. The impairment cause is the relaunch of a browser that can no longer start captures, which waits on nothing
// depending on the browser instead. The routine's log line, its trigger, and the idleness it waits for differ by cause; everything else it does is shared.
export type BrowserRestartCause = "approval" | "impairment" | "maintenance";

// The identity of the periodic eligibility check on the restart owner's registry.
const RESTART_CHECK_KEY = "check";

/**
 * The restart owner: the clock its check runs on, the registry the check's interval lives on, and what the check keeps from one tick to the next. That is the
 * shared quiet reading, the moment the system last became free of streams, and beside it the moments a due restart's wait is read from, each a monotonic
 * instant on the owner's clock. startBrowserRestartChecking makes the one the module holds through createRestartOwner and stopBrowserRestartChecking drops it,
 * so a stop leaves nothing a later start could read, and a suite makes one of its own the same way.
 */
export interface RestartOwner {

  // The clock the check's interval runs on, whose monotonic reading every moment is taken on and the browser's age is measured on.
  readonly clock: Clock;

  // The browser the moment a restart fell due was read for, so a tick that finds another browser published reads the restart's due moment afresh.
  dueFor: Nullable<Browser>;

  // Whether the restart was held off since the last tick past the skips, which the next tick past the skips stamps as the moment it was last held off.
  holdOff: boolean;

  // The shared quiet reading and the moments a due restart's wait is read from, as the restart decision reads them.
  moments: RestartMoments;

  // The registry the check's interval lives on, which the stop disposes.
  readonly timers: TimerRegistry;
}

/**
 * Makes a restart owner on a clock, its registry empty and its readings unset, as the start makes the one the module holds.
 * @param clock - The clock the owner's check runs on.
 * @returns The owner.
 */
export function createRestartOwner(clock: Clock): RestartOwner {

  return { clock, dueFor: null, holdOff: false, moments: { dueSince: null, heldOffAt: null, quietSince: null }, timers: new TimerRegistry({ clock }) };
}

/* The running restart owner, which holds the periodic eligibility check and the readings its ticks keep. Null until the check is started, and again once it is
 * stopped.
 */
let restartOwner: Nullable<RestartOwner> = null;

// The process-wide graceful-shutdown state. The exit sequence sets it right after its log line, before it closes the browser. While it is set, the
// disconnect path stays quiet (no error log and no status emit) and the restart paths stand down; stream termination still runs. This prevents false
// "unexpected disconnect" errors during graceful shutdown.
let gracefulShutdownInProgress = false;

/**
 * Returns true if graceful shutdown is in progress.
 */
export function isGracefulShutdown(): boolean {

  return gracefulShutdownInProgress;
}

/**
 * Sets the graceful shutdown flag. Call this at the start of shutdown, before terminating streams, so that page close errors are suppressed.
 */
export function setGracefulShutdown(value: boolean): void {

  gracefulShutdownInProgress = value;
}

/* We track pages that PrismCast creates to distinguish them from pages that might be opened by other means (manually by the user, by site popups, etc.). Only pages we
 * create should be subject to stale page cleanup. This prevents the cleanup from interfering with pages the user opened for debugging or pages created by
 * streaming sites for authentication flows.
 *
 * We use a WeakMap to associate Page objects with unique string IDs. The WeakMap allows garbage collection of Page objects when they're no longer referenced
 * elsewhere, while the ID strings provide stable identifiers for comparison and staleness tracking.
 */

// Counter for generating unique page IDs. Each managed page gets a unique ID when registered.
let managedPageIdCounter = 0;

// WeakMap from Page objects to their assigned unique IDs. Using a WeakMap allows the Page to be garbage collected when no longer referenced.
const pageToId = new WeakMap<Page, string>();

// Set of IDs for pages created by PrismCast. Pages are registered immediately after creation and unregistered during cleanup. Only pages with IDs in this set are
// candidates for stale page cleanup.
const managedPageIds = new Set<string>();

// Map from page ID to the sweep clock's monotonic reading when a page was first observed as potentially stale (not associated with an active stream). Pages must
// remain in this state for the configured grace period before being closed. This prevents race conditions where pages are briefly untracked during
// initialization or cleanup transitions.
const potentiallyStalePages = new Map<string, number>();

/* Set of IDs for pages an operation owns for its whole duration while nothing the cleanup walk reads records that ownership. Stream setup is one such owner: it
 * writes the registry's page reference only once it completes, which on a slow tune is long enough for the walk to see the page as unowned and close it out from
 * under the setup driving it. A channel discovery walk is another: its page is never a stream page, so no registry entry will ever speak for it, and the walk's
 * own cleanup is what releases it. Membership here exempts the page from staleness for exactly the window its owner holds it. An entry leaves the set when
 * unregisterManagedPage releases the page as its owner finishes, when the cleanup walk sees the registry record the ownership the mark stood in for, and when
 * clearPageTracking wipes the collections at the end of a browser session.
 */
const inFlightPageIds = new Set<string>();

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
async function createSharedWindow(browser: Browser, options: EvaluateOptions = {}): Promise<Page> {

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
async function createPlainPage(browser: Browser): Promise<Page> {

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

/* The window answer an open needs and cannot reach for itself: tabSelection.ts speaks to the capture extension and does not know which window is PrismCast's, so
 * the resolver arrives from this module, which records and keeps it. One record, referenced by every call site, because every call site wants the identical answer.
 */
export const SHARED_WINDOW_TOPOLOGY: SharedWindowTabDeps = { resolveWindow: resolveSharedWindow };

// Login mode management. State and functions live in login.ts, which the browser layer's own modules import directly, while the rest of the application reaches
// login mode through these re-exports. clearLoginState, isLoginModeActive and isLoginOnScreen are imported above for internal use and re-exported here, and
// setLoginDeps is imported for the one-time initialization below.
export { clearLoginState, isLoginModeActive, isLoginOnScreen };
export type { LoginStatus } from "./login.ts";
export { endLoginMode, getLoginPage, getLoginStatus, setLoginModeEndObserver, startLoginMode } from "./login.ts";

// Re-export the supervisor's acquire() rejection classes through the browser surface so the stream-setup layer can map them to a 503 back-off without reaching into
// the supervisor module directly. Each signals a transient "retry me" condition: BrowserUnavailableError while the relaunch governor is cooling or once shutdown
// has begun with no browser published, BrowserSupersededError when a launch was abandoned mid-flight by a readiness-loss, and BrowserCaptureImpairedError when the
// published browser can no longer start captures and is re-checked while its streams run and relaunched once they end. The purpose and impairment types cross
// the same boundary, so a caller declares what it needs the browser for and reads the mark without importing the supervisor.
export { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError } from "./browserSupervisor.ts";
export type { BrowserPurpose, CaptureImpairment } from "./browserSupervisor.ts";

/**
 * Thrown when the browser launched but its capture system failed a launch gate: the capture extension never became ready, or the capture probe found no
 * working capture across its attempts. setupStream answers it as a capture-infrastructure failure by its type, so its message is free to state what happened.
 *
 * A cause, when one is given, is composed into the message: the message less its closing period, a colon, the cause chain formatErrorChain writes and a
 * period, because a launch failure's log line prints the message alone and the cause is what says why the launch failed. A message with no cause stays as given.
 */
export class CaptureLaunchError extends Error {

  constructor(message: string, options?: ErrorOptions) {

    super((options?.cause === undefined) ? message : (message.replace(/\.$/, "") + ": " + formatErrorChain(options.cause) + "."), options);

    this.name = "CaptureLaunchError";
  }
}

/* The one window-presentation executor for the process lifetime. Its collaborators all live in this module: login mode's own flag, the one input the policy reads,
 * the shutdown gate, the capture extension's window commands, and a resolver built on the installed adapter's published browser.
 *
 * A command names the window by the id this process recorded and goes through the browser's capture extension, which acts on that window and no other, so a pass
 * moves PrismCast's own window and never one the user opened, and needs no page in that window to carry it. A browser with no window recorded holds nothing this
 * executor presents, so the pass is skipped, and a recorded window that has closed refuses the command, which ends the pass. Giving the browser its window again
 * is the reinstatement's, which the resting tab's close, a resolve that finds the window gone, and every pass's look at the resting tab each start.
 *
 * The instance stays private to this module and every caller reaches it through the exported function just below. A function declaration is hoisted, so the
 * module-body setLoginDeps call further down reads that function whatever the declaration order turns out to be, where a bare exported const could leave the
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
 * Prepares a login tab for the site its URL names, the way a tune's page is prepared: the URL resolves to its domain's profile, and that profile's strategy
 * runs its preparer on the tab, when it declares one. Login reaches this through its dependency set rather than importing the profile and strategy registries
 * itself, so login.ts stays free of the registries.
 * @param page - The login tab, not yet loaded.
 * @param url - The URL the tab is about to load.
 */
export async function prepareLoginPage(page: Page, url: string): Promise<void> {

  await getStrategyPreparer(getProfileForUrl(url).profile)?.(page);
}

/**
 * Opens a login's tab as the selected tab of PrismCast's shared window, through the open a capture tab takes and the window answer every stream's open resolves
 * with, so the login lands in the window the window sync brings on screen, and a login started with that window gone lands in the window its renewal opens.
 * Login reaches this through its dependency set, so login.ts stays free of the shared window's identity.
 * @param browser - The browser to open the login's tab in.
 * @param open - The open the tab goes through. Defaults to the tab-selection module's own; a test injects a stand-in.
 * @returns The login's page, or a page created the plain way, in the foreground, when the open could not place it in the shared window.
 */
export async function openLoginPage(browser: Browser, open: typeof openSharedWindowTab = openSharedWindowTab): Promise<Page> {

  return open(browser, { deps: SHARED_WINDOW_TOPOLOGY, select: true });
}

// Inject login's dependency set. This breaks the circular dependency (login needs the browser accessor, the login tab's open, the page preparer, the window sync
// and the idle relaunch of a marked browser, index needs login functions) using the same setter/getter pattern as setChromeUserAgent in chromeFetch.ts. Every
// accessor is a hoisted function declaration, so this call reads each at module evaluation time regardless of where it sits in the file. No clock is supplied,
// so login runs on the system clock the port defaults to.
setLoginDeps({ getBrowserInstance, openLoginPage, prepareLoginPage, restartBrowserIfImpairedAndIdle, syncWindowVisibility });

/**
 * Reads the process's own figures a system status carries: its resident memory in whole megabytes and how long it has run, in seconds. Neither moves the status
 * dedupe on its own beyond a whole megabyte, so the status a connecting page receives overlays a fresh reading of each on the one the dedupe last let through.
 * @returns The memory and the uptime.
 */
export function readProcessStatus(): Pick<SystemStatus, "memory" | "uptime"> {

  return { memory: Math.round(process.memoryUsage().rss / BYTES_PER_MEGABYTE), uptime: getProcessUptime() };
}

/**
 * The facts a system status is composed from: the browser and capture state, and the process and registry readings taken beside them. One shape, read by
 * emitCurrentSystemStatus and composed by composeSystemStatus, so the payload is a pure function of stated facts.
 */
interface SystemStatusFacts {

  // The published browser, or null when the supervisor is not in its ready state. Its connectivity is read when the status is composed.
  readonly browser: Nullable<Pick<Browser, "connected">>;

  // Whether the published browser carries the capture-impairment mark.
  readonly captureImpaired: boolean;

  // The process's resident memory, in whole megabytes.
  readonly memory: number;

  // How many pages the browser has open, zero when it was not connected or the count could not be read.
  readonly pageCount: number;

  // How many streams the registry holds, and how many it admits.
  readonly streams: SystemStatus["streams"];

  // The process's uptime, in seconds.
  readonly uptime: number;
}

/**
 * Composes the system status the SSE bus carries. A browser reads as connected only when one is published and its connection is live.
 * @param facts - The browser and capture state and the process and registry readings, read at the moment the status is composed.
 * @returns The system status.
 */
export function composeSystemStatus(facts: SystemStatusFacts): SystemStatus {

  return {

    browser: { captureImpaired: facts.captureImpaired, connected: facts.browser?.connected ?? false, pageCount: facts.pageCount },
    memory: facts.memory,
    streams: { active: facts.streams.active, limit: facts.streams.limit },
    uptime: facts.uptime
  };
}

/**
 * Computes the current system status and emits it to SSE subscribers. Called when browser state changes significantly or when streams are added/removed.
 */
export async function emitCurrentSystemStatus(): Promise<void> {

  let pageCount = 0;

  // The published browser, or null when no adapter is installed or its supervisor is not in its ready state. Connectivity and page count derive from it - there
  // is no separate browser reference to consult.
  const browser = getBrowserInstance();

  try {

    if(browser?.connected) {

      const pages = await browser.pages();

      pageCount = pages.length;
    }
  } catch(_error) {

    // Ignore errors getting page count.
  }

  /* The capture-impairment mark is read here, at compose time, beside the connectivity the composer reads, rather than as a snapshot taken before the page-count
   * await. This function is called un-awaited from many sites, so two calls can be in flight around the instant a mark lands; a pre-mark snapshot settling after
   * the mark's own emit would broadcast false over the cached true and the dedupe would honor it. Reading here makes every emit describe the state at the moment
   * consumers receive it, so the later of two racing emits is also the truer one.
   */
  emitSystemStatusChanged(composeSystemStatus({ ...readProcessStatus(), browser, captureImpaired: getCaptureImpairment() !== null, pageCount,
    streams: { active: getStreamCount(), limit: CONFIG.streaming.maxConcurrentStreams } }));
}

/**
 * Registers a page as managed by PrismCast. This should be called immediately after creating a page via browser.newPage(). Registered pages are tracked for stale
 * page cleanup, while unregistered pages (manually opened, site popups, etc.) are left alone.
 *
 * Each registered page receives a unique ID that persists for the page's lifetime, read back through the Page reference by getManagedPageId. The staleness map,
 * the in-flight set and the stale page cleanup's decision core all work on this stable string key rather than on Page objects.
 * @param page - The Puppeteer Page to register.
 * @param options - Registration options. Set inFlight when an operation owns the page for its duration but nothing the stale page cleanup reads records that
 *   ownership - a stream setup that has not yet written its page into the registry, or a discovery walk whose page belongs to no stream at all - so the cleanup
 *   never closes a page out from under the operation driving it.
 */
export function registerManagedPage(page: Page, options: { inFlight?: boolean } = {}): void {

  // Generate a unique ID for this page.
  const pageId = "page-" + String(++managedPageIdCounter);

  // Associate the Page object with its ID.
  pageToId.set(page, pageId);

  // Track the ID as managed.
  managedPageIds.add(pageId);

  // Exempt the page from staleness for as long as the operation that owns it is in flight.
  if(options.inFlight) {

    inFlightPageIds.add(pageId);
  }
}

/**
 * Unregisters a page from PrismCast's management. This should be called when a page is being closed intentionally (during stream cleanup). Unregistering prevents the
 * stale page cleanup from racing with intentional page closure.
 * @param page - The Puppeteer Page to unregister.
 */
export function unregisterManagedPage(page: Page): void {

  const pageId = pageToId.get(page);

  if(pageId) {

    managedPageIds.delete(pageId);

    // Also remove from potentially stale tracking since we're intentionally closing it.
    potentiallyStalePages.delete(pageId);

    // Release any in-flight mark. The page is leaving our management, so the exemption it carried has nothing left to protect.
    inFlightPageIds.delete(pageId);

    // Note: We don't delete from pageToId because WeakMap handles cleanup automatically when the Page is garbage collected.
  }
}

/**
 * Gets the managed page ID for a page, if it exists.
 * @param page - The Puppeteer Page to look up.
 * @returns The page ID if the page is managed, undefined otherwise.
 */
function getManagedPageId(page: Page): string | undefined {

  return pageToId.get(page);
}

/**
 * Reports whether a page is still managed: registered, and not yet released by the owner retiring it. Every path that retires a stream's page releases it before
 * closing it, so a stream's page that is still managed is still its stream's page.
 * @param page - The Puppeteer Page to look up.
 * @returns True while the page is managed.
 */
function isManagedPage(page: Page): boolean {

  const pageId = getManagedPageId(page);

  return (pageId !== undefined) && managedPageIds.has(pageId);
}

/**
 * Discards every page-tracking collection. The ids they hold are scoped to one browser session's pages, so they mean nothing once that session ends and would
 * otherwise carry into the next one - which matters most for the scheduled restart, where the process lives on across the swap. Every path that ends a PUBLISHED
 * browser session routes through here, which is why the collections are cleared in one place rather than at each of those paths. A launch that is superseded
 * before it is ever published does not, and needs no clear: it never held stream pages, and its readiness-gate probe pages are released at their own registration
 * sites. The WeakMap needs no clear - it releases its entries when the Page objects are collected.
 */
function clearPageTracking(): void {

  managedPageIds.clear();
  potentiallyStalePages.clear();
  inFlightPageIds.clear();
}

/**
 * Ensures the data directory exists, creating it if necessary. This should be called during application startup before any operations that depend on the data
 * directory, browser launch above all, because the directory holds the Chrome profile data (cookies, local storage, session state).
 */
export async function ensureDataDirectory(): Promise<void> {

  try {

    await fsPromises.mkdir(getDataDir(), { recursive: true });

    LOG.debug("browser:lifecycle", "Data directory ready: %s.", getDataDir());
  } catch(error) {

    LOG.error("Failed to create data directory %s: %s.", getDataDir(), formatError(error));

    throw error;
  }

  // Purge on-disk artifacts retired in earlier releases. The data directory is the right boundary for this work - it runs once per startup, after the directory
  // exists, before any subsequent step reads it. Future retirements add an entry to RETIRED_ARTIFACTS; neither purgeLegacyArtifacts nor this call site changes.
  await purgeLegacyArtifacts();
}

/* The retirement registry. Each entry documents one on-disk artifact that earlier PrismCast versions wrote and the current code no longer maintains, along with
 * the version that retired it and a short explanation of what replaced it. Adding a future retirement is one entry appended to the list - the loop in
 * purgeLegacyArtifacts picks it up automatically and the structured metadata becomes part of the codebase's history. The list is data, not logic: the "what"
 * and "why" of every retirement is captured here in one place rather than scattered across cleanup call sites.
 */
interface RetiredArtifact {

  // The filename inside the data directory (relative path, no leading slash).
  readonly filename: string;

  // The PrismCast version in which this artifact stopped being written. Informational; appears in the debug log on successful purge.
  readonly retiredIn: string;

  // One-sentence rationale for why this artifact is no longer needed. Informational; appears in the debug log on successful purge.
  readonly replacedBy: string;
}

const RETIRED_ARTIFACTS: readonly RetiredArtifact[] = [

  {

    filename: "chrome.pid",
    replacedBy: "OS process-table discovery in utils/processInspector",
    retiredIn: "1.10.3"
  }
];

/**
 * Removes every on-disk artifact in RETIRED_ARTIFACTS. Failures are non-fatal: a missing file is the steady-state expectation (fresh installs and any
 * post-first-run startup) and any other I/O error is logged but does not interrupt startup - the user's running configuration is not at risk from a leftover
 * artifact. The data-directory boundary in ensureDataDirectory is the natural caller: it runs once per startup, after the directory exists, before any
 * subsequent step reads it.
 */
async function purgeLegacyArtifacts(): Promise<void> {

  for(const artifact of RETIRED_ARTIFACTS) {

    const filePath = path.join(getDataDir(), artifact.filename);

    try {

      // eslint-disable-next-line no-await-in-loop
      await fsPromises.unlink(filePath);

      LOG.debug("browser:lifecycle", "Purged legacy artifact %s (retired in %s, replaced by %s).", filePath, artifact.retiredIn, artifact.replacedBy);
    } catch(error: unknown) {

      if((error as NodeJS.ErrnoException).code !== "ENOENT") {

        LOG.warn("Failed to remove legacy artifact %s: %s.", filePath, formatError(error));
      }
    }
  }
}

/* These functions handle the Chrome browser lifecycle: startup, cleanup, and instance management. The browser is a shared resource used by all streaming sessions,
 * so careful lifecycle management is essential for reliability. Key considerations:
 *
 * - Single browser instance: We use one Chrome process for all streams to minimize resource overhead. Each stream gets its own tab (page) within that browser.
 *
 * - Profile locking: Chrome locks its user data directory while running. If a previous instance crashed without releasing the lock, we must kill it before
 *   launching a new browser.
 *
 * - Crash recovery: The browser can crash or disconnect unexpectedly. When this happens, we clean up all active streams (they cannot continue without a browser)
 *   and reset state so the next stream request will launch a fresh browser.
 *
 * - Extension initialization: The capture extension needs time after browser launch to connect to PrismCast. We wait for its handshake before attempting to
 *   capture streams.
 */

/**
 * Synchronous sleep using Atomics.wait(). This is a cross-platform replacement for execSync("sleep N") that works on all platforms without shelling out.
 * Required because killStaleChrome() runs in the synchronous process.on("exit") handler where async operations are not available.
 * @param ms - Duration to sleep in milliseconds.
 */
function syncSleep(ms: number): void {

  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

/**
 * Reports whether a process's command line runs Chrome on the given profile directory: the first stage of the kill filter and of the holder test, so they agree
 * on which processes are on the profile.
 * @param commandLine - The process's command line as the OS reports it.
 * @param profileDir - The Chrome user-data-dir to match against.
 * @returns True when the command line carries the profile flag for exactly that directory.
 */
function usesProfile(commandLine: string, profileDir: string): boolean {

  // The flag appears unquoted, as a whole argument in quotes (libuv's quoting of an argument holding a space), or with its value alone in quotes (Chrome's
  // quoting of the flag on a helper). Each form must end its argument, so a space, a tab or the end of the line must follow it, and a profile at "/x/y" never
  // matches a Chrome on "/x/yz" in any form.
  const forms = [ "--user-data-dir=" + profileDir, "\"--user-data-dir=" + profileDir + "\"", "--user-data-dir=\"" + profileDir + "\"" ];
  const ends = [ "", " ", "\t" ];

  return forms.some((flag): boolean => {

    const idx = commandLine.indexOf(flag);

    return (idx !== -1) && ends.includes(commandLine.charAt(idx + flag.length));
  });
}

/**
 * Reports whether a Chrome process on our profile is ours to terminate: the ownership stage of the kill filter, and the stage the holder test reads to decide
 * which Chrome the sweep spares, so the sweep never keeps the files of a Chrome it ends nor removes those of one it spares. The parent-child relationship in the
 * OS process table is the ownership proof, so no in-memory flag is consulted.
 * @param entry - The process-table row of a Chrome process on our profile.
 * @param ownPid - The current process's PID.
 * @param isProcessAlive - Predicate that returns true when the given PID is currently a live process.
 * @returns True when we spawned the process or its parent is no longer alive.
 */
function isOwnedChrome(entry: ProcessInfo, ownPid: number, isProcessAlive: (pid: number) => boolean): boolean {

  // Ours if we spawned it (ppid is us) or if its parent is no longer alive (orphaned from a previous PrismCast that died). A live unrelated parent owns it, not
  // us.
  return (entry.ppid === ownPid) || !isProcessAlive(entry.ppid);
}

/**
 * Identifies Chrome processes that this PrismCast instance is responsible for terminating. The filter has two stages: command-line discovery (anything using
 * our profile directory) followed by ownership verification (we spawned it, or its parent is no longer alive). The ownership stage is structural - we do not
 * rely on an in-memory flag; the parent-child relationship in the OS process table IS the ownership proof, which means this function is safe to call from any
 * code path, including from a rejected-duplicate startup's exit handler.
 *
 * Why ownership matters. A duplicate PrismCast that the instance guard rejects must NOT signal Chrome that belongs to the legitimate holder. Process-table
 * discovery lets the OS itself tell us who owns what: a Chrome whose ppid is a live unrelated PID belongs to that parent, not to us.
 * @param processes - The current process table snapshot.
 * @param profileDir - The Chrome user-data-dir to match against.
 * @param ownPid - The current process's PID (anything whose parent is us is ours to kill).
 * @param isProcessAlive - Predicate that returns true when the given PID is currently a live process. Injected so tests do not depend on real PIDs.
 * @returns The PIDs to terminate, in process-table order.
 */
export function findChromeProcessesUsingProfile(processes: readonly ProcessInfo[], profileDir: string, ownPid: number,
  isProcessAlive: (pid: number) => boolean): number[] {

  return processes.filter((p): boolean => usesProfile(p.commandLine, profileDir) && isOwnedChrome(p, ownPid, isProcessAlive)).map((p) => p.pid);
}

/**
 * Finds a live Chrome outside this process that holds our profile directory. A Chrome holds the profile when it roots a tree of processes on the profile and the
 * kill filter's ownership stage spares it, its parent alive and not this process. The test reads the root because Chrome's helpers carry the profile flag with
 * the Chrome main as their parent, so a helper's parent, the main, is a live process that is not this one, and every helper of this process's own Chrome would
 * otherwise read as a holder. It reads the ownership stage rather than a liveness test of its own so it stays in step with the kill filter: the sweep never keeps
 * the files of a Chrome it ends nor removes those of one it spares. A helper whose parent lacks the profile flag reads as a root, so that error keeps the lock files
 * rather than removing them, and the next sweep with no Chrome alive removes them.
 * @param processes - The current process table snapshot: the sweep's scan from before its kill loop, or the teardown's scan once its Chrome has exited.
 * @param profileDir - The Chrome user-data-dir to match against.
 * @param ownPid - The current process's PID (a Chrome whose parent is us is ours, never a holder).
 * @param isProcessAlive - Predicate that returns true when the given PID is currently a live process. Injected so tests do not depend on real PIDs.
 * @returns The PID of the first holder in process-table order, or null when no live Chrome outside this process holds the profile.
 */
export function findProfileHolder(processes: readonly ProcessInfo[], profileDir: string, ownPid: number,
  isProcessAlive: (pid: number) => boolean): Nullable<number> {

  const onProfile = processes.filter((p): boolean => usesProfile(p.commandLine, profileDir));
  const profilePids = new Set(onProfile.map((p) => p.pid));

  return onProfile.find((p): boolean => !profilePids.has(p.ppid) && !isOwnedChrome(p, ownPid, isProcessAlive))?.pid ?? null;
}

/**
 * Ensures a clean slate for browser launch by terminating any stale Chrome processes and removing orphaned profile lock files. Chrome locks its profile
 * directory while running; if a previous instance crashed without releasing the lock, we cannot launch a new browser with the same profile. Discovery is done
 * via the OS process table (utils/processInspector) and filtered to Chrome processes using our profile directory whose ownership belongs to us - either because
 * we spawned them (ppid === process.pid) or because their parent is no longer alive (orphaned from a previous instance).
 *
 * The termination strategy escalates from SIGTERM to SIGKILL, the same escalation the teardown falls back to once Chrome's own close has not ended it. The sweep
 * holds no DevTools connection to ask Chrome to close over, so the signals are all it has. On macOS and Linux, SIGTERM first lets Chrome commit its
 * preferences and record its session as ended rather than crashed, and Chrome then ends at once, without the cookie store's final commit; on Windows, SIGTERM is
 * as abrupt as SIGKILL. If Chrome does not exit within the SIGTERM wait, SIGKILL is sent as a fallback. The order matters most from the process exit handler,
 * where Chrome may still be running normally (e.g., after a capture probe timeout).
 *
 * The ownership filter and the holder test together make this function safe to call from any context, including a rejected-duplicate startup's exit handler: a
 * duplicate that never spawned Chrome finds nothing matching its ownership criteria, signals nothing, and leaves the profile's lock files to the live Chrome
 * that holds them.
 *
 * Called at startup before launching the browser and from the process exit handler as a crash recovery fallback. Safe to call when no stale processes or files
 * exist - the discovery and lock-file cleanup are both no-ops in the empty case.
 */
export function killStaleChrome(): void {

  const profileDir = getChromeDataDir(CONFIG);
  const POLL_INTERVAL_MS = 200;

  // The kill filter and the lock-file removal's holder test read the one scan taken before the kill loop, because a scan after it would read the helpers of each
  // Chrome the loop ends, adopted by a live process once their main exits, as live holders.
  const processes = listProcesses();
  const pidsToKill = findChromeProcessesUsingProfile(processes, profileDir, process.pid, isProcessRunning);

  for(const pid of pidsToKill) {

    try {

      // Send SIGTERM first, which on macOS and Linux lets Chrome commit its preferences and record its session as ended before it exits, where SIGKILL leaves the
      // session recorded as crashed. From the process exit handler Chrome may still be running normally (e.g., after a capture probe timeout).
      process.kill(pid, "SIGTERM");

      LOG.debug("browser:lifecycle", "Sent SIGTERM to Chrome process %d.", pid);

      if(!waitForChromeExit(pid, { pollIntervalMs: POLL_INTERVAL_MS, timeoutMs: TERM_WAIT_MS })) {

        // SIGTERM didn't work. Escalate to SIGKILL. Orphaned Chrome processes (from a crashed parent or previous container) may not respond to SIGTERM.
        LOG.debug("browser:lifecycle", "Chrome did not exit after SIGTERM. Escalating to SIGKILL.");

        try {

          process.kill(pid, "SIGKILL");
        } catch(_error) {

          // ESRCH - Chrome exited between the poll check and the kill call.
        }

        if(!waitForChromeExit(pid, { pollIntervalMs: POLL_INTERVAL_MS, timeoutMs: KILL_WAIT_MS })) {

          LOG.warn("Chrome process %d did not exit after %s of signal escalation. Proceeding anyway.", pid, formatProseDuration(TERM_WAIT_MS + KILL_WAIT_MS));
        }
      }
    } catch(error: unknown) {

      // ESRCH means the process exited between the process-table scan above and the signal, which is a benign race.
      if((error as NodeJS.ErrnoException).code !== "ESRCH") {

        LOG.warn("Failed to signal Chrome process %d: %s.", pid, formatError(error));
      }
    }
  }

  cleanStaleProfileFiles(processes, profileDir);
}

/**
 * What the Chrome exit wait reads: the bounds its caller hands it, and the clock, liveness check and pause, which default to what production uses and which a
 * suite hands in so the wait runs on a synthetic process and a virtual clock.
 */
export interface ChromeExitWaitOptions {

  // The clock whose monotonic reading the deadline and the loop's test read, so a change of the system clock neither ends the wait early nor stretches it.
  // Defaults to the system clock.
  readonly clock?: Clock;

  // Predicate that returns true when the given PID is currently a live process. Defaults to isProcessRunning, which checks with process.kill(pid, 0) and so
  // signals nothing.
  readonly isProcessAlive?: (pid: number) => boolean;

  // The synchronous pause between checks, in milliseconds. Defaults to syncSleep, since the wait runs inside the synchronous exit handler, where nothing
  // asynchronous can run.
  readonly pause?: (ms: number) => void;

  // Time between existence checks in milliseconds.
  readonly pollIntervalMs: number;

  // Maximum time to wait in milliseconds.
  readonly timeoutMs: number;
}

/**
 * Polls until the Chrome process with the given PID has exited, or the timeout expires. The wait runs inside the synchronous exit handler, so it checks the
 * process and pauses synchronously between checks, and it bounds itself on the clock's monotonic reading.
 *
 * Exported for unit-test coverage. Production callers reach this only through killStaleChrome, never directly.
 *
 * @param pid - The Chrome process ID to wait for.
 * @param options - The bounds of the wait, and the clock, liveness check and pause it runs on.
 * @returns True if the process exited within the timeout, false otherwise.
 */
export function waitForChromeExit(pid: number, { clock = systemClock, isProcessAlive = isProcessRunning, pause = syncSleep, pollIntervalMs,
  timeoutMs }: ChromeExitWaitOptions): boolean {

  const deadline = clock.monotonic() + timeoutMs;

  while(clock.monotonic() < deadline) {

    if(!isProcessAlive(pid)) {

      return true;
    }

    pause(pollIntervalMs);
  }

  return !isProcessAlive(pid);
}

/**
 * Removes the profile's lock files and the DevTools port file unless a live Chrome outside this process holds the profile. Chrome writes these while running and
 * removes them on clean shutdown, but an unclean exit (container kill, SIGKILL, crash) leaves them behind. Stale lock files prevent Chrome from acquiring the
 * profile, and a stale DevToolsActivePort can confuse the Puppeteer connection. This is the one removal of those files, so each caller, the stale-Chrome sweep and
 * the teardown primitive, reaches them through the holder test, and none removes them from under a live holder.
 * @param processes - The process table the holder test reads: the sweep's scan from before its kill loop, or the teardown's scan once its Chrome has exited.
 * @param profileDir - The Chrome user data directory path.
 */
export function cleanStaleProfileFiles(processes: readonly ProcessInfo[], profileDir: string): void {

  const holder = findProfileHolder(processes, profileDir, process.pid, isProcessRunning);

  /* The lock and port files belong to whichever Chrome holds the profile, so they are stale only when no live Chrome outside this process holds it. Removing
   * them from under a live holder, such as the instance a refused second start found, would let the next Chrome launched on the profile start beside the
   * running one instead of meeting its singleton.
   */
  if(holder !== null) {

    LOG.debug("browser:lifecycle", "Kept the profile lock files of live Chrome process %d.", holder);

    return;
  }

  // Chrome's profile lock mechanism uses three symlinks: SingletonLock (hostname-PID pair), SingletonCookie (numeric verification token), and SingletonSocket
  // (path to the IPC socket). All three must be removed for Chrome to acquire a fresh lock. DevToolsActivePort contains the debugging port from the previous
  // session and is irrelevant when launching a new browser instance.
  const staleFiles = [ "DevToolsActivePort", "SingletonCookie", "SingletonLock", "SingletonSocket" ];

  for(const file of staleFiles) {

    const filePath = path.join(profileDir, file);

    try {

      fs.unlinkSync(filePath);

      LOG.debug("browser:lifecycle", "Removed stale profile file: %s.", file);
    } catch(error: unknown) {

      // ENOENT means the file doesn't exist, which is the expected case after a clean shutdown. Any other error (permissions, filesystem issues) is worth
      // logging as a warning since it could prevent Chrome from starting.
      if((error as NodeJS.ErrnoException).code !== "ENOENT") {

        LOG.warn("Failed to remove stale profile file %s: %s.", file, formatError(error));
      }
    }
  }
}

/**
 * Returns the object stored under a key, replacing an absent or non-object value with a fresh object so the caller always has somewhere to write. Chrome's
 * Preferences file nests its settings several levels deep and a young profile has not written most of them yet, so a seed has to build the intermediate levels
 * as it descends. A value that is present but not an object cannot be merged into and cannot appear in a file Chrome itself wrote, so we replace it rather than
 * abandon the seed.
 * @param parent - The object holding the key.
 * @param key - The key whose object value is wanted.
 * @returns The object stored under the key, created if it was absent or unusable.
 */
function ensureObjectAt(parent: Record<string, unknown>, key: string): Record<string, unknown> {

  const existing = parent[key];

  if(isPlainObject(existing)) {

    return existing;
  }

  const created: Record<string, unknown> = {};

  parent[key] = created;

  return created;
}

// The key under the profile branch of Chrome's Preferences that records Chrome's one-time approval of saved-login requests, which Chrome requires before it
// answers a page's silent request for a saved login.
const SAVED_LOGIN_APPROVAL_KEY = "was_auto_sign_in_first_run_experience_shown";

// The permissions a Preferences file the seed creates is written with, readable and writable by its owner alone, as befits a person's browser profile.
const NEW_PREFERENCES_MODE = 0o600;

// The permission bits of a file's mode, which a renamed write carries from the Preferences file it replaces.
const PERMISSION_BITS = 0o777;

// The suffix of the temporary file a renamed write lands beside Preferences before it is renamed over it.
const PREFERENCES_TEMPORARY_SUFFIX = ".prismcast-seed";

/**
 * Replaces a Preferences file through a temporary file beside it and a rename, so Chrome never reads a file torn by a write that failed partway: the rename swaps
 * the whole file in at once. The temporary file takes the existing file's permissions, or owner-only ones for a file that does not exist yet, before it is
 * renamed into place, and a write that fails leaves no temporary file behind.
 * @param preferencesPath - The Preferences file to replace.
 * @param contents - The file's new contents.
 * @throws When the existing file cannot be read for its permissions, or the new file cannot be written or renamed into place.
 */
function replacePreferencesFile(preferencesPath: string, contents: string): void {

  const temporaryPath = preferencesPath + PREFERENCES_TEMPORARY_SUFFIX;

  let mode = NEW_PREFERENCES_MODE;

  try {

    mode = fs.statSync(preferencesPath).mode & PERMISSION_BITS;
  } catch(error: unknown) {

    if((error as NodeJS.ErrnoException).code !== "ENOENT") {

      throw error;
    }
  }

  try {

    /* A temporary file a killed process left behind is removed first, so the exclusive create below makes a fresh file that is never more open than the mode
     * asks. The process umask can narrow the mode a create applies, so the mode is then set outright, which carries an existing file's permissions over whole.
     */
    fs.rmSync(temporaryPath, { force: true });
    fs.writeFileSync(temporaryPath, contents, { encoding: "utf8", flag: "wx", mode });
    fs.chmodSync(temporaryPath, mode);
    fs.renameSync(temporaryPath, preferencesPath);
  } catch(error: unknown) {

    fs.rmSync(temporaryPath, { force: true });

    throw error;
  }
}

/**
 * Seeds the Chrome profile's preferences before Chrome reads them: extension developer mode, which the capture extension needs, and Chrome's one-time approval of
 * saved-login requests, on or off as asked. Chrome loads an unpacked extension only when the profile has extension developer mode enabled, and PrismCast's capture
 * extension is loaded unpacked...without the flag the extension never registers and the capture probe fails the launch gate, so every seed sets it whatever it
 * is asked about the approval. The approval is set while automatic login is in effect for a service whose automatic login asks Chrome for its saved login, so a
 * change to an automatic login switch or to the service list can move it. Otherwise it is removed, an approval a person gave through Chrome's own prompt included,
 * so no page can ask Chrome for a saved login without a prompt while nothing needs it. We write the preferences into the profile ourselves rather than asking the
 * user to find these settings in Chrome, and we merge them into whatever the file already holds so every other profile setting survives. Chrome merges a
 * Preferences file it finds on startup, so a file carrying only these preferences is a valid starting point for a profile that has never been launched.
 *
 * A file that already holds each preference as asked is left alone, so the steady state writes nothing and the file stays byte for byte as Chrome wrote it.
 * Any other seed writes through replacePreferencesFile, whose rename never leaves Chrome a torn file that would cost the next launch its capture extension.
 *
 * Nothing here is allowed to break a launch. A profile we cannot read or cannot write earns one warning and the launch proceeds without the seed: Chrome rewrites
 * a Preferences file it cannot parse, so the next launch seeds the replacement.
 *
 * @param profileDir - The Chrome user data directory holding the profile.
 * @param approval - Whether the profile is to hold Chrome's saved-login approval.
 * @returns Whether the preferences as the seed leaves them hold the approval: the asked value after a write or a skip, the value it read when the write failed,
 *   and false when it could not read the file.
 */
export function seedProfilePreferences(profileDir: string, approval: boolean): boolean {

  const profileDefaultDir = path.join(profileDir, "Default");
  const preferencesPath = path.join(profileDefaultDir, "Preferences");

  let preferences: Record<string, unknown> = {};

  try {

    const parsed: unknown = JSON.parse(fs.readFileSync(preferencesPath, "utf8"));

    // A Preferences file that parses to anything other than an object is one we have no way to merge into, so we leave it alone and let Chrome regenerate it.
    if(!isPlainObject(parsed)) {

      LOG.warn("The Chrome profile preferences at %s are not a JSON object, so they were not seeded.", preferencesPath);

      return false;
    }

    preferences = parsed;
  } catch(error: unknown) {

    // A missing file is the fresh-profile case and seeds a new file below. Any other failure - unparseable JSON, a permissions problem, a file held open by
    // another process - earns one warning and no write.
    if((error as NodeJS.ErrnoException).code !== "ENOENT") {

      LOG.warn("Unable to load the Chrome profile preferences at %s, so they were not seeded: %s.", preferencesPath, formatError(error));

      return false;
    }
  }

  const uiPreferences = ensureObjectAt(ensureObjectAt(preferences, "extensions"), "ui");

  // The profile branch is read without building it, because a seed that removes the approval from a profile holding none has nothing to write there.
  const profileBranch = preferences["profile"];
  const profilePreferences = isPlainObject(profileBranch) ? profileBranch : null;
  const recorded = (profilePreferences !== null) && Object.hasOwn(profilePreferences, SAVED_LOGIN_APPROVAL_KEY);
  const held = profilePreferences?.[SAVED_LOGIN_APPROVAL_KEY] === true;

  // Each preference already reads as asked, so there is nothing to write. Rewriting the file on every launch would churn a file Chrome reads at startup for no gain.
  if((uiPreferences["developer_mode"] === true) && (approval ? held : !recorded)) {

    return approval;
  }

  uiPreferences["developer_mode"] = true;

  if(approval) {

    ensureObjectAt(preferences, "profile")[SAVED_LOGIN_APPROVAL_KEY] = true;
  } else if(profilePreferences) {

    Reflect.deleteProperty(profilePreferences, SAVED_LOGIN_APPROVAL_KEY);
  }

  try {

    // The Default directory does not exist on a profile Chrome has never launched, so the seed creates it before writing the file Chrome merges on its first run.
    fs.mkdirSync(profileDefaultDir, { recursive: true });
    replacePreferencesFile(preferencesPath, JSON.stringify(preferences) + "\n");

    LOG.debug("browser:lifecycle", "Seeded the Chrome profile preferences at %s, with the saved-login approval %s.", preferencesPath, approval ? "on" : "off");

    return approval;
  } catch(error: unknown) {

    LOG.warn("Unable to write the Chrome profile preferences at %s, so they were not seeded: %s.", preferencesPath, formatError(error));

    return held;
  }
}

/**
 * Lists where a Google Chrome installation puts its executable on macOS, Linux, and Windows, in the order the search tries them.
 *
 * @param env - The environment that names a Windows user's local application data folder.
 * @returns The candidate paths.
 */
export function chromeInstallPaths(env: NodeJS.ProcessEnv = process.env): string[] {

  const paths = [

    // macOS. Applications are typically in /Applications with .app bundles containing the actual executable.
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",

    // Linux. Chrome packages install to /usr/bin with naming conventions that vary by distribution.
    "/usr/bin/google-chrome",
    "/usr/bin/google-chrome-stable",

    // Windows. Both 64-bit (Program Files) and 32-bit (Program Files (x86)) installations are checked.
    "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
    "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe"
  ];

  // Windows. An installation for one user alone lands under that user's local application data folder, which only the environment names...we try it last, so an
  // installation for every user of the machine wins where both exist.
  const localAppData = env["LOCALAPPDATA"];

  if(localAppData) {

    paths.push(path.win32.join(localAppData, "Google", "Chrome", "Application", "chrome.exe"));
  }

  return paths;
}

/**
 * Locates the Google Chrome executable on the system. The CHROME_BIN environment variable takes precedence, allowing operators to specify a non-standard
 * installation. Otherwise, we search the locations chromeInstallPaths lists.
 *
 * @returns Path to the Chrome executable.
 * @throws If no Chrome installation is found.
 */
export function getExecutablePath(): string {

  // Environment variable override takes precedence. This is useful for containerized deployments or non-standard installations.
  if(CONFIG.browser.executablePath) {

    return CONFIG.browser.executablePath;
  }

  // Return the first path that exists on the filesystem.
  const found = chromeInstallPaths().find(fs.existsSync);

  if(found) {

    return found;
  }

  throw new Error("No Chrome installation found. Set CHROME_BIN environment variable.");
}

// Chrome's documented value for disabling the device-scale-factor part of a metrics override, leaving the display's own density in effect. Naming it keeps the
// sentinel from reading as a literal density of zero.
const NATIVE_DENSITY = 0;

/**
 * Assembles the configuration options for launching Chrome with Puppeteer. These options are critical for reliable streaming:
 *
 * - Chrome flags configure the browser for unattended video playback without user interaction
 * - Ignored default args keep Puppeteer from adding the defaults that would interfere (the automation flag, the default-apps and component-extension switches)
 * - A persistent user data directory retains cookies and login state across restarts
 * - Pipe mode provides a faster, more reliable connection than WebSocket
 * @returns Puppeteer launch options.
 */
export function buildLaunchOptions(): LaunchOptions & { defaultViewport: null } {

  return {

    /* Chrome command-line arguments. Each flag serves a specific purpose for reliable streaming:
     *
     * --allow-running-insecure-content: Some streaming sites serve mixed HTTP/HTTPS content. Without this flag, the browser blocks HTTP resources on HTTPS
     *   pages, which can break video players that load some assets over HTTP.
     *
     * --autoplay-policy=no-user-gesture-required: Allows video and audio to play without requiring a user click first. Essential for automated streaming
     *   since we cannot simulate genuine user interaction for autoplay policy purposes.
     *
     * --disable-background-media-suspend: Prevents Chrome from pausing media when the tab is backgrounded or the window is minimized. Critical since we
     *   minimize the browser to reduce GPU usage but still need media to play.
     *
     * --disable-background-networking: Reduces unnecessary network activity from background Chrome services (Safe Browsing updates, etc). This reduces
     *   resource usage and potential interference with stream capture.
     *
     * --disable-background-timer-throttling: Prevents Chrome from throttling JavaScript timers in background tabs. Video players often use timers for
     *   playback state management, and throttling can cause stuttering or stalls.
     *
     * --disable-backgrounding-occluded-windows: Prevents Chrome from reducing activity when the window is covered by other windows. Similar to the timer
     *   throttling issue, this ensures consistent playback even when the browser isn't visible.
     *
     * --disable-blink-features=AutomationControlled: Hides the navigator.webdriver property that indicates automated control. Some sites detect and block
     *   automated browsers; this flag helps avoid that detection.
     *
     * --disable-notifications: Prevents notification permission prompts and popups that could interfere with video capture or require user interaction.
     *
     * --hide-crash-restore-bubble: Suppresses the "Chrome didn't shut down correctly" dialog that appears after a crash. This prevents the dialog from
     *   blocking the viewport during capture.
     *
     * --hide-scrollbars: Removes scrollbars from the viewport to ensure the video fills the entire capture area without UI chrome.
     *
     * --no-first-run: Skips the first-run experience dialogs and setup wizard that would require user interaction.
     *
     * --no-startup-window: Starts Chrome with no window at all. Chrome's own startup window comes up on screen, so the launch opens PrismCast's window itself,
     *   minimized, and a launch puts no window on screen.
     */
    args: [

      "--allow-running-insecure-content",
      "--autoplay-policy=no-user-gesture-required",
      "--disable-background-media-suspend",
      "--disable-background-networking",
      "--disable-background-timer-throttling",
      "--disable-backgrounding-occluded-windows",
      "--disable-blink-features=AutomationControlled",
      "--disable-notifications",
      "--hide-crash-restore-bubble",
      "--hide-scrollbars",
      "--no-first-run",
      "--no-startup-window"
    ],

    /* No launch-wide viewport, stated as an explicit null because an omitted option is not the same thing: Puppeteer reads an absent defaultViewport as its own
     * 800x600 default and applies that override to every page it creates, while a null leaves each page carrying no override at all. A page then renders at
     * whatever surface PrismCast declares on it and nothing else - the capture surface on a capture page, the preset-sized layout on the discovery and
     * capture-probe pages - so no page inherits an emulation it never asked for, and with nothing sized at launch the window's size and placement are Chrome's and
     * the user's.
     *
     * The return type names the null so the key cannot be dropped as dead configuration without a compile error, since its absence is silently a viewport rather
     * than none.
     */
    defaultViewport: null,

    // Path to the Chrome executable, either from environment variable or autodetected.
    executablePath: getExecutablePath(),

    /* PrismCast owns process signals, so the launcher's own listeners are off. Left on, the puppeteer launcher installs handlers for SIGHUP, SIGINT, and SIGTERM
     * on the node process and, on SIGTERM or SIGHUP, ends Chrome's entire process group with SIGKILL - and on SIGINT it kills the group and then exits the process
     * outright. Each of them races the shutdown handler app.ts installs for the same signal and preempts terminateChromeInstance's teardown below, so Chrome
     * gets no shutdown at all and forfeits whatever it had pending: a window placement inside its save debounce, its session state, its recent cookie writes. With
     * the listeners off, every one of these signals reaches PrismCast's own handlers and the exit sequence runs, whose browser close asks Chrome to close through
     * its own shutdown, which is what commits Chrome's pending writes, with the SIGTERM and SIGKILL ladder as its fallback.
     */
    handleSIGHUP: false,
    handleSIGINT: false,
    handleSIGTERM: false,

    // Run Chrome in headed (visible) mode, not headless. The capture extension records the compositor's output for a real window, which a headless
    // browser does not have. The window is on screen while a login session is active, and minimized otherwise.
    headless: false,

    /* Prevent Puppeteer from adding certain default arguments that would interfere with streaming:
     *
     * --disable-component-extensions-with-background-pages: We keep Chrome's own component extensions running as a normal Chrome runs them. The capture extension
     *   is an unpacked extension, which this switch does not touch.
     *
     * --disable-default-apps: Default apps don't interfere, but we keep them for consistency with normal Chrome behavior.
     *
     * --enable-automation: This sets navigator.webdriver=true, which some sites use to detect and block automated browsers. We disable this detection by
     *   not setting this flag (and using --disable-blink-features=AutomationControlled above).
     *
     * The extension and audio switches need no entry here: the capture module's launch turns extensions on, which keeps Puppeteer's --disable-extensions out, and
     * Puppeteer adds --mute-audio only to a headless launch.
     */
    ignoreDefaultArgs: [

      "--disable-component-extensions-with-background-pages",
      "--disable-default-apps",
      "--enable-automation"
    ],

    // Use pipe mode for browser communication instead of WebSocket. Pipe mode is faster and more reliable, especially under load. It runs the DevTools Protocol
    // over a dedicated pair of pipes (file descriptors 3 and 4) rather than a network socket.
    pipe: true,

    // The limit on every DevTools Protocol command, armed by Puppeteer on each send of this connection and of every page session it opens, so a command Chrome
    // never answers rejects at PROTOCOL_TIMEOUT_MS instead of holding its caller for as long as Chrome stays silent.
    protocolTimeout: PROTOCOL_TIMEOUT_MS,

    // Persistent user data directory for Chrome profile. This directory stores cookies, local storage, and other session data. By persisting this across
    // restarts, sites remember login state and don't require re-authentication.
    userDataDir: getChromeDataDir(CONFIG),

    // Chrome starts with no window, so there is no first page to wait for: the launch opens the shared window and its tab itself.
    waitForInitialPage: false
  };
}

/**
 * Declares a device-metrics override on a page: the given dimensions at the density the caller names. Every surface this module declares is built here, so a
 * page's emulation goes through exactly one command.
 * @param page - The page to declare the surface on.
 * @param surface - The dimensions to declare.
 * @param deviceScaleFactor - The pixel density to declare. NATIVE_DENSITY leaves the display's own density in effect.
 * @returns The dimensions declared on the page.
 */
async function declareSurface(page: Page, surface: PixelSize, deviceScaleFactor: number): Promise<PixelSize> {

  await page.setViewport({ deviceScaleFactor, height: surface.height, width: surface.width });

  return { height: surface.height, width: surface.width };
}

/* The session each capture page declares its visible size on, created once by the page's capture surface emulation and kept for the page's life. Chrome restores
 * a page's visible size when the session that declared it detaches, so nothing here ever detaches one: it ends with its page, and keying on the page lets the
 * entry go with it.
 */
const visibleSizeSessions = new WeakMap<Page, CDPSession>();

// The capture pages whose visible size has warned, so each page warns once however many re-affirmations its session refuses.
const visibleSizeWarnedPages = new WeakSet<Page>();

/**
 * Warns, once per page, that a capture page's visible size could not be declared. A stream's end is no refusal, so it propagates to the caller instead.
 * @param page - The capture page.
 * @param error - What the session's creation or the command rejected with.
 * @throws EvaluateAbortError when the stream ended during the declaration.
 */
function noteVisibleSizeRefused(page: Page, error: unknown): void {

  if(error instanceof EvaluateAbortError) {

    throw error;
  }

  if(visibleSizeWarnedPages.has(page)) {

    return;
  }

  visibleSizeWarnedPages.add(page);

  LOG.warn("The capture page's visible size could not be declared, so an embedded player may paint only part of the capture: %s.", formatError(error));
}

/**
 * Sends a capture page's visible size on the session that holds it, warning once per page for a command Chrome refuses.
 * @param page - The capture page.
 * @param session - The session the page holds for its life.
 * @param size - The visible size to declare, the page's declared surface.
 * @throws EvaluateAbortError when the stream ended during the command.
 */
async function sendVisibleSize(page: Page, session: CDPSession, size: PixelSize): Promise<void> {

  try {

    await withEvaluateBound(() => session.send("Emulation.setVisibleSize", { height: size.height, width: size.width }));
  } catch(error) {

    noteVisibleSizeRefused(page, error);
  }
}

/**
 * Declares a capture page's visible size, the area Chrome paints, at its surface's width and height. The device-metrics override sizes the page's layout, while
 * the visible size is what a cross-site frame, which renders in a process of its own, paints into: without it that frame paints only the part of itself the
 * window's view shows, so an embedded player styled to fill the surface is cut where the window ends. Chrome keeps the size only while the session that declared
 * it stays attached, so the session is created here once per page, through withDisposingBound with a late detach for a creation that lands after its bound gave
 * up, and kept for the page's life. The command is experimental and deprecated with no supported equivalent, so a refused creation or command warns once per
 * page and the establishment goes on without it. Browser.setContentsSize is no replacement, because Chrome refuses it while the window is minimized and it sizes
 * the window, which the screen caps at its own height.
 * @param page - The capture page, its surface just declared.
 * @param size - The declared surface.
 * @throws EvaluateAbortError when the stream ended during the declaration.
 */
async function declareVisibleSize(page: Page, size: PixelSize): Promise<void> {

  let session = visibleSizeSessions.get(page);

  if(!session) {

    try {

      session = await withDisposingBound(() => page.createCDPSession(), async (late) => late?.detach());
    } catch(error) {

      noteVisibleSizeRefused(page, error);

      return;
    }

    visibleSizeSessions.set(page, session);
  }

  await sendVisibleSize(page, session, size);
}

/**
 * Emulates a capture surface on a page that is about to be captured: the dimensions the caller hands it, the stream's own surface, declared at the pixel density
 * the display actually has. The surface arrives as a parameter because the stream decided it once, when it registered, so every capture the stream establishes -
 * its first and each tab replacement - declares the same surface whatever a later save or a later learned size says. Chrome composes an active tab's capture
 * from the window presentation unless the page's device-metrics override declares a density explicitly and that density matches the display's real one, so the
 * density is read from the page itself - a page carrying no declared density reports the display's own - and declared back before capture acquires the page.
 * The page's visible size follows the override, declared at the same width and height on the session the page keeps for its life.
 * @param page - The page to emulate the capture surface on.
 * @param surface - The dimensions to declare, the stream's capture surface.
 * @returns The dimensions declared on the page.
 */
export async function emulateCaptureSurface(page: Page, surface: PixelSize): Promise<PixelSize> {

  const reportedDensity = await evaluateWithAbort(page, (): number => window.devicePixelRatio);

  // A reading that is not a positive finite number is no measurement at all, and the compositor still needs an explicit density...1 is the density of an
  // unscaled display, which is the safest thing to declare when the page cannot say.
  const densityIsUsable = Number.isFinite(reportedDensity) && (reportedDensity > 0);
  const deviceScaleFactor = densityIsUsable ? reportedDensity : 1;

  if(!densityIsUsable) {

    LOG.warn("The capture page reported a pixel density of %s. Emulating the capture surface at a density of %d instead.", reportedDensity, deviceScaleFactor);
  }

  const declared = await declareSurface(page, surface, deviceScaleFactor);

  await declareVisibleSize(page, declared);

  LOG.debug("browser:lifecycle", "Emulated the capture surface at %dx%d with a pixel density of %s.", declared.width, declared.height, deviceScaleFactor);

  return declared;
}

/**
 * Emulates the layout surface on a page that is laid out but never captured: the configured quality preset's dimensions at the display's own density. The guide
 * walks were written against that layout and the launch-gate capture probe acquires against it, so declaring it is what keeps both on the surface they were
 * validated on. The preset is read from the running configuration at each declaration, because a layout page belongs to no stream, so the next guide walk after a
 * saved preset lays out at the new one. The density stays the display's, because nothing reads this page's pixels. The declared dimensions are returned so the
 * caller holds its capture constraints to the surface that was emulated rather than reading the preset a second time.
 * @param page - The page to emulate the layout surface on.
 * @returns The dimensions declared on the page.
 */
export async function emulateLayoutSurface(page: Page): Promise<PixelSize> {

  return declareSurface(page, getPresetViewport(CONFIG), NATIVE_DENSITY);
}

/**
 * Re-issues a capture page's own standing device-metrics override. Chrome composes the capture of a selected tab from the window's fitted presentation rather than
 * from the emulated surface, and re-sending the page's standing override is what moves the composition back to the emulated surface, while a capture already
 * composing that surface is left exactly as it was. Callable at any time, from anywhere, at any frequency, because the values sent are the ones Puppeteer has
 * already declared on this page - nothing about the page's emulation changes.
 *
 * The re-issue goes through the page's own emulation session, the one Puppeteer keeps on the page's primary target, because the override is only as durable as
 * the session that holds it and Chrome restores the window's view size when a session that declared one detaches. The override sets the visible size along with
 * it, so the page's declared visible size is sent again after it, on the session the capture surface emulation created for that page.
 * @param page - The page to re-affirm. A page carrying no explicitly declared density is left alone.
 * @throws Whatever the viewport setter rejects with, or the stream's end during the visible size's re-send. Each trigger site decides whether that matters to it.
 */
export async function reaffirmCaptureSurface(page: Page): Promise<void> {

  /* An explicitly declared, positive density is precisely the mark of a capture page, which is what makes this function safe to fire at any page from any trigger.
   * A page PrismCast has not emulated carries no viewport at all and falls out on the first test; a page emulated for layout declares the display's own density
   * through Chrome's disable value of 0, which the positive test excludes.
   */
  const viewport = page.viewport();

  if(!viewport) {

    return;
  }

  const deviceScaleFactor = viewport.deviceScaleFactor;

  if((typeof deviceScaleFactor !== "number") || !(deviceScaleFactor > 0)) {

    return;
  }

  await page.setViewport(viewport);

  // The device-metrics override sets the visible size along with it, so the declared one goes out again after it, on the session that holds it.
  const session = visibleSizeSessions.get(page);

  if(session) {

    await sendVisibleSize(page, session, viewport);
  }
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
 * The tab-selection module opens the tab unselected in the shared window, whatever that window's state, which is what keeps the discovery tab from ever being the
 * window's selected tab. The caller declares the layout surface on the page and owns its registration, and closing the page closes the tab.
 * @param browser - The browser to open the tab in.
 * @param open - The injected open that places the tab. Defaults to the tab-selection module's own; a test injects a recording one.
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

/* The follow-up re-issue schedule a tab activation runs, expressed as offsets in milliseconds from the activation's own invocation rather than as gaps between
 * shots. Chrome switches an activated tab's capture to the window's fitted presentation only after the focus event has fired, so the immediate re-issue that
 * event triggers lands too early to stick (measured 2026-08-30: a selected capture tab's recording stayed fitted for upwards of forty seconds, until the
 * monitor's periodic re-affirmation healed it completely with the tab still selected). These offsets bracket the switch so one shot lands just past it, the last
 * rung allowing for platforms slower than the one measured. Every shot beyond the one that sticks is a no-op by reaffirmCaptureSurface's own contract, and the
 * monitor's periodic re-affirmation remains the backstop bounding anything the whole ladder misses.
 */
const ACTIVATION_REAFFIRM_LADDER_MS: readonly number[] = [ 250, 750, 1500, 3000 ];

/**
 * Builds the callback the page's focus binding invokes: an immediate re-issue, then a ladder of follow-ups at ACTIVATION_REAFFIRM_LADDER_MS's offsets from this
 * invocation. The ladder is what makes the heal land, because the compositor's switch outlasts the focus event announcing it - the immediate shot alone cannot
 * reach the far side of the switch, so later shots have to.
 *
 * Invocations supersede rather than accumulate. A generation counter makes the newest invocation the owner of the rung schedule: the duplicate focus events a
 * single activation fires collapse into one schedule a few milliseconds newer than the first, while an activation that genuinely arrives later - another click -
 * gets a full bracket timed from its own moment instead of inheriting the tail of an in-flight one.
 * The counter lives in this closure, so a callback supersedes only the ladders it started itself and two streams' pages cannot reach each other's schedules.
 *
 * Nothing cancels a superseded ladder, because nothing has to: it returns at its next generation check, a shot against a page mid-teardown rejects into the
 * swallow below, and a shot that never settles leaves its ladder awaiting a promise nobody holds. The counter needs no reset for the same reason - a newer
 * invocation is itself the invalidation - and the schedule holds no timers, only awaited sleeps.
 *
 * A rejection is swallowed into a debug line because a focus event races page teardown by nature - the tab a user just selected can be the one a terminating
 * stream is closing - and the periodic re-affirmation corrects anything a lost re-issue leaves behind.
 * @param page - The capture page this callback re-affirms.
 * @param reaffirm - The re-issue to invoke. A parameter rather than a direct call so the callback's behavior can be driven on its own: what it does with the page
 *                   it was built for, what schedule it keeps, and what it does with a rejection, is the whole of its contract.
 * @param clock - The time source the ladder's waits run on. Defaults to the system clock.
 * @returns The callback, which never rejects. Its promise settles once the ladder is spent, which the page-side listener does not wait on.
 */
export function makeFocusReaffirmCallback(page: Page, reaffirm: (page: Page) => Promise<void>, clock: Clock = systemClock): () => Promise<void> {

  // The generation this closure hands out. It only ever increments: an invocation claims the next one and owns the rung schedule until a later invocation claims
  // a higher one.
  let generation = 0;

  // One rung's re-issue. The offset it was scheduled at is carried on the debug line, so a swallowed failure says which shot spoke; the immediate shot reports zero.
  const fireShot = async (offsetMs: number): Promise<void> => {

    try {

      await reaffirm(page);
    } catch(error) {

      LOG.debug("browser:lifecycle", "Could not re-affirm the capture surface after a tab activation (+%sms): %s.", offsetMs, formatError(error));
    }
  };

  return async (): Promise<void> => {

    const mine = ++generation;

    await fireShot(0);

    let previousOffsetMs = 0;

    for(const offsetMs of ACTIVATION_REAFFIRM_LADDER_MS) {

      // eslint-disable-next-line no-await-in-loop -- The pacing is the point: each rung waits out the distance left to its own offset before anything else runs.
      await clock.delay(offsetMs - previousOffsetMs);

      // A newer activation owns the schedule, and it carries its own rungs timed from its own moment, so this ladder has nothing left to contribute.
      if(generation !== mine) {

        return;
      }

      // eslint-disable-next-line no-await-in-loop -- Sequential by design: a rung's re-issue settles before the wait toward the next rung begins.
      await fireShot(offsetMs);

      previousOffsetMs = offsetMs;
    }
  };
}

/**
 * The collaborators a page's heal is built from: the time source its ladder's waits run on, and the re-issue each of its shots performs. Injected as a default
 * parameter in the shape CreatePageWithCaptureDeps, TabCaptureDeps, and PrecachingDeps already use, so a test drives the bound callback through the install point
 * itself rather than around it. The port holds no state, and production call sites pass nothing.
 */
export interface ActivationHealDeps {

  readonly clock: Clock;
  readonly reaffirm: (page: Page) => Promise<void>;
}

// The production collaborators.
const defaultActivationHealDeps: ActivationHealDeps = { clock: systemClock, reaffirm: reaffirmCaptureSurface };

/**
 * Installs the tab-activation heal on a capture page. Chrome composes the capture of a selected tab from the window's fitted presentation, so the instant a
 * capture tab becomes the selected one that capture starts recording a clipped view of itself; the re-issue ladder this installs moves the composition back to
 * the emulated surface about a second later.
 *
 * The exposed binding is fired by a focus listener inside the page, which covers the activation that arrives with a user's click focusing the browser window.
 * PrismCast itself selects no capture tab, so that click is the activation left to heal.
 *
 * The listener is registered through evaluateOnNewDocument so it survives the page's navigations, exactly as the shared video-selector helper does, and the
 * binding survives them on Puppeteer's own terms.
 * @param page - The capture page to install the heal on.
 * @param deps - The clock and the re-issue the ladder runs on. Defaults to the production pair.
 */
export async function installActivationHeal(page: Page, deps: ActivationHealDeps = defaultActivationHealDeps): Promise<void> {

  await withEvaluateBound(() => page.exposeFunction("__prismcastReaffirmSurface", makeFocusReaffirmCallback(page, deps.reaffirm, deps.clock)));

  await withEvaluateBound(() => page.evaluateOnNewDocument((): void => {

    window.addEventListener("focus", (): void => {

      void window.__prismcastReaffirmSurface?.();
    });
  }));
}

/**
 * Installs the listeners that log what a stream's page hits and nothing else reports: a renderer crash, which Puppeteer delivers as the page's error event, and a
 * dialog the page opens.
 *
 * Puppeteer emits a page's events from its CDP session's callbacks, outside any stream's context, so each handler is bound to the context the install runs in,
 * the stream's own, and its line carries the stream's prefix. A page keeps its listeners until it closes, and a swap or a teardown releases a stream's page from
 * management before any close of its own, so each handler logs only while the page is still managed...a page a replacement swapped out or a teardown retired says
 * nothing about the stream that left it. A renderer crash reverses that order, as the health monitor closes the crashed page while it is still managed and the swap
 * or the teardown releases it afterward, and nothing depends on the order there: the crash's line is written as the event fires, and a closed page raises nothing
 * further.
 * @param page - The stream's page, already registered as managed.
 */
export function installStreamPageLogging(page: Page): void {

  // Puppeteer raises the error event for a renderer crash alone, with a fixed message, so the line carries no cause.
  page.on("error", AsyncLocalStorage.bind((): void => {

    if(isManagedPage(page)) {

      LOG.warn("The stream's page crashed its renderer.");
    }
  }));

  /* A dialog is read and left open. Puppeteer answers one only when a listener calls accept or dismiss, and this listener calls neither, so the page goes on
   * exactly as it would with no listener at all...answering would change what the site does next. The type takes its article, and the site's own message is
   * quoted on the warning's one line, its line breaks collapsed to single spaces, without its trailing punctuation, which the sentence supplies, and left out
   * when it is empty.
   */
  page.on("dialog", AsyncLocalStorage.bind((dialog: Dialog): void => {

    if(!isManagedPage(page)) {

      return;
    }

    const type = dialog.type();
    const article = /^[aeiou]/.test(type) ? "an" : "a";
    const message = stripTrailingPunctuation(dialog.message().trim().replace(/\s*[\r\n]+\s*/g, " "));

    if(message.length === 0) {

      LOG.warn("The stream's page opened %s %s dialog, which is left unanswered.", article, type);

      return;
    }

    LOG.warn("The stream's page opened %s %s dialog, which is left unanswered. It says \"%s\".", article, type, message);
  }));
}

/**
 * Formats the GPU capabilities into a human-readable suffix for the "Chrome ready" log line. The renderer string is already cleaned (ANGLE wrapper and Metal
 * prefix stripped) at detection time, so this function uses it directly and appends hardware-accelerated codec names in brackets when available.
 * @param gpu - The detected GPU capabilities.
 * @returns A formatted string like " (GPU: Apple M1 [H264, HEVC])" or " (software rendering)".
 */
function formatGpuSuffix(gpu: GpuCapabilities): string {

  const codecs = [

    gpu.av1HardwareEncoding && "AV1",
    gpu.h264HardwareEncoding && "H264",
    gpu.hevcHardwareEncoding && "HEVC"
  ].filter(Boolean);

  if(codecs.length > 0) {

    return " (GPU: " + gpu.renderer + " [" + codecs.join(", ") + "])";
  }

  // No hardware encoding available. A GPU may be present for rendering but lack hardware encoding - show the GPU name without codecs if we have a non-trivial
  // renderer string, otherwise label as software rendering.
  if(gpu.renderer && (gpu.renderer !== "unknown")) {

    return " (GPU: " + gpu.renderer + ")";
  }

  return " (software rendering)";
}

// The codecs the hardware-encoding question is asked about: the capture codecs, and AV1, which the GPU may encode though no capture codec table carries it yet.
export type HardwareCodec = "av1" | "h264" | "hevc";

/* The capture the hardware-encoding question is asked at: one fixed reference capture, 1080p at 60 frames a second and 15 Mb/s, so the answer cached under the
 * Chrome version holds across preset changes. The AV1 codec string beside it is Main profile, level 4.0, Main tier, 8-bit, because AV1 is not a capture codec
 * and no codec table states one.
 */
const HARDWARE_REFERENCE_CAPTURE = { bitrate: 15000000, frameRate: 60, height: 1080, width: 1920 } as const;
const AV1_REFERENCE_CODEC = "av01.0.08M.08";

/**
 * What CDP SystemInfo reports about the GPU's video encoding: the platform's hardware encoding feature flag, and which codecs the hardware encoding profile list
 * names. The list is populated through VA-API on Linux and DXVA on Windows and is empty on macOS, where VideoToolbox does not enumerate through it.
 */
export interface EncoderFacts {

  readonly av1FromProfiles: boolean;
  readonly h264FromProfiles: boolean;
  readonly hevcFromProfiles: boolean;
  readonly profilesReported: boolean;
  readonly videoEncodeEnabled: boolean;
}

/**
 * The capture extension's answers to the hardware-encoding question, by codec: absent for a codec it was not asked about, and null for one whose relay call
 * failed, which reads as not reported.
 */
export type HardwareAnswers = Partial<Record<HardwareCodec, HardwareSupport | null>>;

/**
 * Returns the hardware-encoding questions the capture extension is asked at a launch, each at the reference capture. The HEVC and AV1 questions are asked when
 * the platform's hardware encoding is enabled and the profile list does not already name both, and the H.264 question only when the profile list is empty and
 * the feature flag is not enabled, the one case where CDP says nothing about H.264.
 * @param facts - What CDP SystemInfo reported.
 * @returns Each question, its codec beside the query asked of the extension.
 */
export function hardwareSupportQueries(facts: EncoderFacts): { codec: HardwareCodec; query: HardwareSupportQuery }[] {

  const queries: { codec: HardwareCodec; query: HardwareSupportQuery }[] = [];

  if(!facts.videoEncodeEnabled && !facts.profilesReported) {

    queries.push({ codec: "h264", query: { ...HARDWARE_REFERENCE_CAPTURE, codec: getCaptureCodecString("h264", HARDWARE_REFERENCE_CAPTURE) } });
  }

  if(facts.videoEncodeEnabled && (!facts.hevcFromProfiles || !facts.av1FromProfiles)) {

    queries.push({ codec: "hevc", query: { ...HARDWARE_REFERENCE_CAPTURE, codec: getCaptureCodecString("hevc", HARDWARE_REFERENCE_CAPTURE) } },
      { codec: "av1", query: { ...HARDWARE_REFERENCE_CAPTURE, codec: AV1_REFERENCE_CODEC } });
  }

  return queries;
}

/**
 * Decides which codecs the GPU encodes in hardware from what CDP reported and what the capture extension answered. A codec the profile list names is hardware
 * whatever the extension says, so the extension's answer can add a codec and never remove one; H.264 is hardware wherever the platform's feature flag is enabled.
 * @param facts - What CDP SystemInfo reported.
 * @param answers - The capture extension's answers.
 * @returns Each codec's hardware-encoding answer.
 */
export function decideHardwareEncoding(facts: EncoderFacts, answers: HardwareAnswers): Readonly<Record<HardwareCodec, boolean>> {

  return {

    av1: facts.av1FromProfiles || (answers.av1?.hardware === true),
    h264: facts.videoEncodeEnabled || facts.h264FromProfiles || (answers.h264?.hardware === true),
    hevc: facts.hevcFromProfiles || (answers.hevc?.hardware === true)
  };
}

/**
 * Returns each codec a user's own capture codec allowlist names that this Chrome does not encode in hardware, with the reason, so the launch can say why streams capture
 * in the baseline codec instead. The baseline itself is never named, because every capture can fall back to it. The reason is the capture extension's answer where it was
 * asked - Chrome can encode the codec only in software, or cannot encode it at all - and otherwise that Chrome's encoder profiles do not report it.
 * @param options - The allowlist, the extension's answers and the hardware decision.
 * @param options.allowlist - The user's own capture codec allowlist, as getCustomCaptureCodecAllowlist() answers it.
 * @param options.answers - The capture extension's answers.
 * @param options.hardware - Each codec's hardware-encoding answer.
 * @returns Each named codec with its reason, such as "HEVC (Chrome can encode it only in software)", or none.
 */
export function describeAllowlistWithoutHardware({ allowlist, answers, hardware }: { allowlist: readonly string[]; answers: HardwareAnswers;
  hardware: Readonly<Record<HardwareCodec, boolean>>; }): string[] {

  const isHardwareCodec = (codec: string): codec is HardwareCodec => Object.hasOwn(hardware, codec);

  return allowlist.filter((codec): codec is HardwareCodec => isHardwareCodec(codec) && (codec !== CAPTURE_BASELINE_CODEC) && !hardware[codec]).map((codec) => {

    const answer = answers[codec];
    const reason = !answer ? "Chrome's encoder profiles do not report it" :
      (answer.supported ? "Chrome can encode it only in software" : "Chrome cannot encode it at all");

    return codec.toUpperCase() + " (" + reason + ")";
  });
}

// The startup warning for a saved constant video bitrate mode this machine cannot hold.
const CONSTANT_MODE_WITHOUT_HOLD_WARNING = "The configured constant video bitrate mode cannot be held on this machine, because Chrome holds a constant rate only " +
  "with a hardware encoder on Linux or Windows, so captures encode at a variable bitrate.";

/**
 * Returns the warning a launch logs when the saved video bitrate mode is constant and this machine cannot hold it, so an operator who chose a constant rate learns,
 * once per launch, that captures encode at a variable one. The answer follows resolveVideoBitrateMode(), the one decision of the mode a capture asks for.
 * @param options - The saved mode, the capture codec and the platform.
 * @param options.codec - The capture codec a stream registers with under the saved allowlist.
 * @param options.mode - The saved video bitrate mode.
 * @param options.platform - The platform the captures run on, this process's unless a caller states one.
 * @returns The warning, or null when the saved mode is variable or this machine holds a constant rate.
 */
export function describeConstantModeWithoutHold({ codec, mode, platform = getPlatform() }: { codec: CaptureCodec; mode: VideoBitrateMode;
  platform?: Platform; }): Nullable<string> {

  return ((mode === "constant") && (resolveVideoBitrateMode(mode, codec, platform) !== "constant")) ? CONSTANT_MODE_WITHOUT_HOLD_WARNING : null;
}

/**
 * Probes the browser's GPU hardware-encoding capabilities. It queries CDP SystemInfo.getInfo for renderer identity and H.264/HEVC/AV1 hardware encoding support,
 * asks the capture extension's WebCodecs encoder for the hardware answer where the CDP data is incomplete, caches the result for codec selection to read, and
 * warns once when a user's own allowlist names a codec the GPU does not encode and once when a saved constant bitrate mode cannot be held. The decisions live in
 * hardwareSupportQueries(), decideHardwareEncoding(), describeAllowlistWithoutHardware() and describeConstantModeWithoutHold(), which the unit suite drives
 * without Chrome.
 *
 * The probe runs against an existing page where one is open, and a temporary page otherwise, and leaves the window as it finds it: on macOS the GPU, renderer and
 * encoder answers read the same with the window minimized as restored, and a capture starts and runs in a minimized window (measured 2026-11-03). Every call it
 * makes into Chrome is bounded, so a stalled call ends the detection rather than holding the launch, which goes on without this launch's answer.
 * @param browser - The browser instance to use for detection.
 */
async function detectBrowserCapabilities(browser: Browser): Promise<void> {

  let tempPage: Nullable<Page> = null;

  try {

    // Try to use an existing page first to avoid window activation issues on macOS. The first page still open is taken, so the WebGL read below runs in a page
    // that can answer it.
    let targetPage: Nullable<Page> = (await withEvaluateBound(() => browser.pages())).find((page) => !page.isClosed()) ?? null;

    if(!targetPage) {

      // A probe page holds no capture and is closed once detection ends, so it is created the plain way, in the background, wherever Chrome puts it.
      tempPage = await createPlainPage(browser);
      targetPage = tempPage;
    }

    // Detect GPU capabilities via CDP SystemInfo.getInfo. This is the authoritative source for GPU identity and hardware encoding capabilities - it runs at the
    // browser level (no page context or secure context required) and returns the actual list of hardware-accelerated video encoding profiles.
    try {

      // A session that attaches after its bound gave up is detached as it arrives.
      const cdpSession = await withDisposingBound(() => browser.target().createCDPSession(), async (late) => late?.detach());

      try {

        const sysInfo = await withEvaluateBound(() => cdpSession.send("SystemInfo.getInfo")) as {
          gpu: {
            devices: { deviceString: string; driverVendor: string; driverVersion: string; vendorString: string }[];
            featureStatus?: Record<string, string>;
            videoEncoding: { maxFramerateDenominator: number; maxFramerateNumerator: number; maxResolution: PixelSize; profile: string }[];
          };
          modelName: string;
        };

        // Extract the GPU renderer from the primary device. The WebGL unmasked renderer provides a richer string (includes ANGLE backend info), so we query
        // that as well and prefer it when available.
        const deviceName = sysInfo.gpu.devices[0]?.deviceString ?? "unknown";

        // Get the unmasked WebGL renderer for a more descriptive GPU identity string.
        const webglRenderer = await evaluateWithAbort(targetPage, (): string => {

          const canvas = document.createElement("canvas");
          const gl = canvas.getContext("webgl");

          if(!gl) {

            return "unknown";
          }

          const ext = gl.getExtension("WEBGL_debug_renderer_info");

          return ext ? String(gl.getParameter(ext.UNMASKED_RENDERER_WEBGL)) : String(gl.getParameter(gl.RENDERER));
        });

        // Extract the meaningful GPU name. ANGLE wraps the actual GPU identity: "ANGLE (Vendor, GPU Name, API Version)". The GPU name is the second
        // comma-separated field. A non-ANGLE renderer string is used as is, and the device string from CDP is used only when WebGL reports the masked
        // "WebKit WebGL" or nothing at all.
        let renderer = webglRenderer;
        const anglePart = /^ANGLE \([^,]+, ([^,]+)/.exec(webglRenderer)?.[1];

        if(anglePart) {

          renderer = anglePart.trim();

          // Strip the "ANGLE Metal Renderer: " prefix that macOS adds.
          const metalPrefix = "ANGLE Metal Renderer: ";

          if(renderer.startsWith(metalPrefix)) {

            renderer = renderer.slice(metalPrefix.length);
          }
        } else if((webglRenderer === "WebKit WebGL") || (webglRenderer === "unknown")) {

          renderer = deviceName;
        }

        /* Determine hardware encoding capability from what CDP reports: featureStatus.video_encode === "enabled" is the authoritative Chrome-level flag that the
         * platform's hardware encoding framework is active (VideoToolbox on macOS, VA-API on Linux, DXVA on Windows), and the videoEncoding profile array lists
         * the hardware-accelerated codec profiles (e.g., "H264 Main", "HEVC Main") where the platform enumerates them. Where that leaves a codec unanswered, the
         * capture extension's recording worker answers for its own WebCodecs encoder, the encoder the capture will run, which a page cannot ask because WebCodecs
         * needs a secure context.
         */
        const facts: EncoderFacts = {

          av1FromProfiles: sysInfo.gpu.videoEncoding.some((e) => e.profile.startsWith("AV1")),
          h264FromProfiles: sysInfo.gpu.videoEncoding.some((e) => e.profile.startsWith("H264")),
          hevcFromProfiles: sysInfo.gpu.videoEncoding.some((e) => e.profile.startsWith("HEVC")),
          profilesReported: sysInfo.gpu.videoEncoding.length > 0,
          videoEncodeEnabled: sysInfo.gpu.featureStatus?.["video_encode"] === "enabled"
        };
        const answers: HardwareAnswers = {};

        // The ceiling on each hardware question. The extension answers in a few milliseconds, so the ceiling only ends a question a wedged extension never
        // answers, which leaves that codec to the CDP facts alone rather than holding the launch on it.
        const HARDWARE_ANSWER_CEILING_MS = 5000;

        for(const { codec, query } of hardwareSupportQueries(facts)) {

          const ceiling = timeoutSignal(HARDWARE_ANSWER_CEILING_MS,
            { reason: new Error("The hardware encoding question ran past " + formatProseDuration(HARDWARE_ANSWER_CEILING_MS) + ".") });

          try {

            // Sequential by definition: the questions share one offscreen document, which creates a recording worker for each, and each answer is a few milliseconds.
            // eslint-disable-next-line no-await-in-loop
            answers[codec] = await readHardwareSupport({ ...query, extension: getCaptureExtension(browser).extension, signal: ceiling.signal });
          } catch(error) {

            LOG.debug("browser:lifecycle", "The capture extension did not answer the hardware encoding question for %s: %s.", query.codec, formatError(error));
            answers[codec] = null;
          } finally {

            ceiling.cancel();
          }
        }

        const hardware = decideHardwareEncoding(facts, answers);

        setGpuCapabilities({ av1HardwareEncoding: hardware.av1, h264HardwareEncoding: hardware.h264, hevcHardwareEncoding: hardware.hevc, renderer });

        LOG.debug("browser:lifecycle",
          "GPU detection: device=%s, renderer=%s, H.264=%s, HEVC=%s, AV1=%s, video_encode=%s, encoding profiles=%s, encoder answers=%s.",
          deviceName, renderer, hardware.h264, hardware.hevc, hardware.av1, sysInfo.gpu.featureStatus?.["video_encode"] ?? "unknown",
          sysInfo.gpu.videoEncoding.map((e) => e.profile).join(", ") || "none", JSON.stringify(answers));

        // Only a user's own allowlist draws the warning, so the log tracks the user's customization rather than restating the default.
        const allowlist = getCustomCaptureCodecAllowlist();
        const withoutHardware = allowlist ? describeAllowlistWithoutHardware({ allowlist, answers, hardware }) : [];

        if(withoutHardware.length > 0) {

          LOG.warn("The capture codec allowlist names codecs this Chrome does not encode in hardware, so streams capture in %s in their place: %s.",
            CAPTURE_BASELINE_CODEC.toUpperCase(), withoutHardware.join(", "));
        }

        // A saved constant bitrate mode this machine cannot hold draws its warning once per launch, read against the hardware answer just recorded, so the log
        // says why captures encode at a variable bitrate without any capture repeating it.
        const constantModeWarning = describeConstantModeWithoutHold({ codec: getEffectiveCaptureCodec(getCaptureCodecAllowlist()), mode: getVideoBitrateMode() });

        if(constantModeWarning) {

          LOG.warn(constantModeWarning);
        }

      } finally {

        void cdpSession.detach().catch(() => { /* Session may already be detached. */ });
      }
    } catch(gpuError) {

      LOG.debug("browser:lifecycle", "GPU detection failed: %s.", String(gpuError));
    }

  } catch(error) {

    LOG.warn("Chrome capability detection failed: %s. PrismCast keeps the hardware encoding result saved from an earlier launch of this Chrome version, or " +
      "treats hardware encoding as unknown when none was saved.", formatError(error));
  } finally {

    // Clean up temporary page if we created one, held in a const because the compiler does not carry the check's narrowing into the bounded call's closure.
    if(tempPage) {

      const page = tempPage;

      try {

        await withEvaluateBound(() => page.close());
      } catch(_closeError) {

        // Ignore close errors.
      }
    }
  }
}

/* The browser adapter: the lifecycle core of the shared Chrome as one object, built from stated ports. Its Chrome-facing ports are the mechanics of starting,
 * probing and ending one Chrome on this machine, which this module exports as defaultBrowserAdapterPorts; its cross-layer ports are the collaborators from the
 * layers above this one - the capture probe, the capture re-check, the stream terminator, the ready observer, the capture-restored observer, the quiet
 * observer and the version observer - which the composition root hands in, so the browser layer imports none of them and the dependency runs one way. app.ts
 * builds the one production instance and installs it before the warm-up launch, and the exported functions below reach it through that installed instance. A
 * suite builds an adapter over recording ports and drives a launch, a restart or a close without a Chrome.
 *
 * The supervisor, the launch sequence, the restart chain, the disconnect and close paths and the instance metadata live inside the adapter. Page tracking, the
 * window sync, the user agent and the shutdown flag are process-wide, so they stay module state the adapter reaches, and the restart owner the check keeps is
 * handed to each restart tick.
 */

/**
 * The browser adapter's surface: each member is the lifecycle operation one of the module's exported functions reaches through the installed instance.
 */
export interface BrowserAdapter {

  // Returns the capture-ready browser, joining a launch in flight or starting one, under the supervisor's refusals. getCurrentBrowser delegates here.
  readonly acquire: (purpose: BrowserPurpose) => Promise<Browser>;

  // The impairment recorded on the published browser, or null when nothing is published or the published browser can still start captures. Does not launch.
  readonly captureImpairment: () => Nullable<CaptureImpairment>;

  // One tick of the periodic restart check, reading and writing the restart owner's quiet reading and moments, and measuring the browser's age on its clock.
  readonly checkRestart: (owner: RestartOwner) => void;

  // The version of the Chrome this adapter launched, or null when no browser is ready.
  readonly chromeVersion: () => Nullable<string>;

  // Retires the published browser, publishes its teardown and settles once that teardown has. closeBrowser delegates here.
  readonly close: () => Promise<void>;

  // The published browser, or null when none is ready. Does not launch.
  readonly current: () => Nullable<Browser>;

  // The monotonic reading of the adapter's clock when the published browser became ready, or null when none is ready.
  readonly currentLaunchTime: () => Nullable<number>;

  // The supervisor's lifecycle state.
  readonly inspect: () => BrowserLifecycle;

  // Marks the published browser unable to start captures and settles once the relaunch the mark triggered has settled. noteBrowserCaptureImpaired delegates here.
  readonly noteCaptureImpaired: (browser: Browser, reason: string) => Promise<void>;

  // Clears the mark a re-check was for on the instance it captured on, through the supervisor, tells the capture-restored observer when it cleared, and reports
  // whether it cleared. noteBrowserCaptureRestored delegates here.
  readonly noteCaptureRestored: (browser: Browser, mark: CaptureImpairment) => boolean;

  // Relaunches a marked browser once nothing depends on it, settling once the relaunch has. It answers true when it handed the browser to the restart and false
  // when no mark stands or the browser is not idle. restartBrowserIfImpairedAndIdle delegates here.
  readonly restartIfImpairedAndIdle: () => Promise<boolean>;

  // Whether the profile held Chrome's saved-login approval as the latest launch's seed left it, false before any launch. isSavedLoginApprovalOn delegates here.
  readonly savedLoginApprovalHeld: () => boolean;
}

/**
 * The Chrome-facing ports the browser adapter is built from. defaultBrowserAdapterPorts holds the production set, and a suite builds the adapter over recording
 * stand-ins for every member.
 */
export interface BrowserAdapterChromePorts {

  // The adapter's time source. The adapter reads it for a launch's evaluate and handshake bounds and its stopwatches, and its monotonic reading for a restart's
  // logged uptime; the supervisor reads its monotonic reading through the time port the adapter hands it, for the launch time and the impairment times it stamps,
  // the relaunch governor's failure window, every retry horizon it computes and its sustained-health hold, and the degraded line reads a cooldown's horizon
  // against that same reading.
  readonly clock: Clock;

  // Probes a launched browser's GPU hardware-encoding capabilities and caches the answer codec selection reads. It never rejects.
  readonly detectCapabilities: (browser: Browser) => Promise<void>;

  // Starts Chrome with the options the capture launcher composes, puppeteer-core's own launch in production.
  readonly launch: LaunchPort;

  // Starts Chrome through the given launch with the capture extension installed, answering the browser, its extension and the server its recordings arrive on.
  readonly launchCapture: (launch: LaunchPort, options: LaunchOptions) => Promise<CaptureBrowser>;

  // Keeps the launch's resting tab and records which window is the shared one, read from that tab.
  readonly noteSharedWindow: (browser: Browser, page: Page) => Promise<void>;

  // The relaunch governor's bounds, read fresh at each governor decision so a saved recovery setting applies without rebuilding anything.
  readonly policy: () => LaunchGovernorPolicy;

  // Seeds the Chrome profile in the given directory before Chrome reads it, with what the capture extension needs and with Chrome's saved-login approval on or
  // off as asked, answering whether the profile then holds the approval.
  readonly seedProfile: (profileDir: string, approval: boolean) => boolean;

  // Ends one Chrome: closes it through its own shutdown while its DevTools connection is live, with the signal ladder as the fallback, waits a bounded time for
  // it to exit, drops the DevTools connection and sweeps the profile's lock files. The close and every bounded wait run on the clock it is handed, the adapter's.
  readonly terminateChrome: (browser: Browser, clock: Clock) => Promise<void>;
}

/**
 * Every port the browser adapter is built from: the Chrome-facing set, and the collaborators the composition root hands in from the layers above this one.
 */
export interface BrowserAdapterPorts extends BrowserAdapterChromePorts {

  /* The capture-readiness probe, the capability tier of the launch gate: a real capture acquisition against a throwaway page on the instance being launched,
   * the authoritative "can this browser actually capture?" predicate every launch runs. It lives in streaming/setup.ts, which owns the capture lock and the probe
   * policy. It takes the instance as a parameter rather than acquiring one, because it runs inside the launch in flight, and an acquire would join that launch
   * and deadlock.
   */
  readonly captureProbe: (browser: Browser) => Promise<void>;

  /* Told each time the supervisor clears a capture impairment in place, once the clear has completed: a re-check started a capture on the marked browser, so
   * that browser stays published and no launch follows. The observer returns at once: at the root it resumes the requested guide reads the impaired browser held.
   */
  readonly captureRestoredObserver: () => void;

  /* Told at each restart tick past the tick's skips whose decision reads the browser quiet: the system has stood free of streams for the quiet period on the
   * shared quiet reading, and the tick runs no restart. A tick that runs a restart, declined or not, tells it nothing, so it is told at most once a tick. The
   * observer returns at once: at the root it runs the background check of linked channel websites and the walk of the TV Everywhere login's retries, each
   * reading its own gates.
   */
  readonly quietObserver: () => void;

  /* Told each time a launch has a capture-ready browser, before the supervisor publishes it. The observer returns at once, without awaiting the browser, and
   * defers its own work until after publication: at the root it requests a precache cycle, because a launched browser starts with every provider cache empty.
   */
  readonly readyObserver: () => void;

  /* The mid-life re-check of a marked browser: one capture probe run through the verdict slot in streaming/setup.ts, which clears the mark itself when the probe
   * captures, so the clear reaches the supervisor from the slot rather than from here. It is a port for the reason captureProbe is one: streaming/setup.ts
   * value-imports this module, so an import of the slot here would close a cycle, and the composition root hands it in beside the probe.
   */
  readonly recheckCapture: () => Promise<void>;

  /* Tears down one stream and everything it owns: terminateStream in streaming/lifecycle.ts, the sequence every other termination path runs, so a readiness loss
   * cleans up exactly as they do. Its optional clock parameter is left off this type because the browser layer takes the streaming layer's default.
   */
  readonly streamTerminator: (streamId: number, channelName: string, reason: string) => void;

  /* Told once each launch has read the version its Chrome reports, at the read, with that version, whatever the rest of the launch then meets. The read
   * follows the extension's handshake, so the version is the one the installed Chrome reports, and a launch failing ahead of the read tells nothing. The
   * observer returns at once: at the root it notes the version against the one health.json keeps, which keeps and logs an upgrade, and refreshes the
   * Overview's facts, so a Chrome upgrade that breaks capture is still logged and kept, and an open page reads the new version.
   */
  readonly versionObserver: (chromeVersion: string) => void;
}

/**
 * Builds the browser adapter from its ports. Every lifecycle path inside closes over the one supervisor built here and this adapter's instance metadata, and
 * reaches the module's process-wide state - page tracking, the window sync and the shutdown flag - directly.
 * @param ports - The Chrome-facing ports and the collaborators the composition root hands in.
 * @returns The adapter.
 */
export function createBrowserAdapter(ports: BrowserAdapterPorts): BrowserAdapter {

  // The instance metadata: the version of the Chrome this adapter launched, captured when the launch becomes capture-ready and surfaced by the health endpoint,
  // and cleared on every path that ends that browser's session. The browser itself, its launch time and the launch in flight live in the supervisor's state.
  let currentChromeVersion: Nullable<string> = null;

  /* What the latest launch asked the profile seed for about Chrome's saved-login approval, and whether the profile then held it, each launch replacing the
   * record. The restart tick compares the approval rule with what was asked, so a seed that could not write makes no restart due, and an automatic login that
   * asks Chrome reads what was held. Before any launch, nothing was asked and nothing is held.
   */
  let savedLoginApproval: { readonly asked: boolean; readonly held: boolean } = { asked: false, held: false };

  /* This adapter's capture-readiness supervisor. It owns the lifecycle state (one discriminated union covering every phase from absent to closing) that unifies
   * the browser reference, launch promise, and launch timestamp, and routes every relaunch through one loop-safe governor. The adapter injects the impure
   * ports: launchReadyBrowser (spawn Chrome and run the readiness gate), closeInstance (teardown), the graceful-shutdown flag (no launch once shutdown has
   * begun), the ports' clock (its monotonic reading, the one time source) and policy (live config bounds), and onSupervisorStateChange over that same clock (the
   * loud degraded alarm and the recovery notice). Every path below goes through it: acquire is its acquire(), and the non-launching reads derive from current()
   * and currentLaunchTime().
   */
  const browserSupervisor = createBrowserSupervisor({ close: closeInstance, isShuttingDown: (): boolean => gracefulShutdownInProgress, launch: launchReadyBrowser,
    monotonic: (): number => ports.clock.monotonic(),
    onStateChange: (next: BrowserLifecycle, previous: BrowserLifecycle): void => onSupervisorStateChange({ clock: ports.clock, next, previous }),
    policy: ports.policy });

  /**
   * Relinquishes the current browser's capture readiness and tears down everything that depended on it. This is the single source of truth for "the published browser
   * is no longer usable", and the disconnect handler is its one caller: the browser is gone, so nothing that depended on it can be salvaged. It drops the
   * supervisor's readiness first (which supersedes any launch in flight, clears the governor's health anchor, and transitions the lifecycle to absent so the next
   * request relaunches through the gate and governor), clears the adapter-held metadata and caches, ends login mode, terminates every active stream (they were
   * capturing on the now-unusable browser), and emits status. The caller logs the specific cause. A browser that is still connected but can no longer start captures
   * takes the far gentler noteBrowserCaptureImpaired path instead, which keeps its running captures.
   * @param streamTerminationReason - The reason recorded against each terminated stream, for the stream-end logs.
   */
  function relinquishBrowserReadiness(streamTerminationReason: string): void {

    // Drop readiness first: supersede any in-flight launch, clear the governor's health anchor, and move the lifecycle to absent.
    browserSupervisor.noteReadinessLost();

    // Clear the adapter-held Chrome version and the cached user agent so stale values are not served before the next ready browser. We do not track Chrome's PID
    // directly - killStaleChrome discovers orphans via the OS process table on the next startup, which removes a class of state that could go stale.
    currentChromeVersion = null;
    setChromeUserAgent(null);

    // Clear all channel selection caches. Cached state (guide row positions, discovered page URLs) belongs to the old browser session.
    clearChannelSelectionCaches();

    // End login mode if it was active. We use clearLoginState() rather than endLoginMode() because the browser may already be gone and we do not want to attempt any
    // browser operations (page close, window minimize).
    if(clearLoginState() && !gracefulShutdownInProgress) {

      LOG.info("Login mode ended due to Chrome readiness loss.");
    }

    /* Terminate every active stream through the streaming layer's authoritative terminator, so a readiness loss cleans up exactly the way every other termination
     * path does. Kept even during graceful shutdown as a defensive measure - termination is safe to call more than once, so streams the caller already tore down
     * leave this a harmless pass over an empty array.
     */
    const activeStreams = getAllStreams();

    for(const streamInfo of activeStreams) {

      ports.streamTerminator(streamInfo.id, streamInfo.info.storeKey, streamTerminationReason);
    }

    // The session those streams captured on is over, so whatever page tracking survived their termination belongs to a browser that is gone.
    clearPageTracking();

    // Emit system status after stream cleanup. Skip during graceful shutdown since no clients are listening and the process is exiting.
    if(!gracefulShutdownInProgress) {

      void emitCurrentSystemStatus();
    }
  }

  /**
   * Handles browser disconnection events by relinquishing readiness and terminating all active streams. Called when the browser crashes, is closed externally, or
   * otherwise loses its connection. It runs only for a genuine, unsolicited disconnect: every intentional teardown removes this listener via closeInstance
   * first, so a scheduled restart, an orphan close, or an invalidation never reaches here. The browser is already gone, so there is nothing to close - relinquish
   * readiness and the next request relaunches a fresh, gate-verified browser.
   */
  function handleDisconnect(): void {

    // Announce the unexpected disconnect before tearing down (the message says streams will be terminated, which relinquish then does). Suppressed during a full
    // server shutdown, where the exit sequence set the flag and the disconnect is intentional.
    if(!gracefulShutdownInProgress) {

      LOG.error("Chrome disconnected unexpectedly. All active streams will be terminated.");
    }

    relinquishBrowserReadiness("Chrome disconnect");
  }

  // The body behind noteBrowserCaptureImpaired, whose comment states its contract.
  async function noteCaptureImpaired(browser: Browser, reason: string): Promise<void> {

    // A false answer means the verdict landed on nothing: the instance was superseded by a disconnect and relaunch while the caller was confirming it, or the browser
    // already carries a mark whose alarm and status emit have already fired. Either way there is no new state to act on.
    if(!browserSupervisor.noteCaptureImpaired(browser, reason)) {

      return;
    }

    await restartIfImpairedAndIdle();
  }

  /* The body behind noteBrowserCaptureRestored, whose comment states its contract. The capture-restored observer is told from the clear's own answer rather
   * than from the supervisor's transition observer, for the reason the mark's restart is: the transition observer reports rather than acts. The clear has
   * completed by the time the observer is told, so a requested read it resumes finds no mark. A fault in the observer never takes the clear's answer from its
   * caller: a throw is contained at WARN, as the ready observer's is.
   */
  function noteCaptureRestored(browser: Browser, mark: CaptureImpairment): boolean {

    if(!browserSupervisor.noteCaptureRestored(browser, mark)) {

      return false;
    }

    tellObserver("capture-restored", ports.captureRestoredObserver);

    return true;
  }

  // The body behind getCurrentBrowser, whose comment states its contract.
  async function acquire(purpose: BrowserPurpose): Promise<Browser> {

    return browserSupervisor.acquire(purpose);
  }

  /**
   * The supervisor's `launch` port: spawns Chrome, runs the readiness gate, performs post-launch initialization (display detection, version/UA capture, telling
   * the version observer at the version's read and the browser-ready observer at the end), and resolves ONLY with a capture-ready browser. It builds into a
   * local instance and publishes nothing - the supervisor owns publication and transitions to "ready" only after this resolves. A launch that fails the gate
   * tears down its own Chrome here and throws, so a broken instance is never handed up; the supervisor counts the failure and decides whether to relaunch
   * immediately or cool down. The gate throws rather than logging a failed extension load as a warning and serving the broken browser anyway, so only a
   * verified-capturing instance is ever published.
   * @returns The capture-ready browser instance.
   * @throws If the launch or the readiness gate fails.
   */
  async function launchReadyBrowser(): Promise<Browser> {

    const browserElapsed = startTimer(ports.clock);

    /* Seed the profile before Chrome reads it: the extension developer-mode flag the unpacked capture extension needs, and Chrome's saved-login approval as the
     * approval rule reads at this launch, so a relaunch for any cause takes the setting as it stands. This is the one function every launch passes through, so it
     * is also the only place that runs before the first-ever launch on a fresh install.
     */
    const asked = needsSavedLoginApproval();

    savedLoginApproval = { asked, held: ports.seedProfile(getChromeDataDir(CONFIG), asked) };

    /* The Chrome this launch started, recorded by the launch port itself. The capture module's launcher installs the extension after Chrome is up and throws without
     * a browser when that install fails, so this record is what lets a failure at any step after Chrome started tear that Chrome down on the same path a gate
     * failure takes.
     */
    const started: { browser: Nullable<Browser> } = { browser: null };

    // The bound each step of the launch waits under: the extension's install as one step, and each single call after it. It runs on the adapter's clock, and a
    // lapse fails the launch, whose teardown below closes the Chrome it started.
    const bound: EvaluateOptions = { clock: ports.clock };

    // Closes the Chrome this launch started, when it started one, for a launch that settles after its bound gave up on it.
    const closeLateStart = async (): Promise<void> => {

      if(started.browser) {

        await closeInstance(started.browser);
      }
    };

    try {

      let capture: CaptureBrowser;

      /* The launch goes through the capture module's launcher with puppeteer-core's own launch as its port: the launcher starts the launch's server, starts Chrome
       * through the port with what the extension needs added to these options, and installs the extension. This happens on first stream request, after a browser
       * crash, during server warmup, or during a governed relaunch. Puppeteer bounds Chrome's start itself and stops the process of a start that fails, so the
       * launch waits on that start under no bound of its own. The port marks the moment Chrome is up, and from there the rest of the launch, the extension's
       * install, runs under the evaluate bound. A launch that settles after that bound gave up has the Chrome it started closed whenever it lands, on top of the
       * teardown below, which a second close of the same Chrome leaves as it is.
       */
      try {

        const chromeUp = Promise.withResolvers<undefined>();
        const launching = ports.launchCapture(async (options: LaunchOptions): Promise<Browser> => {

          started.browser = await ports.launch(options);
          chromeUp.resolve(undefined);

          return started.browser;
        }, buildLaunchOptions());

        // A launch that fails before Chrome is up rejects this wait with its own failure, so it fails as Puppeteer's launch failure with no bound of ours in it.
        await Promise.race([ chromeUp.promise, launching ]);

        capture = await withDisposingBound(() => launching, closeLateStart, bound);
      } catch(error) {

        // A launch that never started Chrome fails as Chrome's own failure. One whose Chrome started and could not take the extension is a capture-infrastructure
        // fault, typed so the setup layer answers it with a back-off.
        if(!started.browser) {

          throw error;
        }

        throw new CaptureLaunchError("The capture extension could not be installed.", { cause: error });
      }

      const { browser, extension } = capture;

      LOG.debug("timing:browser", "Chrome process spawned. (+%sms)", browserElapsed());

      // The init timeout is live, so it is read once per launch: the error below then names the bound the wait applied, and a save made during a handshake applies
      // at the next launch.
      const initTimeout = CONFIG.browser.initTimeout;

      /* Readiness gate, handshake tier (cheap, on-suspicion). The capture extension is connected once its worker has been found, its offscreen document created with
       * this launch's server address and token, and the document's hello received on that server - which proves the extension reached the server its recordings
       * will arrive on, rather than merely that some part of it loaded. One deadline, the init timeout, bounds the whole sequence, and a browser that disconnects
       * ends it at once. On failure this THROWS rather than warning-and-proceeding: an extension that never connected means every capture acquisition would fail, so
       * the instance is not capture-ready and must not be published.
       *
       * The failure is a CaptureLaunchError with the underlying error as its cause. The type, not the wording, is what earns the 503 back-off at the setup layer
       * (the same answer the capability-tier probe failure gets), rather than a 500 the client would not back off from - an extension that never connected is a
       * capture-infrastructure fault, and a fresh relaunch usually clears it.
       */
      const handshakeElapsed = startTimer(ports.clock);
      const handshakeBound = timeoutSignal(initTimeout,
        { clock: ports.clock, reason: new Error("The capture extension's handshake ran past " + formatProseDuration(initTimeout) + ".") });

      try {

        await extension.connected(handshakeBound.signal);
      } catch(error) {

        throw new CaptureLaunchError("The capture extension did not connect within " + formatProseDuration(initTimeout) + ".", { cause: error });
      } finally {

        handshakeBound.cancel();
      }

      LOG.debug("timing:browser", "Capture extension connected in %dms. (+%sms)", handshakeElapsed(), browserElapsed());

      // The version is read once the handshake has proven the connection and noted to the capability cache before anything reads that cache, so an answer
      // detected on another Chrome version is dropped ahead of this launch's own detection and one detected on this version is kept. The version observer is
      // told at the read, so a launch that fails after it still notes the version the installed Chrome reported.
      const chromeVersion = await withEvaluateBound(() => browser.version(), bound);

      noteChromeVersion(chromeVersion);
      tellObserver("chrome-version", ports.versionObserver, chromeVersion);

      // From the handshake on, a recording context that closes marks this browser impaired. A document lost before the browser is published marks nothing, because
      // the supervisor takes a mark only in the ready state, and the first capture's classify-and-probe path is what covers it.
      observeCaptureExtensionClosed(browser, extension, { markImpaired: noteCaptureImpaired });

      /* The shared window and its one tab, opened here because Chrome starts with no window. Reading the window from this tab - before the capture probe, the
       * capability detection, or any stream - is what lets every later capture tab be opened in that window rather than placed by Chrome. The tab is left
       * unmanaged, as stale page cleanup judges only the pages stream setup and discovery create, and it is kept as the resting tab, whose close starts the
       * window's reinstatement, so Chrome always has a page open.
       */
      const restingTab = await createSharedWindow(browser, bound);

      await ports.noteSharedWindow(browser, restingTab);

      // Readiness gate, capability tier (the authoritative arbiter). Run the injected capture probe - a real capture acquisition against a throwaway page on THIS
      // instance - so "ready" means "really captured," not merely "the extension handshake responded." This predicate must run at every (re)launch:
      // it exercises the exact acquisition path that fails when the extension is unregistered. A probe failure throws, so the supervisor counts the launch failure
      // and the browser is never published.
      await ports.captureProbe(browser);

      LOG.debug("timing:browser", "Capture probe complete. (+%sms)", browserElapsed());

      // Probe the browser's capabilities before the browser is published ready. Codec selection and preroll generation both read the cached GPU capabilities, so
      // they have to be in hand before anything downstream can choose a capture codec.
      await ports.detectCapabilities(browser);

      LOG.debug("timing:browser", "Browser capability detection complete. (+%sms)", browserElapsed());

      // Capture the User-Agent and record the version read after the handshake. The version is logged for diagnostics (correlating browser behavior changes with
      // specific Chrome releases) and surfaced by the health endpoint; the User-Agent lets server-side fetch() calls to service CDNs match Chrome's identity.
      const userAgent = await withEvaluateBound(() => browser.userAgent(), bound);

      currentChromeVersion = chromeVersion;
      setChromeUserAgent(userAgent);

      const gpu = getGpuCapabilities();
      const gpuSuffix = gpu ? formatGpuSuffix(gpu) : "";

      LOG.info("Chrome ready: %s%s.", chromeVersion, gpuSuffix);

      LOG.debug("timing:browser", "Browser ready. Total: %sms.", browserElapsed());

      // Notify the browser-ready observer before the supervisor publishes this browser. The observer returns at once and defers its own work, so the launch never
      // waits on it, and a fault in it never fails the launch: a throw is contained at WARN.
      tellObserver("browser-ready", ports.readyObserver);

      /* The reaper belongs to the browser instance the supervisor is about to publish: puppeteer drops a closed browser's listeners along with the instance, and
       * a relaunch comes back through this same path and installs its own. It goes in ahead of the disconnect handler so that handler stays the last step before
       * publication, for the reason its own comment gives.
       */
      installStrayOpenTabReaper(browser);

      // Arm the disconnect handler only now, as the very last step before the supervisor publishes this browser as ready. It is deliberately NOT armed earlier: during
      // the gate/init window above, a Chrome crash surfaces as a thrown init step (CDP calls and the handshake reject on a dead browser), which the supervisor counts as
      // a launch failure and feeds to the governor - keeping the relaunch loop bounded even if Chrome dies repeatedly during init. Arming the handler earlier would let
      // its noteReadinessLost() bump the supervisor's launch generation and the launch would be treated as superseded (uncounted), defeating the loop bound. There is
      // no gap: every statement from the last await to this return is synchronous, so a disconnect cannot be delivered between this registration and publication.
      browser.on("disconnected", handleDisconnect);

      return browser;
    } catch(error) {

      // A launch that never started Chrome has no instance to tear down, and its failure travels as it is.
      if(!started.browser) {

        throw error;
      }

      LOG.error("Failed to launch Chrome: %s.", formatError(error));

      // The gate (or post-launch init) failed. Clear the adapter-held metadata and tear down the Chrome instance we just spawned before propagating, so a failed
      // launch never leaks a process and the next governed relaunch starts from a clean profile. The disconnect handler is not yet armed on this instance (it is armed
      // only on the success path above), so this teardown never re-enters handleDisconnect - which is exactly what lets the supervisor count this as a launch
      // failure rather than a supersession.
      currentChromeVersion = null;
      setChromeUserAgent(null);

      await closeInstance(started.browser);

      throw error;
    }
  }

  /**
   * Tears down a specific Chrome instance and is the single teardown primitive: the supervisor's `close` port (for disposing an orphaned superseded launch), the
   * launch-failure cleanup in launchReadyBrowser, the scheduled-restart teardown in executeBrowserRestart, and the full-server close all route through it. It
   * owns no lifecycle state - the supervisor is the single source of truth for that. It first removes the disconnect listener so this intentional teardown does not
   * trip handleDisconnect: the "disconnected" event Chrome's close causes can arrive after this function returns, and without the removal it could supersede a
   * fresh launch the caller has already started (the late-disconnect race). The terminateChrome port then ends the Chrome itself.
   * @param browser - The Chrome instance to terminate.
   */
  async function closeInstance(browser: Browser): Promise<void> {

    // Remove the disconnect handler before Chrome is closed. Every call here is an intentional teardown, so the resulting "disconnected" event must not invoke the
    // unexpected-disconnect handler - which would clear caches, log an error, and (critically) call noteReadinessLost(), superseding any launch the caller starts next.
    browser.off("disconnected", handleDisconnect);

    await ports.terminateChrome(browser, ports.clock);
  }

  // The body behind closeBrowser, whose comment states its contract.
  async function close(): Promise<void> {

    // Capture the ready browser before retiring it from the lifecycle. noteReadinessLost() supersedes any launch in flight and transitions to absent; we then clear
    // the adapter-held metadata so nothing stale is served.
    const browser = browserSupervisor.current();

    browserSupervisor.noteReadinessLost();

    // The session is ending, so its page ids are spent. The call sits ahead of the early return below so the clear happens whether or not there was a browser to
    // close.
    clearPageTracking();

    currentChromeVersion = null;
    setChromeUserAgent(null);

    if(!browser) {

      return;
    }

    // Readiness was relinquished first, because that is what supersedes an in-flight launch; publishing the teardown synchronously, before any await, then keeps the
    // launch window shut for the whole drain so nothing spawns a second Chrome against the profile lock this one still holds.
    const teardown = closeInstance(browser);

    browserSupervisor.noteTeardownBegun(teardown, BROWSER_TEARDOWN_DRAIN_BOUND_MS);

    await teardown;
  }

  /* The body behind restartBrowserIfImpairedAndIdle, whose comment states its contract. It answers true when it handed the browser to the restart, which on the
   * restart tick's path means the relaunch ran, because the tick's own skips are the ones the restart's final guard would decline on, and false when no mark
   * stands or the browser is not idle.
   */
  async function restartIfImpairedAndIdle(): Promise<boolean> {

    if(browserSupervisor.captureImpairment() === null) {

      return false;
    }

    if(!isBrowserIdleForRestart("impairment", readRestartFacts())) {

      return false;
    }

    await executeBrowserRestart("impairment");

    return true;
  }

  /**
   * Tends a marked browser on the restart tick: the relaunch first, and the re-check only when the browser's streams held the relaunch off. One call per tick is
   * the bound on the re-checks, and the verdict slot's single-flight joins a re-check that outlasts a tick rather than starting a second. The tick's login and
   * shutdown skips cover the re-check, because the tick reaches this helper only past them. The clear a capturing re-check makes reaches the supervisor from the
   * slot rather than from here, so this helper reads no verdict.
   * @param impairment - The mark the tick read, which the re-check's debug line names.
   */
  async function tendImpairedBrowser(impairment: CaptureImpairment): Promise<void> {

    if(await restartIfImpairedAndIdle()) {

      return;
    }

    LOG.debug("browser:lifecycle", "The marked browser still serves streams, so it is re-checked for a capture start (%s).", impairment.reason);

    await ports.recheckCapture();
  }

  /**
   * Checks whether the browser qualifies for a restart. Called periodically by the restart check interval. The tick skips while graceful shutdown is in progress
   * and while a login is on screen; past those skips it reads the stream registry into the owner's shared quiet reading, and it then skips while no browser is
   * ready. A marked browser is handed to the impairment path, which relaunches it once nothing depends on it and otherwise re-checks whether it can start a
   * capture again, and the tick goes no further. Otherwise the tick drives the supervisor's health-gated governor reset, reads which restart is due, keeps the
   * moment it fell due, and does what decideBrowserRestart reads from the tick's instant and the owner's moments: it runs the restart that decision reads, or
   * tells the quiet observer when the decision reads the browser quiet. The tick starts no restart past the marked browser's path but the one that decision
   * runs, so a restart is never started against a browser another restart is replacing.
   *
   * The owner keeps what the restart waits on across ticks rather than a countdown: the shared quiet reading, the moment the restart fell due and the moment it
   * was last held off, so a restart runs at the tick at which the latest of them has stood the quiet period, which is the tick a countdown armed at that moment
   * would fire at. A tick a login skips writes no reading, so a stream that starts and ends while a login is on screen goes unseen, as one between two ticks does,
   * and the login holds the restart off only at a tick at which its wait had stood the quiet period, the tick at which the restart would otherwise have run.
   * @param owner - The restart owner, whose readings this tick reads and writes on its clock. Handed in by the interval closure, so the check never reads the
   *   nullable module binding and needs no null branch of its own.
   */
  function checkBrowserRestart(owner: RestartOwner): void {

    if(gracefulShutdownInProgress) {

      return;
    }

    const at = owner.clock.monotonic();

    // A login on screen, from a start still opening its tab until an end has closed it, skips the tick. The restart it would have run is held off, and the wait
    // starts again from the first tick past the skips once the login has closed.
    if(isLoginOnScreen()) {

      if(decideBrowserRestart({ at, ...owner.moments }) === "restart") {

        owner.holdOff = true;
      }

      return;
    }

    // The shared quiet reading: the instant of the first tick that read the registry empty since a tick last read an entry, and null while this tick reads one. It
    // is read ahead of the browser, so it follows the streams whatever state the browser is in.
    const quietBefore = owner.moments.quietSince;
    const streaming = getStreamCount() > 0;

    owner.moments.quietSince = streaming ? null : (quietBefore ?? at);

    // Read the ready browser and its launch time from the supervisor. Both are non-null only in the ready state, so a single guard covers "no ready browser."
    const browser = browserSupervisor.current();
    const launchTime = browserSupervisor.currentLaunchTime();

    if(!browser?.connected || (launchTime === null)) {

      return;
    }

    /* A marked browser waits for idleness rather than for age, so the maintenance rules below have nothing to say about it. It is not evidence of sustained health
     * either - a clear re-anchors the governor's hold, and the supervisor declines a marked span of its own accord - so this tick neither feeds the health hold
     * nor logs the recovery notice for it. The stream-end trigger and the end of login mode normally restart an idle one well before this tick runs, so for the
     * relaunch the tick is the backstop for a trigger that could not act; while streams still hold the browser, the tick is the cadence of the re-check that can
     * clear the mark in place. The mark holds a due restart's wait off, so once it is gone the wait starts again from the first tick past the skips.
     */
    const impairment = browserSupervisor.captureImpairment();

    if(impairment !== null) {

      owner.holdOff = true;

      void tendImpairedBrowser(impairment);

      return;
    }

    // Health-gated governor reset. On every eligible tick, tell the supervisor the browser is still ready; once it has been continuously ready for the policy's
    // hold, this resets the relaunch governor to its normal state and returns true, so we log the recovery exactly once.
    if(browserSupervisor.noteSustainedHealth()) {

      LOG.info("Chrome capture readiness has been sustained; the relaunch governor has reset to its normal state.");
    }

    // The first tick past the skips after a hold-off is the moment the restart was last held off, and a browser this tick finds newly published has no restart
    // that fell due before it.
    if(owner.holdOff) {

      owner.holdOff = false;
      owner.moments.heldOffAt = at;
    }

    if(owner.dueFor !== browser) {

      owner.dueFor = browser;
      owner.moments.dueSince = null;
    }

    /* A restart is due for the approval cause when the saved-login approval rule no longer reads what this browser's launch asked the seed for, and otherwise for
     * the maintenance cause once the browser has reached BROWSER_MAX_AGE. The moment it fell due is the first tick that read it due since the browser was
     * published or since a tick read none due, and the restart that runs names the cause the tick that runs it reads. The age is measured on the monotonic
     * reading of the owner's clock, against the launch time the supervisor stamps from the adapter's clock's monotonic reading, so a system clock change moves
     * neither. Production starts the check on the system clock and wires the adapter's clock to the system clock as well, so in production the launch time and
     * the reading it is subtracted from come from the same source.
     */
    const approvalMoved = needsSavedLoginApproval() !== savedLoginApproval.asked;
    const cause: BrowserRestartCause = approvalMoved ? "approval" : "maintenance";
    const due = approvalMoved || ((at - launchTime) >= BROWSER_MAX_AGE);
    const dueBefore = owner.moments.dueSince;

    owner.moments.dueSince = due ? (dueBefore ?? at) : null;

    // The debug lines mark the wait's edges: its start, at the tick that is itself the latest moment it waits from, and its reset, at a tick whose stream
    // clears the quiet reading a wait under way stood on.
    if(restartWaitStart(owner.moments) === at) {

      LOG.debug("browser:lifecycle", "A browser restart is due (%s). Quiet period started - restart will proceed if no streams start within %s minutes.",
        cause, Math.round(BROWSER_RESTART_QUIET_PERIOD / 60000));
    } else if(due && streaming && (dueBefore !== null) && (quietBefore !== null)) {

      LOG.debug("browser:lifecycle", "Browser restart quiet period cancelled - streams are active.");
    }

    switch(decideBrowserRestart({ at, ...owner.moments })) {

      case "quiet": {

        // A quiet tick that runs no restart tells the quiet observer, so the work the observer starts never meets a restart this tick starts.
        tellObserver("browser-quiet", ports.quietObserver);

        break;
      }

      case "restart": {

        // A restart the final guard declines is held off, so the wait starts again from the next tick past the skips rather than running again at once.
        void executeBrowserRestart(cause, (): void => { owner.holdOff = true; });

        break;
      }

      case "wait": {

        break;
      }
    }
  }

  /**
   * Executes a browser restart: a final guard check, then the current instance is retired and torn down and a fresh one is launched in its place. The guard's
   * idleness test and the log line that announces the restart depend on the cause, and so does the approval cause's re-read of its rule; the teardown and
   * relaunch sequence is shared by every cause, and the relaunch seeds the profile from the approval rule whatever the cause.
   * @param cause - Why the restart is running, for the guard and the announcement.
   * @param onDeclined - Told, before the first await, when the final guard declines the restart, so the restart tick holds its wait off.
   */
  async function executeBrowserRestart(cause: BrowserRestartCause, onDeclined?: () => void): Promise<void> {

    /* Final guard: re-check all preconditions, because no caller reads them all: the restart tick reads no page held in flight, which no stream registers, and
     * the impairment path's triggers run outside the tick's skips. Reading current()/currentLaunchTime() together keeps the ready-state check and the age source
     * consistent. The idleness question is asked for this restart's own cause, because what a maintenance sweep must defer to and what a repair must
     * defer to are not the same set of streams. An approval restart also re-reads its rule, because a setting moved back leaves the running browser launched as
     * the rule reads, with nothing for a restart to bring into effect.
     */
    const browser = browserSupervisor.current();
    const launchTime = browserSupervisor.currentLaunchTime();
    const approvalSettled = (cause === "approval") && (needsSavedLoginApproval() === savedLoginApproval.asked);

    if(gracefulShutdownInProgress || isLoginOnScreen() || approvalSettled || !isBrowserIdleForRestart(cause, readRestartFacts()) || !browser?.connected ||
      (launchTime === null)) {

      LOG.debug("browser:lifecycle", "Browser restart aborted - preconditions no longer met.");

      onDeclined?.();

      return;
    }

    const age = ports.clock.monotonic() - launchTime;
    const hours = Math.floor(age / 3600000);
    const minutes = Math.floor((age % 3600000) / 60000);

    switch(cause) {

      case "approval": {

        LOG.info("Restarting Chrome so the automatic login change takes effect (uptime: %sh %sm).", hours, minutes);

        break;
      }

      case "impairment": {

        LOG.info("Restarting Chrome because it can no longer start captures (uptime: %sh %sm).", hours, minutes);

        break;
      }

      case "maintenance": {

        LOG.info("Restarting Chrome for scheduled maintenance (uptime: %sh %sm).", hours, minutes);

        break;
      }
    }

    try {

      // Retire the current instance from the lifecycle, tear it down, then acquire a fresh one through the supervisor. We do NOT touch the graceful-shutdown flag (the
      // server is not shutting down): closeInstance removes the disconnect listener, which is what makes this intentional teardown quiet. acquire() publishes "ready"
      // only after the readiness gate passes, so the completion log below is truthful: it verifies capture capability before claiming readiness, not mere liveness.
      browserSupervisor.noteReadinessLost();

      // The retiring session's version and user agent leave with it, as they do on every other path that ends a session, so neither is served before the
      // relaunch records its own.
      currentChromeVersion = null;
      setChromeUserAgent(null);

      // The restart swaps the whole Chrome session inside a living process, so the retiring session's page ids must not carry into the fresh one.
      clearPageTracking();

      // Readiness was relinquished first, because that is what supersedes an in-flight launch; publishing the teardown synchronously, before any await, then keeps the
      // launch window shut for the whole drain so nothing spawns a second Chrome against the profile lock this one still holds.
      const teardown = closeInstance(browser);

      browserSupervisor.noteTeardownBegun(teardown, BROWSER_TEARDOWN_DRAIN_BOUND_MS);

      await teardown;

      /* The relaunch ends the browser session the channel-selection caches describe (guide row positions, discovered page URLs, watch URLs), exactly as the
       * disconnect path ends it, so they are cleared here for the same reason. The clear waits for the process to be gone rather than running beside the teardown,
       * because a page of the retiring session can still deliver a response event while Chrome drains - the Comcast channelmap listener writes its caches from
       * exactly such an event - and a clear issued ahead of the drain would be undone by it.
       */
      clearChannelSelectionCaches();

      // The preconditions were checked before the teardown, but a shutdown can begin during the seconds it takes, and relaunching then would spawn Chrome into a
      // dying process. Re-check on the far side of the await, for the same reason the guard above re-checks what its caller read.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the shutdown path sets this while the teardown is awaited; TS cannot see that.
      if(gracefulShutdownInProgress) {

        LOG.debug("browser:lifecycle", "Browser restart relaunch declined because shutdown began while the previous instance was closing.");

        return;
      }

      // Launch a fresh browser instance so it is ready for the next stream request. The relaunch needs nothing but the browser itself, and the instance it replaces
      // may be refusing captures, so it acquires for a page.
      await acquire("page");

      LOG.info("Chrome restart complete. Fresh instance is ready.");
    } catch(error) {

      LOG.error("Chrome restart failed: %s.", formatError(error));
    }
  }

  return {

    acquire,
    captureImpairment: browserSupervisor.captureImpairment,
    checkRestart: checkBrowserRestart,
    chromeVersion: (): Nullable<string> => currentChromeVersion,
    close,
    current: browserSupervisor.current,
    currentLaunchTime: browserSupervisor.currentLaunchTime,
    inspect: browserSupervisor.inspect,
    noteCaptureImpaired,
    noteCaptureRestored,
    restartIfImpairedAndIdle,
    savedLoginApprovalHeld: (): boolean => savedLoginApproval.held
  };
}

/* The production Chrome-facing ports: puppeteer-core's launch through the capture module's launcher, this module's own seed, window, detection and teardown
 * mechanics, the system clock, and the relaunch policy read from live configuration. The composition root spreads them into the adapter's ports beside the
 * collaborators it hands in.
 */
export const defaultBrowserAdapterPorts: BrowserAdapterChromePorts = {

  clock: systemClock,
  detectCapabilities: detectBrowserCapabilities,
  launch,
  launchCapture: launchWithCaptureExtension,
  noteSharedWindow,
  policy: buildRelaunchPolicy,
  seedProfile: seedProfilePreferences,
  terminateChrome: terminateChromeInstance
};

/**
 * Records that a still-connected browser can no longer start captures - a mid-life capture death that no "disconnected" event would surface - and runs the
 * relaunch that cures it once nothing depends on it. The mark lives on the supervisor's ready state, so its running captures continue untouched, new stream
 * requests are refused at acquire() with a 503 back-off, and the recovery ladder stops offering tab replacement. It ends at the relaunch, which waits until
 * nothing depends on the browser, or at a clear, when a re-check on the same instance starts a capture again (noteBrowserCaptureRestored). Exported for the
 * streaming layer to call once its probe or its wedge has produced the verdict.
 *
 * The returned promise settles once the relaunch this mark triggered has settled, which is what a caller that means to use the fresh browser awaits: the teardown
 * holds the supervisor in its draining state, where acquire() rejects rather than joins, so acquiring any earlier draws that rejection instead of the new
 * instance. A caller with nothing waiting on the outcome voids it and the relaunch proceeds on its own.
 *
 * The restart trigger uses this function's return value rather than the supervisor's transition observer, deliberately. The observer runs inside transition(), so a
 * restart begun there would call noteReadinessLost re-entrantly while the marking transition's notification is still on the stack. The observer stays a reporter -
 * the alarm and the status emit - and the caller that holds the verdict acts on it once the transition has completed.
 *
 * The mark is recorded through the installed adapter, and with none installed this rejects by name, because there is no lifecycle to mark.
 * @param browser - The specific browser instance the caller verified as unable to start captures.
 * @param reason - A short description of the evidence behind the verdict, carried in the alarm log and the impairment record.
 * @returns A promise settling once the relaunch this mark triggered has settled, or at once when the verdict landed on nothing.
 */
export async function noteBrowserCaptureImpaired(browser: Browser, reason: string): Promise<void> {

  return requireAdapter().noteCaptureImpaired(browser, reason);
}

/**
 * Clears the capture-impairment mark a re-check was for, once that re-check has started a capture on the instance it probed: the mark's other end, beside
 * noteBrowserCaptureImpaired. The supervisor clears only the standing mark on the published instance, compared by identity, so a verdict that lands after a
 * relaunch replaced the instance, or after the mark it was for gave way to another, clears nothing. Exported for the verdict slot in the streaming layer.
 *
 * The clear goes through the installed adapter, and with none installed there is no mark to clear, so it declines.
 * @param browser - The specific browser instance the re-check captured on.
 * @param mark - The mark the re-check read when it began.
 * @returns True when this call cleared the mark, false when it declined.
 */
export function noteBrowserCaptureRestored(browser: Browser, mark: CaptureImpairment): boolean {

  return installed?.noteCaptureRestored(browser, mark) ?? false;
}

/**
 * Marks a browser impaired once its capture extension's recording context closes. The offscreen document holds every recording's worker, so a document that has
 * gone took them all with it and no later capture can start on this browser; the relaunch the impairment mark runs is the recovery, and there is nothing to re-arm.
 *
 * The reader logs nothing of its own and marks only a browser that is still connected. The supervisor's alarm logs a mark that lands and refuses one outside the
 * ready state, which is what keeps an intentional teardown silent: every teardown leaves the ready state before Chrome is closed, so the socket closing as
 * Chrome exits marks nothing. On a Chrome crash the document's socket can close before the disconnect event, so the alarm may log ahead of the disconnect line,
 * and the disconnect handler then supersedes the mark.
 * @param browser - The browser whose capture extension is watched.
 * @param extension - That browser's capture extension.
 * @param deps - The impairment mark the reader calls. Defaults to the production one.
 */
export function observeCaptureExtensionClosed(browser: Browser, extension: CaptureExtension,
  deps: { readonly markImpaired: typeof noteBrowserCaptureImpaired } = { markImpaired: noteBrowserCaptureImpaired }): void {

  void extension.closed.then(() => {

    if(browser.connected) {

      void deps.markImpaired(browser, "the capture extension's recording context closed");
    }
  });
}

/**
 * Provides access to the capture-ready browser, launching one if needed. This is the single gated entry point for all browser access: it delegates to the
 * supervisor's acquire(), which returns the ready browser, joins an in-flight launch (single-flight, so concurrent callers never contend on Chrome's profile lock),
 * lazily launches when absent, or - while the relaunch governor is cooling after repeated failures - rejects fast with a BrowserUnavailableError WITHOUT spawning
 * Chrome (the loop bound). The launch it drives runs the readiness gate, so a returned browser is verified capture-ready, not merely connected.
 *
 * The purpose is what the caller intends to do with the browser, and it is the gate on a marked one: a "capture" caller is refused, because that is precisely the
 * operation the browser can no longer perform, while a "page" caller - precaching, the startup warm-up, the relaunch itself - is served as usual.
 *
 * The supervisor is the installed adapter's, and with none installed this rejects by name rather than launching a Chrome nothing would own.
 * @param purpose - Whether the caller goes on to start a capture or only needs a page to open.
 * @returns The capture-ready browser instance.
 * @throws BrowserUnavailableError while the governor is cooling or once shutdown has begun with no browser published, BrowserCaptureImpairedError when a capture
 *   purpose meets a browser that can no longer start captures, BrowserSupersededError if an in-flight launch was abandoned by a readiness-loss, the underlying
 *   launch error when a launch attempt fails, or an Error naming the installation when no adapter is installed.
 */
export async function getCurrentBrowser(purpose: BrowserPurpose): Promise<Browser> {

  return requireAdapter().acquire(purpose);
}

/**
 * Returns the Chrome version string captured when the browser launched, or null if the browser is not connected or no adapter is installed.
 * @returns The Chrome version string (e.g., "Chrome/144.0.7559.110") or null.
 */
export function getChromeVersion(): Nullable<string> {

  return installed?.chromeVersion() ?? null;
}

/**
 * Returns the current browser instance, or null if not launched. Unlike getCurrentBrowser(), this does not lazily launch. Used by modules that need to check
 * browser state without triggering a launch (e.g., login mode checking connectivity before opening a tab).
 * @returns The browser instance, or null if not running.
 */
export function getBrowserInstance(): Nullable<Browser> {

  return installed?.current() ?? null;
}

/**
 * Returns the impairment recorded on the published browser, or null when nothing is published or the published browser can still start captures. Like
 * getBrowserInstance this does not launch, so callers that only need to know whether captures can be started - the recovery ladder, the status composition, the
 * health endpoint - read it without touching the lifecycle.
 * @returns The impairment record, or null.
 */
export function getCaptureImpairment(): Nullable<CaptureImpairment> {

  return installed?.captureImpairment() ?? null;
}

/**
 * Checks if the browser is currently connected and usable. This is a synchronous check that can be used before attempting browser operations.
 * @returns True if the browser is connected and ready for use, false otherwise.
 */
export function isBrowserConnected(): boolean {

  const browser = getBrowserInstance();

  return !!browser && browser.connected;
}

/**
 * Reports whether Chrome's profile holds its one-time approval of saved-login requests as the latest launch's seed left it: true when that launch's preferences
 * hold it, and false before any launch, after a launch that seeded it off, and after one whose seed could neither write it nor find it already in place. The
 * seed runs before Chrome reads the profile, so this is what the running Chrome was launched with. Like getBrowserInstance this does not launch.
 * @returns True when the latest launch left the approval in the profile.
 */
export function isSavedLoginApprovalOn(): boolean {

  return installed?.savedLoginApprovalHeld() ?? false;
}

/**
 * Gets all open browser pages (tabs). This is used by the health check endpoint to report page count.
 * @returns Array of pages, or empty array if the browser is not connected.
 */
export async function getBrowserPages(): Promise<Page[]> {

  // Guard against calling this when no ready browser is running.
  const browser = getBrowserInstance();

  if(!browser?.connected) {

    return [];
  }

  try {

    return await browser.pages();
  } catch(_error) {

    // If getting pages fails (browser disconnecting, etc.), return empty array rather than throwing.
    return [];
  }
}

/* The teardown begun for each Chrome, so a later call for the same Chrome joins it rather than beginning another. The map is keyed weakly on the browser, so an
 * entry goes with the Chrome it ended and nothing removes one by hand.
 */
const chromeTeardowns = new WeakMap<Browser, Promise<void>>();

/**
 * Ends one Chrome instance, the production terminateChrome port: the adapter's teardown primitive awaits it once that primitive has removed its disconnect
 * listener, so the "disconnected" event this teardown causes reaches no handler.
 *
 * Each Chrome is ended once. The first call begins the teardown and records it, and every later call for the same Chrome, whenever it comes, returns that
 * teardown rather than beginning another. The launch closes one Chrome twice on purpose, once when the extension's install outlives its bound and again when that
 * install lands late, and the join keeps the second close from running a second close stage, or the signal ladder, in the middle of the first one's shutdown.
 *
 * A Chrome whose DevTools connection is live is first asked to close through its own shutdown (gracefulClose.ts), which commits its pending writes and removes its
 * profile lock files. Only a close that does not end Chrome within its bound, or a Chrome whose connection is already gone, falls back to the signal ladder:
 * SIGTERM, and then SIGKILL, each with a bounded wait. A Chrome that has already exited costs no wait at all. Chrome's exit is detected through Puppeteer's
 * ChildProcess handle and its `exit` event, rather than through Puppeteer's own close or disconnect, or a poll:
 *
 * - browser.close() sends CDP Browser.close and waits for Chrome's process to exit, with no bound of its own on that wait.
 * - browser.disconnect() drops the DevTools connection instantly but orphans Chrome as a Node child process, creating a zombie that process.kill(pid, 0) cannot detect.
 * - Synchronous polling (Atomics.wait) blocks the event loop, preventing Node from processing SIGCHLD to reap the child - Chrome becomes a zombie regardless
 *   of how SIGTERM was sent.
 *
 * Instead, Chrome's own close and each signal alike wait on the ChildProcess handle's `exit` event. This keeps the event loop running so Node can process SIGCHLD
 * and reap Chrome properly. The exit event fires only after the process is fully reaped - no zombies, no polling, no event loop blocking. The await on the exit
 * event is what lets the caller relaunch immediately afterward without contending on Chrome's profile lock. The close and each signal wait run on the clock the
 * adapter hands in, so the teardown's bounds come due on the same timeline as the launch and restart they serve.
 * @param browser - The Chrome instance to terminate.
 * @param clock - The adapter's clock, which the close and the signal ladder's waits run on.
 */
async function terminateChromeInstance(browser: Browser, clock: Clock): Promise<void> {

  let teardown = chromeTeardowns.get(browser);

  if(!teardown) {

    teardown = endChromeInstance(browser, clock);
    chromeTeardowns.set(browser, teardown);
  }

  return teardown;
}

/**
 * The body of one Chrome's teardown, begun once per Chrome by terminateChromeInstance, whose comment states its contract.
 * @param browser - The Chrome instance to end.
 * @param clock - The clock the close and the signal ladder's waits run on.
 */
async function endChromeInstance(browser: Browser, clock: Clock): Promise<void> {

  // Close Chrome and wait for the `exit` event on Puppeteer's ChildProcess handle: through Chrome's own shutdown first, and through SIGTERM and then SIGKILL when
  // that does not end it. The ChildProcess handle is only available when Puppeteer launched Chrome (not when connecting to an existing browser), but PrismCast
  // always launches Chrome directly.
  const chromeProcess = browser.process();

  // The process's exitCode and signalCode read null only while it is still running. A Chrome that has already exited would never fire the listener below, since
  // its exit event has come and gone, and every wait would sit out its whole bound, so it is waited on for nothing.
  if(chromeProcess?.pid && (chromeProcess.exitCode === null) && (chromeProcess.signalCode === null)) {

    // Listen for the exit event before anything asks Chrome to end. The event fires after the OS reaps the process, so there is no zombie window. The promise
    // only ever resolves, so a null from any bounded wait on it means the exit never came.
    const { promise: exited, resolve: signalExit } = Promise.withResolvers<true>();

    chromeProcess.once("exit", () => { signalExit(true); });

    // A live DevTools connection lets Chrome close through its own shutdown, which commits its pending writes. A false answer, or a connection already gone, falls
    // back to the ladder.
    const closed = browser.connected && (await closeChromeGracefully({ browser, clock, exited }));

    if(!closed) {

      chromeProcess.kill("SIGTERM");

      LOG.debug("browser:lifecycle", "Sent SIGTERM to Chrome process %d.", chromeProcess.pid);

      // Wait for Chrome to exit after SIGTERM, with a bound. If Chrome doesn't exit in time, escalate to SIGKILL.
      const exitedAfterTerm = await boundedWait(exited, TERM_WAIT_MS, { clock });

      if(!exitedAfterTerm) {

        // SIGTERM didn't work within the bound. Escalate to SIGKILL. A wedged or hung Chrome can fail to exit on SIGTERM within the bound.
        LOG.debug("browser:lifecycle", "Chrome did not exit after SIGTERM. Escalating to SIGKILL.");

        chromeProcess.kill("SIGKILL");

        // The same exit promise serves the second wait: if it already resolved, this returns its value immediately.
        await boundedWait(exited, KILL_WAIT_MS, { clock });
      }
    }
  }

  // Disconnect Puppeteer's DevTools connection (the CDP pipe) after Chrome has exited. This cleans up Puppeteer's internal state (event listeners, pending CDP
  // calls) without waiting for an orderly close on a dead connection. We catch the rejection: disconnect() on a connection whose underlying transport already died of
  // an unclean Chrome exit can reject, and an unhandled rejection on this fire-and-forget call would crash the process during an otherwise-successful teardown.
  if(browser.connected) {

    browser.disconnect().catch((error: unknown) => {

      LOG.debug("browser:lifecycle", "Ignoring browser disconnect error during teardown: %s.", formatError(error));
    });
  }

  /* The lock files go through the holder test on a scan taken here, once this process's Chrome has exited, because only a scan after the exit can see a Chrome
   * another instance launched on a shared profile in its place. This process's own Chrome never reads as that holder: a main still running after the bounded
   * waits is ours by the ownership test, and its helpers are not roots. A helper still shutting down after its main exited has been adopted by a live process
   * and reads as a holder, so that teardown keeps the files, the adopted-orphan limit the sweep shares, and the next startup sweep with no Chrome alive removes them.
   */
  cleanStaleProfileFiles(listProcesses(), getChromeDataDir(CONFIG));
}

/**
 * Closes the browser and cleans up resources during full server shutdown. After this call the supervisor reports absent and any subsequent stream request launches
 * a fresh browser. It retires the current instance from the lifecycle (so an in-flight launch is superseded and the metadata is cleared), then delegates the actual
 * Chrome teardown to the adapter's teardown primitive. The exit sequence sets the graceful-shutdown flag before it calls this close, so the adapter's disconnect
 * handler, if it runs for any reason, stays quiet. With no adapter installed there is nothing to close, and it returns.
 */
export async function closeBrowser(): Promise<void> {

  await installed?.close();
}

/* Over time, browser pages (tabs) may accumulate if cleanup fails during stream termination. This can happen due to race conditions, errors during cleanup, or
 * edge cases in stream lifecycle management. Each orphaned page consumes memory and may continue running JavaScript, so we periodically clean them up.
 *
 * The cleanup has several safeguards to prevent closing pages that shouldn't be closed:
 *
 * 1. Only managed pages: We only consider pages that PrismCast created (tracked in managedPageIds). Pages opened manually by the user for debugging, or pages opened
 *    by streaming sites (OAuth popups, etc.) are left alone.
 *
 * 2. Managed page IDs: Each managed page is assigned a string ID ("page-" plus a counter) by registerManagedPage and read back through the Page reference by
 *    getManagedPageId. The staleness map, the in-flight set and the decision core all work on these stable string keys rather than on Page objects.
 *
 * 3. Grace period: Pages must be observed as potentially stale for a configurable grace period before being closed. This handles race conditions where pages are
 *    briefly untracked during stream initialization or cleanup.
 *
 * 4. Minimum page preservation: We always keep at least one page open to prevent Chrome from exiting.
 *
 * 5. In-flight exemption: Pages an operation still holds (tracked in inFlightPageIds) are never considered stale. The registry records a stream's page only once
 *    setup completes, and a discovery page reaches the registry at no point at all, so without this a slow tune or a running walk would lose its own page.
 *
 * The safeguards are expressed as rules in browser/pageStaleness.ts, which decides from a snapshot what to close, track, forget, and unmark. This function is the
 * I/O shell around that decision: it reads Chrome's page list, applies the decision to the tracking collections, and performs the closes.
 */

/**
 * Cleans up browser pages that are not associated with active streams. This function runs periodically to catch any pages that were not properly closed during
 * stream termination.
 *
 * The cleanup uses a multi-stage filtering process:
 * 1. Only consider pages we created (in managedPageIds)
 * 2. Exclude pages associated with active streams, and pages an operation still holds in flight
 * 3. Apply a grace period before closing (to handle race conditions)
 * 4. Preserve at least one page to keep the browser alive
 * @param now - The interval clock's monotonic reading the sweep judges staleness against, so the staleness clocks this sweep starts and the ones it later reads
 * are stamped on one time source and a change of the system clock moves no page's grace.
 */
export async function cleanupStalePages(now: number): Promise<void> {

  // Guard against calling this when no ready browser is running.
  const browser = getBrowserInstance();

  if(!browser?.connected) {

    return;
  }

  try {

    const pages = await browser.pages();

    // If there's only one page or fewer, we must preserve it to keep the browser alive. Don't attempt cleanup.
    if(pages.length <= 1) {

      return;
    }

    // Build a set of page IDs for pages currently in use by active streams.
    const activePageIds = new Set<string>();

    for(const streamInfo of getAllStreams()) {

      if(streamInfo.page) {

        const pageId = getManagedPageId(streamInfo.page);

        if(pageId) {

          activePageIds.add(pageId);
        }
      }
    }

    // Project the browser's pages into the shape the decision core reads: the managed ids in the browser's own order, with undefined standing in for pages we
    // did not create, plus a lookup back to the Page objects so the ids it returns can be resolved to something closable.
    const idToPage = new Map<string, Page>();
    const pageIds: (string | undefined)[] = [];

    for(const page of pages) {

      const pageId = getManagedPageId(page);

      pageIds.push(pageId);

      if(pageId !== undefined) {

        idToPage.set(pageId, page);
      }
    }

    // The staleness judgment - clocks, exemptions, the dead-entry sweep, and the preserve-one budget - belongs to the pure core; this function only carries it out.
    const actions = evaluateStalePages({ activePageIds, gracePeriodMs: CONFIG.recovery.stalePageGracePeriod, inFlightPageIds, now, pageIds,
      staleFirstSeen: potentiallyStalePages });

    // Bring the tracking collections in line with the decision before any close runs, so a close that fails cannot leave the bookkeeping half-applied.
    for(const pageId of actions.forgetTrackedIds) {

      potentiallyStalePages.delete(pageId);
    }

    for(const pageId of actions.startTrackingIds) {

      potentiallyStalePages.set(pageId, now);
    }

    for(const pageId of actions.clearInFlightIds) {

      inFlightPageIds.delete(pageId);
    }

    let closedCount = 0;

    for(const pageId of actions.closeIds) {

      // Every id the core returns for closing came from the page list built above, so this resolves; the check is what narrows it to a Page.
      const page = idToPage.get(pageId);

      if(!page) {

        continue;
      }

      try {

        // Unregister the page before closing to prevent any race with re-registration.
        managedPageIds.delete(pageId);

        potentiallyStalePages.delete(pageId);

        // eslint-disable-next-line no-await-in-loop
        await page.close();

        closedCount++;
      } catch(_error) {

        // Page may have already been closed between our check and the close attempt. This is expected in race conditions.
      }
    }

    // Log only if we actually closed something, to avoid log spam from idle cleanup runs.
    if(closedCount > 0) {

      LOG.debug("browser:lifecycle", "Cleaned up %s stale page(s).", closedCount);
    }
  } catch(error) {

    // Cleanup failure is not critical - log it at debug level and let the next interval retry.
    LOG.debug("browser:lifecycle", "Stale page cleanup failed: %s.", formatError(error));
  }
}

/**
 * Arms the stale-page sweep's interval on the owner's registry: cleanupStalePages at the owner's clock's monotonic reading, every interval. Arming under the sweep's key
 * replaces an interval already armed there, so a re-arm leaves one sweep, on the new cadence from the moment it is armed.
 * @param sweep - The running stale-page owner.
 * @param interval - Milliseconds between sweeps.
 */
function armStalePageSweep(sweep: StalePageSweep, interval: number): void {

  sweep.timers.setInterval(STALE_PAGE_SWEEP_KEY, () => { void cleanupStalePages(sweep.clock.monotonic()); }, interval);
}

/**
 * Starts the periodic stale page cleanup. This should be called once during server startup, after the browser is initialized. The sweep runs indefinitely until
 * stopStalePageCleanup() is called (typically during graceful shutdown), and a saved interval re-arms it through applyStalePageCleanupChanges(). A second start
 * while one is running changes nothing.
 * @param clock - The clock the sweep's interval arms on and whose monotonic reading each sweep judges staleness against, so the cadence and the judgment share
 * one time source. Defaults to the system clock.
 */
export function startStalePageCleanup(clock: Clock = systemClock): void {

  if(stalePageSweep) {

    return;
  }

  const sweep: StalePageSweep = { clock, timers: new TimerRegistry({ clock }) };

  armStalePageSweep(sweep, CONFIG.recovery.stalePageCleanupInterval);

  stalePageSweep = sweep;
}

/**
 * Stops the periodic stale page cleanup. This should be called during graceful shutdown to prevent the sweep from running after we've started shutting down the
 * browser and streams. Disposing the registry drains the interval, and a stop with nothing running is a no-op.
 */
export function stopStalePageCleanup(): void {

  stalePageSweep?.timers.dispose();
  stalePageSweep = null;
}

/**
 * Re-arms the running stale-page sweep at a saved cleanup interval. The re-arm restarts the cadence from the save, so the next sweep runs one full interval after
 * it, and the grace period needs nothing here, because each sweep already reads it when it runs. The handler reads the running sweep and never creates one, so a
 * save before the boot's start or after the stop arms nothing, and a save can never resurrect a stopped sweep. The interval comes from the candidate, because
 * the reconcile commits CONFIG only after its handlers run. Re-arming cannot fail, so the handler refuses nothing.
 * @param _changes - The change to the cleanup interval; the candidate carries the interval, so the handler reads that instead.
 * @param next - The candidate running configuration.
 * @returns No rejections.
 */
export async function applyStalePageCleanupChanges(_changes: readonly ConfigChange[], next: Readonly<Config>): Promise<readonly ChangeRejection[]> {

  if(stalePageSweep) {

    const interval = next.recovery.stalePageCleanupInterval;

    armStalePageSweep(stalePageSweep, interval);
    LOG.debug("browser:lifecycle", "Stale page cleanup re-armed at %d ms.", interval);
  }

  return [];
}

// Module-load side effect: register the handler once per process, as every config-change handler registers, so it is in place before the first save can reach
// the reconcile.
registerConfigChangeHandler("recovery.stalePageCleanupInterval", applyStalePageCleanupChanges);

/* Browser restart functions. One routine performs the restart; what differs is the cause that reaches it.
 *
 * The maintenance cause is opportunistic and age-driven: the check runs on a 30-second interval and keeps one shared quiet reading, the moment the system last
 * became free of streams, which a tick reading a stream clears, so a restart never starts under a viewer. Once the browser exceeds BROWSER_MAX_AGE, the restart
 * runs at the first tick at which the latest of the moments its wait reads has stood BROWSER_RESTART_QUIET_PERIOD: the quiet reading, the moment the restart
 * fell due, and the moment it was last held off. The browser is then closed and immediately re-launched.
 *
 * The approval cause waits the same way. Chrome reads its saved-login approval from the profile at launch, so when the approval rule moves away from what the
 * running browser's launch seeded, the restart that brings the setting into effect waits for the same quiet period, and its final guard reads the rule again so
 * a setting moved back restarts nothing.
 *
 * The impairment cause is a repair rather than hygiene: a browser that can no longer start captures is unusable for new tunes no matter how young it is, so age and
 * the quiet period do not apply to it. It relaunches the moment nothing depends on the browser any more, which the mark itself, every stream end, the end of login
 * mode and the periodic tick each check for.
 */

/**
 * The registry facts a restart's idleness decision is made from. One shape, read by readRestartFacts and judged by isBrowserIdleForRestart, so the decision stays
 * a pure function of stated facts rather than of whatever each guard happened to read.
 */
interface RestartFacts {

  // Whether any registered stream holds its page, and so would lose it to a teardown.
  readonly establishedStreams: boolean;

  // How many pages an operation currently holds for its own duration, a tune mid-setup above all.
  readonly inFlightPages: number;

  // How many entries the registry holds, pending ones included.
  readonly streamCount: number;
}

/**
 * Decides whether the browser may be torn down for the given cause, from facts read at the call. Each cause asks a different question of the same registry, so
 * the decision is stated once here rather than spelled out at each guard.
 *
 * Maintenance and approval are opportunistic, so they wait for an empty registry outright and for no page held in flight: a pending entry is a tune in
 * progress, and replacing the browser under one would fail it for nothing better than a fresher instance, and a background page held in flight - a guide read,
 * a login check or an automatic login - is someone using Chrome as surely as a stream is. Impairment is a repair the tunes themselves are waiting on, so it asks
 * the narrower question of what a teardown would actually destroy - a stream established on this browser, whose entry holds its page, or a page an operation
 * still holds in flight. A tune refused a capture start holds neither while it waits for the relaunch, so the very pending entry that maintenance and approval
 * defer to is not a reason to leave an unusable browser in place. A tune that has acquired the browser but not yet opened its page falls outside every
 * dependency source for the same reason and deliberately so: it holds nothing a relaunch would destroy, neither a page nor a capture, and its own capture start
 * would meet the impaired browser in any case, so the relaunch may run under it.
 * @param cause - Why the restart wants to run.
 * @param facts - The registry facts read at the call.
 * @returns True when the browser may be torn down for this cause.
 */
export function isBrowserIdleForRestart(cause: BrowserRestartCause, facts: RestartFacts): boolean {

  switch(cause) {

    case "approval":
    case "maintenance": {

      return (facts.streamCount === 0) && (facts.inFlightPages === 0);
    }

    case "impairment": {

      return !facts.establishedStreams && (facts.inFlightPages === 0);
    }
  }
}

/**
 * Reads the registry facts the idleness decision is made from, at the moment of the call.
 * @returns The facts.
 */
function readRestartFacts(): RestartFacts {

  return { establishedStreams: hasEstablishedStreams(), inFlightPages: inFlightPageIds.size, streamCount: getStreamCount() };
}

/**
 * The moments a restart tick reads, each a monotonic instant on the restart owner's clock, kept by the owner from one tick to the next and written by each tick.
 */
export interface RestartMoments {

  // The moment a due restart fell due: the first tick past the skips that read it due since the published browser launched or since a tick read none due, and
  // null while none is due.
  dueSince: Nullable<number>;

  // The moment the restart was last held off: the first tick past the skips after a restart its final guard declined, a tick a login skipped at which the restart
  // would have run, or a tick that found the browser marked. Null until the first hold-off.
  heldOffAt: Nullable<number>;

  // The shared quiet reading: the first tick that read the stream registry empty since a tick last read an entry, and null while the last such tick read one.
  quietSince: Nullable<number>;
}

/**
 * The facts a restart tick is decided from: the moments the owner keeps, as the tick has written them, and the tick's own instant. One shape, read by the tick
 * and judged by decideBrowserRestart, so the decision is a pure function of stated facts in the way the idleness decision is.
 */
export interface RestartTickFacts extends RestartMoments {

  // The tick's monotonic instant, on the owner's clock.
  readonly at: number;
}

// What a restart tick's decision reads: run the restart, read the browser quiet with no restart to run, or wait.
export type RestartDecision = "quiet" | "restart" | "wait";

/**
 * The instant a due restart's wait started: the latest of the moments it waits from, or null while no restart is due or the system holds a stream.
 * @param moments - The moments the owner keeps.
 * @returns The instant the wait started, or null when no wait stands.
 */
function restartWaitStart({ dueSince, heldOffAt, quietSince }: RestartMoments): Nullable<number> {

  if((dueSince === null) || (quietSince === null)) {

    return null;
  }

  return Math.max(dueSince, quietSince, heldOffAt ?? dueSince);
}

/**
 * Decides a restart tick. A due restart runs once the latest of the moments its wait reads - the shared quiet reading, the moment it fell due and the moment it
 * was last held off - is at least BROWSER_RESTART_QUIET_PERIOD old, so a stream, a fresh cause or a hold-off each start the wait again. With no restart to
 * run, the browser reads quiet once the shared quiet reading alone is that old, and every other tick waits. A tick reading a stream holds no quiet reading, so it
 * always waits.
 * @param facts - The moments as the tick has written them, and the tick's instant.
 * @returns The tick's decision.
 */
export function decideBrowserRestart(facts: RestartTickFacts): RestartDecision {

  const waitStart = restartWaitStart(facts);

  if((waitStart !== null) && ((facts.at - waitStart) >= BROWSER_RESTART_QUIET_PERIOD)) {

    return "restart";
  }

  return ((facts.quietSince !== null) && ((facts.at - facts.quietSince) >= BROWSER_RESTART_QUIET_PERIOD)) ? "quiet" : "wait";
}

/**
 * Relaunches a browser that can no longer start captures, as soon as nothing depends on it. Every trigger routes here - the mark itself, each stream termination,
 * the end of login mode, and the periodic restart check as the backstop for a moment when the others could not act - so the decision lives in one place rather
 * than being re-derived by each. Idleness rather than age is the condition, because the mark makes the browser useless for new tunes immediately while its running
 * captures are still worth finishing, so the earliest safe moment is exactly the moment the last thing depending on this browser lets go of it.
 *
 * The returned promise settles once the relaunch has settled, for the caller that goes on to acquire the fresh browser; a trigger with nothing waiting on the
 * outcome voids it. An early return resolves at once, because there is nothing for such a caller to wait for, and with no adapter installed there is no browser
 * to relaunch, so it resolves at once as well.
 * @returns A promise settling once the relaunch has settled, or at once when no relaunch runs.
 */
export async function restartBrowserIfImpairedAndIdle(): Promise<void> {

  await installed?.restartIfImpairedAndIdle();
}

/**
 * Starts the periodic browser restart eligibility check. This should be called once during server startup, after the browser is initialized. The check runs
 * indefinitely until stopBrowserRestartChecking() is called (typically during graceful shutdown). A second start while one is running changes nothing. Each tick
 * checks through the installed adapter, and a tick with no adapter installed has no browser to check and does nothing.
 * @param clock - The clock the check's interval runs on, whose monotonic reading every moment the check keeps is taken on and the browser's age is measured on.
 *   Defaults to the system clock.
 */
export function startBrowserRestartChecking(clock: Clock = systemClock): void {

  if(restartOwner) {

    return;
  }

  const owner = createRestartOwner(clock);

  owner.timers.setInterval(RESTART_CHECK_KEY, () => { installed?.checkRestart(owner); }, BROWSER_RESTART_CHECK_INTERVAL);

  restartOwner = owner;
}

/**
 * Stops the periodic browser restart eligibility check. This should be called during graceful shutdown to prevent a restart from racing with server shutdown.
 * Disposing the registry drains the check, and dropping the owner drops the readings its ticks kept, so a later start reads afresh. A stop with nothing running
 * is a no-op.
 */
export function stopBrowserRestartChecking(): void {

  restartOwner?.timers.dispose();
  restartOwner = null;
}

/* Re-export the capture acquisition for the streaming module. The browser directory owns every conversation with the capture module - index.ts launches through
 * its launcher and tabCapture.ts acquires each recording through it - so no other layer needs to reach that module, and the streaming layer asks this module for
 * a capture the same way it asks it for a browser.
 */
export { acquireCaptureStream } from "./tabCapture.ts";
export type { CaptureStream, CaptureStreamOptions } from "./tabCapture.ts";
