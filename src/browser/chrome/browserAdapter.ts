/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserAdapter.ts: Browser lifecycle management for PrismCast.
 */

import { BROWSER_MAX_AGE, BROWSER_RESTART_QUIET_PERIOD, decideBrowserRestart, isBrowserIdleForRestart, readRestartFacts, restartWaitStart } from "./browserRestart.ts";
import type { Browser, LaunchOptions, Page } from "puppeteer-core";
import type { BrowserLifecycle, BrowserPurpose, CaptureImpairment } from "./browserSupervisor.ts";
import type { BrowserRestartCause, RestartOwner } from "./browserRestart.ts";
import type { CaptureBrowser, CaptureExtension, LaunchPort } from "../../capture/index.ts";
import { KILL_WAIT_MS, TERM_WAIT_MS, terminateChromeInstance } from "./chromeProcesses.ts";
import { LOG, formatError, formatErrorChain, formatProseDuration, isGracefulShutdown, setChromeUserAgent, startTimer, tellObserver, timeoutSignal, withDisposingBound,
  withEvaluateBound } from "../../utils/index.ts";
import { clearChannelSelectionCaches, needsSavedLoginApproval } from "../tuning/channelSelection.ts";
import { clearLoginState, isLoginOnScreen, setLoginDeps } from "../window/loginMode.ts";
import { createSharedWindow, noteSharedWindow, syncWindowVisibility } from "../window/sharedWindow.ts";
import { detectBrowserCapabilities, formatGpuSuffix } from "./hardwareDetection.ts";
import { getAllStreams, getStreamCount } from "../../streaming/registry.ts";
import { getBrowserInstance, noteBrowserCaptureImpaired, restartBrowserIfImpairedAndIdle } from "./browserAccess.ts";
import { getGpuCapabilities, noteChromeVersion } from "./gpuCapabilities.ts";
import { openLoginPage, prepareLoginPage } from "../window/loginTab.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { EvaluateOptions } from "../../utils/index.ts";
import { GRACEFUL_CLOSE_BOUND_MS } from "./gracefulClose.ts";
import type { LaunchGovernorPolicy } from "./launchGovernor.ts";
import type { Nullable } from "../../types/index.ts";
import { buildLaunchOptions } from "./launchOptions.ts";
import { clearPageTracking } from "../window/managedPages.ts";
import { createBrowserSupervisor } from "./browserSupervisor.ts";
import { emitCurrentSystemStatus } from "../../streaming/systemStatus.ts";
import { getChromeDataDir } from "../../config/paths.ts";
import { installStrayOpenTabReaper } from "../window/tabs.ts";
import { launch } from "puppeteer-core";
import { launchWithCaptureExtension } from "../../capture/index.ts";
import { seedProfilePreferences } from "./profileSeed.ts";
import { systemClock } from "homebridge-plugin-utils";

/* The browser relaunch governor's escalating cooldown ladder: 5 minutes, then 15, then 60. This is the escalation SHAPE - a design constant - rather than an
 * operational tolerance, so it stays in code while the scalar tolerances (failure threshold, window, health hold) are operator-tunable via CONFIG.recovery. Each
 * successive trip cools down for the next-longer rung; the final rung is the ceiling.
 */
const RELAUNCH_COOLDOWN_LADDER_MS: readonly number[] = [ 5 * 60 * 1000, 15 * 60 * 1000, 60 * 60 * 1000 ];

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

// Inject login's dependency set: the browser accessor, the login tab's open, the page preparer, the window sync and the idle relaunch of a marked browser. The
// shared window imports loginMode.ts and the login tab's module imports the shared window, so login takes the window sync, the open and the preparer through a
// setter rather than importing them, the setter/getter pattern of setChromeUserAgent in chromeFetch.ts, and the accessor and the idle relaunch travel in the same
// set. The call stands here because production always loads this module, while no other production file imports the login tab's open or its preparer, so a call
// placed beside them would never run. Each is an imported function declaration, initialized before this module's body runs. No clock is supplied, so login runs
// on the system clock the port defaults to.
setLoginDeps({ getBrowserInstance, openLoginPage, prepareLoginPage, restartBrowserIfImpairedAndIdle, syncWindowVisibility });

/* These functions handle the Chrome browser lifecycle: startup, cleanup, and instance management. The browser is a shared resource used by all streaming sessions,
 * so careful lifecycle management is essential for reliability. Key considerations:
 *
 * - Single browser instance: We use one Chrome process for all streams to minimize resource overhead. Each stream gets its own tab (page) within that browser.
 *
 * - Profile locking: Chrome locks its user data directory while running. If a previous instance crashed without releasing the lock, it is killed before a new browser
 *   launches (killStaleChrome in chromeProcesses.ts, which app.ts runs at startup).
 *
 * - Crash recovery: The browser can crash or disconnect unexpectedly. When this happens, we clean up all active streams (they cannot continue without a browser)
 *   and reset state so the next stream request will launch a fresh browser.
 *
 * - Extension initialization: The capture extension needs time after browser launch to connect to PrismCast. We wait for its handshake before attempting to
 *   capture streams.
 */

/* The browser adapter: the lifecycle core of the shared Chrome as one object, built from stated ports. Its Chrome-facing ports are the mechanics of starting,
 * probing and ending one Chrome on this machine, which this module exports as defaultBrowserAdapterPorts; its cross-layer ports are the collaborators from the
 * layers above this one - the capture probe, the capture re-check, the stream terminator, the ready observer, the capture-restored observer, the quiet
 * observer and the version observer - which the composition root hands in, so the browser layer imports none of them and the dependency runs one way. app.ts
 * builds the one production instance and installs it before the warm-up launch, and the exported functions of browserAccess.ts reach it through that installed
 * instance. A suite builds an adapter over recording ports and drives a launch, a restart or a close without a Chrome.
 *
 * The supervisor, the launch sequence, the restart chain, the disconnect and close paths and the instance metadata live inside the adapter. Page tracking, the
 * window sync, the user agent and the shutdown flag are process-wide, so each stays module state in a module of its own that the adapter reaches, and the
 * restart owner the check keeps is handed to each restart tick.
 */

/**
 * The browser adapter's surface: each member is the lifecycle operation one of browserAccess.ts's exported functions reaches through the installed instance.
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
   * the authoritative "can this browser actually capture?" predicate every launch runs. It lives in streaming/setup/captureProbe.ts, which owns the probe
   * policy, beside the capture lock in streaming/setup/captureTurn.ts. It takes the instance as a parameter rather than acquiring one, because it runs inside the launch
   * in flight, and an acquire would join that launch and deadlock.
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

  /* The mid-life re-check of a marked browser: one capture probe run through the verdict slot in streaming/setup/captureProbe.ts, which clears the mark itself when the
   * probe captures, so the clear reaches the supervisor from the slot rather than from here. It is a port for the reason captureProbe is one:
   * streaming/setup/captureProbe.ts value-imports this module, so an import of the slot here would close a cycle, and the composition root hands it in beside the probe.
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
 * reaches the process-wide state - page tracking, the window sync and the shutdown flag - directly, through the modules that hold it.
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
  const browserSupervisor = createBrowserSupervisor({ close: closeInstance, isShuttingDown: (): boolean => isGracefulShutdown(), launch: launchReadyBrowser,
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
    if(clearLoginState() && !isGracefulShutdown()) {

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
    if(!isGracefulShutdown()) {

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
    if(!isGracefulShutdown()) {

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

    if(isGracefulShutdown()) {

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

    if(isGracefulShutdown() || isLoginOnScreen() || approvalSettled || !isBrowserIdleForRestart(cause, readRestartFacts()) || !browser?.connected ||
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
      if(isGracefulShutdown()) {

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

/* The production Chrome-facing ports: puppeteer-core's launch through the capture module's launcher, the browser layer's own seed, window, detection and
 * teardown mechanics, the system clock, and the relaunch policy read from live configuration. The composition root spreads them into the adapter's ports beside the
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
