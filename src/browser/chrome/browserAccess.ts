/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserAccess.ts: The installed browser adapter and the accessors every other module reads the browser through.
 */

import type { Browser, Page } from "puppeteer-core";
import type { BrowserPurpose, CaptureImpairment } from "./browserSupervisor.ts";
import type { BrowserAdapter } from "./browserAdapter.ts";
import type { Nullable } from "../../types/index.ts";
import type { RestartOwner } from "./browserRestart.ts";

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
 * as module state here, and ensureDataDirectory() there creates the data directory at startup.
 */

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

/**
 * Closes the browser and cleans up resources during full server shutdown. After this call the supervisor reports absent and any subsequent stream request launches
 * a fresh browser. It retires the current instance from the lifecycle (so an in-flight launch is superseded and the metadata is cleared), then delegates the actual
 * Chrome teardown to the adapter's teardown primitive. The exit sequence sets the graceful-shutdown flag before it calls this close, so the adapter's disconnect
 * handler, if it runs for any reason, stays quiet. With no adapter installed there is nothing to close, and it returns.
 */
export async function closeBrowser(): Promise<void> {

  await installed?.close();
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
 * Runs one tick of the periodic restart check on the installed adapter for a restart owner. The check's interval calls it each tick, and with no adapter
 * installed there is no browser to check, so the tick does nothing.
 * @param owner - The restart owner whose readings the tick reads and writes.
 */
export function runBrowserRestartCheck(owner: RestartOwner): void {

  installed?.checkRestart(owner);
}
