/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * chromeProcesses.ts: Chrome's processes on PrismCast's profile: the stale-Chrome sweep, the profile's lock files and the teardown that ends one instance.
 */

import { LOG, boundedWait, formatError, formatProseDuration, isProcessRunning, listProcesses } from "../../utils/index.ts";
import type { Browser } from "puppeteer-core";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import type { ProcessInfo } from "../../utils/index.ts";
import { closeChromeGracefully } from "./gracefulClose.ts";
import fs from "node:fs";
import { getChromeDataDir } from "../../config/paths.ts";
import path from "node:path";
import { systemClock } from "homebridge-plugin-utils";

/* How long Chrome is given to exit after SIGTERM, and then after SIGKILL. The teardown shares this pair with the stale-Chrome sweep, so the escalation behaves
 * identically wherever it runs: it is the teardown's fallback once Chrome's own close (gracefulClose.ts) has not ended it, and the whole of the sweep's
 * escalation, since the sweep holds no DevTools connection to close over. On macOS and Linux, SIGTERM ahead of SIGKILL lets Chrome commit its preferences and
 * record its session as ended rather than crashed, and Chrome then ends at once, without the cookie store's final commit. On Windows, SIGTERM is as abrupt as
 * SIGKILL, so Chrome's own close is the only clean stop there. The SIGTERM window is generous because containerized environments with software rendering and
 * shared CPU may need all of it.
 */
export const TERM_WAIT_MS = 5000;

export const KILL_WAIT_MS = 2000;

/**
 * Synchronous sleep using Atomics.wait(). This is a cross-platform replacement for execSync("sleep N") that works on all platforms without shelling out.
 * Required because killStaleChrome() runs in the synchronous process.on("exit") handler where async operations are not available.
 * @param ms - Duration to sleep in milliseconds.
 */
function syncSleep(ms: number): void {

  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

/**
 * Sends SIGKILL to a Chrome main's process group, the SIGKILL rung of the sweep and of the teardown alike. Puppeteer launches Chrome as the leader of its own
 * process group, and a negative pid addresses only that group, never PrismCast's own. A SIGKILL ends the main before it can end its helpers, so the rung signals
 * the group and ends them with it, where SIGTERM goes to the main alone, which then ends its helpers itself. A group signal that throws, as one to a pid that
 * leads no group does, falls back to the main alone, as does every SIGKILL on Windows, where a negative pid addresses no group.
 * @param pid - The Chrome main's process ID, which is its process group's ID.
 * @param killMain - Sends SIGKILL to the main alone.
 */
function killChromeGroup(pid: number, killMain: () => void): void {

  if(process.platform !== "win32") {

    try {

      process.kill(-pid, "SIGKILL");

      return;
    } catch {

      // The group could not be signalled, so the main alone is, below.
    }
  }

  killMain();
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
 * as abrupt as SIGKILL. If Chrome does not exit within the SIGTERM wait, SIGKILL is sent to its process group as a fallback, ending the helpers with the main.
 * The order matters most from the process exit handler, where Chrome may still be running normally (e.g., after a capture probe timeout).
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

        // SIGTERM didn't work. Escalate to SIGKILL on Chrome's process group, so the helpers end with the main. Orphaned Chrome processes (from a crashed parent
        // or previous container) may not respond to SIGTERM.
        LOG.debug("browser:lifecycle", "Chrome did not exit after SIGTERM. Escalating to SIGKILL.");

        try {

          killChromeGroup(pid, () => process.kill(pid, "SIGKILL"));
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
 * SIGTERM to the main, and then SIGKILL to Chrome's process group, each with a bounded wait. A Chrome that has already exited costs no wait at all. Chrome's exit
 * is detected through Puppeteer's ChildProcess handle and its `exit` event, rather than through Puppeteer's own close or disconnect, or a poll:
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
export async function terminateChromeInstance(browser: Browser, clock: Clock): Promise<void> {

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

        // SIGTERM didn't work within the bound. Escalate to SIGKILL on Chrome's process group, so the helpers end with the main. A wedged or hung Chrome can fail
        // to exit on SIGTERM within the bound.
        LOG.debug("browser:lifecycle", "Chrome did not exit after SIGTERM. Escalating to SIGKILL.");

        killChromeGroup(chromeProcess.pid, () => chromeProcess.kill("SIGKILL"));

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
