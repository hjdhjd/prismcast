/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.ts: The process exit a restart or an upgrade response schedules, and the exit latch it shares with the signal-driven shutdown, for PrismCast.
 */
import type { Clock } from "homebridge-plugin-utils";
import { LOG } from "../utils/index.ts";
import { closeBrowser } from "../browser/index.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This module holds the one exit sequence a route schedules once it has answered a request that ends the process: the settings surface's restart and the
 * upgrade route each call it rather than scheduling their own, so the flush delay, the browser close and the exit codes are stated once. It also holds the
 * process's one exit latch, which the scheduled callback and the signal-driven shutdown in app.ts each read through beginExit(), so whichever exit begins first owns
 * the browser's close and every later one returns. Nothing it value-imports reaches a route module or app.ts, so no module-initialization cycle can pass through
 * it, and every consumer imports it directly rather than through a barrel.
 */

// How long the exit waits once scheduled, so the response that announced it reaches the client first. An immediate exit could truncate that response and leave
// the caller with no confirmation of what happened.
export const RESPONSE_FLUSH_DELAY_MS = 500;

/**
 * ExitLatch records that an exit which closes the browser has begun. Whichever exit begins first arms it through beginExit(): a scheduled callback arms the latch its
 * ports carry, and the signal-driven shutdown arms the module's own, the one the default ports carry. Nothing clears it, because the process it guards ends with the
 * exit the first one runs, a failed close included...a service manager's restart or an upgrade's relaunch is a new process with a latch of its own, and nothing
 * inside this one, a browser relaunch or a reconnect among them, can cancel an exit already under way.
 */
export interface ExitLatch {

  // Whether an exit that closes the browser has begun.
  armed: boolean;
}

// The process's one exit latch, which lives as long as the process does. Every exit that closes the browser reads it through beginExit(), the scheduled exit on the
// default ports and the signal-driven shutdown in app.ts alike, so whichever begins first owns the close.
const processExitLatch: ExitLatch = { armed: false };

/**
 * Begins an exit that closes the browser, unless one has already begun. This is the latch's one mutation: the first caller arms the latch and owns the exit, and a
 * later caller, a scheduled callback and the signal-driven shutdown alike, is refused and returns without closing the browser or exiting, because the exit already
 * under way ends the process.
 * @param latch - The latch to read and arm; defaults to the process's one latch, which the default ports and the shutdown share, and a test hands a fresh one.
 * @returns True when this call armed the latch and owns the exit, and false when an exit had already begun.
 */
export function beginExit(latch: ExitLatch = processExitLatch): boolean {

  if(latch.armed) {

    return false;
  }

  latch.armed = true;

  return true;
}

/**
 * ResponseExitDeps is the boundary the exit sequence acts through: the clock the flush delay runs on, the browser close, the process exit, and the latch that lets
 * only the first exit to begin close the browser. It is injected as a default parameter so a test drives the scheduled callback on a virtual clock with recording
 * stand-ins and a latch of its own, while production wires the real ones through defaultResponseExitDeps. This mirrors UpgradeDeps in upgrade.ts: a typed
 * interface, a module-const default, and a defaulted parameter.
 */
export interface ResponseExitDeps {

  // The clock the flush delay runs on.
  readonly clock: Clock;

  // Closes the browser and every page it holds.
  readonly closeBrowser: () => Promise<void>;

  // Ends the process with the given exit code.
  readonly exit: (code: number) => void;

  // Marks the exit begun, so only the first exit to begin runs its close.
  readonly latch: ExitLatch;
}

const defaultResponseExitDeps: ResponseExitDeps = {

  clock: systemClock,
  closeBrowser,
  exit: (code: number): void => {

    process.exit(code);
  },

  // The process's one latch, so an exit a route schedules on the default ports and the signal-driven shutdown each find the exit the other began.
  latch: processExitLatch
};

/**
 * Schedules the process exit that follows a response announcing it. Once the flush delay has passed, the browser closes first, so the exit leaves no orphan Chrome
 * process behind, and the process exits whether or not that close succeeds, because whatever ends PrismCast this way has something waiting on the exit: a service
 * manager to start it again, or the Windows upgrade helper to take the file locks npm must rename through. The exit code tells a clean close (0) from a failed one
 * (1) for anyone reading the service logs.
 *
 * The sequence runs once per latch. The first exit to begin arms the ports' latch and owns the exit, and a later callback, whether it comes due while that close is
 * under way or after the exit, returns without logging, closing or exiting, because the first already announced the exit and whatever waits on it is already
 * served. On the default ports the latch is the one the signal-driven shutdown reads too, so a callback that comes due after a shutdown began returns the same way
 * and leaves the close and the exit to that shutdown. A second run would start a second close beside the first, and whichever exit came first would end the
 * process under the other close.
 * @param options - The exit's options.
 * @param options.message - The INFO line logged as the exit begins, a complete sentence saying why the process is exiting.
 * @param deps - The clock, browser close, process exit, and latch the sequence acts through; defaults to defaultResponseExitDeps, injectable so a test can drive
 * the scheduled callback.
 */
export function scheduleExitAfterResponse({ message }: { message: string }, deps: ResponseExitDeps = defaultResponseExitDeps): void {

  deps.clock.schedule(() => {

    if(!beginExit(deps.latch)) {

      return;
    }

    LOG.info(message);

    void deps.closeBrowser().then(() => { deps.exit(0); }).catch(() => { deps.exit(1); });
  }, RESPONSE_FLUSH_DELAY_MS);
}
