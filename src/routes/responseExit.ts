/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.ts: The process exit a restart or an upgrade response schedules, for the PrismCast HTTP routes.
 */
import type { Clock } from "homebridge-plugin-utils";
import { LOG } from "../utils/index.ts";
import { closeBrowser } from "../browser/index.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This module holds the one exit sequence a route schedules once it has answered a request that ends the process: the settings surface's restart and the
 * upgrade route each call it rather than scheduling their own, so the flush delay, the browser close and the exit codes are stated once. Nothing it value-imports
 * reaches a route module, so no module-initialization cycle can pass through it, and every consumer imports it directly rather than through a barrel.
 */

// How long the exit waits once scheduled, so the response that announced it reaches the client first. An immediate exit could truncate that response and leave
// the caller with no confirmation of what happened.
export const RESPONSE_FLUSH_DELAY_MS = 500;

/**
 * ResponseExitDeps is the boundary the exit sequence acts through: the clock the flush delay runs on, the browser close, and the process exit. It is injected as a
 * default parameter so a test drives the scheduled callback on a virtual clock with recording stand-ins, while production wires the real ones through
 * defaultResponseExitDeps. This mirrors UpgradeDeps in upgrade.ts: a typed interface, a module-const default, and a defaulted parameter.
 */
export interface ResponseExitDeps {

  // The clock the flush delay runs on.
  readonly clock: Clock;

  // Closes the browser and every page it holds.
  readonly closeBrowser: () => Promise<void>;

  // Ends the process with the given exit code.
  readonly exit: (code: number) => void;
}

const defaultResponseExitDeps: ResponseExitDeps = {

  clock: systemClock,
  closeBrowser,
  exit: (code: number): void => {

    process.exit(code);
  }
};

/**
 * Schedules the process exit that follows a response announcing it. Once the flush delay has passed, the browser closes first, so the exit leaves no orphan Chrome
 * process behind, and the process exits whether or not that close succeeds, because whatever ends PrismCast this way has something waiting on the exit: a service
 * manager to start it again, or the Windows upgrade helper to take the file locks npm must rename through. The exit code tells a clean close (0) from a failed one
 * (1) for anyone reading the service logs.
 * @param options - The exit's options.
 * @param options.message - The INFO line logged as the exit begins, a complete sentence saying why the process is exiting.
 * @param deps - The clock, browser close, and process exit the sequence acts through; defaults to defaultResponseExitDeps, injectable so a test can drive the
 * scheduled callback.
 */
export function scheduleExitAfterResponse({ message }: { message: string }, deps: ResponseExitDeps = defaultResponseExitDeps): void {

  deps.clock.schedule(() => {

    LOG.info(message);

    void deps.closeBrowser().then(() => { deps.exit(0); }).catch(() => { deps.exit(1); });
  }, RESPONSE_FLUSH_DELAY_MS);
}
