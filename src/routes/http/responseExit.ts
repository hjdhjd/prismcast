/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.ts: The delay a restart or an upgrade response schedules before the exit sequence runs, for PrismCast.
 */

import type { Clock } from "homebridge-plugin-utils";
import { runExitSequence } from "../../exitSequence.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This module holds the one exit a route schedules once it has answered a request that ends the process: the settings surface's restart and the upgrade route
 * each call it rather than scheduling their own, so the flush delay is stated once. What it schedules is the exit sequence in exitSequence.ts, the same sequence
 * the signal handlers run, so a restart or an upgrade drains what a service stop drains and meets the same latch. Nothing it value-imports reaches a route
 * module or app.ts, so no module-initialization cycle can pass through it, and every consumer imports it directly rather than through a barrel.
 */

// How long the exit waits once scheduled, so the response that announced it reaches the client first. An immediate exit could truncate that response and leave
// the caller with no confirmation of what happened.
export const RESPONSE_FLUSH_DELAY_MS = 500;

/**
 * ResponseExitDeps is the boundary the scheduled exit acts through: the clock the flush delay runs on, and the exit sequence it runs once the delay has passed.
 * It is injected as a default parameter so a test drives the scheduled callback on a virtual clock with a recording sequence, while production wires the real
 * ones through defaultResponseExitDeps. This mirrors UpgradeDeps in upgrade.ts: a typed interface, a module-const default, and a defaulted parameter.
 */
export interface ResponseExitDeps {

  // The clock the flush delay runs on.
  readonly clock: Clock;

  // Runs the exit sequence, which logs the message it is handed as the exit begins and runs the relaunch step when it is asked to.
  readonly runExitSequence: (options: { message: string; relaunch?: boolean }) => Promise<void>;
}

// The production ports, exported so a test reads their wiring by identity, as upgrade.ts exports its own.
export const defaultResponseExitDeps: ResponseExitDeps = {

  clock: systemClock,
  runExitSequence
};

/**
 * Schedules the exit that follows a response announcing it. Once the flush delay has passed, the callback runs the exit sequence with the message and the
 * relaunch option it was handed, so the response reaches the client before the sequence begins, and the process ends the way a service stop ends it whatever
 * waits on the exit: a service manager to start it again, the Windows relaunch helper to start the service task again, or the Windows upgrade helper to take
 * the file locks npm must rename through.
 *
 * The sequence owns the latch, the log line and every step. A callback that comes due after another exit began, a second schedule or a signal-driven shutdown
 * among them, meets that latch inside the sequence and returns before logging, and a schedule that never comes due logs nothing, because the line is the
 * sequence's to log as the exit begins rather than the scheduler's to log when it schedules.
 * @param options - The exit's options.
 * @param options.message - The INFO line the sequence logs as the exit begins, a complete sentence saying why the process is exiting.
 * @param options.relaunch - Whether the sequence runs its relaunch step, which a restart asks for.
 * @param deps - The clock and the exit sequence the scheduled callback acts through; defaults to defaultResponseExitDeps, injectable so a test can drive the
 * scheduled callback.
 */
export function scheduleExitAfterResponse({ message, relaunch = false }: { message: string; relaunch?: boolean },
  deps: ResponseExitDeps = defaultResponseExitDeps): void {

  deps.clock.schedule(() => {

    void deps.runExitSequence({ message, relaunch });
  }, RESPONSE_FLUSH_DELAY_MS);
}
