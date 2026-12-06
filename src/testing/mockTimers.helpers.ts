/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * mockTimers.helpers.ts: Settles production code that sleeps on the system clock under the runner's mock timers. Exposes settleOnMockTimers, which moves the
 * mocked clock in small steps until a promise settles, for code with no clock injection point that sleeps more than once before it answers, and mockPagePauses,
 * which puts one row's page pauses on those timers from a fixed instant and answers the settle the row awaits each call through.
 */

import type { MockTimers, TestContext } from "node:test";
import { flushMicrotasks } from "./fn.helpers.ts";

/* The default step is short enough to keep the mocked clock within one step of where the code's own sleeps put it, so a bound armed around a held call comes
 * due no sooner than it would in production. The default cap, at the default step, allows more mocked time than any pause a unit row waits out and no more than
 * the shortest bound a flow under the helper arms. A navigation bound at its default runs exactly as long as the cap, and the evaluate bound each page call
 * arms, the one withEvaluateBound in src/utils/evaluate.ts sets, runs longer, so a flow that never settles fails at the cap's last step, on the cap's sentence
 * or on that navigation bound, rather than on a longer bound production never reaches.
 */
const DEFAULT_MAX_STEPS = 100;
const DEFAULT_STEP_MS = 100;

/* Page pauses sleep on setTimeout, and mockPagePauses mocks Date beside it, so a wall reading the code under test takes moves with its pauses. The mocked clock
 * starts at this fixed instant rather than at the mock's default of the Unix epoch, so a time the code under test reads is an ordinary one.
 */
const PAUSE_CLOCK_START_MS = Date.UTC(2026, 0, 1);

/**
 * How settleOnMockTimers moves the runner's mock timers.
 */
export interface SettleOnMockTimersOptions {

  // The most steps taken before the settle fails. Each step yields only to microtasks, so the runner's own timeout, a real timer, cannot fire while the steps
  // run, and this cap is what ends a flow that never settles.
  readonly maxSteps?: number;

  // How far one step moves the mocked clock, in milliseconds.
  readonly stepMs?: number;

  // The test's mock timers, enabled before the promise was made for every timer API the code under test sleeps on or reads elapsed time from.
  readonly timers: Pick<MockTimers, "tick">;
}

/**
 * Settles a promise whose code sleeps on the runner's mock timers. Until the promise settles, each step flushes microtasks, so the code runs up to its next
 * sleep, and then moves the mocked clock one step, which fires the sleeps that step brings due. The clock never runs every pending timer at once and never moves
 * far ahead, because code that arms a bound around a call the test holds open would see that bound fire, which it never does in production while the call is
 * answered in time.
 * @param promise - The promise to settle, made after the mock timers were enabled.
 * @param options - The test's mock timers, the step and the cap.
 * @returns The promise's value, its rejection passing through unchanged.
 * @throws An error naming the cap when the promise has not settled after that many steps.
 */
export async function settleOnMockTimers<T>(promise: Promise<T>, options: SettleOnMockTimersOptions): Promise<T> {

  const { maxSteps = DEFAULT_MAX_STEPS, stepMs = DEFAULT_STEP_MS, timers } = options;

  // The settlement is recorded on a branch of its own, so the promise's outcome reaches the caller unchanged through the return below, and a rejection landing
  // between steps is never reported as unhandled.
  const outcome = { settled: false };

  void promise.then(() => { outcome.settled = true; }, () => { outcome.settled = true; });

  for(let step = 0; ; step++) {

    // Sequential by definition: the code under test has to run up to its next sleep before the clock moves again.
    // eslint-disable-next-line no-await-in-loop
    await flushMicrotasks();

    if(outcome.settled) {

      return promise;
    }

    if(step === maxSteps) {

      throw new Error("The promise did not settle within " + String(maxSteps) + " steps of " + String(stepMs) + " ms on the mock timers.");
    }

    timers.tick(stepMs);
  }
}

/**
 * The settle a row awaits each call through once mockPagePauses has put its page pauses on the runner's mock timers.
 */
export type PauseSettle = <T>(promise: Promise<T>) => Promise<T>;

/**
 * Puts a row's page pauses on the runner's mock timers, from a fixed instant: the mock moves the row's sleeps and its wall readings, and never the monotonic
 * reading, so a row whose subject measures a window on the monotonic clock runs on the library's test clock instead. The mock is the row's own, enabled on
 * its test context rather than for a whole file, so a row that never calls this keeps the real timers, a bound it arms among them.
 * @param t - The row's test context, whose mock timers are restored when the row ends.
 * @returns The settle the row awaits each call through, which moves the mocked clock through settleOnMockTimers until the call settles.
 */
export function mockPagePauses(t: TestContext): PauseSettle {

  t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: PAUSE_CLOCK_START_MS });

  return async <T>(promise: Promise<T>): Promise<T> => settleOnMockTimers(promise, { timers: t.mock.timers });
}
