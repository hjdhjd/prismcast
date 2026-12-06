/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clock.helpers.ts: A row's test clock and the settle it awaits a provider through. Exposes rowClock, which answers a TestClock seeded at an ordinary time of
 * day and a settle that steps that clock from deadline to deadline until a promise settles, for a row that hands a provider's entry and its page doubles a
 * clock of their own and awaits a tune or a walk whose waits run on it.
 */

import { TestClock, advanceUntil } from "homebridge-plugin-utils/testing";

// The wall reading a row's clock starts at, an ordinary time of day.
const ROW_CLOCK_START_MS = Date.UTC(2026, 0, 1);

// How many of the clock's deadlines a settle steps through before it fails: past what the longest row meets, a walk held to its budget.
const ROW_CLOCK_STEPS = 2000;

/**
 * A row's clock and the settle it awaits the provider through.
 */
export interface RowClock {

  // The clock the row hands the provider's entry and its page doubles, on which every wait, poll, pause and load the provider starts runs.
  readonly clock: TestClock;

  // Steps the clock from deadline to deadline until the promise settles, at most the steps given, and answers it, a rejection passing through unchanged. A
  // settle handed zero steps reads the promise settled with no time passing.
  readonly settle: <T>(promise: Promise<T>, steps?: number) => Promise<T>;
}

/**
 * Builds a row's clock, seeded at an ordinary time of day, and the settle the row awaits each provider call through.
 * @returns The clock and its settle.
 */
export function rowClock(): RowClock {

  const clock = new TestClock(ROW_CLOCK_START_MS);

  const settle = async <T>(promise: Promise<T>, steps = ROW_CLOCK_STEPS): Promise<T> => {

    let settled = false;

    void promise.then(() => { settled = true; }, () => { settled = true; });

    await advanceUntil(clock, () => settled, { description: "the provider to answer", steps });

    return promise;
  };

  return { clock, settle };
}
