/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * startUps.ts: The one runner of a page's start-ups, which each entry hands its start-ups in the order they run.
 */

/* Each start-up runs inside its own try, its error handed to reportError, so one that throws is reported as the browser reports an uncaught error and every
 * start-up after it still runs, as every script tag of a page fails alone. The runner hands each start-up the page's signal, which owns every listener a start-up
 * adds on a target that lives as long as the page.
 */

/**
 * A page feature's start-up, handed the page's signal.
 */
export type StartUp = (signal: AbortSignal) => void;

/**
 * Runs a page's start-ups in order, each handed the page's signal and each failing alone.
 * @param startUps - The start-ups, in the order they run.
 * @param signal - The page's signal.
 */
export function runStartUps(startUps: readonly StartUp[], signal: AbortSignal): void {

  for(const startUp of startUps) {

    try {

      startUp(signal);
    } catch(error) {

      reportError(error);
    }
  }
}
