/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.helpers.ts: Test-only factory for the recording rig a suite hands the exit sequence as its ports. Co-located with responseExit.ts, whose
 * ResponseExitDeps declares those ports. Consumed by the exit sequence's own suite and by the suites of the routes that schedule it, which pass the rig's deps
 * through so the message a route composes and the exit code the sequence ends with are read without a timer, a browser, or an exit. Excluded from the build
 * emit by the *.helpers.ts pattern in tsconfig.build.json.
 */
import type { ResponseExitDeps } from "./responseExit.ts";
import { TestClock } from "homebridge-plugin-utils/testing";

/**
 * What a row hands the exit sequence and reads back: the call log, the virtual clock, and the deps built over them.
 */
export interface ExitRig {

  // Each close and each exit in the order they ran, an exit recorded with its code. A row may push entries of its own, such as a mocked log line, to read them
  // in the same order.
  readonly calls: string[];

  // The virtual clock the flush delay runs on.
  readonly clock: TestClock;

  // The deps the row passes to the sequence.
  readonly deps: ResponseExitDeps;
}

/**
 * Builds a fresh clock and a browser close and an exit that write one call log, the close finishing cleanly or failing as the row asks, so a row reads the order
 * of the close and the exit as well as each one's presence. The close's finish is injectable because a close that finishes in the tick it starts cannot tell an
 * exit that waits for the close to finish from one that waits only for it to start...a row that holds the close open on a promise of its own reads the moment
 * between the two.
 * @param options - The rig's options.
 * @param options.close - The promise a clean close returns once it has recorded itself, so the row decides when the close finishes; absent, a clean close
 * finishes at once.
 * @param options.closeFails - Whether the close fails once it has recorded itself, so the sequence takes its failed-close path.
 * @returns The rig a row drives the sequence through.
 */
export function makeExitRig({ close, closeFails }: { close?: Promise<void>; closeFails: boolean }): ExitRig {

  const calls: string[] = [];
  const clock = new TestClock();

  return {

    calls,
    clock,
    deps: {

      clock,
      closeBrowser: async (): Promise<void> => {

        calls.push("close");

        if(closeFails) {

          throw new Error("The browser failed to close.");
        }

        return close;
      },
      exit: (code: number): void => {

        calls.push("exit " + String(code));
      },

      // A fresh latch per rig is what keeps rows apart: a row that runs its exit arms its own latch, never the next row's or production's.
      latch: { armed: false }
    }
  };
}
