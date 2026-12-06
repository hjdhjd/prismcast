/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.helpers.ts: Test-only factory for the recording rig a suite hands the scheduled exit as its ports. Co-located with responseExit.ts, whose
 * ResponseExitDeps declares those ports. Consumed by the scheduled exit's own suite and by the suites of the routes that schedule it, which pass the rig's deps
 * through so the message a route composes is read from the sequence call it reaches, without a timer, a browser, or an exit. Excluded from the build emit by the
 * *.helpers.ts pattern in tsconfig.build.json.
 */

import type { ResponseExitDeps } from "./responseExit.ts";
import { TestClock } from "homebridge-plugin-utils/testing";

/**
 * What a row hands the scheduled exit and reads back: the call log, the virtual clock, and the deps built over them.
 */
export interface ExitRig {

  // Each run of the exit sequence in the order they ran, recorded with the message it was handed. A row may push entries of its own, such as a mocked log line,
  // to read them in the same order.
  readonly calls: string[];

  // The virtual clock the flush delay runs on.
  readonly clock: TestClock;

  // The deps the row passes to the scheduled exit.
  readonly deps: ResponseExitDeps;

  // The relaunch option each run of the exit sequence was handed, in the order they ran, recorded apart from the call log so the call log's strings read the
  // same whatever the option.
  readonly relaunches: (boolean | undefined)[];
}

/**
 * Builds a fresh clock and an exit sequence that only writes its message to one call log and its relaunch option to another, so a row reads when the sequence
 * runs, how often, with what message and whether it was asked to relaunch, with no step of the real sequence running. The sequence's own latch, steps and exit
 * are read in the exit sequence's suite.
 * @returns The rig a row drives the scheduled exit through.
 */
export function makeExitRig(): ExitRig {

  const calls: string[] = [];
  const clock = new TestClock();
  const relaunches: (boolean | undefined)[] = [];

  return {

    calls,
    clock,
    deps: {

      clock,
      runExitSequence: async ({ message, relaunch }: { message: string; relaunch?: boolean }): Promise<void> => {

        calls.push("sequence " + message);
        relaunches.push(relaunch);
      }
    },
    relaunches
  };
}
