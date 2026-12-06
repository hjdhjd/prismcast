/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.test.ts: Unit tests for scheduleExitAfterResponse, the delay a restart or an upgrade response schedules before the exit sequence runs. Every
 * scheduling row drives the scheduled callback on the recording rig from responseExit.helpers.ts, a TestClock with an exit sequence that only records its
 * message and its relaunch option, so no row runs a real step, exits the runner or arms production's latch, and each reads the sequence calls on the rig's
 * call log: nothing before the flush delay and nothing logged at schedule time, one sequence call with the message at the delay, and one sequence call for
 * each schedule, whether a second comes due beside the first or after it. The relaunch row reads the option each schedule was handed reaching its sequence
 * call, and false for a schedule handed none, from the rig's relaunches. The default ports are read by identity against the system clock and the exit
 * sequence, the wiring that makes a restart or an upgrade exit run the sequence. The latch that refuses a second exit is the sequence's own, and its rows live
 * in the exit sequence's suite.
 */

import { defaultResponseExitDeps, scheduleExitAfterResponse } from "./responseExit.ts";
import { describe, test } from "node:test";
import { drainClock, settle } from "homebridge-plugin-utils/testing";
import { LOG } from "../../utils/index.ts";
import assert from "node:assert/strict";
import { makeExitRig } from "./responseExit.helpers.ts";
import { runExitSequence } from "../../exitSequence.ts";
import { systemClock } from "homebridge-plugin-utils";

describe("scheduleExitAfterResponse", () => {

  test("one millisecond short of the flush delay, the sequence has not run, and nothing is logged", async (t) => {

    const { calls, clock, deps } = makeExitRig();
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(499);
    await settle();

    assert.deepEqual(calls, [], "nothing runs before the delay");
    assert.equal(info.mock.callCount(), 0, "nothing is logged at schedule time or before the delay");
    assert.deepEqual(clock.requested, [500], "the scheduler asks for one wait of the flush delay");
    assert.equal(clock.pending, 1, "the timer is still pending");
  });

  test("at the flush delay the callback runs the exit sequence once with the message it was handed", async () => {

    const { calls, clock, deps } = makeExitRig();

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, ["sequence Exiting for a unit test."], "one sequence call, with the message the schedule was handed");
  });

  test("one schedule runs the callback once", async () => {

    const { calls, clock, deps } = makeExitRig();

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);

    assert.equal(await drainClock(clock), 1, "the clock steps to one deadline");

    clock.advance(60000);
    await settle();

    assert.deepEqual(calls, ["sequence Exiting for a unit test."], "the sequence runs once");
    assert.equal(clock.pending, 0, "no timer stays pending once the callback has run");
  });

  test("a second schedule due beside the first on one set of ports runs the sequence too, whose own latch decides which one exits", async () => {

    const { calls, clock, deps } = makeExitRig();

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    scheduleExitAfterResponse({ message: "Exiting again for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, [ "sequence Exiting for a unit test.", "sequence Exiting again for a unit test." ], "each callback runs the sequence with its own message");
    assert.equal(clock.pending, 0, "no timer stays pending once the callbacks have run");
  });

  test("a schedule after the first has run runs the sequence again on a delay of its own", async () => {

    const { calls, clock, deps } = makeExitRig();

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, ["sequence Exiting for a unit test."], "the first schedule runs the sequence");

    scheduleExitAfterResponse({ message: "Exiting again for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(clock.requested, [ 500, 500 ], "the second schedule asks for its own wait of the flush delay");
    assert.deepEqual(calls, [ "sequence Exiting for a unit test.", "sequence Exiting again for a unit test." ], "the second callback runs the sequence too");
    assert.equal(clock.pending, 0, "the second callback has run and no timer stays pending");
  });

  test("the relaunch option each schedule is handed reaches its sequence call, and a schedule handed none passes false", async () => {

    const { calls, clock, deps, relaunches } = makeExitRig();

    scheduleExitAfterResponse({ message: "Exiting to restart for a unit test.", relaunch: true }, deps);
    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, [ "sequence Exiting to restart for a unit test.", "sequence Exiting for a unit test." ], "each schedule ran the sequence once");
    assert.deepEqual(relaunches, [ true, false ], "the restart asked for the relaunch, and the schedule handed no option asked for none");
  });
});

describe("defaultResponseExitDeps", () => {

  test("the default ports run the flush delay on the system clock and hand the exit to the exit sequence", () => {

    assert.equal(defaultResponseExitDeps.runExitSequence, runExitSequence, "the scheduled callback runs the exit sequence module's own sequence");
    assert.equal(defaultResponseExitDeps.clock, systemClock, "the flush delay runs on the system clock");
  });
});
