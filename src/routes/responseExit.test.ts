/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * responseExit.test.ts: Unit tests for scheduleExitAfterResponse, the one exit sequence a restart or an upgrade response schedules, and for beginExit, the exit
 * latch's one test-and-set. Every scheduleExitAfterResponse row drives the scheduled callback on the recording rig from responseExit.helpers.ts, a TestClock with
 * a recording browser close, a recording exit and a latch of its own, so no row closes a real browser, exits the runner or arms production's latch, and each reads
 * the sequence through the one call log the close and the exit share: nothing before the flush delay, the browser closed before the exit and the exit held until
 * that close has finished, exit code 0 after a clean close and 1 after a failed one, one run of the callback for one schedule, the INFO line the callback logs,
 * once and before the close, and one run of the sequence when a later schedule shares the ports, whether it comes due beside the first or after its exit. The
 * beginExit describe reads the test-and-set on a fresh latch literal rather than production's: the first call owns the exit, and every later call is refused.
 */
import { beginExit, scheduleExitAfterResponse } from "./responseExit.ts";
import { describe, test } from "node:test";
import { drainClock, settle } from "homebridge-plugin-utils/testing";
import { LOG } from "../utils/index.ts";
import assert from "node:assert/strict";
import { makeExitRig } from "./responseExit.helpers.ts";

describe("scheduleExitAfterResponse", () => {

  test("one millisecond short of the flush delay, neither the close nor the exit has run", async () => {

    const { calls, clock, deps } = makeExitRig({ closeFails: false });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(499);
    await settle();

    assert.deepEqual(calls, [], "nothing runs before the delay");
    assert.deepEqual(clock.requested, [500], "the sequence asks for one wait of the flush delay");
    assert.equal(clock.pending, 1, "the exit is still armed");
  });

  test("at the flush delay the browser closes before the process exits with code 0", async () => {

    const { calls, clock, deps } = makeExitRig({ closeFails: false });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, [ "close", "exit 0" ], "a clean close is followed by an exit with code 0");
  });

  test("the browser close finishes before the exit", async () => {

    // The close is held open on a promise the row settles itself, so the exit is read while the close has started and not yet finished.
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise, resolve } = Promise.withResolvers<void>();
    const { calls, clock, deps } = makeExitRig({ close: promise, closeFails: false });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, ["close"], "the exit waits while the close is pending");

    resolve();
    await settle();

    assert.deepEqual(calls, [ "close", "exit 0" ], "the exit follows once the close has finished");
  });

  test("the callback logs the message it was handed once, before the close", async (t) => {

    const { calls, clock, deps } = makeExitRig({ closeFails: false });

    // The mock writes into the rig's call log, so the line's position reads against the close's.
    const info = t.mock.method(LOG, "info", () => {

      calls.push("log");
    });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(info.mock.calls.map((call) => call.arguments[0]), ["Exiting for a unit test."], "one INFO line, the message the sequence was handed");
    assert.deepEqual(calls, [ "log", "close", "exit 0" ], "the line is logged before the close");
  });

  test("a failed browser close still exits, with code 1", async () => {

    const { calls, clock, deps } = makeExitRig({ closeFails: true });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, [ "close", "exit 1" ], "a failed close is followed by an exit with code 1");
  });

  test("one schedule runs the callback once", async () => {

    const { calls, clock, deps } = makeExitRig({ closeFails: false });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);

    assert.equal(await drainClock(clock), 1, "the clock steps to one deadline");

    clock.advance(60000);
    await settle();

    assert.deepEqual(calls, [ "close", "exit 0" ], "the close and the exit each run once");
    assert.equal(clock.pending, 0, "nothing stays armed once the callback has run");
  });

  test("two schedules on one set of ports run the sequence once", async (t) => {

    const { calls, clock, deps } = makeExitRig({ closeFails: false });

    // The mock writes into the rig's call log, as the log row's does, so a second run of the sequence would read as a second line, close and exit.
    const info = t.mock.method(LOG, "info", () => {

      calls.push("log");
    });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    scheduleExitAfterResponse({ message: "Exiting again for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, [ "log", "close", "exit 0" ], "the first callback logs, closes and exits, and the second runs nothing");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments[0]), ["Exiting for a unit test."], "one INFO line, the first schedule's message");
    assert.equal(clock.pending, 0, "nothing stays armed once the callbacks have run");
  });

  test("a schedule after the exit has begun runs nothing", async (t) => {

    const { calls, clock, deps } = makeExitRig({ closeFails: false });

    // The mock writes into the rig's call log, so a line from the second callback would read as a new entry beside a close or an exit.
    t.mock.method(LOG, "info", () => {

      calls.push("log");
    });

    scheduleExitAfterResponse({ message: "Exiting for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(calls, [ "log", "close", "exit 0" ], "the first schedule runs the whole sequence");

    scheduleExitAfterResponse({ message: "Exiting again for a unit test." }, deps);
    clock.advance(500);
    await settle();

    assert.deepEqual(clock.requested, [ 500, 500 ], "the second schedule asks for its own wait of the flush delay");
    assert.deepEqual(calls, [ "log", "close", "exit 0" ], "the second callback adds no line, close or exit");
    assert.equal(clock.pending, 0, "the second callback has run and nothing stays armed");
  });
});

describe("beginExit", () => {

  test("beginExit arms a fresh latch once and refuses every later call", () => {

    const latch = { armed: false };

    assert.equal(beginExit(latch), true, "the first call owns the exit");
    assert.equal(latch.armed, true, "the first call sets the latch");
    assert.equal(beginExit(latch), false, "the second call meets an exit already begun");
    assert.equal(latch.armed, true, "the refused call leaves the latch set");
    assert.equal(beginExit(latch), false, "the third call is refused as the second was");
    assert.equal(latch.armed, true, "the latch stays set after every refused call");
  });
});
