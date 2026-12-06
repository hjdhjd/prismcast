/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * slotScheduler.test.ts: Unit tests for the slot scheduler in slotScheduler.ts. The rows compose it as a module does, over a slot type of their own, armed with
 * the timer of a run or running with no timer, and every arm runs on a TestClock the row advances, so a fire runs inside the advance that crosses its deadline.
 * Each run records its name and the stream context it fired in, so a row reads which fires ran and as whose work.
 */

import { describe, test } from "node:test";
import { getStreamId, isAbortError, runWithStreamContext } from "../../utils/index.ts";
import type { SlotScheduler } from "./slotScheduler.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createSlotScheduler } from "./slotScheduler.ts";

// The rows' own slot: armed with the timer of a run, or running with a mark of which run it is.
type RowSlot = { readonly kind: "armed"; readonly timer: Disposable } | { readonly kind: "running"; readonly run: string };

// How far out each row's arms fire, in milliseconds.
const DELAY_MS = 1000;

// A scheduler over the rows' slot, reading an armed slot's timer as a composing module reads its own.
const makeScheduler = (): SlotScheduler<RowSlot> => createSlotScheduler<RowSlot>((slot: RowSlot): Disposable | undefined => (slot.kind === "armed") ?
  slot.timer : undefined);

/**
 * Arms a run under a key on a clock. The run records its name and the stream it fired in, or none, so a row reads which fire ran and as whose work from one record.
 * @param scheduler - The scheduler to arm on.
 * @param key - The key to arm under.
 * @param clock - The clock the timer runs on.
 * @param name - The name the run records as it fires.
 * @param fired - The record each fire appends to.
 */
const armRun = (scheduler: SlotScheduler<RowSlot>, key: string, clock: TestClock, name: string, fired: string[]): void => {

  const fire = async (): Promise<void> => {

    fired.push(name + "@" + (getStreamId() ?? "none"));
  };

  scheduler.arm(key, { armed: (timer: Disposable): RowSlot => ({ kind: "armed", timer }), clock, delayMs: DELAY_MS, fire });
};

describe("slot scheduler: the writer", () => {

  test("an arm replacing an armed slot disposes the replaced timer, so only the newer fire runs", () => {

    const clock = new TestClock();
    const fired: string[] = [];
    const scheduler = makeScheduler();

    armRun(scheduler, "hulu", clock, "first", fired);
    armRun(scheduler, "hulu", clock, "second", fired);
    clock.advance(DELAY_MS);

    assert.deepEqual(fired, ["second@none"], "the first arm's timer never fires");
  });

  test("a write storing an armed slot that holds the stored slot's own timer leaves that timer armed, and its fire runs", () => {

    const clock = new TestClock();
    const fired: string[] = [];
    const scheduler = makeScheduler();

    armRun(scheduler, "hulu", clock, "kept", fired);

    const stored = scheduler.get("hulu");

    assert.ok(stored?.kind === "armed", "the arm stored an armed slot");

    const rewritten: RowSlot = { kind: "armed", timer: stored.timer };

    scheduler.write("hulu", rewritten);
    clock.advance(DELAY_MS);

    assert.equal(scheduler.get("hulu"), rewritten, "the write stored the new slot");
    assert.deepEqual(fired, ["kept@none"], "the timer the new slot keeps still fires");
  });
});

describe("slot scheduler: the arm", () => {

  test("an arm takes the clock it is handed: two arms under two keys on two test clocks each fire on their own clock's advance alone", () => {

    const first = new TestClock();
    const second = new TestClock();
    const fired: string[] = [];
    const scheduler = makeScheduler();

    armRun(scheduler, "hulu", first, "hulu", fired);
    armRun(scheduler, "sling", second, "sling", fired);
    first.advance(DELAY_MS);

    assert.deepEqual(fired, ["hulu@none"], "the first clock's advance fires only the arm made on it");

    second.advance(DELAY_MS);

    assert.deepEqual(fired, [ "hulu@none", "sling@none" ], "the second clock's advance fires the arm made on it");
  });

  test("an arm made inside a stream context fires outside it, the clock advanced inside that context", async () => {

    const clock = new TestClock();
    const fired: string[] = [];
    const scheduler = makeScheduler();

    let armedIn: string | undefined;

    await runWithStreamContext({ streamId: "tune" }, async () => {

      armedIn = getStreamId();
      armRun(scheduler, "hulu", clock, "hulu", fired);
      clock.advance(DELAY_MS);
    });

    assert.equal(armedIn, "tune", "the arm was made inside the tune's context");
    assert.deepEqual(fired, ["hulu@none"], "the fire ran as no stream's work");
  });
});

describe("slot scheduler: the stop and the release", () => {

  test("the stop aborts a captured signal with the platform's own abort, answers a fresh signal next, and drops every slot, timer or none", () => {

    const clock = new TestClock();
    const fired: string[] = [];
    const scheduler = makeScheduler();
    const captured = scheduler.signal();

    armRun(scheduler, "hulu", clock, "hulu", fired);
    scheduler.write("sling", { kind: "running", run: "sling" });
    scheduler.stop();
    clock.advance(DELAY_MS);

    assert.equal(captured.aborted, true, "the signal a run captured reads aborted");
    assert.equal(isAbortError(captured.reason), true, "its reason is the platform's own abort");
    assert.equal(scheduler.signal().aborted, false, "the next read answers a fresh signal");
    assert.equal(scheduler.has("hulu"), false, "the armed slot is gone");
    assert.equal(scheduler.has("sling"), false, "the slot holding no timer is gone as well");
    assert.deepEqual(fired, [], "the armed slot's fire never runs");
  });

  test("a release drops the slot under its key while that slot is the one handed in, and leaves a slot written since in place", () => {

    const scheduler = makeScheduler();
    const first: RowSlot = { kind: "running", run: "first" };
    const second: RowSlot = { kind: "running", run: "second" };

    scheduler.write("hulu", first);
    scheduler.release("hulu", first);

    assert.equal(scheduler.has("hulu"), false, "the run's own slot is dropped");

    scheduler.write("hulu", first);
    scheduler.write("hulu", second);
    scheduler.release("hulu", first);

    assert.equal(scheduler.get("hulu"), second, "a slot written since the run began stays");
  });

  test("two schedulers made side by side keep their slots and their stops apart", () => {

    const clock = new TestClock();
    const fired: string[] = [];
    const stopped = makeScheduler();
    const kept = makeScheduler();
    const keptSignal = kept.signal();

    armRun(stopped, "hulu", clock, "stopped", fired);
    armRun(kept, "hulu", clock, "kept", fired);
    stopped.stop();
    clock.advance(DELAY_MS);

    assert.equal(kept.has("hulu"), true, "the other scheduler's slot stays");
    assert.equal(keptSignal.aborted, false, "and its signal stays unaborted");
    assert.deepEqual(fired, ["kept@none"], "only the other scheduler's fire runs");
  });
});
