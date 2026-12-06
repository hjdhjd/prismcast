/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * mockTimers.helpers.test.ts: Unit tests for settleOnMockTimers, which settles system-clock code under the runner's mock timers, and mockPagePauses, which puts
 * a row's page pauses on those timers from a fixed instant. Each row sleeps on the library's system clock, the path the production code it stands in for sleeps
 * on, and reads how far the mocked clock moved, which counts the steps the settle took.
 */

import { describe, test } from "node:test";
import { mockPagePauses, settleOnMockTimers } from "./mockTimers.helpers.ts";
import assert from "node:assert/strict";
import { systemClock } from "homebridge-plugin-utils";

describe("settleOnMockTimers", () => {

  test("settles a flow that sleeps more than once, moving the clock one step at a time", async (t) => {

    /* Each sleep is armed only once the one before it has fired and its continuation has run, so the clock has to stop between them for the microtasks that
     * arm the next. Each sleep fires at the first step that reaches its due time, counted from the step that armed it, so the clock ends at the step that fires
     * the last sleep.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ] });

    const flow = async (): Promise<string> => {

      await systemClock.delay(100);
      await systemClock.delay(250);
      await systemClock.delay(50);

      return "settled";
    };

    assert.equal(await settleOnMockTimers(flow(), { timers: t.mock.timers }), "settled", "the flow's own value is the settle's");
    assert.equal(Date.now(), 500, "the clock moved one default step at a time until the last sleep fired");
  });

  test("passes the flow's rejection through unchanged", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ] });

    const failure = new Error("The flow failed after its sleep.");
    const flow = async (): Promise<string> => {

      await systemClock.delay(150);

      throw failure;
    };

    await assert.rejects(settleOnMockTimers(flow(), { timers: t.mock.timers }), (error: unknown) => error === failure, "the flow's own error is the rejection");
    assert.equal(Date.now(), 200, "the clock stopped at the step that brought the sleep due");
  });

  test("fails with a sentence naming the cap when the promise never settles", async (t) => {

    // A promise nothing settles stands in for a flow waiting on a call the test never answers. The cap counts steps, so the clock stops after that many.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ] });

    await assert.rejects(settleOnMockTimers(new Promise<never>(() => undefined), { maxSteps: 3, stepMs: 50, timers: t.mock.timers }),
      { message: "The promise did not settle within 3 steps of 50 ms on the mock timers." }, "the failure names the cap and the step");
    assert.equal(Date.now(), 150, "the clock moved the capped number of steps and no further");
  });
});

describe("mockPagePauses", () => {

  test("starts the mocked clock at its fixed instant and answers a settle that steps a sleep to its value", async (t) => {

    // The row states the start instant itself rather than reading it from the helper, so a change to the helper's start fails it. The settle moves the clock in
    // its default steps, so the sleep fires at the first step that reaches its due time and the clock ends there.
    const start = Date.UTC(2026, 0, 1);
    const settle = mockPagePauses(t);

    assert.equal(Date.now(), start, "the mocked clock starts at the fixed instant rather than at the Unix epoch");

    const flow = async (): Promise<string> => {

      await systemClock.delay(250);

      return "settled";
    };

    assert.equal(await settle(flow()), "settled", "the flow's own value is the settle's");
    assert.equal(Date.now(), start + 300, "the settle moved the clock one default step at a time until the sleep fired");
  });
});
