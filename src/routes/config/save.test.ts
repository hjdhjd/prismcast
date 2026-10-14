/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * save.test.ts: Unit tests for the settings-surface save module. scheduleServerRestart branches on PRISMCAST_SERVICE and the active stream count and may schedule
 * the delayed exit; scheduleRestartExit arms that exit's one sequence on a timer with the message it composes from the reason and asks it for the relaunch
 * step; and describeConfigurationOutcome lets a scheduled restart's message stand alone, reports a refusal with its first reason, and otherwise composes the
 * saved sentence with one sentence for the settings applied live and one for the settings that apply to new streams. No row that reaches the exit runs a real
 * close or a real exit: a row replaces setTimeout with a double that never runs the scheduled callback, or hands the scheduled exit the recording rig from
 * routes/responseExit.helpers.ts, whose exit sequence only records the message and the relaunch option it was handed.
 * applyConfigurationChange (the save, status emission and restart-scheduling entry point) is covered through the settings and debug route rows and the e2e
 * settings reactivity suite.
 */
import type { ApplyConfigurationResult, RestartResult } from "./save.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { describeConfigurationOutcome, scheduleRestartExit, scheduleServerRestart } from "./save.ts";
import { registerStream, unregisterStream } from "../../streaming/registry.ts";
import type { ConfigChange } from "../../config/reactivity.ts";
import { RESPONSE_FLUSH_DELAY_MS } from "../responseExit.ts";
import assert from "node:assert/strict";
import { makeExitRig } from "../responseExit.helpers.ts";
import { makeRegistryEntry } from "../../streaming/registry.helpers.ts";
import { settle } from "homebridge-plugin-utils/testing";

describe("scheduleServerRestart", () => {

  // The function reads PRISMCAST_SERVICE to decide between the manual-restart path and the service-managed path. We save and restore the variable and
  // mock setTimeout so the actual exit branch is observable without running it.
  let originalServiceFlag: string | undefined;

  beforeEach(() => {

    originalServiceFlag = process.env["PRISMCAST_SERVICE"];
  });

  afterEach(() => {

    if(originalServiceFlag === undefined) {

      Reflect.deleteProperty(process.env, "PRISMCAST_SERVICE");
    } else {

      process.env["PRISMCAST_SERVICE"] = originalServiceFlag;
    }

    mock.timers.reset();
  });

  test("returns the manual-restart-required result when not running as a service", () => {

    Reflect.deleteProperty(process.env, "PRISMCAST_SERVICE");

    const result = scheduleServerRestart("for unit test");

    assert.equal(result.willRestart, false, "manual-restart path");
    assert.equal(result.deferred, false, "no deferral when not a service");
    assert.equal(result.activeStreams, 0, "no active stream tracking on manual path");
    assert.equal(result.message, "Configuration saved. Restart PrismCast for the settings marked Restart to take effect.",
      "the message asks for a restart of the settings marked Restart");
  });

  test("returns the immediate-restart result when running as a service with no active streams", () => {

    // Mock timers so the delayed setTimeout(exit sequence) does not actually fire during the test. The function returns synchronously; we only need to
    // verify the returned shape.
    mock.timers.enable({ apis: ["setTimeout"] });
    process.env["PRISMCAST_SERVICE"] = "1";

    const result = scheduleServerRestart("for unit test");

    assert.equal(result.willRestart, true, "service path schedules an auto-restart");
    assert.equal(result.deferred, false, "not deferred when no streams are active");
    assert.equal(result.activeStreams, 0, "stream count of zero reflected back");
    assert.match(result.message, /Server is restarting/, "message indicates immediate restart");
  });

  test("returns the deferred result and schedules no exit when running as a service with an active stream", () => {

    // A stream registered through the registry's own helpers is the active stream the restart waits for; the finally unregisters it so no later row sees it.
    process.env["PRISMCAST_SERVICE"] = "1";

    const setTimeoutSpy = mock.method(globalThis, "setTimeout", () => 0 as unknown as NodeJS.Timeout);
    const entry = makeRegistryEntry();

    registerStream(entry);

    try {

      assert.deepEqual(scheduleServerRestart("for unit test"), {

        activeStreams: 1,
        deferred: true,
        message: "Configuration saved. 1 stream(s) are active.",
        willRestart: true
      });
      assert.equal(setTimeoutSpy.mock.callCount(), 0, "a deferred restart schedules no exit");
    } finally {

      unregisterStream(entry.id);
      setTimeoutSpy.mock.restore();
    }
  });

  test("schedules a setTimeout with delay >= 500ms when running as a service with no active streams", () => {

    /* Direct assertion on the contract: setTimeout was invoked exactly once, and its delay argument was at least 500ms. We spy on globalThis.setTimeout
     * with a no-op stub so the callback never fires (which would otherwise call process.exit). A bare assert.ok(true) here would pass even if a
     * regression caused scheduleServerRestart to skip the setTimeout entirely; the introspection below catches that mode.
     */
    process.env["PRISMCAST_SERVICE"] = "1";

    const setTimeoutSpy = mock.method(globalThis, "setTimeout", () => 0 as unknown as NodeJS.Timeout);

    try {

      scheduleServerRestart("for unit test");

      assert.equal(setTimeoutSpy.mock.callCount(), 1, "setTimeout invoked exactly once on the service-immediate branch");

      const delay = setTimeoutSpy.mock.calls[0]?.arguments[1];

      assert.equal(typeof delay, "number", "delay argument is a number");
      assert.ok((delay ?? 0) >= 500, "scheduled delay is at least 500ms");
    } finally {

      setTimeoutSpy.mock.restore();
    }
  });

  test("does not schedule a setTimeout on the manual-restart path", () => {

    /* Boundary: when not running as a service, the function returns immediately without scheduling any timer. Asserting the setTimeout call count holds the
     * contract directly; a liveness check would pass even if the manual branch scheduled an unrelated timer.
     */
    Reflect.deleteProperty(process.env, "PRISMCAST_SERVICE");

    const setTimeoutSpy = mock.method(globalThis, "setTimeout", () => 0 as unknown as NodeJS.Timeout);

    try {

      scheduleServerRestart("for unit test");

      assert.equal(setTimeoutSpy.mock.callCount(), 0, "manual-restart branch must not schedule any timer");
    } finally {

      setTimeoutSpy.mock.restore();
    }
  });

  test("the reason string is opaque to the return shape (does not appear in the user-facing message)", () => {

    // The reason argument is used only for log output. The user-facing message is fixed text. We lock this by passing a recognizable reason and
    // confirming it does not leak into the message.
    Reflect.deleteProperty(process.env, "PRISMCAST_SERVICE");

    const result = scheduleServerRestart("UNIQUE_REASON_TOKEN_42");

    assert.doesNotMatch(result.message, /UNIQUE_REASON_TOKEN_42/, "reason is for logging only, not the message");
  });
});

describe("describeConfigurationOutcome", () => {

  // makeChange builds a synthetic ConfigChange. The path and values are opaque to describeConfigurationOutcome - only the bucket counts and rejection reasons
  // shape the message - so we can pass minimal placeholders.
  function makeChange(path: string): ConfigChange {

    return { current: 1, path, previous: 0 };
  }

  // makeRestart builds a fake RestartResult. It asserts that the restart message wins over any live-applied or rejected summary.
  function makeRestart(message: string): RestartResult {

    return { activeStreams: 0, deferred: false, message, willRestart: true };
  }

  test("returns the restart message verbatim when a restart was scheduled", () => {

    const outcome: ApplyConfigurationResult = {

      apply: { applied: [], deferred: [makeChange("server.port")], nextStream: [], rejected: [] },
      restart: makeRestart("Server is restarting...")
    };

    assert.equal(describeConfigurationOutcome(outcome), "Server is restarting...");
  });

  test("returns a generic 'Configuration saved.' when nothing changed and no restart was scheduled", () => {

    const outcome: ApplyConfigurationResult = {

      apply: { applied: [], deferred: [], nextStream: [], rejected: [] },
      restart: null
    };

    assert.equal(describeConfigurationOutcome(outcome), "Configuration saved.");
  });

  test("reports a single live-applied change in the singular", () => {

    const outcome: ApplyConfigurationResult = {

      apply: { applied: [makeChange("hdhr.enabled")], deferred: [], nextStream: [], rejected: [] },
      restart: null
    };

    assert.equal(describeConfigurationOutcome(outcome), "Configuration saved. 1 setting applied live.");
  });

  test("reports multiple live-applied changes in the plural", () => {

    const outcome: ApplyConfigurationResult = {

      apply: { applied: [ makeChange("hdhr.enabled"), makeChange("hdhr.port"), makeChange("hdhr.discoveryEnabled") ], deferred: [], nextStream: [], rejected: [] },
      restart: null
    };

    assert.equal(describeConfigurationOutcome(outcome), "Configuration saved. 3 settings applied live.");
  });

  test("surfaces the first rejection reason when any change was rejected and no restart was scheduled", () => {

    const outcome: ApplyConfigurationResult = {

      apply: {

        applied: [makeChange("hdhr.discoveryEnabled")],
        deferred: [],
        nextStream: [],
        rejected: [
          { change: makeChange("hdhr.enabled"), reason: "FFmpeg is unavailable." },
          { change: makeChange("hdhr.port"), reason: "The port is in use." }
        ]
      },
      restart: null
    };

    // The message reports the count using grammatical agreement ("2 changes were rejected") and carries the first reason verbatim as a directly actionable hint,
    // its own sentence-ending period included and no second one added.
    assert.equal(describeConfigurationOutcome(outcome), "Configuration saved, but 2 changes were rejected: FFmpeg is unavailable.");
  });

  test("agrees in number when exactly one change was rejected", () => {

    const outcome: ApplyConfigurationResult = {

      apply: { applied: [], deferred: [], nextStream: [], rejected: [{ change: makeChange("hdhr.enabled"), reason: "FFmpeg is unavailable." }] },
      restart: null
    };

    assert.equal(describeConfigurationOutcome(outcome), "Configuration saved, but 1 change was rejected: FFmpeg is unavailable.");
  });
  test("reports next-stream changes alone, agreeing the verb with the count", () => {

    const outcome = (nextStream: readonly ConfigChange[]): ApplyConfigurationResult => ({

      apply: { applied: [], deferred: [], nextStream, rejected: [] },
      restart: null
    });

    assert.equal(describeConfigurationOutcome(outcome([makeChange("streaming.frameRate")])),
      "Configuration saved. 1 setting applies to streams that start after the save.");
    assert.equal(describeConfigurationOutcome(outcome([ makeChange("streaming.frameRate"), makeChange("streaming.videoBitsPerSecond") ])),
      "Configuration saved. 2 settings apply to streams that start after the save.");
  });

  test("reports live and next-stream changes together, the live sentence first", () => {

    const outcome: ApplyConfigurationResult = {

      apply: { applied: [makeChange("hdhr.enabled")], deferred: [], nextStream: [ makeChange("streaming.frameRate"), makeChange("streaming.videoBitsPerSecond") ],
        rejected: [] },
      restart: null
    };

    assert.equal(describeConfigurationOutcome(outcome),
      "Configuration saved. 1 setting applied live. 2 settings apply to streams that start after the save.");
  });

  test("a rejection outranks a next-stream change, and a scheduled restart outranks both", () => {

    const rejection = { change: makeChange("hdhr.enabled"), reason: "FFmpeg is unavailable." };

    assert.equal(describeConfigurationOutcome({ apply: { applied: [], deferred: [], nextStream: [makeChange("streaming.frameRate")], rejected: [rejection] },
      restart: null }), "Configuration saved, but 1 change was rejected: FFmpeg is unavailable.");
    assert.equal(describeConfigurationOutcome({ apply: { applied: [], deferred: [makeChange("server.port")], nextStream: [makeChange("streaming.frameRate")],
      rejected: [] }, restart: makeRestart("Configuration saved. Server is restarting...") }), "Configuration saved. Server is restarting...");
  });
});

describe("scheduleRestartExit", () => {

  test("schedules a setTimeout with delay >= 500ms and reaches no exit", () => {

    /* The exit sequence runs inside the scheduled callback, so a no-op stub for globalThis.setTimeout keeps the close and the exit from ever running while the
     * spy reads the one schedule and its delay directly. A regression that skipped the schedule, armed it twice, or shortened the delay below the time the
     * response needs fails here.
     */
    const setTimeoutSpy = mock.method(globalThis, "setTimeout", () => 0 as unknown as NodeJS.Timeout);

    try {

      scheduleRestartExit("for unit test");

      assert.equal(setTimeoutSpy.mock.callCount(), 1, "setTimeout invoked exactly once");

      const delay = setTimeoutSpy.mock.calls[0]?.arguments[1];

      assert.equal(typeof delay, "number", "delay argument is a number");
      assert.ok((delay ?? 0) >= 500, "scheduled delay is at least 500ms");
    } finally {

      setTimeoutSpy.mock.restore();
    }
  });

  test("runs the exit sequence with the restart message composed from its reason on the injected ports", async () => {

    const rig = makeExitRig();

    scheduleRestartExit("for unit test", rig.deps);
    rig.clock.advance(RESPONSE_FLUSH_DELAY_MS);
    await settle();

    assert.deepEqual(rig.calls, ["sequence Exiting to restart for unit test."], "one sequence call, with the restart message composed from the reason");
  });

  test("asks the exit sequence for the relaunch step", async () => {

    const rig = makeExitRig();

    scheduleRestartExit("for unit test", rig.deps);
    rig.clock.advance(RESPONSE_FLUSH_DELAY_MS);
    await settle();

    assert.deepEqual(rig.relaunches, [true], "the restart's one sequence call asks for the relaunch step");
  });
});
