/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.readiness.test.ts: Unit tests for the video readiness wait's one deadline (waitForVideoReady in video.ts). The wait runs in phases, an element wait for
 * any video element and then a playable wait for one that reached readyState 3, and they share the one timeout the profile names: the playable wait takes what
 * the element wait left of it. The rows assert the following. The playable wait's timeout is the remainder, read on the clock the wait is handed. A lapse in any phase
 * warns once, naming the phase and the whole timeout. And a wait that fails for any reason but a timeout - a closed page, a destroyed context, an abort - rethrows
 * with no warning, because a tune whose page was closed under it is ending normally rather than failing to become ready.
 *
 * Every row runs on the general Page double, whose waits are answered as they are issued, over a TestClock the row advances inside a wait's answer, so the
 * elapsed time each later wait reads is the row's own.
 */
import { describe, test } from "node:test";
import { LOG } from "../utils/index.ts";
import type { PendingPageCall } from "../testing.helpers.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { makeFakePage } from "../testing.helpers.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { waitForVideoReady } from "./video.ts";

// The timeout every row's profile names, and the time a row spends in the element wait before it answers.
const VIDEO_TIMEOUT = 10000;
const ELEMENT_WAIT_MS = 3000;

// The warning's format string, the line every lapse writes.
const LAPSE_WARNING = "The video did not become playable within %sms: %s.";

/**
 * Builds the rejection Puppeteer raises when a wait's timeout lapses, which carries its class's name, the one thing the readiness wait reads off it.
 * @param message - The rejection's message.
 * @returns The timeout error.
 */
function makeTimeoutError(message: string): Error {

  return Object.assign(new Error(message), { name: "TimeoutError" });
}

/**
 * Reads the timeout a wait was issued with, from the options object Puppeteer's waits take as their second argument.
 * @param call - The pending wait.
 * @returns The timeout it was issued with.
 */
function issuedTimeout(call: PendingPageCall<unknown> | undefined): unknown {

  return (call?.args[1] as { timeout?: unknown } | undefined)?.timeout;
}

describe("waitForVideoReady - one deadline across its waits", () => {

  test("issues the element wait with the whole timeout and the playable wait with what the element wait left of it", async () => {

    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => { call.resolve("readyState=1"); },
      onWaitForFunction: (call): void => { call.resolve(true); },
      onWaitForSelector: (call): void => {

        clock.advance(ELEMENT_WAIT_MS);
        call.resolve(null);
      }
    });

    await waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock });

    assert.equal(issuedTimeout(fake.selectorWaits[0]), VIDEO_TIMEOUT, "the element wait takes the whole timeout");
    assert.equal(issuedTimeout(fake.functionWaits[0]), VIDEO_TIMEOUT - ELEMENT_WAIT_MS, "and the playable wait takes the remainder");
  });

  test("warns once that no video player appeared when the element wait lapses, naming the whole timeout", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const lapse = makeTimeoutError("Waiting for selector `video` failed");
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => { call.resolve("no video elements in DOM"); },
      onWaitForSelector: (call): void => {

        clock.advance(VIDEO_TIMEOUT);
        call.reject(lapse);
      }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }), (error: unknown) => error === lapse,
      "the lapse rethrows as it arrived");

    assert.equal(fake.functionWaits.length, 0, "precondition: the playable wait was never issued");
    assert.equal(warn.mock.callCount(), 1, "the lapse warns once");
    assert.deepEqual(warn.mock.calls[0]?.arguments, [ LAPSE_WARNING, VIDEO_TIMEOUT, "no video player appeared on the page" ],
      "naming the element phase and the whole timeout");
  });

  test("warns once that the video player never buffered enough to play when the playable wait lapses, and writes the state line", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const lapse = makeTimeoutError("Waiting failed: 7000ms exceeded");
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      onEvaluate: (call, index): void => { call.resolve((index === 0) ? "readyState=1" : "[0] readyState=1, paused=true"); },
      onWaitForFunction: (call): void => { call.reject(lapse); },
      onWaitForSelector: (call): void => { call.resolve(null); }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }), (error: unknown) => error === lapse,
      "the lapse rethrows as it arrived");

    assert.equal(warn.mock.callCount(), 1, "the lapse warns once");
    assert.deepEqual(warn.mock.calls[0]?.arguments, [ LAPSE_WARNING, VIDEO_TIMEOUT, "the video player appeared but never buffered enough to play" ],
      "naming the playable phase and the whole timeout");

    const stateLines = debug.mock.calls.filter((call) => call.arguments[1] === "Video state at timeout: %s.");

    assert.equal(stateLines.length, 1, "the state at the lapse is written once");
    assert.equal(stateLines[0]?.arguments[2], "[0] readyState=1, paused=true", "carrying what the page reported");
  });

  test("hands its lapse to onLapse in place of the warning, with its error by reference, its timeout and its phrase, and writes the state line", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const lapse = makeTimeoutError("Waiting for selector `video` failed");
    const lapses: unknown[] = [];
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => { call.resolve("no video elements in DOM"); },
      onWaitForSelector: (call): void => {

        clock.advance(VIDEO_TIMEOUT);
        call.reject(lapse);
      }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock, onLapse: (handed): void => { lapses.push(handed); } }),
      (error: unknown) => error === lapse, "the lapse rethrows as it arrived");

    assert.equal(warn.mock.callCount(), 0, "no warning is written");
    assert.equal(lapses.length, 1, "the lapse is handed over once");
    assert.deepEqual(lapses[0], { error: lapse, phrase: "no video player appeared on the page", timeoutMs: VIDEO_TIMEOUT },
      "naming its timeout and the phase that lapsed");
    assert.equal((lapses[0] as { error: unknown }).error, lapse, "and carrying the rejection it throws by reference");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === "Video state at timeout: %s.").length, 1, "the state line stays in the wait");
  });
});

describe("waitForVideoReady - a wait superseded while it reads the video's state", () => {

  test("rethrows with no warning", async (t) => {

    // The deadline lapses, and the caller's signal aborts while the wait reads the video's state for the warning's diagnosis, so the wait is abandoned as one
    // superseded before its state read is.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const lapse = makeTimeoutError("Waiting for selector `video` failed");
    const controller = new AbortController();
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => {

        controller.abort();
        call.resolve("no video elements in DOM");
      },
      onWaitForSelector: (call): void => {

        clock.advance(VIDEO_TIMEOUT);
        call.reject(lapse);
      }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock, signal: controller.signal }),
      (error: unknown) => error === lapse, "the lapse rethrows as it arrived");

    assert.equal(fake.evaluations.length, 1, "precondition: the wait read the video's state");
    assert.equal(warn.mock.callCount(), 0, "with no warning");
  });
});

describe("waitForVideoReady - a wait that fails for any reason but a timeout", () => {

  test("rethrows a closed page's rejection in any phase with no warning", async (t) => {

    // A replacement's abandoned tune ends with its page closed under the wait, which rejects with the page's own error rather than a timeout, so the wait is
    // ending normally and says nothing about the video.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const closed = new Error("Protocol error (Runtime.callFunctionOn): Target closed.");
    const elementPhase = makeFakePage({

      onEvaluate: (call): void => { call.resolve("no video elements in DOM"); },
      onWaitForSelector: (call): void => { call.reject(closed); }
    });

    await assert.rejects(waitForVideoReady(elementPhase.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT })), (error: unknown) => error === closed,
      "a closed page in the element wait rethrows as it arrived");

    const destroyed = new Error("Execution context was destroyed, most likely because of a navigation.");
    const playablePhase = makeFakePage({

      onEvaluate: (call): void => { call.resolve("readyState=1"); },
      onWaitForFunction: (call): void => { call.reject(destroyed); },
      onWaitForSelector: (call): void => { call.resolve(null); }
    });

    await assert.rejects(waitForVideoReady(playablePhase.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT })), (error: unknown) => error === destroyed,
      "a destroyed context in the playable wait rethrows as it arrived");

    assert.equal(warn.mock.callCount(), 0, "and neither warns");
    assert.equal(elementPhase.evaluations.length, 0, "nor reads the state a lapse would report in the element wait");
    assert.equal(playablePhase.evaluations.length, 1, "or in the playable wait, past the scroll's own read");
  });

  test("rethrows an aborted wait with no warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const controller = new AbortController();
    const fake = makeFakePage({

      onWaitForSelector: (call): void => {

        controller.abort();
        call.reject(controller.signal.reason);
      }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { signal: controller.signal }),
      (error: unknown) => error === controller.signal.reason, "the abort rethrows as it arrived");

    assert.equal(warn.mock.callCount(), 0, "with no warning");
  });
});
