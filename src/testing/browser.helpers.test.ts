/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browser.helpers.test.ts: Unit tests for the target-wait double. The double's whole value is that a wait ends the way Puppeteer's does, so what these tests assert
 * is each way a wait can end - a listed match at once, an announced match, the caller's signal, and the timeout in each of its shapes - and that a wait leaves
 * nothing armed behind it once it has ended.
 */

import { EventEmitter, getEventListeners } from "node:events";
import { PUPPETEER_TARGET_WAIT_TIMEOUT_MS, makeTargetWait } from "./browser.helpers.ts";
import { describe, test } from "node:test";
import type { Target } from "puppeteer-core";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";

// The event name every row announces targets under.
const EVENT = "targetcreated";

// A bound of the caller's own, any positive value other than Puppeteer's default.
const CALLER_TIMEOUT_MS = 3000;

// A wait's outcome as a row reads it between ticks: still pending, answered with a target, or ended with a reason.
type Outcome = { readonly state: "pending" } | { readonly state: "answered"; readonly target: Target } | { readonly reason: unknown; readonly state: "ended" };

/**
 * Builds a target that reports a URL and nothing else, which is all a predicate here reads.
 * @param url - The target's URL.
 * @returns The target.
 */
function makeTarget(url: string): Target {

  return { url: (): string => url } as unknown as Target;
}

/**
 * Builds the predicate that matches a target by its URL.
 * @param url - The URL to match.
 * @returns The predicate.
 */
function byUrl(url: string): (target: Target) => boolean {

  return (target: Target): boolean => target.url() === url;
}

/**
 * Follows a wait so a row can read its outcome between ticks without awaiting it.
 * @param wait - The wait to follow.
 * @returns A reader of the wait's outcome so far.
 */
function observe(wait: Promise<Target>): () => Outcome {

  let outcome: Outcome = { state: "pending" };

  void wait.then((target: Target) => { outcome = { state: "answered", target }; }, (reason: unknown) => { outcome = { reason, state: "ended" }; });

  return (): Outcome => outcome;
}

describe("makeTargetWait", () => {

  test("answers a listed target its predicate matches at once, reading the listing only once the wait was entered, and holds nothing", async (t) => {

    // The entry hook is what puts the match in the listing, so a wait that read the listing before entering would find nothing and hold instead.
    const armed = t.mock.method(globalThis, "setTimeout");
    const emitter = new EventEmitter();
    const listed = makeTarget("https://listed.test/");

    let listing: Target[] = [];
    let entered = 0;
    let held = 0;

    const wait = makeTargetWait({

      emitter,
      event: EVENT,
      onEntered: (): void => {

        entered++;
        listing = [ makeTarget("https://other.test/"), listed ];
      },
      onHeld: (): void => { held++; },
      targets: () => listing
    });

    assert.equal(await wait(byUrl("https://listed.test/")), listed, "the listed target the predicate matches is the answer");
    assert.equal(entered, 1, "the wait was entered once");
    assert.equal(held, 0, "and never held");
    assert.equal(armed.mock.calls.filter((call) => call.arguments[1] === PUPPETEER_TARGET_WAIT_TIMEOUT_MS).length, 0, "so no timer was armed");
    assert.equal(emitter.listenerCount(EVENT), 0, "and no listener was left on the emitter");
  });

  test("holds a wait passed a timeout of 0 past Puppeteer's default, until the caller's signal ends it with the signal's own reason", async (t) => {

    /* A timeout of 0 is how a caller turns Puppeteer's bound off, which leaves its own signal the one way the wait ends. The row spends the default on the mock
     * clock and reads the wait still holding, and the drain after the tick lets a rejection the timer caused settle before the read.
     */
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const deadline = new AbortController();
    const lapse = new Error("The caller's deadline passed.");

    let held = 0;

    const wait = makeTargetWait({ emitter: new EventEmitter(), event: EVENT, onHeld: (): void => { held++; }, targets: () => [] });
    const outcome = observe(wait(byUrl("https://absent.test/"), { signal: deadline.signal, timeout: 0 }));

    assert.equal(held, 1, "the wait held, and said so before the call returned");

    t.mock.timers.tick(PUPPETEER_TARGET_WAIT_TIMEOUT_MS + 1);
    await immediate();

    assert.deepEqual(outcome(), { state: "pending" }, "the wait still holds once Puppeteer's default has passed");

    deadline.abort(lapse);
    await immediate();

    assert.deepEqual(outcome(), { reason: lapse, state: "ended" }, "and the signal ends it with the caller's own reason");
  });

  test("ends a wait passed a positive timeout when that timer passes, and not a millisecond before", async (t) => {

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const wait = makeTargetWait({ emitter: new EventEmitter(), event: EVENT, targets: () => [] });
    const outcome = observe(wait(byUrl("https://absent.test/"), { timeout: CALLER_TIMEOUT_MS }));

    t.mock.timers.tick(CALLER_TIMEOUT_MS - 1);
    await immediate();

    assert.deepEqual(outcome(), { state: "pending" }, "the wait holds until its own timeout");

    t.mock.timers.tick(1);
    await immediate();

    const ended = outcome();

    assert.equal(ended.state, "ended", "the timeout ends the wait");
    assert.match((ended.reason instanceof Error) ? ended.reason.message : "", new RegExp(String(CALLER_TIMEOUT_MS) + " ms"), "with an error naming the timeout");
  });

  test("ends a wait passed no timeout at Puppeteer's default, and not a millisecond before", async (t) => {

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const wait = makeTargetWait({ emitter: new EventEmitter(), event: EVENT, targets: () => [] });
    const outcome = observe(wait(byUrl("https://absent.test/")));

    t.mock.timers.tick(PUPPETEER_TARGET_WAIT_TIMEOUT_MS - 1);
    await immediate();

    assert.deepEqual(outcome(), { state: "pending" }, "the wait holds until Puppeteer's default");

    t.mock.timers.tick(1);
    await immediate();

    const ended = outcome();

    assert.equal(ended.state, "ended", "the default ends the wait");
    assert.match((ended.reason instanceof Error) ? ended.reason.message : "", new RegExp(String(PUPPETEER_TARGET_WAIT_TIMEOUT_MS) + " ms"),
      "with an error naming the default");
  });

  test("answers a held wait with an announced target its predicate matches, passing over one it does not", async () => {

    const emitter = new EventEmitter();
    const arrived = makeTarget("https://arrived.test/");
    const wait = makeTargetWait({ emitter, event: EVENT, targets: () => [] });
    const outcome = observe(wait(byUrl("https://arrived.test/"), { timeout: 0 }));

    emitter.emit(EVENT, makeTarget("https://other.test/"));
    await immediate();

    assert.deepEqual(outcome(), { state: "pending" }, "a target the predicate does not match leaves the wait holding");

    emitter.emit(EVENT, arrived);
    await immediate();

    assert.deepEqual(outcome(), { state: "answered", target: arrived }, "and the one it matches answers it");
  });

  test("clears its timer, its target listener and its abort listener when a held wait ends, on a match and on the signal alike", async (t) => {

    // Real timers here, spied on rather than mocked, so a timer the wait failed to clear is one the row reads by the handle it was armed with.
    const armed = t.mock.method(globalThis, "setTimeout");
    const cleared = t.mock.method(globalThis, "clearTimeout");
    const emitter = new EventEmitter();
    const arrived = makeTarget("https://arrived.test/");
    const wait = makeTargetWait({ emitter, event: EVENT, targets: () => [] });
    const timerOf = (index: number): unknown => armed.mock.calls.filter((call) => call.arguments[1] === PUPPETEER_TARGET_WAIT_TIMEOUT_MS)[index]?.result;
    const clearedTimer = (timer: unknown): boolean => cleared.mock.calls.some((call) => call.arguments[0] === timer);

    const matched = new AbortController();
    const answering = wait(byUrl("https://arrived.test/"), { signal: matched.signal });

    emitter.emit(EVENT, arrived);

    assert.equal(await answering, arrived, "the announced match answers the wait");
    assert.equal(clearedTimer(timerOf(0)), true, "the timer it armed was cleared");
    assert.equal(emitter.listenerCount(EVENT), 0, "its target listener came off the emitter");
    assert.equal(getEventListeners(matched.signal, "abort").length, 0, "and its abort listener came off the signal");

    const aborted = new AbortController();
    const lapse = new Error("The caller's deadline passed.");
    const ending = wait(byUrl("https://arrived.test/"), { signal: aborted.signal });

    aborted.abort(lapse);

    await assert.rejects(ending, (error: unknown) => error === lapse, "the signal ends the wait with its own reason");
    assert.equal(clearedTimer(timerOf(1)), true, "the timer it armed was cleared");
    assert.equal(emitter.listenerCount(EVENT), 0, "and its target listener came off the emitter");
  });
});
