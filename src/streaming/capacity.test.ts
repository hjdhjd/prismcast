/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * capacity.test.ts: Unit tests for the concurrent-stream capacity predicate in capacity.ts (hasStreamCapacity).
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import assert from "node:assert/strict";
import { hasStreamCapacity } from "./capacity.ts";
import { resetSourceDemotion } from "../config/services/demotion.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("hasStreamCapacity", () => {

  /* hasStreamCapacity is the pure single source of truth for the concurrent-stream capacity decision, a standalone predicate, so the boundary arithmetic can
   * be asserted without a browser. The reservation it backs (reserveStreamSlot) is evaluated at the registration site BEFORE the new stream's pending entry is
   * registered, so the count passed in always excludes the stream being admitted. Because the decision is centralized here and evaluated on that self-excluded
   * count, the final free slot is always admitted rather than rejected.
   */

  test("admits the final slot - activeCount one below the limit returns true (the boundary regression)", () => {

    // The regression case: with the limit at 4 and three streams already active, a fourth stream (excluded from this count) must be admitted rather than
    // rejected with a 503 after a preroll has already been sent.
    assert.equal(hasStreamCapacity(3, 4), true, "the last free slot is admitted, not rejected");

    // The same boundary at a limit of 1: zero active streams must admit the first stream.
    assert.equal(hasStreamCapacity(0, 1), true, "the first stream is admitted when the limit is 1");
  });

  test("rejects when the registry is already full - activeCount equal to the limit returns false", () => {

    // At the limit with no slot to spare, the new stream cannot be admitted (the caller then attempts an idle reclaim before issuing a 503).
    assert.equal(hasStreamCapacity(4, 4), false, "a full registry rejects the new stream");
    assert.equal(hasStreamCapacity(1, 1), false, "a single-slot limit rejects a second stream");
  });

  test("rejects when the registry is over the limit - activeCount above the limit returns false", () => {

    // Over-capacity is reachable when the operator lowers maxConcurrentStreams while streams are running. The predicate must keep rejecting until the count drains
    // back below the limit.
    assert.equal(hasStreamCapacity(6, 4), false, "an over-capacity registry keeps rejecting");
  });

  test("admits freely below the limit", () => {

    // Well below the limit, every new stream is admitted.
    assert.equal(hasStreamCapacity(0, 10), true);
    assert.equal(hasStreamCapacity(5, 10), true);
  });
});
