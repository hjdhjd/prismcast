/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * systemStatus.test.ts: Unit tests for streaming/systemStatus.ts:
 *
 *   - emitCurrentSystemStatus (the status emitter wrapper - we drain the resulting SSE event)
 *   - composeSystemStatus (the pure status composition the emitter wrapper calls, driven with a connected browser double)
 */

import { composeSystemStatus, emitCurrentSystemStatus } from "./systemStatus.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { subscribeToStatus } from "./statusEmitter.ts";

describe("emitCurrentSystemStatus", () => {

  test("does not throw and reports the expected runtime metrics shape on the SSE bus when state changes", async () => {

    // The function reads runtime metrics and emits a SystemStatus to the SSE bus. The emitter dedupes on the fields the page renders from the status (Chrome's
    // connection and capture mark, the memory in whole megabytes, the active streams and the limit), so consecutive calls with identical values fire only once -
    // we wrap a single call here and verify either no emission (already-cached values match) or a well-shaped one. Either outcome confirms the function does not
    // throw and the emitted shape matches the documented contract when it does emit.
    const captured: { event: string; data: unknown }[] = [];

    const unsubscribe = subscribeToStatus((event, data) => {

      if(event === "systemStatusChanged") {

        captured.push({ data, event });
      }
    });

    try {

      await emitCurrentSystemStatus();
    } finally {

      unsubscribe();
    }

    // Capture is opportunistic: the emitter may have skipped if the cached state already matched. When an event was emitted, we verify the documented shape.
    if(captured.length > 0) {

      const status = captured[0]?.data as {
        browser: { captureImpaired: boolean; connected: boolean; pageCount: number };
        memory: number;
        streams: { active: number; limit: number };
        uptime: number;
      };

      assert.ok(status, "status object captured");
      assert.equal(typeof status.browser.captureImpaired, "boolean", "browser.captureImpaired is a boolean");
      assert.equal(typeof status.browser.connected, "boolean", "browser.connected is a boolean");
      assert.equal(typeof status.browser.pageCount, "number", "browser.pageCount is a number");
      assert.ok(Number.isInteger(status.memory), "memory is a whole number of megabytes");
      assert.equal(typeof status.streams.active, "number", "streams.active is a number");
      assert.equal(typeof status.streams.limit, "number", "streams.limit is a number");
      assert.equal(typeof status.uptime, "number", "uptime is a number");

      // No browser launched in the unit-test environment, so the connected flag must be false, the page count must be zero, and there is no ready browser for a
      // capture-impairment mark to live on.
      assert.equal(status.browser.captureImpaired, false, "no browser -> no impairment mark");
      assert.equal(status.browser.connected, false, "no browser -> not connected");
      assert.equal(status.browser.pageCount, 0, "no browser -> zero pages");
    }
  });

  test("does not throw on repeated calls (the dedupe path inside emitSystemStatusChanged)", async () => {

    // Boundary: emitSystemStatusChanged caches the prior status and only fires the SSE event when something meaningful changed. Calling emitCurrentSystemStatus
    // twice in a row must not throw even when the second emission is suppressed by the cache.
    await assert.doesNotReject(() => emitCurrentSystemStatus(), "first call");
    await assert.doesNotReject(() => emitCurrentSystemStatus(), "second call");
  });
});

describe("composeSystemStatus", () => {

  test("a connected browser reads as connected with its page count, and a published browser whose connection dropped does not", () => {

    /* The branch no unit row reaches through the emitter, because the emitter reads its browser from the installed adapter, and no row installs one that has
     * published a browser. The composition is asserted whole, so a composer that dropped or renamed a field fails here, and the browser double carries only the
     * connection the composer reads. The dropped connection is the contrast that tells a read of the browser's connection apart from a composer that answers
     * connected for any published browser.
     */
    const facts = { captureImpaired: true, memory: 412, pageCount: 3, streams: { active: 2, limit: 10 }, uptime: 120 };

    assert.deepEqual(composeSystemStatus({ ...facts, browser: { connected: true } }), {

      browser: { captureImpaired: true, connected: true, pageCount: 3 },
      memory: 412,
      streams: { active: 2, limit: 10 },
      uptime: 120
    }, "the connected browser's status carries every fact it was composed from");

    assert.equal(composeSystemStatus({ ...facts, browser: { connected: false } }).browser.connected, false, "a dropped connection reads as not connected");
  });
});

/* Not exercised by any automated suite, because the path below requires Puppeteer/Chrome integration and the integration tier under test/ never launches Chrome:
 *
 * - emitCurrentSystemStatus's page-count read against a connected browser (browser.pages() on a published browser). The status it composes from that read is
 *   covered through composeSystemStatus.
 */
