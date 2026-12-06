/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * status.helpers.test.ts: Tests for collectStreamStatuses, the collector the monitor suites read a stream's health statuses through. The rows drive the real
 * status emitter: the announcement the emitter needs before it forwards a stream's updates, the filter that keeps another stream's updates and other events
 * out, and the disposal that stops the collection and unannounces the stream.
 */

import { describe, test } from "node:test";
import { emitStreamHealthChanged, subscribeToStatus } from "../streaming/statusEmitter.ts";
import type { StreamStatus } from "../streaming/statusEmitter.shared.ts";
import assert from "node:assert/strict";
import { collectStreamStatuses } from "./status.helpers.ts";

// A status carrying an id and a marker field, which is all the emitter forwards and all these rows read back.
const statusOf = (id: number, marker: string): StreamStatus => ({ id, issue: marker } as unknown as StreamStatus);

describe("collectStreamStatuses", () => {

  test("announces the stream, so the emitter forwards its health statuses, and collects them in order", () => {

    using collector = collectStreamStatuses(9701);

    emitStreamHealthChanged(statusOf(9701, "first"));
    emitStreamHealthChanged(statusOf(9701, "second"));

    assert.deepEqual(collector.statuses.map((status) => (status as unknown as { issue: string }).issue), [ "first", "second" ],
      "each status of the announced stream is collected, in the order they were emitted");
  });

  test("collects only the health statuses of its own stream", () => {

    using collector = collectStreamStatuses(9702);
    using other = collectStreamStatuses(9703);

    emitStreamHealthChanged(statusOf(9703, "other stream"));
    emitStreamHealthChanged(statusOf(9702, "own stream"));

    assert.deepEqual(collector.statuses.map((status) => status.id), [9702], "another stream's status stays out of this collector");
    assert.deepEqual(other.statuses.map((status) => status.id), [9703], "and lands in that stream's own");
  });

  test("stops collecting and unannounces the stream once disposed", () => {

    const removed: unknown[] = [];
    const unsubscribe = subscribeToStatus((event, data) => {

      if(event === "streamRemoved") {

        removed.push((data as { id: number }).id);
      }
    });

    try {

      const collector = collectStreamStatuses(9704);

      collector[Symbol.dispose]();

      assert.deepEqual(removed, [9704], "the disposal unannounced the stream to the emitter");

      // The stream is announced again by a collector of its own, so the emitter forwards the next update, and only a subscription still running could take it.
      using later = collectStreamStatuses(9704);

      emitStreamHealthChanged(statusOf(9704, "after disposal"));

      assert.equal(later.statuses.length, 1, "precondition: the emitter forwarded the update");
      assert.deepEqual(collector.statuses, [], "and the disposed collector took none of it");
    } finally {

      unsubscribe();
    }
  });
});
