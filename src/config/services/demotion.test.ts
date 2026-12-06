/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * demotion.test.ts: Unit tests for the demotion memory in demotion.ts on a test clock: a recent failure recorded and read under the binding it failed on, a read
 * under another binding or past the window finding none, the window keeping its length when the time of day steps forward or back, a played clear under the
 * binding the failure stands for and none under another, the expiry that forgets a failure with the event it publishes, a second record of one source replacing
 * the first's expiry, and the reset that empties the memory and disposes every timer.
 * The stream-limit rows read a service's at-limit reading against a reader the row scripts: a learned limit followed by the count with the limit kept, dropped by a
 * count past it, the held-none window and the establishment that clears it, the launch's clear, and one event per reading that turns.
 */

import type { DemotionEvent, ServiceStreamReader } from "./demotion.ts";
import { HELD_NONE_MS, RECENT_FAILURE_MS, clearSourceFailure, clearStreamLimits, noteStreamEnded, noteStreamEstablished, readDemotionKeys, readSourceFailure,
  readStreamLimit, recordSourceFailure, recordStreamLimit, resetSourceDemotion, setServiceStreamReader, subscribeToDemotion } from "./demotion.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";

// The instant the memory's clock starts at, so a row's readings count from it.
const BASE_TIME_MS = 1700000000000;

// An hour, the step of the time of day the wall-step rows take.
const WALL_STEP_MS = 3600000;

// A source's binding as a tune of it resolves it, and the same source after the user edits its URL.
const BINDING = { channelSelector: undefined, profile: "dynamic", url: "https://www.example.com/live" };
const EDITED = { ...BINDING, url: "https://www.example.com/watch" };

describe("the recent-failure memory", () => {

  let clock: TestClock;
  let events: DemotionEvent[];
  let unsubscribe: () => void;

  beforeEach(() => {

    clock = new TestClock(BASE_TIME_MS);
    events = [];
    resetSourceDemotion(clock);
    unsubscribe = subscribeToDemotion((event) => { events.push(event); });
  });

  afterEach(() => {

    unsubscribe();
    resetSourceDemotion();
  });

  test("reads a recorded failure's phrase under the binding it failed on, publishing the record once", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });

    assert.equal(readSourceFailure("abc", BINDING), "did not find the channel", "the failure reads under its binding");
    assert.equal(readSourceFailure("cnn", BINDING), null, "and no other source reads it");
    assert.deepEqual(readDemotionKeys().sourceKeys, ["abc"], "the memory holds the source");
    assert.deepEqual(events, [{ sourceKey: "abc" }], "the record publishes one event");
  });

  test("reads no failure under another binding, so an edit of the source answers it", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });

    assert.equal(readSourceFailure("abc", EDITED), null, "the edited source reads no failure");
    assert.equal(readSourceFailure("abc", { ...BINDING, profile: "standard" }), null, "nor does the source under another profile");
  });

  test("clears a source's failure when it plays, publishing once, and publishes nothing for a source it holds nothing for", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });
    events.length = 0;

    clearSourceFailure({ channel: BINDING, sourceKey: "abc" });
    clearSourceFailure({ channel: BINDING, sourceKey: "cnn" });

    assert.equal(readSourceFailure("abc", BINDING), null, "the played source reads no failure");
    assert.deepEqual(events, [{ sourceKey: "abc" }], "the clear publishes once");
    assert.equal(clock.pending, 0, "and disposes the expiry");
  });

  test("a play under another binding keeps the failure and publishes nothing, so a profile override's play leaves the stored binding tried last", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });
    events.length = 0;

    clearSourceFailure({ channel: { ...BINDING, profile: "standard" }, sourceKey: "abc" });

    assert.equal(readSourceFailure("abc", BINDING), "did not find the channel", "the failure under the stored binding stands");
    assert.deepEqual(events, [], "the clear publishes nothing");
    assert.equal(clock.pending, 1, "and the failure's expiry stands");
  });

  test("forgets a failure at RECENT_FAILURE_MS, publishing its expiry once", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });
    events.length = 0;

    clock.advance(RECENT_FAILURE_MS - 1);

    assert.equal(readSourceFailure("abc", BINDING), "did not find the channel", "the failure stands a millisecond inside its window");
    assert.deepEqual(events, [], "and nothing is published yet");

    clock.advance(1);

    assert.equal(readSourceFailure("abc", BINDING), null, "the failure is forgotten at the window's end");
    assert.deepEqual(readDemotionKeys().sourceKeys, [], "the memory holds nothing");
    assert.deepEqual(events, [{ sourceKey: "abc" }], "the expiry publishes once");
  });

  /**
   * Records a failure, steps the time of day, and reads the failure at its window's last millisecond and at its end.
   * @param stepMs - The step of the time of day, forward when positive.
   */
  function readFailureWindow(stepMs: number): void {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });
    clock.stepWall(stepMs);
    clock.advance(RECENT_FAILURE_MS - 1);

    assert.equal(readSourceFailure("abc", BINDING), "did not find the channel", "the failure stands a millisecond inside its window");

    clock.advance(1);

    assert.equal(readSourceFailure("abc", BINDING), null, "the failure is forgotten at the window's end");
  }

  test("a failure lapses at RECENT_FAILURE_MS and not before when the time of day steps forward an hour", () => {

    readFailureWindow(WALL_STEP_MS);
  });

  // The expiry that forgets a failure runs on the clock's timeline, which a step of the time of day leaves alone, so the backward step reads the same whichever
  // clock reading the lapse takes.
  test("a failure lapses at RECENT_FAILURE_MS and not before when the time of day steps back an hour", () => {

    readFailureWindow(-WALL_STEP_MS);
  });

  test("a second failure of one source replaces the first, its expiry with it", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });
    clock.advance(RECENT_FAILURE_MS / 2);
    recordSourceFailure({ channel: BINDING, phrase: "did not start playing", sourceKey: "abc" });

    assert.equal(clock.pending, 1, "one expiry stands for the source");
    assert.equal(readSourceFailure("abc", BINDING), "did not start playing", "the second failure's phrase reads");

    clock.advance(RECENT_FAILURE_MS / 2);

    assert.equal(readSourceFailure("abc", BINDING), "did not start playing", "the first failure's window ends with the second still standing");
    assert.deepEqual(events, [ { sourceKey: "abc" }, { sourceKey: "abc" } ], "each record published, and no expiry yet");
  });

  test("a reset empties the memory and disposes every expiry, publishing nothing", () => {

    recordSourceFailure({ channel: BINDING, phrase: "did not find the channel", sourceKey: "abc" });
    recordSourceFailure({ channel: BINDING, phrase: "did not start playing", sourceKey: "cnn" });
    events.length = 0;

    resetSourceDemotion(clock);

    assert.equal(clock.pending, 0, "no expiry stands");
    assert.deepEqual(readDemotionKeys().sourceKeys, [], "the memory holds nothing");
    assert.equal(readSourceFailure("abc", BINDING), null, "a recorded source reads no failure");
    assert.deepEqual(events, [], "and the reset publishes nothing");
  });
});

describe("the stream-limit memory", () => {

  // The services a row reads, each on a domain of its own: one whose limit a row learns, one a limit marks while none is held, and one that declares its limit.
  const LEARNED = "learned-tv.test";
  const MARKED = "marked-tv.test";
  const DECLARED = "declared-tv.test";

  let clock: TestClock;
  let declared: Map<string, number>;
  let events: DemotionEvent[];
  let held: Map<string, number>;
  let unsubscribe: () => void;

  beforeEach(() => {

    clock = new TestClock(BASE_TIME_MS);
    declared = new Map();
    events = [];
    held = new Map();
    resetSourceDemotion(clock);

    // The row's reader: each domain's declared limit and the streams PrismCast holds there, as the row sets them.
    const reader: ServiceStreamReader = { declaredLimit: (domain) => declared.get(domain), heldCount: (domain) => held.get(domain) ?? 0 };

    setServiceStreamReader(reader);
    unsubscribe = subscribeToDemotion((event) => { events.push(event); });
  });

  afterEach(() => {

    unsubscribe();
    resetSourceDemotion();
  });

  test("a learned limit reads at the limit while PrismCast holds as many streams there and below it while it holds fewer, the limit kept for the count's return", () => {

    held.set(LEARNED, 2);
    recordStreamLimit({ domain: LEARNED, held: 2 });

    assert.equal(readStreamLimit(LEARNED), "full", "the hit's count is the service's limit, which PrismCast holds");

    held.set(LEARNED, 1);
    noteStreamEnded(LEARNED);

    assert.equal(readStreamLimit(LEARNED), null, "a stream ended there reads the service below its limit");
    assert.deepEqual(readDemotionKeys().domains, [LEARNED], "while the memory keeps the limit");

    held.set(LEARNED, 2);
    noteStreamEstablished(LEARNED);

    assert.equal(readStreamLimit(LEARNED), "full", "so the reading returns when PrismCast holds as many there again");
    assert.deepEqual(events, [ { domain: LEARNED }, { domain: LEARNED }, { domain: LEARNED } ], "each turn of the reading publishes once");
  });

  test("an establishment past a learned limit drops it, since PrismCast holds more than the limit allowed", () => {

    held.set(LEARNED, 1);
    recordStreamLimit({ domain: LEARNED, held: 1 });
    held.set(LEARNED, 2);
    noteStreamEstablished(LEARNED);

    assert.equal(readStreamLimit(LEARNED), null, "the service reads below any limit");
    assert.deepEqual(readDemotionKeys().domains, [], "and the memory holds nothing for it");
  });

  test("a limit met with none held reads at the limit for HELD_NONE_MS and publishes its end, a second such hit restarting the window", () => {

    recordStreamLimit({ domain: MARKED, held: 0 });

    assert.equal(readStreamLimit(MARKED), "heldNone", "another device holds the service's slot");
    assert.equal(clock.pending, 1, "with one expiry armed");

    clock.advance(HELD_NONE_MS / 2);
    recordStreamLimit({ domain: MARKED, held: 0 });

    assert.equal(clock.pending, 1, "a second hit replaces the first's expiry");

    clock.advance(HELD_NONE_MS / 2);

    assert.equal(readStreamLimit(MARKED), "heldNone", "the first hit's window ends with the second still standing");

    clock.advance(HELD_NONE_MS / 2);

    assert.equal(readStreamLimit(MARKED), null, "the mark clears at the second hit's window's end");
    assert.equal(clock.pending, 0, "with no expiry left");
    assert.deepEqual(events, [ { domain: MARKED }, { domain: MARKED } ], "the mark's start and its end each publish once");
  });

  test("an establishment on the service clears a held-none mark at once, since a slot was free", () => {

    recordStreamLimit({ domain: MARKED, held: 0 });
    held.set(MARKED, 1);
    noteStreamEstablished(MARKED);

    assert.equal(readStreamLimit(MARKED), null, "the service reads below its limit");
    assert.equal(clock.pending, 0, "and the mark's expiry is disposed");
    assert.deepEqual(events, [ { domain: MARKED }, { domain: MARKED } ], "the mark and its clear each publish once");
  });

  test("a later hit with streams held stores them as the learned limit in place of a held-none mark", () => {

    recordStreamLimit({ domain: MARKED, held: 0 });
    held.set(MARKED, 1);
    recordStreamLimit({ domain: MARKED, held: 1 });

    assert.equal(readStreamLimit(MARKED), "full", "the hit's count is the limit, which PrismCast holds");
    assert.equal(clock.pending, 0, "and the mark's expiry is disposed");
  });

  test("clearStreamLimits forgets every limit and mark, disposing each expiry and publishing each reading it turns off", () => {

    declared.set(DECLARED, 1);
    held.set(DECLARED, 1);
    noteStreamEstablished(DECLARED);
    recordStreamLimit({ domain: MARKED, held: 0 });
    held.set(LEARNED, 1);
    recordStreamLimit({ domain: LEARNED, held: 1 });
    events.length = 0;

    clearStreamLimits();

    assert.equal(clock.pending, 0, "no expiry stands");
    assert.equal(readStreamLimit(MARKED), null, "the mark is forgotten");
    assert.equal(readStreamLimit(LEARNED), null, "and the learned limit");
    assert.equal(readStreamLimit(DECLARED), "full", "while a declared limit the count still reaches stays");
    assert.deepEqual(events, [ { domain: MARKED }, { domain: LEARNED } ], "each reading turned off publishes once, and the one still on publishes nothing");
    assert.deepEqual(readDemotionKeys().domains, [DECLARED], "the memory holding only the reading still published on");
  });

  test("a reading publishes only as it turns, so a count that moves within it, or a service with no limit known, publishes nothing", () => {

    declared.set(DECLARED, 1);
    held.set(DECLARED, 1);
    noteStreamEstablished(DECLARED);
    held.set(DECLARED, 2);
    noteStreamEstablished(DECLARED);
    held.set(DECLARED, 1);
    noteStreamEnded(DECLARED);
    held.set(DECLARED, 0);
    noteStreamEnded(DECLARED);
    held.set(LEARNED, 1);
    noteStreamEstablished(LEARNED);

    assert.deepEqual(events, [ { domain: DECLARED }, { domain: DECLARED } ], "the reading turns on at the first stream and off at the last, one event each");
  });

  test("a reset forgets every limit and the registered reader, disposing every mark's expiry and publishing nothing", () => {

    recordStreamLimit({ domain: MARKED, held: 0 });
    held.set(LEARNED, 1);
    recordStreamLimit({ domain: LEARNED, held: 1 });
    events.length = 0;

    resetSourceDemotion(clock);

    assert.equal(clock.pending, 0, "no expiry stands");
    assert.deepEqual(readDemotionKeys().domains, [], "the memory holds no domain");

    declared.set(DECLARED, 1);
    held.set(DECLARED, 1);

    assert.equal(readStreamLimit(DECLARED), null, "and with the reader forgotten no count is read");
    assert.deepEqual(events, [], "and the reset publishes nothing");
  });
});
