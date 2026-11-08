/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registry.test.ts: Unit tests for the stream registry SSOT. registry.ts owns the in-memory state for every active streaming session: the streamRegistry Map keyed by
 * numeric stream ID, the monotonic streamIdCounter, and the createHLSState/getStreamMemoryUsage helpers used across capture, native, and lifecycle code paths. These
 * tests lock the registry's contract: register/unregister round-trips, ID monotonicity, getAllStreams snapshot independence, lookup with getStream, byte counter
 * arithmetic in getStreamMemoryUsage, the established-stream predicate the impaired browser's relaunch waits on, and the shape of a freshly-minted HLSState.
 */
import { applyNativeQualityRefresh, cancelPrerollTimer, createHLSState, getAllStreams, getCaptureVideoRate, getNextStreamId, getStream, getStreamCount,
  getStreamMemoryUsage, getTotalSegmentMemory, hasEstablishedStreams, listStreamPages, makePendingCaptureIdentity, onStreamRegistered, registerStream,
  unregisterStream, updateLastAccess } from "./registry.ts";
import { beforeEach, describe, test } from "node:test";
import { makeNativeIdentity, makeRegistryEntry, makeSourceAttempt } from "./registry.helpers.ts";
import type { CaptureSession } from "./captureSession.ts";
import { LOG } from "../utils/index.ts";
import type { Nullable } from "../types/index.ts";
import type { Page } from "puppeteer-core";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { VideoRate } from "../capture/index.ts";
import assert from "node:assert/strict";

// The bits-per-second the native quality-refresh rows hand the registry and then read back off the entry's identity.
const REFRESHED_BANDWIDTH = 6000000;

/* clearRegistry removes any entries left behind by previous tests. The registry is module-scoped, so beforeEach in each describe must reset it to keep tests
 * independent. We iterate getAllStreams() and unregister each by id rather than reaching into private state, exercising the public API.
 */
function clearRegistry(): void {

  for(const entry of getAllStreams()) {

    unregisterStream(entry.id);
  }
}

describe("getNextStreamId", () => {

  test("returns strictly increasing values across sequential calls", () => {

    const a = getNextStreamId();
    const b = getNextStreamId();
    const c = getNextStreamId();

    assert.ok(b > a, "second ID must be greater than first");
    assert.ok(c > b, "third ID must be greater than second");
  });

  test("does not repeat IDs even across many invocations", () => {

    // Boundary: lock the no-collision contract by collecting 100 IDs and verifying their cardinality. The registry depends on this for its Map keying.
    const seen = new Set<number>();

    for(let i = 0; i < 100; i++) {

      seen.add(getNextStreamId());
    }

    assert.equal(seen.size, 100, "100 calls produced 100 distinct IDs");
  });
});

describe("registerStream / getStream", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("round-trips an entry through register and get", () => {

    const entry = makeRegistryEntry({ streamIdStr: "abc-1234" });

    registerStream(entry);

    const fetched = getStream(entry.id);

    assert.equal(fetched, entry, "getStream returns the same object reference");
    assert.equal(entry.streamIdStr, "abc-1234", "and it carries the registered fields");
  });

  test("returns undefined for an unknown stream ID", () => {

    // Negative test: looking up a never-registered ID must return undefined, not throw and not return a default.
    assert.equal(getStream(999999), undefined, "unknown ID returns undefined");
  });

  test("registering with the same ID twice replaces the existing entry", () => {

    // The registry is a Map, so set() overwrites. Locks the last-write-wins contract.
    const id = getNextStreamId();
    const first = makeRegistryEntry({ id, streamIdStr: "first" });
    const second = makeRegistryEntry({ id, streamIdStr: "second" });

    registerStream(first);
    registerStream(second);

    assert.equal(getStream(id)?.streamIdStr, "second", "second register replaces first");
    assert.equal(getStreamCount(), 1, "still only one entry in the registry");
  });
});

/* The registration report is how background work that must not run beside a stream hears one start, so each row reads what a subscriber sees from inside its
 * own listener: the entry already in the registry, nothing after the subscription ends, and a subscriber that throws kept away from the registration and from
 * the subscriber beside it.
 */
describe("onStreamRegistered", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("tells a subscriber of each registration once the entry is in the registry, and nothing after its subscription ends", () => {

    const entry = makeRegistryEntry();
    const seen: (number | undefined)[] = [];
    const unsubscribe = onStreamRegistered((): void => {

      seen.push(getStream(entry.id)?.id);
    });

    try {

      registerStream(entry);
    } finally {

      unsubscribe();
    }

    assert.deepEqual(seen, [entry.id], "the subscriber was told once, and found the entry in the registry from inside its listener");

    registerStream(makeRegistryEntry());

    assert.deepEqual(seen, [entry.id], "the registration after the subscription ended told it nothing");
  });

  test("keeps a subscriber that throws away from the registration and from the subscriber beside it", (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const entry = makeRegistryEntry();
    const told: number[] = [];
    const unsubscribeFailing = onStreamRegistered((): void => {

      throw new Error("The subscriber could not handle the registration.");
    });
    const unsubscribe = onStreamRegistered((): void => {

      told.push(getStreamCount());
    });

    try {

      assert.doesNotThrow(() => { registerStream(entry); }, "the registration completes whatever a subscriber does");
    } finally {

      unsubscribeFailing();
      unsubscribe();
    }

    assert.equal(getStream(entry.id), entry, "the entry is registered");
    assert.deepEqual(told, [1], "the subscriber behind the failing one was still told");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ "streaming:setup", "A stream-registration subscriber failed to handle the report: %s.",
      "The subscriber could not handle the registration" ]], "the failure is reported once at debug in the stream setup category");
  });
});

describe("unregisterStream", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("removes an entry so subsequent getStream returns undefined", () => {

    const entry = makeRegistryEntry();

    registerStream(entry);
    assert.equal(getStream(entry.id), entry, "registered before unregister");

    unregisterStream(entry.id);
    assert.equal(getStream(entry.id), undefined, "gone after unregister");
  });

  test("is a no-op when called with an unknown ID", () => {

    // Negative test: the registry must tolerate stale unregister calls (e.g., double cleanup paths) without throwing.
    assert.doesNotThrow(() => {

      unregisterStream(123456789);
    });
  });

  test("does not affect other registered entries", () => {

    const a = makeRegistryEntry({ streamIdStr: "a" });
    const b = makeRegistryEntry({ streamIdStr: "b" });

    registerStream(a);
    registerStream(b);

    unregisterStream(a.id);

    assert.equal(getStream(a.id), undefined, "a is gone");
    assert.equal(getStream(b.id), b, "b is still present");
    assert.equal(getStreamCount(), 1);
  });
});

describe("getAllStreams", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("returns an empty array when the registry is empty", () => {

    assert.deepEqual(getAllStreams(), []);
  });

  test("returns every registered entry", () => {

    const a = makeRegistryEntry();
    const b = makeRegistryEntry();
    const c = makeRegistryEntry();

    registerStream(a);
    registerStream(b);
    registerStream(c);

    const all = getAllStreams();

    assert.equal(all.length, 3);
    assert.ok(all.includes(a));
    assert.ok(all.includes(b));
    assert.ok(all.includes(c));
  });

  test("returns a snapshot - mutating the result does not modify the registry", () => {

    // The registry uses Array.from(map.values()) which produces a fresh array. Locks the snapshot contract so tests and callers don't accidentally mutate registry
    // state via the returned array.
    const entry = makeRegistryEntry();

    registerStream(entry);

    const snapshot = getAllStreams();

    snapshot.length = 0;

    assert.equal(getStreamCount(), 1, "registry unchanged by mutating the snapshot array");
    assert.equal(getStream(entry.id), entry, "entry still retrievable via getStream");
  });
});

describe("getStreamCount", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("returns 0 for an empty registry", () => {

    assert.equal(getStreamCount(), 0);
  });

  test("reflects each register and unregister", () => {

    const a = makeRegistryEntry();
    const b = makeRegistryEntry();

    registerStream(a);
    assert.equal(getStreamCount(), 1);

    registerStream(b);
    assert.equal(getStreamCount(), 2);

    unregisterStream(a.id);
    assert.equal(getStreamCount(), 1);

    unregisterStream(b.id);
    assert.equal(getStreamCount(), 0);
  });
});

describe("hasEstablishedStreams", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("returns false for an empty registry", () => {

    assert.equal(hasEstablishedStreams(), false, "nothing registered means nothing depends on the browser");
  });

  test("returns false for a pending entry that holds no page yet", () => {

    /* The case the whole predicate exists for. A tune refused its capture start releases its page and waits for the relaunch that would serve it, and its
     * registry entry is still there while it waits - so counting pending entries would leave that relaunch waiting on the very tune waiting for it.
     */
    registerStream(makeRegistryEntry());

    assert.equal(hasEstablishedStreams(), false, "an entry with no page is a tune in progress, not a claim on the browser");
  });

  test("returns true once an entry holds its page, in either mode", () => {

    // A capture reads its page's compositor output and a native relay keeps its page for re-establishment, so both depend on the browser that page lives in.
    const capture = makeRegistryEntry({ page: {} as unknown as Page });

    registerStream(capture);
    assert.equal(hasEstablishedStreams(), true, "a capture stream that holds its page is established");

    clearRegistry();
    registerStream(makeRegistryEntry({ identity: makeNativeIdentity(), page: {} as unknown as Page }));
    assert.equal(hasEstablishedStreams(), true, "and so is a native one");
  });

  test("finds an established entry that is not the first in a mixed registry", () => {

    // The case a first-entry-only implementation gets wrong: the established stream sits behind several pending ones.
    registerStream(makeRegistryEntry());
    registerStream(makeRegistryEntry());
    registerStream(makeRegistryEntry({ page: {} as unknown as Page }));

    assert.equal(hasEstablishedStreams(), true, "an established entry behind pending ones still counts");
  });

  test("drops back to false once the last established entry unregisters", () => {

    const entry = makeRegistryEntry({ page: {} as unknown as Page });

    registerStream(entry);
    unregisterStream(entry.id);

    assert.equal(hasEstablishedStreams(), false, "a torn-down stream leaves nothing depending on the browser");
  });
});

describe("updateLastAccess", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("sets lastPlaylistRequest to the supplied instant for a known stream", () => {

    const entry = makeRegistryEntry();

    entry.info.lastPlaylistRequest = 0;

    registerStream(entry);
    updateLastAccess(entry.id, 1700000000000);

    assert.equal(entry.info.lastPlaylistRequest, 1700000000000, "stamped to the instant the caller handed it");
  });

  test("is a no-op for an unknown stream", () => {

    // Negative test: calling updateLastAccess for an unregistered ID must not throw. This protects the idle-detection path from race conditions where a stream
    // terminates between client poll and registry lookup.
    assert.doesNotThrow(() => {

      updateLastAccess(999, 1700000000000);
    });
  });
});

describe("createHLSState", () => {

  test("returns an HLSState with empty segment storage and zero counters", () => {

    const state = createHLSState();

    assert.equal(state.audioPlaylist, "");
    assert.equal(state.audioSegmentBytes, 0);
    assert.equal(state.audioSegments.size, 0);
    assert.equal(state.currentInitNames.audio, null);
    assert.equal(state.currentInitNames.video, null);
    assert.equal(state.hasAudio, false);
    assert.equal(state.hasRealPlaylist, false);
    assert.equal(state.initSegment, null);
    assert.equal(state.initSegmentBytes, 0);
    assert.equal(state.initSegments.audio.size, 0);
    assert.equal(state.initSegments.video.size, 0);
    assert.equal(state.playlist, "");
    assert.equal(state.prerollBaseUrl, null);
    assert.equal(state.prerollSegmentCount, 0);
    assert.equal(state.prerollStartTime, null);
    assert.equal(state.prerollTimer, null);
    assert.equal(state.prerollVariant, null);
    assert.equal(state.resumePosition, null);
    assert.equal(state.segmentBytes, 0);
    assert.equal(state.segments.size, 0);
    assert.equal(state.setupFailure, null);
    assert.equal(state.videoPlaylist, "");
  });

  test("wires the initSegmentReady promise to its signal function", async () => {

    // Validates the Promise.withResolvers contract - calling signal resolves the promise. Used by MPEG-TS consumers to wait for codec configuration.
    const state = createHLSState();

    let resolved = false;

    void state.initSegmentReady.then(() => { resolved = true; });

    assert.equal(resolved, false, "promise unresolved before signal");

    state.signalInitSegmentReady();

    // Yield a microtask so .then can run.
    await Promise.resolve();

    assert.equal(resolved, true, "promise resolved after signal");
  });

  test("wires the playlistReady promise to its signal function", async () => {

    const state = createHLSState();

    let resolved = false;

    void state.playlistReady.then(() => { resolved = true; });

    state.signalPlaylistReady();

    await Promise.resolve();

    assert.equal(resolved, true, "playlistReady promise resolves after signal");
  });

  test("returns a new EventEmitter on each call (no shared emitter)", () => {

    // Two HLSStates must not share their segment emitter. Locks the per-stream isolation contract so MPEG-TS clients on stream A don't receive events from stream B.
    const a = createHLSState();
    const b = createHLSState();

    assert.notEqual(a.segmentEmitter, b.segmentEmitter, "fresh emitter per state");
  });

  test("the segment emitter has a max listener limit of 20", () => {

    // Locks the raised listener-leak warning threshold. Node's default of 10 only triggers a MaxListenersExceededWarning and never refuses a listener, so the limit is
    // raised to keep a normal multi-client stream from printing a spurious warning - if the implementation accidentally drops setMaxListeners, this test surfaces it.
    const state = createHLSState();

    assert.equal(state.segmentEmitter.getMaxListeners(), 20);
  });
});

describe("cancelPrerollTimer", () => {

  test("disarms an armed timer so its callback never runs and nulls the handle", () => {

    // Arm a timer on a virtual clock that flips a flag, cancel it, then advance well past the original delay. A helper that failed to dispose the handle would let
    // the callback run and flip the flag - this assertion fails against a broken no-op helper, which is what makes it tell a working helper from a broken one
    // rather than merely asserting the handle is null.
    const clock = new TestClock();
    const state = createHLSState();

    let fired = false;

    state.prerollTimer = clock.schedule(() => {

      fired = true;
    }, 20);

    cancelPrerollTimer(state);

    clock.advance(60);

    assert.equal(fired, false, "the cancelled timer's callback never ran");
    assert.equal(state.prerollTimer, null, "the timer handle is nulled after cancellation");
    assert.equal(clock.pending, 0, "the disarm left nothing on the timeline");
  });

  test("is a no-op when no timer is armed and leaves the handle null", () => {

    // A fresh state has a null handle; cancelling must neither throw nor invent a handle.
    const state = createHLSState();

    assert.equal(state.prerollTimer, null, "fresh state has no armed timer");

    assert.doesNotThrow(() => {

      cancelPrerollTimer(state);
    });

    assert.equal(state.prerollTimer, null, "the handle stays null after a no-op cancel");
  });
});

describe("getStreamMemoryUsage", () => {

  test("returns zero for a fresh entry with no segments", () => {

    const entry = makeRegistryEntry();
    const usage = getStreamMemoryUsage(entry);

    assert.equal(usage.initSegment, 0);
    assert.equal(usage.segments, 0);
    assert.equal(usage.total, 0);
  });

  test("reads init segment size from the buffer length", () => {

    const entry = makeRegistryEntry();

    entry.hls.initSegment = Buffer.alloc(1234);

    const usage = getStreamMemoryUsage(entry);

    assert.equal(usage.initSegment, 1234);
    assert.equal(usage.segments, 0);
    assert.equal(usage.total, 1234);
  });

  test("folds the native relay's named init bytes into the init breakdown and the total (T19)", () => {

    /* A native fMP4 relay holds its initialization segments in the per-track store with its own running counter, not in the single capture slot. Both must reach
     * the report or a relay's initialization memory is invisible forever.
     *
     * The expected figures are absolute rather than the total = initSegment + segments identity: the implementation computes that total inline from the very
     * fields being asserted, so the identity holds on an implementation that omits the named bytes entirely and distinguishes nothing on its own.
     */
    const entry = makeRegistryEntry();

    entry.hls.initSegment = Buffer.alloc(100);
    entry.hls.initSegmentBytes = 300 + 40;
    entry.hls.segmentBytes = 7000;
    entry.hls.audioSegmentBytes = 500;

    const usage = getStreamMemoryUsage(entry);

    assert.equal(usage.initSegment, 440, "the capture slot plus both stored initializations");
    assert.equal(usage.segments, 7500, "video plus audio segment bytes");
    assert.equal(usage.total, 7940, "the arithmetic sum of the two breakdown figures");
  });

  test("reads segment bytes from the running counters (O(1) read)", () => {

    // The implementation deliberately uses entry.hls.segmentBytes / audioSegmentBytes counters maintained by storeSegmentToMap, not iteration over the segment Map.
    // We verify that getStreamMemoryUsage trusts the counters - if the contract changes to iterate, this test catches it.
    const entry = makeRegistryEntry();

    entry.hls.segmentBytes = 500000;
    entry.hls.audioSegmentBytes = 100000;

    const usage = getStreamMemoryUsage(entry);

    assert.equal(usage.segments, 600000, "video + audio counters summed");
    assert.equal(usage.total, 600000, "no init -> total equals segments");
  });

  test("totals init plus video plus audio segment bytes", () => {

    const entry = makeRegistryEntry();

    entry.hls.initSegment = Buffer.alloc(1000);
    entry.hls.segmentBytes = 50000;
    entry.hls.audioSegmentBytes = 20000;

    const usage = getStreamMemoryUsage(entry);

    assert.equal(usage.initSegment, 1000);
    assert.equal(usage.segments, 70000);
    assert.equal(usage.total, 71000, "init (1000) + video (50000) + audio (20000)");
  });
});

describe("getTotalSegmentMemory", () => {

  beforeEach(() => {

    clearRegistry();
  });

  test("returns 0 when no streams are registered", () => {

    assert.equal(getTotalSegmentMemory(), 0);
  });

  test("sums memory across every registered stream", () => {

    const a = makeRegistryEntry();
    const b = makeRegistryEntry();

    a.hls.initSegment = Buffer.alloc(1000);
    a.hls.segmentBytes = 10000;

    b.hls.segmentBytes = 30000;
    b.hls.audioSegmentBytes = 5000;

    registerStream(a);
    registerStream(b);

    assert.equal(getTotalSegmentMemory(), 1000 + 10000 + 30000 + 5000, "sums every entry's total");
  });
});

describe("applyNativeQualityRefresh", () => {

  test("a native entry's quality members update in one within-variant replacement", () => {

    const entry = makeRegistryEntry({ identity: makeNativeIdentity({ nativeContainer: "fmp4" }) });
    const before = entry.identity;

    applyNativeQualityRefresh(entry, { bandwidth: REFRESHED_BANDWIDTH, codec: "HEVC", frameRate: 59.94, resolution: "1920x1080" });

    assert.notEqual(entry.identity, before, "the identity is replaced rather than mutated in place");
    assert.equal(entry.identity.mode, "native", "and stays native");
    assert.equal(entry.identity.captureCodec, "HEVC");
    assert.equal((entry.identity as { nativeBandwidth: number }).nativeBandwidth, REFRESHED_BANDWIDTH);
    assert.equal((entry.identity as { nativeFrameRate: Nullable<number> }).nativeFrameRate, 59.94);
    assert.equal((entry.identity as { nativeResolution: Nullable<string> }).nativeResolution, "1920x1080");
    assert.equal((entry.identity as { nativeContainer: unknown }).nativeContainer, "fmp4", "members the refresh does not name are carried across untouched");
  });

  test("a capture entry is left alone by a refresh that lands mid-fallback", () => {

    /* The guard is not decoration. A capture fallback declares the pending capture identity before it starts and leaves the relay running behind it, so a token
     * refresh completing inside that window arrives at an entry that is no longer native. Writing manifest quality onto a capture identity would be describing a
     * feed the stream is in the middle of abandoning; skipping is right in every case, and a fallback that fails restores the proxy whose next refresh writes it
     * again.
     */
    const entry = makeRegistryEntry();
    const before = entry.identity;

    applyNativeQualityRefresh(entry, { bandwidth: REFRESHED_BANDWIDTH, codec: "HEVC", frameRate: 59.94, resolution: "1920x1080" });

    assert.equal(entry.identity, before, "the capture identity is the same object it was");
    assert.equal(entry.identity.captureCodec, null, "and carries none of the refresh");
  });
});

describe("getCaptureVideoRate", () => {

  test("answers null for a native identity and for a pending capture, and the rate report its session holds for a capture identity", () => {

    // The session double is typed whole rather than cast, so the member the accessor reads is the one the session's own interface declares.
    const videoRate: VideoRate = Object.freeze({ configuredFps: 30, deliveredFps: 29 });
    const captureSession: CaptureSession = {

      attachSegmenter: (): void => { /* Nothing to wire on a double. */ },
      dispose: (): void => { /* Nothing to tear down. */ },
      disposed: false,
      encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),
      end: new AbortController().signal,
      ended: false,
      fault: (): void => { /* Nothing to fault on a double. */ },
      lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
      segmenter: null,
      videoRate,
      [Symbol.dispose]: (): void => { /* Nothing to tear down. */ }
    };

    assert.equal(getCaptureVideoRate(makeRegistryEntry({ identity: makeNativeIdentity() })), null, "a native stream encodes nothing locally");
    assert.equal(getCaptureVideoRate(makeRegistryEntry()), null, "and a pending capture has no encoder to retune");
    assert.equal(getCaptureVideoRate(makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession } })), videoRate,
      "while a capture answers the rate report its session holds");
  });
});

describe("listStreamPages", () => {

  // A settled record of an attempt that met a limit screen, as the walk writes it.
  const LIMIT_READING = { excused: true, kind: "next", marks: false, phrase: "is at its stream limit", reason: "limit" } as const;

  test("an established stream names the page it plays, at its URL, and a settled record names none", () => {

    const entry = makeRegistryEntry({ page: {} as unknown as Page, sourceAttempts: [makeSourceAttempt({ key: "played", outcome: { kind: "played" }, settledAt: 2000,
      url: "https://played.test/live" })], url: "https://played.test/live" });

    assert.deepEqual(listStreamPages(entry), [{ tuning: false, url: "https://played.test/live" }]);
  });

  test("an established stream with an attempt running on another service names that attempt's page beside its own, tuning", () => {

    const entry = makeRegistryEntry({ page: {} as unknown as Page, sourceAttempts: [makeSourceAttempt({ key: "candidate", url: "https://candidate.test/live" })],
      url: "https://played.test/live" });

    assert.deepEqual(listStreamPages(entry), [ { tuning: false, url: "https://played.test/live" }, { tuning: true, url: "https://candidate.test/live" } ]);
  });

  test("a pending ad-hoc stream, which records no attempt, names its registered URL, tuning", () => {

    assert.deepEqual(listStreamPages(makeRegistryEntry({ url: "https://ad-hoc.test/watch" })), [{ tuning: true, url: "https://ad-hoc.test/watch" }]);
  });

  test("a pending stream names its running attempt's page, and its settled record names none", () => {

    const entry = makeRegistryEntry({ sourceAttempts: [ makeSourceAttempt({ key: "first", outcome: LIMIT_READING, settledAt: 2000, url: "https://first.test/live" }),
      makeSourceAttempt({ key: "second", url: "https://second.test/live" }) ], url: "https://second.test/live" });

    assert.deepEqual(listStreamPages(entry), [{ tuning: true, url: "https://second.test/live" }]);
  });

  test("a record removed from the entry names no page", () => {

    const removed = makeSourceAttempt({ key: "retried", url: "https://retried.test/live" });
    const entry = makeRegistryEntry({ sourceAttempts: [removed], url: "https://registered.test/watch" });

    entry.sourceAttempts.splice(entry.sourceAttempts.indexOf(removed), 1);

    assert.deepEqual(listStreamPages(entry), [{ tuning: true, url: "https://registered.test/watch" }], "the stream's registered URL stands in for the removed record");
  });
});
