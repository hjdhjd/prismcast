/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * lifecycle.test.ts: Unit tests for the stream lifecycle module - the documented SSOT for stream termination. lifecycle.ts owns three concerns: the channel-name
 * to stream-id lookup index (channelToStreamId), the in-flight termination guard set (terminationInitiated), and the authoritative terminateStream() function that
 * tears down every resource associated with a stream. The terminateStream tests focus on the contract: safe repeated calls, registry removal, channel-mapping
 * cleanup, preroll-timer cancellation, abort-controller signaling, the capture stream's destroy ahead of segmenter.stop(), and "terminated" event emission.
 */
import type { FMP4SegmenterResult, KeyframeStats } from "./fmp4Segmenter.ts";
import { LOG, registerAbortController } from "../utils/index.ts";
import type { VideoClock, VideoRate } from "../capture/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { deleteChannelStreamId, getChannelStreamId, isTerminationInitiated, setChannelStreamId, terminateStream } from "./lifecycle.ts";
import { getNextStreamId, getStream, makePendingCaptureIdentity, registerStream } from "./registry.ts";
import { makeNativeIdentity, makeRegistryEntry } from "./registry.helpers.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureStream } from "../browser/index.ts";
import { EventEmitter } from "node:events";
import type { NativeProxy } from "../native/proxy.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import { VIDEO_RATE_EVENT } from "../capture/index.ts";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";
import { createRecoveryMetrics } from "./recovery.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { setGracefulShutdown } from "../browser/index.ts";

// The reference instant the rows that measure a stream's lifetime count from, so their expected durations read as offsets rather than absolute epochs.
const BASE = 1700000000000;

/* makeSegmenter returns a stub satisfying the FMP4SegmenterResult shape that lifecycle's terminateStream calls into. We track which methods were invoked so tests
 * can assert on the cleanup ordering. The keyframe statistics are empty unless a row states its own.
 */
function makeSegmenter(keyframeStats: Partial<KeyframeStats> = {}): { calls: string[]; segmenter: FMP4SegmenterResult } {

  const calls: string[] = [];

  const segmenter = {

    getInitSegment: () => null,
    getInitVersion: () => 0,
    getKeyframeStats: () => ({

      averageKeyframeIntervalMs: 0,
      indeterminateCount: 0,
      keyframeCount: 0,
      maxKeyframeIntervalMs: 0,
      minKeyframeIntervalMs: 0,
      nonKeyframeCount: 0,
      segmentsWithoutLeadingKeyframe: 0,
      ...keyframeStats
    }),
    getSegmentIndex: () => 0,
    getSessionStats: () => ({

      malformedMoofCount: 0,
      syncSpreadCount: 0,
      syncSpreadEpisodeCount: 0,
      syncSpreadMaxMs: 0,
      syncSpreadMinMs: 0,
      syncSpreadSumMs: 0,
      tabReplacementCount: 0
    }),
    getTrackTimestamps: () => new Map(),
    markDiscontinuity: () => { calls.push("markDiscontinuity"); },
    pipe: () => { calls.push("pipe"); },
    stop: () => { calls.push("stop"); }
  } as unknown as FMP4SegmenterResult;

  return { calls, segmenter };
}

// Synthetic capture handles a lifecycle test can supply to makeCaptureSession, and a rate report its capture stream makes; each is optional so a test provides
// only the part its assertion reads.
interface CaptureSessionParts {

  rawStream?: { destroy: () => void; destroyed: boolean };
  segmenter?: FMP4SegmenterResult;
  videoRate?: VideoRate;
}

/* makeCaptureSession builds a real CaptureSession over synthetic capture handles so the lifecycle tests exercise the production teardown path: terminateStream
 * disposes the session, which destroys the capture stream and stops the segmenter in order. Omitted parts get inert defaults. The capture stream is an event
 * emitter carrying its destroy members, the encoder its capture resolved, and a recording completion, start skew and video clock that never settle, because the
 * session listens for the stream's error and reads the encoder, the completion, the skew and the clock. A rate report the row states is emitted on that stream
 * once the session listens, as the capture's muxer emits one on a running recording.
 */
function makeCaptureSession(parts: CaptureSessionParts = {}): CaptureSession {

  const rawStream = parts.rawStream ?? { destroy: (): void => { /* inert default */ }, destroyed: false };
  const pending = { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), startSkewMs: Promise.withResolvers<number>().promise,
    stopped: Promise.withResolvers<undefined>().promise, videoClock: Promise.withResolvers<VideoClock>().promise };
  const rawCaptureStream = Object.assign(new EventEmitter(), rawStream, pending);
  const session = createCaptureSession({ rawCaptureStream: rawCaptureStream as unknown as CaptureStream });

  if(parts.segmenter) {

    session.attachSegmenter(parts.segmenter);
  }

  if(parts.videoRate) {

    rawCaptureStream.emit(VIDEO_RATE_EVENT, parts.videoRate);
  }

  return session;
}

describe("getChannelStreamId / setChannelStreamId / deleteChannelStreamId", () => {

  test("set then get round-trips a channel-to-stream mapping", () => {

    setChannelStreamId("alpha", 101);

    assert.equal(getChannelStreamId("alpha"), 101);

    deleteChannelStreamId("alpha");
  });

  test("returns undefined for unknown channels", () => {

    assert.equal(getChannelStreamId("never-set"), undefined);
  });

  test("delete removes the mapping", () => {

    setChannelStreamId("beta", 202);
    deleteChannelStreamId("beta");

    assert.equal(getChannelStreamId("beta"), undefined);
  });

  test("delete is a no-op for an unknown channel (repeat-safe)", () => {

    assert.doesNotThrow(() => {

      deleteChannelStreamId("never-existed");
    });
  });

  test("set with the same channel name overwrites the previous mapping", () => {

    setChannelStreamId("gamma", 1);
    setChannelStreamId("gamma", 2);

    assert.equal(getChannelStreamId("gamma"), 2, "second set wins");

    deleteChannelStreamId("gamma");
  });
});

describe("isTerminationInitiated", () => {

  test("returns false for streams that have not been terminated", () => {

    assert.equal(isTerminationInitiated(999), false);
  });

  test("returns false after a terminateStream call completes (the guard set is cleaned up)", () => {

    // The flag is set when terminateStream begins and cleared when it finishes. Since terminateStream runs synchronously, observing the flag transition requires
    // either intercepting mid-run (we don't have a hook) or trusting the post-run cleared state. We verify the cleared state here.
    const entry = makeRegistryEntry();

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test reason");

    assert.equal(isTerminationInitiated(entry.id), false, "flag cleared after termination completes");
  });
});

describe("terminateStream", () => {

  beforeEach(() => {

    // We disable graceful shutdown by default so the page-close branch executes if reached. Tests that need graceful shutdown enable it explicitly.
    setGracefulShutdown(false);
  });

  afterEach(() => {

    setGracefulShutdown(false);
  });

  test("removes the stream from the registry", () => {

    const entry = makeRegistryEntry();

    registerStream(entry);
    assert.notEqual(getStream(entry.id), undefined, "stream registered before termination");

    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(getStream(entry.id), undefined, "stream gone from registry after terminateStream");
  });

  test("removes the channel-to-stream mapping when it points at this stream", () => {

    const entry = makeRegistryEntry({ channelName: "delta" });

    registerStream(entry);
    setChannelStreamId("delta", entry.id);

    terminateStream(entry.id, "delta", "test");

    assert.equal(getChannelStreamId("delta"), undefined, "channel mapping cleaned up");
  });

  test("does NOT remove the channel-to-stream mapping when it points at a different stream", () => {

    // Defensive: if a fresh stream has already replaced this one in the channel mapping, we must not delete that fresh stream's mapping. Locks the
    // channelToStreamId.get(channelName) === streamId check.
    const oldId = getNextStreamId();
    const oldEntry = makeRegistryEntry({ channelName: "epsilon", id: oldId });

    registerStream(oldEntry);

    // Imagine a new stream took over the mapping while old was being torn down.
    setChannelStreamId("epsilon", oldId + 1);

    terminateStream(oldId, "epsilon", "test");

    assert.equal(getChannelStreamId("epsilon"), oldId + 1, "newer stream's mapping preserved");

    // Cleanup
    deleteChannelStreamId("epsilon");
  });

  test("calling twice does not crash and the second call is a no-op", () => {

    // The first call removes the registry entry, so the second finds nothing to dispose and segmenter.stop runs once. The terminationInitiated guard covers only a
    // re-entrant call during a termination already in progress, so this later sequential call still runs the index cleanup and logs a second summary. Locks the
    // contract that callers can issue redundant terminate calls without worrying about stack overflows or double-stop calls into the segmenter.
    const { calls, segmenter } = makeSegmenter();
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: makeCaptureSession({ segmenter }) } });

    registerStream(entry);

    terminateStream(entry.id, entry.channelName ?? "", "first");
    terminateStream(entry.id, entry.channelName ?? "", "second");

    assert.equal(calls.filter((c) => c === "stop").length, 1, "segmenter.stop called exactly once across two terminate calls");
  });

  test("reports the stream's lifetime in the termination summary, measured against the clock it is handed", (t: TestContext) => {

    // The summary's duration is the only place the entry's start instant is read, so the row drives it directly: an entry started 65 seconds before the clock's
    // reading has to log "1m 5s". The bound logger is intercepted at withStreamId, which is where terminateStream obtains it.
    const messages: string[] = [];
    const entry = makeRegistryEntry({ startTime: BASE - 65000 });

    t.mock.method(LOG, "withStreamId", () => ({

      debug: (): void => undefined,
      error: (): void => undefined,
      info: (message: string): void => { messages.push(message); },
      warn: (): void => undefined
    }));

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test", new TestClock(BASE));

    assert.equal(messages[0], "Stream ended after 1m 5s (test).", "the summary measures the entry's start against the supplied clock");
  });

  test("carries the resolution ladder's sentence on the end line of a stream whose only recoveries were the ladder's", (t: TestContext) => {

    // The stall ladder attempted nothing, and the resolution ladder issued one page reload that restored the picture. The end line carries the ladder's sentence
    // only because the summary reads the resolution ladder's steps beside the stall ladder's attempts, so a summary of the stall attempts alone drops it.
    const messages: string[] = [];
    const metrics = createRecoveryMetrics();
    const dispose = (): void => { /* The monitor double holds nothing to dispose. */ };

    metrics.resolution.pageReloads = 1;
    metrics.resolution.restoredByPageReload = 1;

    const monitor: NonNullable<StreamRegistryEntry["monitor"]> = { dispose, getMetrics: () => metrics, [Symbol.dispose]: dispose };
    const entry = makeRegistryEntry({ monitor, startTime: BASE - 65000 });

    t.mock.method(LOG, "withStreamId", () => ({

      debug: (): void => undefined,
      error: (): void => undefined,
      info: (message: string): void => { messages.push(message); },
      warn: (): void => undefined
    }));

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test", new TestClock(BASE));

    assert.equal(messages[0], "Stream ended after 1m 5s (test). Resolution recoveries: 1 (1x page navigation).",
      "the end line carries the resolution ladder's sentence though the stall ladder attempted nothing");
  });

  test("names the frame rate the capture's encoder settled on in the end line when it differs from the stream's setting", (t: TestContext) => {

    // The entry's settings ask for a higher frame rate than the one the capture's encoder retuned to, so the end line names the rate it encoded at, the page's,
    // and the rate the stream asked for.
    const messages: string[] = [];
    const captureSession = makeCaptureSession({ videoRate: { configuredFps: 30, deliveredFps: 29 } });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession }, settings: makeStreamSettings({ frameRate: 60 }),
      startTime: BASE - 65000 });

    t.mock.method(LOG, "withStreamId", () => ({

      debug: (): void => undefined,
      error: (): void => undefined,
      info: (message: string): void => { messages.push(message); },
      warn: (): void => undefined
    }));

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test", new TestClock(BASE));

    assert.equal(messages[0], "Stream ended after 1m 5s (test). Video encoded at 30 fps for a page delivering 29 fps, with 60 fps requested.",
      "the end line names the retuned rate, the page's and the requested rate after the duration");
  });

  test("leaves the end line plain when the rate the encoder settled on is the stream's setting", (t: TestContext) => {

    // The report reached the session, so the plain line is the comparison's answer rather than the answer of a rate that was never stored.
    const messages: string[] = [];
    const captureSession = makeCaptureSession({ videoRate: { configuredFps: 60, deliveredFps: 60 } });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession }, settings: makeStreamSettings({ frameRate: 60 }),
      startTime: BASE - 65000 });

    t.mock.method(LOG, "withStreamId", () => ({

      debug: (): void => undefined,
      error: (): void => undefined,
      info: (message: string): void => { messages.push(message); },
      warn: (): void => undefined
    }));

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test", new TestClock(BASE));

    assert.deepEqual(captureSession.videoRate, { configuredFps: 60, deliveredFps: 60 }, "precondition: the rate report reached the session");
    assert.equal(messages[0], "Stream ended after 1m 5s (test).", "a rate report equal to the setting adds nothing to the end line");
  });

  test("logs the keyframe statistics as their own streaming:segmenter debug line, apart from the end line", (t: TestContext) => {

    // The segmenter gathered statistics, so the end line stays plain and the statistics are their own debug line, the form the session summary takes beside it.
    const debugLines: unknown[][] = [];
    const messages: string[] = [];
    const { segmenter } = makeSegmenter({ averageKeyframeIntervalMs: 2000, keyframeCount: 3, maxKeyframeIntervalMs: 2000, minKeyframeIntervalMs: 2000 });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: makeCaptureSession({ segmenter }) },
      startTime: BASE - 65000 });

    t.mock.method(LOG, "withStreamId", () => ({

      debug: (...args: unknown[]): void => { debugLines.push(args); },
      error: (): void => undefined,
      info: (message: string): void => { messages.push(message); },
      warn: (): void => undefined
    }));

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test", new TestClock(BASE));

    assert.equal(messages[0], "Stream ended after 1m 5s (test).", "the end line carries no keyframe sentence");
    assert.deepEqual(debugLines.filter((line) => (line[0] === "streaming:segmenter") && String(line[2]).startsWith("Keyframes:")),
      [[ "streaming:segmenter", "%s", "Keyframes: 3 of 3 moofs (100.0%), interval 2.0-2.0s avg 2.0s." ]], "the statistics are their own debug line");
  });

  test("logs no keyframe line for a segmenter that gathered no statistics", (t: TestContext) => {

    // The segmenter gathers the statistics only while its debug category is on, so one that ran with it off has none, and the termination writes no line.
    const debugLines: unknown[][] = [];
    const { segmenter } = makeSegmenter();
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: makeCaptureSession({ segmenter }) } });

    t.mock.method(LOG, "withStreamId", () => ({

      debug: (...args: unknown[]): void => { debugLines.push(args); },
      error: (): void => undefined,
      info: (): void => undefined,
      warn: (): void => undefined
    }));

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(debugLines.filter((line) => String(line[2]).startsWith("Keyframes:")).length, 0, "no keyframe line");
  });

  test("cancels a pending preroll timer so it cannot fire after termination", () => {

    let timerFired = false;
    const clock = new TestClock();
    const entry = makeRegistryEntry();

    entry.hls.prerollTimer = clock.schedule(() => { timerFired = true; }, 10);
    registerStream(entry);

    terminateStream(entry.id, entry.channelName ?? "", "test");

    // The timer handle on the entry must be cleared.
    assert.equal(entry.hls.prerollTimer, null);

    // Advancing well past the original delay proves the disposal took: a handle that was merely nulled would still fire here.
    clock.advance(60);

    assert.equal(timerFired, false);
  });

  test("aborts a registered AbortController for the stream", () => {

    const controller = new AbortController();
    const entry = makeRegistryEntry({ streamIdStr: "alpha-12345" });

    registerAbortController("alpha-12345", controller);
    registerStream(entry);

    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(controller.signal.aborted, true, "abort controller signaled on termination");
  });

  test("destroys the raw capture stream when present", () => {

    // terminateStream disposes the capture session, which destroys the raw capture stream.
    let destroyed = false;
    const session = makeCaptureSession({ rawStream: { destroy: () => { destroyed = true; }, destroyed: false } });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: session } });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(destroyed, true, "rawCaptureStream.destroy called");
  });

  test("does NOT call destroy when the raw capture stream is already destroyed", () => {

    // Negative test: avoid double-destroy. The session's destroyed guard prevents re-firing the capture stream's close handler.
    let destroyed = false;
    const session = makeCaptureSession({ rawStream: { destroy: () => { destroyed = true; }, destroyed: true } });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: session } });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(destroyed, false, "destroy not called on already-destroyed stream");
  });

  test("destroys the capture stream and then stops the segmenter during cleanup", () => {

    // terminateStream disposes the capture session, which destroys the capture stream and stops the segmenter (the composite owns the destroy-before-stop order;
    // this test confirms terminateStream routes the teardown through it so both run, in that order).
    const { calls, segmenter } = makeSegmenter();
    const session = makeCaptureSession({ rawStream: { destroy: () => { calls.push("destroy"); }, destroyed: false }, segmenter });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: session } });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.deepEqual(calls.filter((call) => [ "destroy", "stop" ].includes(call)), [ "destroy", "stop" ], "the capture stream is destroyed, then the segmenter stopped");
  });

  test("disposes the monitor handle when present", () => {

    // terminateStream reads the monitor's metrics in the prologue and disposes the handle in disposeStreamResources. This test asserts that the handle's dispose runs.
    let monitorDisposed = false;
    const dispose = (): void => { monitorDisposed = true; };

    const monitor: NonNullable<StreamRegistryEntry["monitor"]> = {

      dispose,
      getMetrics: () => ({

        currentRecoveryMethod: null,
        currentRecoveryProgressTime: null,
        currentRecoveryStartTime: null,
        pageNavigationAttempts: 0,
        pageNavigationSuccesses: 0,
        playUnmuteAttempts: 0,
        playUnmuteSuccesses: 0,
        resolution: { accepted: 0, pageReloads: 0, restoredByPageReload: 0, restoredByTabReplacement: 0, tabReplacements: 0 },
        sourceReloadAttempts: 0,
        sourceReloadSuccesses: 0,
        tabReplacementAttempts: 0,
        tabReplacementSuccesses: 0,
        totalRecoveryTimeMs: 0
      }),
      [Symbol.dispose]: dispose
    };

    const entry = makeRegistryEntry({ monitor });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(monitorDisposed, true, "monitor.dispose invoked on termination");
  });

  test("emits a 'terminated' event on the segmentEmitter and removes all listeners", () => {

    let terminatedCount = 0;
    const entry = makeRegistryEntry();

    entry.hls.segmentEmitter.on("terminated", () => terminatedCount++);
    registerStream(entry);

    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(terminatedCount, 1, "terminated event fired once");
    assert.equal(entry.hls.segmentEmitter.listenerCount("terminated"), 0, "all listeners removed");
  });

  test("closes the page outside of graceful shutdown", () => {

    let closeCalled = false;
    const page = {

      close: async () => { closeCalled = true; },
      isClosed: () => false
    } as unknown as StreamRegistryEntry["page"];

    const entry = makeRegistryEntry({ page });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(closeCalled, true, "page.close called when not in graceful shutdown");
  });

  test("skips closing the page during graceful shutdown (avoid 'Target closed' error)", () => {

    // Negative test: during shutdown closeBrowser() handles every page; lifecycle must not double-close.
    setGracefulShutdown(true);

    let closeCalled = false;
    const page = {

      close: async () => { closeCalled = true; },
      isClosed: () => false
    } as unknown as StreamRegistryEntry["page"];

    const entry = makeRegistryEntry({ page });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(closeCalled, false, "page.close suppressed during graceful shutdown");
  });

  test("skips closing an already-closed page", () => {

    // Negative test: double-close on a closed page would throw "Target closed". The isClosed guard must prevent that.
    let closeCalled = false;
    const page = {

      close: async () => { closeCalled = true; },
      isClosed: () => true
    } as unknown as StreamRegistryEntry["page"];

    const entry = makeRegistryEntry({ page });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(closeCalled, false, "close not called on already-closed page");
  });

  test("is safe to call for a stream that was never registered", () => {

    // Negative test: terminateStream must not throw when given an unknown ID. The implementation does best-effort cleanup of the channel mapping and registry,
    // both of which are no-ops in this case.
    assert.doesNotThrow(() => {

      terminateStream(999999, "ghost-channel", "test");
    });
  });

  test("stops the native proxy when present", () => {

    let stopped = false;

    const nativeProxy = {

      getStats: () => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
      stop: () => { stopped = true; }
    } as unknown as NativeProxy;

    const entry = makeRegistryEntry({ identity: makeNativeIdentity({ nativeProxy }) });

    registerStream(entry);
    terminateStream(entry.id, entry.channelName ?? "", "test");

    assert.equal(stopped, true, "nativeProxy.stop invoked");
  });
});
