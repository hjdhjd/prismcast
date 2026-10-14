/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * monitor.test.ts: Unit tests for the playback health monitor. monitorPlaybackHealth takes its browser-boundary collaborators through MonitorDeps (the clock, the
 * capture-impairment mark, the acceleration answer and the window sync) and its recovery hand-offs through the onTabReplacement and onCircuitBreak callbacks, so the
 * coverage here is everything those injection points make drivable without a live Chrome: how the monitor schedules and bounds its health reads, what it does with
 * a read that fails or a recovery that finishes after the stream is already gone, the status it emits, the resolution ladder's decisions, and the tab-replacement
 * and breaker decisions on a browser that is or is not marked as unable to start captures. The assertions run the real module against a Page double and a virtual
 * clock, so what they exercise is the shipped code path, not a re-implementation of it.
 *
 * Two mechanics make that possible and are baked into every assertion below. The clock advances in steps no larger than one monitor interval, because a single large
 * step fires the interval once and silently skips the nested timer firings a real run would see. And microtasks are flushed between a settlement and the next
 * step, because a rejection surfacing through the evaluate wrapper, the tick's catch, and the dispatcher's finally needs one turn per link before the next tick
 * can observe the result.
 *
 * The clock each row drives is the one its deps carry. The monitor arms its tick through that clock and reads every grace window, every mark, and every recovery
 * instant from it, so one advance moves the whole timeline a row is asserting on and no platform timer is involved at all.
 *
 * Segment-health escalation and the native fallback are driven through the same injection points in monitor.twoPhase.test.ts. Only the browser-bound interiors
 * of the recovery actions - what tab replacement, source reload and fullscreen reinforcement do to a live page and its capture pipeline - need a real browser,
 * and stay with the e2e tier. The pure decision helpers the monitor rests on - checkCircuitBreaker, getIssueCategory, formatIssueType,
 * recordRecoveryAttempt/Success, getRecoveryMethod - live in recovery.ts and are covered by recovery.test.ts.
 */
import type { MonitorHandle, TabReplacementResult } from "./recovery.ts";
import { closePuppeteerStreamWssOnIdle, flushMicrotasks, makeFakePage } from "../testing.helpers.ts";
import { describe, test } from "node:test";
import { emitStreamAdded, emitStreamRemoved, subscribeToStatus } from "./statusEmitter.ts";
import { registerStream, unregisterStream } from "./registry.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureImpairment } from "../browser/index.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import { LOG } from "../utils/index.ts";
import type { MonitorDeps } from "./monitor.ts";
import type { Nullable } from "../types/index.ts";
import type { StreamSettings } from "../config/streamSettings.ts";
import type { StreamStatus } from "./statusEmitter.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeRegistryEntry } from "./registry.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { monitorPlaybackHealth } from "./monitor.ts";

// Schedule background-server cleanup on a 0ms unref'd timer that fires when the suite resolves so the runner can exit cleanly.
closePuppeteerStreamWssOnIdle();

// The surface the status rows' entries carry: a fitted size that is no preset's, so a projection that read the preset instead of the entry cannot report it.
const FITTED_SURFACE: CaptureSurface = { height: 576, reason: "fitted", width: 1024 };

// The cadence the monitor ticks at: the interval of the settings startMonitor hands every monitor, read from them rather than hard-coded, so an assertion that
// depends on the cadence steps in true intervals.
const MONITOR_INTERVAL = makeStreamSettings().monitorInterval;

// The evaluate wrapper's default bound, which is what detects a hung tab on the first read of a streak.
const DEFAULT_EVALUATE_TIMEOUT = 15000;

// The bound the monitor issues confirmation probes under once a timeout streak is open. Held here as a literal on purpose: the monitor's own constant is closure
// scoped, so asserting the contracted value from outside is what makes a change to it visible.
const UNRESPONSIVE_PROBE_TIMEOUT = 2000;

// A video state with no video element present, which is what sends the tick down the video-not-found ladder.
const NO_VIDEO = null;

// What the presence check returns when the DOM holds no video at all.
const NO_PRESENCE = { anyVideoExists: false, readyVideoFound: false, videoCount: 0 };

// What the validation read returns when the re-search finds no usable video.
const NOT_VALIDATED = { found: false };

/* A readable video state that costs the tick exactly one evaluate. The intrinsic dimensions are zero so resolution monitoring returns before it measures, and
 * readyState sits below the ready threshold so the fullscreen reinforcement block - the tick's other evaluate - is skipped. That keeps evaluate counts in the
 * assertions a direct reading of how many health reads the monitor issued.
 * @param currentTime - The playback position to report, so successive reads can show progression.
 * @returns The state object a getVideoState read resolves with.
 */
function readableState(currentTime: number): Record<string, unknown> {

  return {

    currentTime,
    ended: false,
    error: false,
    muted: false,
    networkState: 2,
    paused: false,
    readyState: 2,
    videoHeight: 0,
    videoWidth: 0,
    volume: 1
  };
}

/* A readable state carrying real intrinsic dimensions, so the resolution check runs its full body instead of returning at the zero-dimension guard. Every reading
 * is the same size, so the first one sets the stream's peak and each one after is full quality against it and triggers no recovery.
 * @param currentTime - The playback position to report, so successive reads can show progression.
 * @returns The state object a getVideoState read resolves with.
 */
function resolutionReadableState(currentTime: number): Record<string, unknown> {

  return { ...readableState(currentTime), videoHeight: 720, videoWidth: 1280 };
}

/**
 * Advances the row's clock, in steps no larger than one monitor interval, flushing microtasks after each step.
 * @param clock - The clock the row's monitor was started on.
 * @param totalMs - How far to advance.
 */
async function advance(clock: TestClock, totalMs: number): Promise<void> {

  let remaining = totalMs;

  while(remaining > 0) {

    const step = Math.min(remaining, MONITOR_INTERVAL);

    clock.advance(step);
    remaining -= step;

    // Sequential by definition: each step must let the work it caused settle before the next step fires.
    // eslint-disable-next-line no-await-in-loop
    await flushMicrotasks();
  }
}

// The impairment a marked browser reports, and the deps object that reports it. The recovery ladder consults this read before offering tab replacement, so
// substituting it is what lets an assertion drive the ladder's availability decision with no browser anywhere in the picture.
const IMPAIRED: CaptureImpairment = { reason: "Could not start video source", since: 0 };

/**
 * Builds the dependency set a marked browser reports through, over the row's own clock.
 * @param clock - The clock the monitor's tick and every instant it reads run on.
 * @returns The dependency set.
 */
function makeImpairedDeps(clock: TestClock): MonitorDeps {

  return {

    clock,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => IMPAIRED,
    isCaptureHardwareAccelerated: (): boolean => false,
    syncWindowVisibility: async (): Promise<void> => undefined
  };
}

/**
 * Builds the dependency set an unmarked browser reports through, over the row's own clock.
 * @param clock - The clock the monitor's tick and every instant it reads run on.
 * @returns The dependency set.
 */
function makeHealthyDeps(clock: TestClock): MonitorDeps {

  return {

    clock,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => null,
    isCaptureHardwareAccelerated: (): boolean => false,
    syncWindowVisibility: async (): Promise<void> => undefined
  };
}

/**
 * Starts a monitor against a Page double, with the minimal profile that keeps the tune path shallow: no channel selection, no iframe search, no click-to-play.
 * @param page - The Page double to monitor.
 * @param streamId - The stream id string for log context and abort lookup.
 * @param numericStreamId - The numeric stream id the status and registry lookups use.
 * @param clock - The clock this row drives. The monitor arms its tick on it and reads every instant from it, so the row's advances are the whole timeline.
 * @param options - The collaborators an assertion substitutes: a tab-replacement handler, a circuit-break stub, the browser-boundary deps, and the stream's
 *                  settings. Each defaults to what the monitor sees in the assertions written before they existed - no handler, a no-op break, the unmarked-browser
 *                  reads over the row's clock, and the default settings.
 * @returns The monitor handle.
 */
function startMonitor(page: ReturnType<typeof makeFakePage>["page"], streamId: string, numericStreamId: number, clock: TestClock, options: {
  deps?: MonitorDeps;
  onCircuitBreak?: () => void;
  onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>;
  settings?: StreamSettings;
} = {}): MonitorHandle {

  return monitorPlaybackHealth(page, page, makeProfile(), "https://monitor.test/watch", streamId, {

    channelName: "Monitor Test",
    numericStreamId,
    serviceName: "monitor-test",
    settings: options.settings ?? makeStreamSettings(),
    startTime: clock.now()
  }, options.onCircuitBreak ?? ((): void => { /* The circuit-break callback is not what these assertions exercise. */ }), options.onTabReplacement,
  options.deps ?? makeHealthyDeps(clock));
}

/**
 * Captures LOG.warn and LOG.error messages for the life of a test, returning the format strings in emission order. Capturing the format string rather than the
 * rendered line is enough to tell the monitor's messages apart and keeps the assertions independent of interpolated values.
 * @param t - The test context whose mock registry restores the methods at test end.
 * @returns The array the captured messages accumulate into.
 */
function captureLogs(t: TestContext): string[] {

  const messages: string[] = [];

  t.mock.method(LOG, "warn", (message: string) => { messages.push(message); });
  t.mock.method(LOG, "error", (message: string) => { messages.push(message); });

  return messages;
}

/**
 * Counts captured messages that begin with the supplied prefix.
 * @param messages - The captured messages.
 * @param prefix - The message prefix to count.
 * @returns How many messages start with the prefix.
 */
function countMessages(messages: string[], prefix: string): number {

  return messages.filter((message) => message.startsWith(prefix)).length;
}

describe("monitorPlaybackHealth", () => {

  test("is exported as a function with the documented signature", () => {

    // Smoke test: lock the public-API contract that other modules import. If a future refactor inadvertently turns monitorPlaybackHealth into a default export
    // or removes it, callers (notably setup.ts) break - this test surfaces the change.
    assert.equal(typeof monitorPlaybackHealth, "function", "monitorPlaybackHealth is a function");
  });

  test("runs one health read at a time: interval firings during an outstanding read are skipped", async () => {

    /* The incident this assertion exists for: a hung tab left one read outstanding for the full evaluate bound while the interval kept firing, and every firing that
     * landed in that window started another tick body against the same counters. Here the read is never answered, so any firing that dispatched a body would
     * show up as a second evaluate.
     */
    const clock = new TestClock();

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "serialize-1", 9001, clock);

    await advance(clock, MONITOR_INTERVAL * 5);

    assert.equal(fake.evaluations.length, 1, "five interval firings, one health read");

    // Answer the outstanding read. The next firing is then free to run, which is the other half of the contract: serialization must not starve the monitor.
    fake.evaluations[0]?.resolve(readableState(1));

    await flushMicrotasks();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(fake.evaluations.length, 2, "the next firing runs once the previous body settled");

    handle.dispose();
  });

  test("reports the surface the registered entry carries on every tick, whatever preset the running configuration holds", async () => {

    /* A stream's capture surface is decided once, when its entry registers, and carried for the stream's life, so the status reports the entry's surface rather
     * than a read of the preset. The entry's surface here is a fitted size no preset has, and the running preset moves to 4K between ticks: a projection that
     * read the preset on any tick would report a preset size.
     */
    const clock = new TestClock();

    const numericStreamId = 9010;
    const entry = makeRegistryEntry({ id: numericStreamId, surface: FITTED_SURFACE });
    const configured = CONFIG.streaming.qualityPreset;

    registerStream(entry);
    emitStreamAdded({ id: numericStreamId } as unknown as StreamStatus);

    const reported: Nullable<string>[] = [];

    const unsubscribe = subscribeToStatus((event, data) => {

      if((event === "streamHealthChanged") && ((data as StreamStatus).id === numericStreamId)) {

        reported.push((data as StreamStatus).captureResolution);
      }
    });

    try {

      const fake = makeFakePage({ clock });
      const handle = startMonitor(fake.page, "surface-read-1", numericStreamId, clock);

      // Four ticks, each answered with a healthy state carrying real intrinsic dimensions, so the resolution comparison runs its full body every time. The preset
      // moves after the first.
      for(let tick = 0; tick < 4; tick++) {

        // Sequential by definition: each tick's read must settle before the next firing.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
        fake.evaluations[tick]?.resolve(resolutionReadableState(tick + 1));

        // eslint-disable-next-line no-await-in-loop
        await flushMicrotasks();

        CONFIG.streaming.qualityPreset = "4k";
      }

      handle.dispose();

      assert.equal(fake.evaluations.length, 4, "four ticks issued four health reads");
      assert.ok(reported.length >= 4, "every tick emitted a status update");
      assert.deepEqual(new Set(reported), new Set(["1024x576"]), "every update reports the entry's surface and never the running preset");
    } finally {

      CONFIG.streaming.qualityPreset = configured;
      unsubscribe();
      unregisterStream(numericStreamId);
      emitStreamRemoved(numericStreamId);
    }
  });

  test("emits status on the firings it skips, so subscribers stay current during a long read", async () => {

    // The skip path is the common case under a hung tab, so it has to keep feeding the status stream that the web UI reads. The stream is registered with the
    // emitter first because the emitter drops updates for streams it has never seen.
    const clock = new TestClock();

    const numericStreamId = 9002;

    // The emitter reads only the id to register the stream, so an id-carrying literal is the whole fixture it needs.
    emitStreamAdded({ id: numericStreamId } as unknown as StreamStatus);

    let healthEvents = 0;

    const unsubscribe = subscribeToStatus((event) => {

      if(event === "streamHealthChanged") {

        healthEvents++;
      }
    });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "skip-status-1", numericStreamId, clock);

    await advance(clock, MONITOR_INTERVAL * 4);

    assert.equal(fake.evaluations.length, 1, "the read is still outstanding");
    assert.ok(healthEvents >= 3, "the skipped firings emitted status, giving " + String(healthEvents) + " updates");

    handle.dispose();
    unsubscribe();
    emitStreamRemoved(numericStreamId);
  });

  test("reports the source's own size beside the surface capture encodes at and the reason it has that size", async () => {

    /* The pair is the point: the surface and its reason come from the registered entry and the source size from the tick's own reading, so an operator can see
     * a source captured at a surface fitted to it. The fixture makes the source size and the surface differ - a 1920x1080 reading against a 1024x576 surface - so
     * a swap or a cross-derivation cannot pass by rendering the same number twice.
     */
    const clock = new TestClock();

    const numericStreamId = 9011;

    // The emitter drops updates for streams it has never seen, and the surface is the registry's, so the stream is registered with the emitter and the registry
    // before the monitor starts.
    registerStream(makeRegistryEntry({ id: numericStreamId, surface: FITTED_SURFACE }));
    emitStreamAdded({ id: numericStreamId } as unknown as StreamStatus);

    const payloads: StreamStatus[] = [];

    const unsubscribe = subscribeToStatus((event, data) => {

      if(event === "streamHealthChanged") {

        payloads.push(data as StreamStatus);
      }
    });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-report-1", numericStreamId, clock);

    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[0]?.resolve({ ...readableState(1), videoHeight: 1080, videoWidth: 1920 });
    await flushMicrotasks();

    const reported = payloads.at(-1);

    assert.ok(reported, "the tick emitted a status update");
    assert.equal(reported.sourceResolution, "1920x1080", "the source size is the reading the tick took");
    assert.equal(reported.captureResolution, "1024x576", "the capture size is the surface the entry carries");
    assert.equal(reported.captureSurfaceReason, "fitted", "with the reason the entry's surface has that size");

    handle.dispose();
    unsubscribe();
    unregisterStream(numericStreamId);
    emitStreamRemoved(numericStreamId);
  });

  test("never judges a source degraded for staying at the best it has ever delivered", async (t) => {

    /* The false-positive class this replaces: a 480x270 source read against a 1280x720 capture surface is 37 percent of it in either dimension, so the surface
     * comparison called forty steady readings a degradation and reloaded the page. Measured against the stream's own peak - which this source sets on its first
     * reading and then matches - the same forty readings are full quality.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-steady-1", 9012, clock);

    for(let tick = 0; tick < 40; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve({ ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    handle.dispose();

    assert.equal(countMessages(messages, "Video resolution has been degraded,"), 0, "a source at its own best is never judged degraded");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
  });

  test("tolerates a one-rung adaptive downshift without recovering against it", async (t) => {

    /* The exposure this threshold closes: sixteen readings at 1600x900 establish the peak, then the service steps one rung down to 1024x576 - 41 percent of
     * that peak by area, the ordinary pacing of an adaptive stream rather than a collapse. Every recovery the detector drives is a capture restart, so a dip of
     * this size has to be tolerated: no degradation warning and no recovery navigation across the same forty ticks that fire for a genuine collapse.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-onerung-1", 9014, clock);

    for(let tick = 0; tick < 40; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve((tick < 16) ? { ...readableState(tick + 1), videoHeight: 900, videoWidth: 1600 } :
        { ...readableState(tick + 1), videoHeight: 576, videoWidth: 1024 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    handle.dispose();

    assert.equal(countMessages(messages, "Video resolution has been degraded,"), 0, "a one-rung downshift is not a degradation");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
  });

  test("still recovers a drop to below half the picture the stream had been delivering", async (t) => {

    /* The other direction, and the behavior the detector exists for: sixteen readings at 1280x720 establish the peak, then the source sticks on 480x270 - 14
     * percent of that peak by area. The ladder's first step still fires, one reading count later than the grace window and the count threshold together allow,
     * and it issues exactly one page navigation.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-drop-1", 9013, clock);

    let warnTick = -1;

    for(let tick = 0; tick < 40; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve((tick < 16) ? resolutionReadableState(tick + 1) : { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();

      if(countMessages(messages, "Video resolution has been degraded,") > 0) {

        warnTick = tick;

        break;
      }
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded,"), 1, "the ladder warned exactly once");
    assert.equal(warnTick, 30, "the warn landed on the reading that crossed the count threshold");

    await flushMicrotasks();

    assert.equal(fake.navigations.length, 1, "the warn was followed by exactly one page navigation");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  });

  test("reports the degraded time from the stream's own monitor interval", async (t) => {

    /* The same drop on a stream that reads every second rather than at the default interval. The warning fires once the degraded readings reach the count
     * threshold, so the time it reports is that count of readings at this stream's interval - half what the same count reads at the default. A duration taken
     * from the default interval would report twice the time that passed.
     */
    const clock = new TestClock();
    const intervalMs = 1000;
    const degradedThreshold = 15;
    const warnings: { context: unknown; message: string }[] = [];

    t.mock.method(LOG, "warn", (message: string, context?: unknown): void => { warnings.push({ context, message }); });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-interval-1", 9014, clock, { settings: makeStreamSettings({ monitorInterval: intervalMs }) });
    const isDegradedWarning = (warning: { message: string }): boolean => warning.message.startsWith("Video resolution has been degraded,");

    for(let tick = 0; (tick < 80) && !warnings.some(isDegradedWarning); tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, intervalMs);
      fake.evaluations[tick]?.resolve((tick < 16) ? resolutionReadableState(tick + 1) : { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.deepEqual(warnings.find(isDegradedWarning)?.context, { degradedSeconds: (degradedThreshold * intervalMs) / 1000, method: "page navigation", peak: "1280x720",
      resolution: "480x270" }, "the warning carries the degraded time at this stream's interval beside the resolutions and the recovery it attempts");

    await flushMicrotasks();

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  });

  test("bounds a read issued during a timeout streak by the short confirmation probe", async (t) => {

    /* Both bounds are asserted here. The first read carries the full-length bound, which is what detects the hang. The read that follows carries the probe bound:
     * the streak is still open at that point, and a tab that answers evaluates at all answers well inside it. The two assertions bracket the contracted value -
     * a shorter bound would strike before the first assertion, and the full-length default would not have struck by the second.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "probe-1", 9003, clock);

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(fake.evaluations.length, 1, "the first firing issued a read");

    await advance(clock, DEFAULT_EVALUATE_TIMEOUT);

    assert.equal(countMessages(messages, "Monitor check timed out"), 1, "the full-length bound produced the first strike");

    // The next firing issues the confirmation probe. Its dispatch time is what the two bracketing advances below are measured from.
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(fake.evaluations.length, 2, "the streak's next read was issued");

    const probeIssuedAt = fake.evaluations[1]?.at ?? 0;

    assert.equal(probeIssuedAt, clock.now(), "the probe was issued at the current clock value");

    await advance(clock, UNRESPONSIVE_PROBE_TIMEOUT - 100);

    assert.equal(countMessages(messages, "Monitor check timed out"), 1, "the probe has not lapsed a hundred milliseconds short of its bound");

    await advance(clock, 200);

    assert.equal(countMessages(messages, "Monitor check timed out"), 2, "the probe lapsed at its bound rather than at the full-length default");

    handle.dispose();
  });

  test("routes a page-death read failure into a context re-search within the same tick", async () => {

    // A destroyed execution context means the video may simply live in a context other than the one the monitor holds, so the tick re-searches instead of
    // treating the failure as a dead player. The follow-up read inside the same tick is the re-search's validation of the context it found.
    const clock = new TestClock();

    const fake = makeFakePage({ onEvaluate: (call, index) => {

      if(index === 0) {

        call.reject(new Error("Execution context was destroyed, most likely because of a navigation"));
      }
    } });

    const handle = startMonitor(fake.page, "routing-1", 9004, clock);

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(fake.evaluations.length, 2, "the tick re-searched after the context died");

    handle.dispose();
  });

  test("does not route an unrelated failure into a context re-search, even when it carries a page-death word", async (t) => {

    /* The narrowing this asserts: "destroyed" on its own describes plenty of failures that have nothing to do with a dead page, and treating them as page death
     * sends real errors into recovery machinery built for something else. Such a failure belongs to the tick's general error handling instead, which is what
     * the single read and the failure log together show.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ onEvaluate: (call, index) => {

      if(index === 0) {

        call.reject(new Error("The object was destroyed elsewhere"));
      }
    } });

    const handle = startMonitor(fake.page, "routing-2", 9005, clock);

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(fake.evaluations.length, 1, "no re-search followed the unrelated failure");
    assert.equal(countMessages(messages, "Monitor check failed"), 1, "the failure went to the tick's general error handling");

    handle.dispose();
  });

  test("does not route a plain protocol failure into a context re-search", async (t) => {

    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ onEvaluate: (call, index) => {

      if(index === 0) {

        call.reject(new Error("Protocol error: something unrelated"));
      }
    } });

    const handle = startMonitor(fake.page, "routing-3", 9006, clock);

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(fake.evaluations.length, 1, "no re-search followed the protocol failure");
    assert.equal(countMessages(messages, "Monitor check failed"), 1, "the failure went to the tick's general error handling");

    handle.dispose();
  });

  test("applies nothing when a recovery finishes after the stream is already gone", async (t) => {

    /* The incident's core. The video-not-found ladder escalates to page navigation, the navigation is still in flight when the stream terminates, and the
     * navigation then fails. What must not happen is the resumption running anyway: it would mark a discontinuity, open a grace window, and tally a navigation
     * failure, all of them bookkeeping for a stream that has already ended. The distinguishing observable is the resumption's own log line - the recovery's
     * failure line above it still emits, which is what shows the recovery genuinely resumed rather than never running at all.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "stale-1", 9007, clock);

    // First pass down the ladder: no video, and no video element anywhere in the DOM.
    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[0]?.resolve(NO_VIDEO);
    await flushMicrotasks();

    assert.equal(fake.evaluations.length, 2, "the tick followed up with a presence check");

    fake.evaluations[1]?.resolve(NO_PRESENCE);
    await flushMicrotasks();

    // Second pass: the ladder re-searches the frames before it escalates.
    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[2]?.resolve(NO_VIDEO);
    await flushMicrotasks();
    fake.evaluations[3]?.resolve(NO_PRESENCE);
    await flushMicrotasks();

    assert.equal(fake.evaluations.length, 5, "the second pass re-searched for the video");

    fake.evaluations[4]?.resolve(NOT_VALIDATED);
    await flushMicrotasks();

    // Third pass: the ladder escalates to page navigation, which the double holds at its first navigation step.
    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[5]?.resolve(NO_VIDEO);
    await flushMicrotasks();
    fake.evaluations[6]?.resolve(NO_PRESENCE);
    await flushMicrotasks();

    assert.equal(fake.navigations.length, 1, "the ladder escalated to page navigation");

    // The stream terminates while the navigation is in flight, and the navigation then fails.
    handle.dispose();
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));
    await flushMicrotasks();

    assert.equal(countMessages(messages, "Failed to reinitialize video after page navigation"), 1, "the recovery resumed and reported its own failure");
    assert.equal(countMessages(messages, "Page navigation did not restore playback"), 0, "the resumption applied nothing after the stream was gone");
    assert.equal(handle.getMetrics().pageNavigationSuccesses, 0, "no recovery success was recorded");
  });
});

describe("monitorPlaybackHealth: tab replacement on a browser that can no longer start captures", () => {

  /* Drives a tab that has stopped answering evaluates past three timeout strikes. The first strike lapses at the full-length bound; the two that follow lapse at
   * the short confirmation probe, which is the cadence the streak assertion above bracket-proves.
   * @param clock - The clock the row's monitor runs on.
   * @param fake - The Page double whose evaluates are left pending.
   */
  async function driveToThirdTimeout(clock: TestClock, fake: ReturnType<typeof makeFakePage>): Promise<void> {

    await advance(clock, MONITOR_INTERVAL);
    await advance(clock, DEFAULT_EVALUATE_TIMEOUT);
    await advance(clock, MONITOR_INTERVAL);
    await advance(clock, UNRESPONSIVE_PROBE_TIMEOUT);
    await advance(clock, MONITOR_INTERVAL);
    await advance(clock, UNRESPONSIVE_PROBE_TIMEOUT);

    assert.ok(fake.evaluations.length >= 3, "three reads were issued, one per strike");
  }

  test("terminates a hung tab through the breaker rather than replacing it", async (t) => {

    /* The branch the mark makes reachable. A hung tab in a marked browser cannot be replaced - the replacement would start a capture the browser refuses - and
     * leaving it in the registry would hold open the very relaunch that would cure the browser. So the stream terminates: the recovering line is never logged, the
     * handler is never called, the breaker fires once, and the monitor stops issuing reads.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;
    let breaks = 0;

    const handle = startMonitor(fake.page, "impaired-unresponsive-1", 9101, clock, {

      deps: makeImpairedDeps(clock),
      onCircuitBreak: (): void => { breaks++; },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    });

    await driveToThirdTimeout(clock, fake);

    const readsAtTermination = fake.evaluations.length;

    assert.equal(replacements, 0, "the replacement handler was never called on a marked browser");
    assert.equal(countMessages(messages, "Tab unresponsive - recovering via"), 0, "and no recovery was announced");
    assert.equal(countMessages(messages, "Tab unresponsive and tab replacement is unavailable"), 1, "the termination was announced exactly once");
    assert.equal(breaks, 1, "and the breaker fired exactly once");

    await advance(clock, MONITOR_INTERVAL * 5);

    assert.equal(fake.evaluations.length, readsAtTermination, "no further read was issued after the stop");

    handle.dispose();
  });

  test("replaces the hung tab as usual when the browser can still start captures", async (t) => {

    // The mutation half. The identical drive against an unmarked browser takes the replacement path, which is what makes the assertion above a statement about the mark
    // rather than about the drive.
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;

    const handle = startMonitor(fake.page, "healthy-unresponsive-1", 9102, clock, {

      deps: makeHealthyDeps(clock),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    });

    await driveToThirdTimeout(clock, fake);

    assert.ok(replacements >= 1, "the replacement handler was called");
    assert.equal(countMessages(messages, "Tab unresponsive - recovering via"), 1, "and the recovery was announced once");
    assert.equal(countMessages(messages, "Tab unresponsive and tab replacement is unavailable"), 0, "with no termination line");

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: resolution escalation on a browser that can no longer start captures", () => {

  /* Builds a Page double that answers every read itself: the first sixteen readings at full size to establish the peak, every reading after them at 480x270, which
   * is fourteen percent of that peak by area. Navigations reject, so the ladder's first step completes as a failed reload and the second step becomes reachable.
   * @param clock - The clock the double stamps its issue times from.
   * @param establishing - How many readings report the peak size before the drop begins.
   * @returns The Page double.
   */
  function makeDegradingPage(clock: TestClock, establishing = 16): ReturnType<typeof makeFakePage> {

    let reads = 0;

    return makeFakePage({

      clock,
      onEvaluate: (call): void => {

        const index = reads++;

        call.resolve((index < establishing) ? resolutionReadableState(index + 1) : { ...readableState(index + 1), videoHeight: 270, videoWidth: 480 });
      },
      onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED")),
      onWaitForSelector: (call): void => call.resolve(null)
    });
  }

  /* Runs the monitor until the ladder announces its second step or the tick budget runs out. The budget covers the first step's count threshold, the grace window
   * it arms afterwards, and the second count threshold that follows.
   * @param clock - The clock the row's monitor runs on.
   * @param messages - The captured log messages.
   * @returns How many ticks ran.
   */
  async function runUntilSecondStep(clock: TestClock, messages: string[]): Promise<number> {

    for(let tick = 0; tick < 120; tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();

      if(countMessages(messages, "Video resolution is still degraded,") > 0) {

        return tick;
      }
    }

    return -1;
  }

  test("skips the ladder's tab-replacement step on a marked browser", async (t) => {

    /* The ladder's second step is a tab replacement, so on a marked browser it is unavailable and the ladder skips to acceptance. The first step still runs - the
     * page reload is unaffected by the mark - which is what makes the absence of the second step a decision rather than a stalled drive.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeDegradingPage(clock);

    let replacements = 0;

    const handle = startMonitor(fake.page, "impaired-resolution-1", 9103, clock, {

      deps: makeImpairedDeps(clock),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    });

    const reached = await runUntilSecondStep(clock, messages);

    assert.equal(reached, -1, "the ladder never announced its second step");
    assert.equal(countMessages(messages, "Video resolution has been degraded,"), 1, "though its first step ran, so the drive did reach the ladder");
    assert.equal(countMessages(messages, "Video resolution remains degraded"), 1, "and it skipped to acceptance, which is what proves the decision point was reached");
    assert.equal(replacements, 0, "and the replacement handler was never called");

    handle.dispose();
  });

  test("takes the ladder's tab-replacement step when the browser can still start captures", async (t) => {

    // The mutation half: the identical drive against an unmarked browser reaches the second step and calls the handler.
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeDegradingPage(clock);

    let replacements = 0;

    const handle = startMonitor(fake.page, "healthy-resolution-1", 9104, clock, {

      deps: makeHealthyDeps(clock),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    });

    const reached = await runUntilSecondStep(clock, messages);

    assert.notEqual(reached, -1, "the ladder announced its second step");
    assert.equal(countMessages(messages, "Video resolution is still degraded,"), 1, "exactly once");
    assert.ok(replacements >= 1, "and the replacement handler was called");

    handle.dispose();
  });
});
