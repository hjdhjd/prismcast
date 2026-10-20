/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * monitor.test.ts: Unit tests for the playback health monitor. monitorPlaybackHealth takes its browser-boundary collaborators through MonitorDeps (the clock, the
 * capture-impairment mark and the window sync) and its hand-offs to the stream's owner through its callbacks object (the circuit break,
 * the delivered-size recorder and the tab replacement), so the coverage here is everything those injection points make drivable without a live Chrome: how the
 * monitor schedules and bounds its health reads, what it does with a read that fails or a recovery that finishes after the stream is already gone, the status it
 * emits, the resolution ladder's decisions and the counts it keeps for the stream's end line, the first-minute observation and every recovery that disqualifies
 * it, and the tab-replacement and breaker decisions on a browser that is or is not marked as unable to start captures. The assertions run the real module
 * against a Page double and a virtual clock, so what they exercise is the shipped code path, not a re-implementation of it.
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
import type { DeliveredSizeEvent, MonitorHandle, TabReplacementResult } from "./recovery.ts";
import type { Nullable, PixelSize, ResolvedSiteProfile } from "../types/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import { emitStreamAdded, emitStreamRemoved, subscribeToStatus } from "./statusEmitter.ts";
import { flushMicrotasks, makeFakePage } from "../testing.helpers.ts";
import { makeNativeIdentity, makeRegistryEntry } from "./registry.helpers.ts";
import { makePendingCaptureIdentity, registerStream, unregisterStream } from "./registry.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureImpairment } from "../browser/index.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import type { FMP4SegmenterResult } from "./fmp4Segmenter.ts";
import { LOG } from "../utils/index.ts";
import type { MonitorDeps } from "./monitor.ts";
import type { NativeProxy } from "../native/proxy.ts";
import type { StreamSettings } from "../config/streamSettings.ts";
import type { StreamStatus } from "./statusEmitter.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { format } from "node:util";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { monitorPlaybackHealth } from "./monitor.ts";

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

// The resolution ladder's counts on a monitor whose ladder issued no step, the record a resolution row spreads the counts it expects over.
const NO_RESOLUTION_COUNTS = { accepted: 0, pageReloads: 0, restoredByPageReload: 0, restoredByTabReplacement: 0, tabReplacements: 0 };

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

// The step the observation rows advance their clock by. Half a second is short enough that the delays a recovery awaits inside a tick fire close to when they
// would, so each row's timeline reads the way a running monitor's does.
const OBSERVATION_STEP_MS = 500;

/**
 * Advances the row's clock in observation steps, letting the event loop settle after each. It is a near-duplicate of advance, kept apart because its step size
 * and its settle primitive serve the observation rows' long timelines, where recoveries run inside ticks: the half-second step fires each delay a recovery awaits
 * close to its instant, where a step of a whole monitor interval fires it late, and settle() yields a macrotask turn that lets a recovery's promise chain come to
 * rest however deep it runs, where the fixed count of microtask turns advance yields can stop partway down it.
 * @param options - The clock and how far to advance it.
 * @param options.clock - The clock the row's monitor runs on.
 * @param options.totalMs - How far to advance.
 */
async function advanceSettled({ clock, totalMs }: { clock: TestClock; totalMs: number }): Promise<void> {

  for(let elapsed = 0; elapsed < totalMs; elapsed += OBSERVATION_STEP_MS) {

    clock.advance(Math.min(OBSERVATION_STEP_MS, totalMs - elapsed));

    // Sequential by definition: each step must let the work it released settle before the next step fires.
    // eslint-disable-next-line no-await-in-loop
    await settle();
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
    syncWindowVisibility: async (): Promise<void> => undefined
  };
}

/**
 * Starts a monitor against a Page double, with the minimal profile that keeps the tune path shallow: no channel selection, no iframe search, no click-to-play.
 * @param page - The Page double to monitor.
 * @param streamId - The stream id string for log context and abort lookup.
 * @param numericStreamId - The numeric stream id the status and registry lookups use.
 * @param clock - The clock this row drives. The monitor arms its tick on it and reads every instant from it, so the row's advances are the whole timeline.
 * @param options - The collaborators an assertion substitutes: the callbacks the monitor hands off to (a circuit-break stub, a delivered-size recorder, a
 *                  tab-replacement handler), the browser-boundary deps, the site profile, and the stream's settings. Each is optional and defaults to a no-op
 *                  break, no recorder, no handler, the unmarked-browser reads over the row's clock, the minimal profile, and the default settings.
 * @returns The monitor handle.
 */
function startMonitor(page: ReturnType<typeof makeFakePage>["page"], streamId: string, numericStreamId: number, clock: TestClock, options: {
  deps?: MonitorDeps;
  onCircuitBreak?: () => void;
  onDeliveredSize?: (event: DeliveredSizeEvent) => void;
  onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>;
  profile?: ResolvedSiteProfile;
  settings?: StreamSettings;
} = {}): MonitorHandle {

  return monitorPlaybackHealth(page, page, options.profile ?? makeProfile(), "https://monitor.test/watch", streamId, {

    channelName: "Monitor Test",
    numericStreamId,
    serviceName: "monitor-test",
    settings: options.settings ?? makeStreamSettings(),
    startTime: clock.now()
  }, {

    onCircuitBreak: options.onCircuitBreak ?? ((): void => { /* The circuit-break callback is not what these assertions exercise. */ }),
    onDeliveredSize: options.onDeliveredSize,
    onTabReplacement: options.onTabReplacement
  }, options.deps ?? makeHealthyDeps(clock));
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
 * Captures LOG.warn, LOG.error and LOG.info lines for the life of a test, each rendered the way the logger renders it, in emission order. A row reads these
 * rather than captureLogs when it asserts on an info line, on the values a line interpolates, or on where a line falls against the warnings around it.
 * @param t - The test context whose mock registry restores the methods at test end.
 * @returns The array the rendered lines accumulate into.
 */
function captureRenderedLogs(t: TestContext): string[] {

  const lines: string[] = [];
  const record = (message: string, ...args: unknown[]): void => { lines.push(format(message, ...args)); };

  t.mock.method(LOG, "warn", record);
  t.mock.method(LOG, "error", record);
  t.mock.method(LOG, "info", record);

  return lines;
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

  test("reports the frame rate the capture's encoder settled on beside the rate the page delivered", async () => {

    /* The frame rates are the encoder's latest rate report, which the capture session holds and the status reads through the registry. The fixture's rates
     * differ, so a projection that swapped them or reported one in the other's place cannot pass. The session double is typed whole rather than cast, so the
     * member the projection reads is the one the session's own interface declares.
     */
    const clock = new TestClock();

    const numericStreamId = 9008;
    const captureSession: CaptureSession = {

      attachSegmenter: (): void => { /* Nothing to wire on a double. */ },
      dispose: (): void => { /* Nothing to tear down. */ },
      disposed: false,
      encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),
      end: new AbortController().signal,
      ended: false,
      fault: (): void => { /* Nothing to fault on a double. */ },
      segmenter: null,
      videoRate: Object.freeze({ configuredFps: 30, deliveredFps: 29 }),
      [Symbol.dispose]: (): void => { /* Nothing to tear down. */ }
    };

    // The emitter drops updates for streams it has never seen, and the rate is the registry's, so the stream is registered with the emitter and the registry
    // before the monitor starts.
    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession } }));
    emitStreamAdded({ id: numericStreamId } as unknown as StreamStatus);

    const payloads: StreamStatus[] = [];

    const unsubscribe = subscribeToStatus((event, data) => {

      if((event === "streamHealthChanged") && ((data as StreamStatus).id === numericStreamId)) {

        payloads.push(data as StreamStatus);
      }
    });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "frame-rate-report-1", numericStreamId, clock);

    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[0]?.resolve(readableState(1));
    await flushMicrotasks();

    const reported = payloads.at(-1);

    assert.ok(reported, "the tick emitted a status update");
    assert.equal(reported.captureFrameRate, 30, "the capture's frame rate is the one its encoder settled on");
    assert.equal(reported.sourceFrameRate, 29, "beside the rate the page delivered");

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

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 0, "a source at its own best is never judged degraded");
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

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 0, "a one-rung downshift is not a degradation");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
  });

  test("tolerates the field's pacing dip from a 1080p peak without recovering against it", async (t) => {

    /* The dip the field reads on CNN's player: sixteen readings at 1920x1080 establish the peak, then the player paces itself one rung down to 1024x576 - 28
     * percent of that peak by area - and climbs back on its own. Each step of the ladder is a capture restart, so this dip has to be tolerated too: no
     * degradation warning and no recovery navigation across the same forty ticks the one-rung row drives.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-pacing-1", 9016, clock);

    for(let tick = 0; tick < 40; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve((tick < 16) ? { ...readableState(tick + 1), videoHeight: 1080, videoWidth: 1920 } :
        { ...readableState(tick + 1), videoHeight: 576, videoWidth: 1024 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    handle.dispose();

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 0, "the field's pacing dip is not a degradation");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
    assert.deepEqual(handle.getMetrics().resolution, NO_RESOLUTION_COUNTS, "and the resolution ladder counted nothing");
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

      if(countMessages(messages, "Video resolution has been degraded to") > 0) {

        warnTick = tick;

        break;
      }
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 1, "the ladder warned exactly once");
    assert.equal(warnTick, 30, "the warn landed on the reading that crossed the count threshold");

    await flushMicrotasks();

    assert.equal(fake.navigations.length, 1, "the warn was followed by exactly one page navigation");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  });

  test("still recovers the field's collapse from a 1080p peak", async (t) => {

    /* The collapse the ladder is kept for: sixteen readings at 1920x1080 establish the peak, then the player sticks on 480x270 - 6 percent of that peak by
     * area - for fifteen readings, which is the count threshold. The fifteenth fires the ladder's first step: one degradation warning and one page navigation.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-collapse-1", 9017, clock);

    for(let tick = 0; tick < 31; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve((tick < 16) ? { ...readableState(tick + 1), videoHeight: 1080, videoWidth: 1920 } :
        { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 1, "the collapse is a degradation, warned once");
    assert.equal(fake.navigations.length, 1, "and recovered by one page navigation");
    assert.equal(handle.getMetrics().resolution.pageReloads, 1, "the ladder counted its page reload while the reload is still in flight");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();

    assert.deepEqual(handle.getMetrics().resolution, { ...NO_RESOLUTION_COUNTS, pageReloads: 1 }, "and the failed reload counted no restore");
  });

  test("reports the degraded time from the stream's own monitor interval", async (t) => {

    /* The same drop on a stream that reads every second rather than at the default interval. The warning fires once the degraded readings reach the count
     * threshold, so the time it reports is that count of readings at this stream's interval - half what the same count reads at the default. A duration taken
     * from the default interval would report twice the time that passed.
     */
    const clock = new TestClock();
    const intervalMs = 1000;
    const degradedThreshold = 15;
    const warnings: { args: unknown[]; message: string }[] = [];

    t.mock.method(LOG, "warn", (message: string, ...args: unknown[]): void => { warnings.push({ args, message }); });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-interval-1", 9014, clock, { settings: makeStreamSettings({ monitorInterval: intervalMs }) });
    const isDegradedWarning = (warning: { message: string }): boolean => warning.message.startsWith("Video resolution has been degraded to");

    for(let tick = 0; (tick < 80) && !warnings.some(isDegradedWarning); tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, intervalMs);
      fake.evaluations[tick]?.resolve((tick < 16) ? resolutionReadableState(tick + 1) : { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.deepEqual(warnings.find(isDegradedWarning)?.args, [ "480x270", "1280x720", (degradedThreshold * intervalMs) / 1000, "page navigation" ],
      "the warning carries the degraded time at this stream's interval beside the resolutions and the recovery it attempts");

    await flushMicrotasks();

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  });

  test("counts only consecutive degraded readings, so a reading back at the peak ends the run", async (t) => {

    /* Sixteen readings at 1280x720 establish the peak, then the source dips to 480x270 for ten readings at a time with one reading back at the peak between the
     * runs, the shape of an ad break's low rendition healing on its own. No run reaches the count threshold, so the ladder never fires, where a count carried
     * across the good readings would reach it inside the second run, and each run that heals logs the self-healed line once. Fifteen dips in a row afterwards do
     * fire the ladder, which shows the drive reaches it, and the drive runs on past the failed reload until that run too climbs back, so the run the ladder acted
     * on is seen to end with the restore line and never the self-healed one.
     */
    const clock = new TestClock();

    const messages = captureRenderedLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-reset-1", 9015, clock);
    const dip = (tick: number): Record<string, unknown> => ({ ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });
    const interleaved = (tick: number): Record<string, unknown> => ((tick < 16) || (((tick - 16) % 11) === 10)) ? resolutionReadableState(tick + 1) : dip(tick);

    for(let tick = 0; tick < 49; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve(interleaved(tick));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 0, "no run of dips between readings at the peak reached the threshold");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
    assert.equal(countMessages(messages, "Video resolution recovered on its own"), 3, "and each run that healed on its own logged the self-healed line once");

    for(let tick = 49; tick < 64; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve(dip(tick));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 1, "fifteen dips in a row reached the threshold");
    assert.equal(fake.navigations.length, 1, "and issued one page navigation");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the drive goes on.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    // The dips go on through the grace window the failed reload armed, three are counted after it, and the picture then climbs back to the peak.
    for(let tick = 64; tick < 84; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve((tick < 81) ? dip(tick) : resolutionReadableState(tick + 1));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    handle.dispose();

    const triggerIndex = messages.findIndex((message) => message.startsWith("Video resolution has been degraded to"));

    assert.equal(countMessages(messages, "Video resolution restored to"), 1, "precondition: the run the ladder acted on climbed back and logged the restore line");
    assert.equal(countMessages(messages.slice(triggerIndex), "Video resolution recovered on its own"), 0, "and the self-healed line was never logged after the trigger");
    assert.deepEqual(handle.getMetrics().resolution, { ...NO_RESOLUTION_COUNTS, pageReloads: 1, restoredByPageReload: 1 },
      "and the restore was counted against the page reload the line names");
  });

  test("logs a counted run that heals on its own once, naming the reading it climbed to, its length, its rung and the peak", async (t) => {

    /* Sixteen readings at 1280x720 establish the peak, five readings at 480x270 are counted past the grace window, and the picture climbs back to the peak with
     * no ladder step issued. The run's only trace is one self-healed line, its sizes written in the form the trigger warning of the same run would take and its
     * length the time five readings take at the default interval. The healthy readings after it log nothing more, because only a counted run ends in the line.
     */
    const clock = new TestClock();

    const lines = captureRenderedLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-healed-1", 9018, clock);

    for(let tick = 0; tick < 30; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve(((tick >= 16) && (tick < 21)) ? { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 } :
        resolutionReadableState(tick + 1));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    handle.dispose();

    assert.deepEqual(lines.filter((line) => line.startsWith("Video resolution recovered on its own")),
      ["Video resolution recovered on its own to 1280x720 after 10 seconds at 480x270 (peak 1280x720)."], "the run logged exactly one self-healed line");
    assert.equal(countMessages(lines, "Video resolution has been degraded to"), 0, "and no trigger line, because the run never reached the count threshold");
  });

  test("logs nothing for dips inside the grace window, which count no reading", async (t) => {

    /* The same drive with the five dips inside the thirty-second grace window from the monitor's start: five readings at the peak, five at 480x270, then the
     * peak again. A dip inside the window counts nothing, so no run begins and the climb back logs no self-healed line.
     */
    const clock = new TestClock();

    const lines = captureRenderedLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-healed-grace-1", 9019, clock);

    for(let tick = 0; tick < 30; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve(((tick >= 5) && (tick < 10)) ? { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 } :
        resolutionReadableState(tick + 1));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    handle.dispose();

    assert.equal(fake.evaluations.length, 30, "precondition: every tick took its reading");
    assert.equal(countMessages(lines, "Video resolution recovered on its own"), 0, "no run was counted, so none healed");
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

    /* A destroyed execution context means the video may simply live in a context other than the one the monitor holds, so the tick re-searches instead of
     * treating the failure as a dead player. The follow-up read inside the same tick is the re-search's validation of the context it found, and it finds the
     * video, so the tick adopts that context and finishes inside the row...a validation left unanswered would keep its evaluate bound armed on the system clock,
     * and the video-not-found ladder behind its lapse would arm another, holding the test process after the row returns until the last of them lapses.
     */
    const clock = new TestClock();

    const fake = makeFakePage({ onEvaluate: (call, index) => {

      if(index === 0) {

        call.reject(new Error("Execution context was destroyed, most likely because of a navigation"));
      } else if(index === 1) {

        call.resolve({ found: true, readyState: 4 });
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

describe("monitorPlaybackHealth: the circuit breaker across a tab replacement", () => {

  /**
   * Drives a stream whose recording dies, is replaced onto a live recording, plays for the given stretch, and then dies again, and reports what the second death
   * met: the replacement handler, or the breaker. Every read is answered at once with a progressing video, so every tick runs to completion inside its firing.
   * Each replacement's tune runs longer than the sustained window before the swap, the clock moving while the handler holds the tick, so the healthy stretch is
   * measured from the swap's success: a stretch measured from the attempt's start would clear the count on the first healthy tick after the swap.
   * @param options - The healthy stretch between the deaths and the stream id the drive registers under.
   * @param options.healthyMs - How long the replaced stream plays before its recording dies again.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @returns How many times the breaker fired and the replacement handler was reached.
   */
  async function driveSecondDeath({ healthyMs, numericStreamId }: { healthyMs: number; numericStreamId: number }): Promise<{ breaks: number; replacements: number }> {

    const clock = new TestClock();

    // A tune longer than the sustained window, which every replacement spends before its swap.
    const tuneMs = CONFIG.playback.sustainedPlaybackRequired + MONITOR_INTERVAL;

    let ended = true;
    let playhead = 0;
    let segmentIndex = 0;
    let breaks = 0;
    let replacements = 0;

    // The session reads ended through a getter over the row's flag, so the drive can end the recording on its schedule, and its segmenter's index advances on every
    // read, so the staleness trigger stays quiet across the healthy stretch.
    const segmenter = { getSegmentIndex: (): number => ++segmentIndex } as unknown as FMP4SegmenterResult;
    const session = {

      attachSegmenter: (): void => undefined,
      dispose: (): void => undefined,
      disposed: false,
      encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),

      get ended(): boolean {

        return ended;
      },

      segmenter,
      [Symbol.dispose]: (): void => undefined
    } as unknown as CaptureSession;

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession: session } }));

    const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(readableState(++playhead)); } });
    const handle = startMonitor(fake.page, "breaker-sustained-" + String(numericStreamId), numericStreamId, clock, {

      onCircuitBreak: (): void => { breaks++; },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        // The tune spends its length on the row's clock before the swap. The handler first yields, so the advance runs after the firing that started this tick
        // has returned rather than inside it.
        await Promise.resolve();
        clock.advance(tuneMs);

        // Stands in for the real handler's swap onto a fresh recording, which plays until the drive ends it.
        ended = false;

        return { context: fake.page, page: fake.page };
      }
    });

    try {

      await advanceSettled({ clock, totalMs: MONITOR_INTERVAL });

      assert.equal(replacements, 1, "precondition: the first death was answered by a replacement on the first tick");

      await advanceSettled({ clock, totalMs: healthyMs });

      ended = true;

      await advanceSettled({ clock, totalMs: MONITOR_INTERVAL });

      return { breaks, replacements };
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }
  }

  test("a replaced stream that plays the sustained window clears its breaker count", async (t) => {

    /* A tab replacement's success zeroes the escalation level and leaves the circuit breaker counting, so the sustained-healthy reset reads the breaker's count
     * as well, and a replaced stream that then plays the sustained window clears the death the breaker counted. The breaker trips at its second failure here.
     * The control is the same drive with a stretch that clears the recovery grace but not the sustained window: its second death trips the breaker on the count
     * the swap left, which is what shows the subject's count was there to clear. Each replacement's tune outlasts the sustained window, so the control also
     * reads the window measured from the swap's success: measured from the attempt's start, the tune alone would have cleared the control's count.
     */
    const messages = captureLogs(t);
    const threshold = CONFIG.recovery.circuitBreakerThreshold;

    CONFIG.recovery.circuitBreakerThreshold = 2;

    try {

      const control = await driveSecondDeath({ healthyMs: CONFIG.playback.sustainedPlaybackRequired / 2, numericStreamId: 9121 });

      assert.equal(control.breaks, 1, "the control's second death tripped the breaker on the count the swap left, its window measured from the swap's success");
      assert.equal(control.replacements, 1, "with no second replacement");

      const subject = await driveSecondDeath({ healthyMs: CONFIG.playback.sustainedPlaybackRequired + (2 * MONITOR_INTERVAL), numericStreamId: 9122 });

      assert.equal(subject.breaks, 0, "the subject's sustained stretch cleared the count, so its second death did not trip the breaker");
      assert.equal(subject.replacements, 2, "and was answered by a replacement instead");
      assert.equal(countMessages(messages, "Recovery failed after"), 1, "the one trip line is the control's");
    } finally {

      CONFIG.recovery.circuitBreakerThreshold = threshold;
    }
  });
});

describe("monitorPlaybackHealth: resolution escalation on a browser that can no longer start captures", () => {

  /* Builds a Page double that answers every read itself: the first sixteen readings at full size to establish the peak, every reading after them at 480x270, which
   * is fourteen percent of that peak by area. Navigations reject, so the ladder's first step completes as a failed reload and the second step becomes reachable.
   * A row that climbs the picture past the peak flips its climbed reader, and every reading after that reports 1920x1080.
   * @param clock - The clock the double stamps its issue times from.
   * @param establishing - How many readings report the peak size before the drop begins.
   * @param climbed - Whether the picture has climbed past the peak, read at every reading. A row that never climbs leaves it answering false.
   * @returns The Page double.
   */
  function makeDegradingPage(clock: TestClock, establishing = 16, climbed = (): boolean => false): ReturnType<typeof makeFakePage> {

    let reads = 0;

    return makeFakePage({

      clock,
      onEvaluate: (call): void => {

        const index = reads++;

        if(climbed()) {

          call.resolve({ ...readableState(index + 1), videoHeight: 1080, videoWidth: 1920 });

          return;
        }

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

      if(countMessages(messages, "Video resolution is still degraded at") > 0) {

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
    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 1, "though its first step ran, so the drive did reach the ladder");
    assert.equal(countMessages(messages, "Video resolution remains degraded"), 1, "and it skipped to acceptance, which is what proves the decision point was reached");
    assert.equal(replacements, 0, "and the replacement handler was never called");
    assert.deepEqual(handle.getMetrics().resolution, { ...NO_RESOLUTION_COUNTS, accepted: 1, pageReloads: 1 },
      "and the ladder counted its page reload and its acceptance, with no tab replacement");

    handle.dispose();
  });

  test("counts no restore when the picture climbs past the peak after an acceptance", async (t) => {

    /* The skip row's drive to its acceptance, and then the picture climbs past the peak the ladder accepted against. The climb's reading replaces the peak record
     * with one not accepted, so the restore count reads the acceptance from before the reading is folded in, and the climb counts nothing beyond the page reload
     * and the acceptance. A guard that read the replaced record, or no guard at all, would count the climb as the tab replacement's restore.
     */
    const clock = new TestClock();

    const messages = captureRenderedLogs(t);

    let climbed = false;

    const fake = makeDegradingPage(clock, 16, (): boolean => climbed);
    const handle = startMonitor(fake.page, "impaired-resolution-2", 9105, clock, {

      deps: makeImpairedDeps(clock),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    });

    await runUntilSecondStep(clock, messages);

    assert.equal(countMessages(messages, "Video resolution remains degraded"), 1, "precondition: the ladder skipped to its acceptance");

    climbed = true;

    for(let tick = 0; (tick < 10) && (countMessages(messages, "Video resolution restored to") === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.equal(countMessages(messages, "Video resolution restored to"), 1, "precondition: the climb ended the episode with the restore line");
    assert.deepEqual(handle.getMetrics().resolution, { ...NO_RESOLUTION_COUNTS, accepted: 1, pageReloads: 1 },
      "and the climb counted no restore beyond the page reload and the acceptance");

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
    assert.equal(countMessages(messages, "Video resolution is still degraded at"), 1, "exactly once");
    assert.ok(replacements >= 1, "and the replacement handler was called");
    assert.equal(handle.getMetrics().resolution.tabReplacements, 1, "and the ladder counted its tab replacement");

    handle.dispose();
  });

  test("counts the tab replacement's restore when the picture climbs back to the peak after a replacement that succeeds", async (t) => {

    /* The healthy row's drive with a replacement that succeeds: the page reload fails, the picture stays degraded, the ladder's second step replaces the tab, and
     * the fresh tab's capture reads at the peak again. The climb ends the episode with the restore line naming the tab replacement, and the counts carry that restore
     * beside the page reload and the tab replacement the ladder issued, so a restore counted against the wrong step, or not at all, reads differently here.
     */
    const clock = new TestClock();

    const messages = captureRenderedLogs(t);

    let replaced = false;
    let reads = 0;

    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => {

        const index = reads++;

        call.resolve((replaced || (index < 16)) ? resolutionReadableState(index + 1) : { ...readableState(index + 1), videoHeight: 270, videoWidth: 480 });
      },
      onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED")),
      onWaitForSelector: (call): void => call.resolve(null)
    });
    const handle = startMonitor(fake.page, "healthy-resolution-2", 9106, clock, {

      deps: makeHealthyDeps(clock),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replaced = true;

        return { context: fake.page, page: fake.page };
      }
    });

    assert.notEqual(await runUntilSecondStep(clock, messages), -1, "precondition: the ladder reached its tab-replacement step");

    for(let tick = 0; (tick < 40) && (countMessages(messages, "Video resolution restored to") === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.deepEqual(messages.filter((line) => line.startsWith("Video resolution restored to")), ["Video resolution restored to 1280\u00d7720 after tab replacement."],
      "the climb back to the peak ended the episode with one restore line naming the tab replacement");
    assert.deepEqual(handle.getMetrics().resolution, { ...NO_RESOLUTION_COUNTS, pageReloads: 1, restoredByTabReplacement: 1, tabReplacements: 1 },
      "and the restore was counted against the tab replacement, beside the page reload and the replacement the ladder issued");

    handle.dispose();
  });
});

// The first-minute observation.

// The sizes the observation rows read, named for the height each carries.
const SIZE_270: PixelSize = { height: 270, width: 480 };
const SIZE_480: PixelSize = { height: 480, width: 854 };
const SIZE_720: PixelSize = { height: 720, width: 1280 };
const SIZE_1080: PixelSize = { height: 1080, width: 1920 };
const SIZE_1440: PixelSize = { height: 1440, width: 2560 };

// The marker an observed page's reading program answers for a state read the row leaves unanswered, which is how a row times the tab out.
const HANG = Symbol("an unanswered state read");

/**
 * The construction options of an observed page.
 */
interface ObservedPageOptions {

  // The clock the double stamps its calls with.
  readonly clock: TestClock;

  // Whether a recovery's own reads are answered, so ensurePlayback settles, or refused, so it throws.
  readonly recoveryReads: "answered" | "refused";

  // What the state read of the given index answers: a video state, null for no video at all, or HANG to leave it unanswered.
  readonly reading: (index: number) => Nullable<Record<string, unknown>> | typeof HANG;
}

/**
 * Builds a Page double for the observation rows that answers every call itself, so a row drives the monitor's whole timeline by advancing its clock. The state
 * read, the one page function that reads the playhead, answers from the row's reading program by its index. Every other evaluate is a recovery's own read - play
 * and unmute, the styling, the fullscreen check, the presence and validation probes - and is answered or refused as the row says, which decides whether
 * ensurePlayback settles or throws. Every navigation is rejected, so each page navigation the monitor issues fails.
 * @param options - The row's clock, its reading program, and how a recovery's reads answer.
 * @returns The double, beside a count of the recovery reads it answered or refused.
 */
function makeObservedPage({ clock, reading, recoveryReads }: ObservedPageOptions): { fake: ReturnType<typeof makeFakePage>; recoveryReadCount: () => number } {

  let stateReads = 0;
  let otherReads = 0;

  const fake = makeFakePage({

    clock,
    onEvaluate: (call): void => {

      if(String(call.args[0]).includes("currentTime")) {

        const answer = reading(stateReads++);

        if(answer !== HANG) {

          call.resolve(answer);
        }

        return;
      }

      otherReads++;

      if(recoveryReads === "answered") {

        call.resolve(true);

        return;
      }

      call.reject(new Error("The recovery read was refused."));
    },
    onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED"))
  });

  return { fake, recoveryReadCount: (): number => otherReads };
}

/**
 * A playing state the observation can take: the playhead at the given second and the given intrinsic size. The ready state sits below the fullscreen check's
 * threshold and the network is idle, so a tick on it issues the state read alone and never reads as buffering.
 * @param options - The intrinsic size and the playhead.
 * @param options.size - The intrinsic size.
 * @param options.time - The playhead, in seconds.
 * @returns The state.
 */
function playing({ size, time }: { size: PixelSize; time: number }): Record<string, unknown> {

  return { currentTime: time, ended: false, error: false, muted: false, networkState: 1, paused: false, readyState: 2, videoHeight: size.height,
    videoWidth: size.width, volume: 1 };
}

describe("monitorPlaybackHealth: the first-minute observation", () => {

  test("learns the largest gated reading at the first tick at or after a minute from the first, once", async () => {

    // The window opens on the first tick at two seconds and closes at sixty-two. The largest reading inside it is the one 1080p tick, so a learn that took the
    // first or the last reading instead of the largest reads 720p, and one that fired a tick early or late fires at sixty or sixty-four seconds.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: (index === 5) ? SIZE_1080 : ((index === 8) ? SIZE_480 : SIZE_720),
      time: index + 1 }), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-learn-1", 9401, clock, { onDeliveredSize: (event): void => { events.push(event); } });

    await advanceSettled({ clock, totalMs: 60000 });

    assert.equal(events.length, 0, "nothing is learned before the window closes");

    await advanceSettled({ clock, totalMs: 2000 });

    assert.deepEqual(events, [{ kind: "learned", size: SIZE_1080 }], "the tick at the window's close learns the largest reading inside it");

    await advanceSettled({ clock, totalMs: 20000 });

    assert.equal(events.length, 1, "and nothing more is reported for readings no larger");

    handle.dispose();
  });

  test("raises the learned size on a larger reading and on nothing smaller or equal", async () => {

    // Learned at 720p on the window's close at sixty-two seconds, then a 480p reading, a 1440p one, a 1080p one and a second 1440p one: only the first 1440p
    // reading is larger than what the observation holds.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const later = [ SIZE_480, SIZE_1440, SIZE_1080, SIZE_1440 ];
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: (index < 31) ? SIZE_720 : (later[index - 31] ?? SIZE_720), time: index + 1 }),
      recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-raise-1", 9402, clock, { onDeliveredSize: (event): void => { events.push(event); } });

    await advanceSettled({ clock, totalMs: 62000 });

    assert.deepEqual(events, [{ kind: "learned", size: SIZE_720 }], "precondition: the observation learned 720p");

    await advanceSettled({ clock, totalMs: 20000 });

    assert.deepEqual(events, [ { kind: "learned", size: SIZE_720 }, { kind: "raised", size: SIZE_1440 } ], "only the first larger reading raised the size");

    handle.dispose();
  });

  test("runs every tick as usual when it is given no recorder", async (t) => {

    // A stream with no channel identity has no recorder, so the observation's events go nowhere. The ticks must still run as they always have: a learn that
    // reached for a missing recorder would fail the tick that closes the window.
    const clock = new TestClock();

    const messages = captureLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-none-1", 9403, clock);

    await advanceSettled({ clock, totalMs: 80000 });

    assert.equal(fake.evaluations.length, 40, "every tick issued its read");
    assert.equal(countMessages(messages, "Monitor check failed"), 0, "and no tick failed");

    handle.dispose();
  });

  test("applies nothing once the monitor has stopped while the closing tick awaited its read", async () => {

    // The tick that closes the window parks at its state read, the monitor is disposed, and only then does the read answer. The stream the learn would
    // describe is gone, so nothing is reported.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 30) ? HANG : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-stopped-1", 9404, clock, { onDeliveredSize: (event): void => { events.push(event); } });

    await advanceSettled({ clock, totalMs: 62000 });

    assert.equal(fake.evaluations.length, 31, "precondition: the closing tick's read is outstanding");

    handle.dispose();
    fake.evaluations[30]?.resolve(playing({ size: SIZE_720, time: 31 }));

    await settle();

    assert.equal(events.length, 0, "the resumed tick reported nothing for a stream already gone");
  });

  test("reports nothing for a static-capture profile over a long healthy run", async () => {

    // A static capture has no video element, so its ticks emit status and read nothing, and no size reaches the observation however long the stream runs. The
    // status count shows every tick ran, so the silence is the observation's and not a monitor that never ticked.
    const clock = new TestClock();

    const numericStreamId = 9405;
    const events: DeliveredSizeEvent[] = [];

    // The emitter drops updates for streams it has never seen, so the stream is registered with it before the monitor starts.
    emitStreamAdded({ id: numericStreamId } as unknown as StreamStatus);

    let healthEvents = 0;

    const unsubscribe = subscribeToStatus((event, data) => {

      if((event === "streamHealthChanged") && ((data as StreamStatus).id === numericStreamId)) {

        healthEvents++;
      }
    });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "observe-static-1", numericStreamId, clock, { onDeliveredSize: (event): void => { events.push(event); },
      profile: makeProfile({ staticCapture: true }) });

    try {

      await advanceSettled({ clock, totalMs: 80000 });

      assert.equal(healthEvents, 40, "precondition: every tick ran and emitted its status");
      assert.equal(fake.evaluations.length, 0, "without reading the page");
      assert.equal(events.length, 0, "nothing was reported");
    } finally {

      handle.dispose();
      unsubscribe();
      emitStreamRemoved(numericStreamId);
    }
  });

  test("reports nothing for a stream whose entry carries a native identity", async () => {

    // A native stream's ticks check its relay's segment delivery and read no video element, so no size reaches the observation. The relay double's segment
    // index advances on every read and its last segment is always current, which is a native stream delivering healthily, and its read count shows the native
    // check ran on every tick.
    const clock = new TestClock();

    const numericStreamId = 9406;
    const events: DeliveredSizeEvent[] = [];

    let segmentIndex = 0;

    const nativeProxy = {

      getConsecutiveErrors: (): number => 0,
      getLastSegmentTime: (): number => clock.now(),
      getSegmentIndex: (): number => ++segmentIndex,
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => false
    } as unknown as NativeProxy;

    registerStream({ ...makeRegistryEntry({ id: numericStreamId }), identity: makeNativeIdentity({ nativeProxy }) });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "observe-native-1", numericStreamId, clock, { onDeliveredSize: (event): void => { events.push(event); } });

    try {

      await advanceSettled({ clock, totalMs: 80000 });

      assert.equal(segmentIndex, 40, "precondition: every tick ran the native check");
      assert.equal(fake.evaluations.length, 0, "without reading the page");
      assert.equal(events.length, 0, "nothing was reported");
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }
  });

  test("keeps the learned size through a later recovery, reporting no second learn while a larger reading still raises", async () => {

    /* Ticking every four seconds: the window opens at four and learns 720p at sixty-four, paused readings at sixty-eight, seventy-two and seventy-six run the
     * play/unmute rung at seventy-six, and playback resumes at eighty. A recovery after the learn leaves the observation learned, so the 720p readings after the
     * rung report nothing and the one 1080p reading, at a hundred fifty-two, raises. An observation the rung reset would open again at eighty and learn 720p a
     * second time at a hundred forty.
     */
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake, recoveryReadCount } = makeObservedPage({ clock, reading: (index) => (((index >= 16) && (index <= 18)) ? { ...playing({ size: SIZE_720, time: 16 }),
      paused: true, readyState: 4 } : playing({ size: (index === 37) ? SIZE_1080 : SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-recovered-1", 9407, clock, { onDeliveredSize: (event): void => { events.push(event); },
      settings: makeStreamSettings({ monitorInterval: 4000 }) });

    await advanceSettled({ clock, totalMs: 64000 });

    assert.deepEqual(events, [{ kind: "learned", size: SIZE_720 }], "precondition: the observation learned 720p");
    assert.equal(recoveryReadCount(), 0, "before any recovery ran");

    await advanceSettled({ clock, totalMs: 96000 });

    assert.ok(recoveryReadCount() > 0, "precondition: the play/unmute rung ran after the learn");
    assert.deepEqual(events, [ { kind: "learned", size: SIZE_720 }, { kind: "raised", size: SIZE_1080 } ], "no second learn, and the larger reading raised the size");

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: a recovery begun inside the first minute disqualifies the observation", () => {

  /* Each row opens the window on a playing reading, runs one disruptive path inside it, and plays on past the minute without learning. Wherever the path allows,
   * the monitor ticks at an interval longer than the grace window the path arms, so the tick after the recovery reads the stream as healthy and outside every
   * grace: the disruption's stamp is the only trace left, and an observation that ignored it would learn at the window's close. The failing resolution reload's
   * row says why that path cannot be timed this way.
   */

  test("the play/unmute rung", async () => {

    // Ticking every four seconds: open at four, paused readings at eight, twelve and sixteen, the rung at sixteen with its three-second grace, playing again
    // from twenty.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake, recoveryReadCount } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? { ...playing({ size: SIZE_720, time: 1 }),
      paused: true, readyState: 4 } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-l1-1", 9411, clock, { onDeliveredSize: (event): void => { events.push(event); },
      settings: makeStreamSettings({ monitorInterval: 4000 }) });

    await advanceSettled({ clock, totalMs: 80000 });

    assert.ok(recoveryReadCount() > 0, "precondition: the play/unmute rung ran");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });

  test("the source reload rung, whose playback reads fail so it arms no grace window", async () => {

    // Ticking every four seconds: open at four, an errored reading at eight that runs the source reload, whose reads are refused so it throws and arms nothing,
    // playing again from twelve.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake, recoveryReadCount } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "refused" });
    const handle = startMonitor(fake.page, "observe-l2-1", 9412, clock, { onDeliveredSize: (event): void => { events.push(event); },
      settings: makeStreamSettings({ monitorInterval: 4000 }) });

    await advanceSettled({ clock, totalMs: 80000 });

    assert.ok(recoveryReadCount() > 0, "precondition: the source reload rung ran");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });

  test("the page navigation rung", async () => {

    // Ticking every twelve seconds: an errored reading at twelve runs the source reload before the window opens, a playing reading inside its grace at
    // twenty-four, the window opening at thirty-six, and a second errored reading at forty-eight that escalates to a page navigation, which fails.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index === 0) || (index === 3)) ? { ...playing({ size: SIZE_720, time: index + 1 }),
      error: true } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-l3-1", 9413, clock, { onDeliveredSize: (event): void => { events.push(event); },
      settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 120000 });

    assert.equal(fake.navigations.length, 1, "precondition: the ladder escalated to one page navigation");
    assert.equal(fake.navigations[0]?.at, 48000, "inside the window");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });

  test("the page navigation the video-not-found ladder takes", async () => {

    // Ticking every twelve seconds: open at twelve, no video at twenty-four, thirty-six and forty-eight, the third escalating to a page navigation, which fails.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? null : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-notfound-1", 9414, clock, { onDeliveredSize: (event): void => { events.push(event); },
      settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 108000 });

    assert.equal(fake.navigations.length, 1, "precondition: the ladder escalated to one page navigation");
    assert.equal(fake.navigations[0]?.at, 48000, "inside the window");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });

  test("the resolution reload, which fails", async () => {

    /* The reload fires on the fifteenth consecutive degraded reading after a thirty-second grace from the monitor's start, so it begins inside a minute only at
     * an interval under about four seconds, and this row ticks every three: readings with no intrinsic size until twenty-seven, the window opening on a 720p
     * reading at thirty, 270p from thirty-three, and the reload on the fifteenth of those at seventy-five. Its ten-second grace spans the ticks after it, so this
     * row shows the stamp at the resolution reload's own site, where the rows above show it beyond every grace.
     */
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: (index < 9) ? { height: 0, width: 0 } : ((index === 9) ? SIZE_720 : SIZE_270),
      time: index + 1 }), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-resolution-1", 9415, clock, { onDeliveredSize: (event): void => { events.push(event); },
      settings: makeStreamSettings({ monitorInterval: 3000 }) });

    await advanceSettled({ clock, totalMs: 105000 });

    assert.equal(fake.navigations.length, 1, "precondition: the resolution ladder issued one page navigation");
    assert.equal(fake.navigations[0]?.at, 75000, "inside the window");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });

  test("the resolution reload deferred by the page-reload limit, which began the attempt", async (t) => {

    /* The failing row's timeline at its three-second interval, with the reload limit at zero, so the page-reload budget is already exhausted when the reload at
     * seventy-five begins and the reload is deferred without navigating. The attempt had already begun when the limit deferred it, so the observation counts it as
     * a disruption: as with the deferred proactive reload, a deferral is rare, and the cost is a channel that learns on a later stream.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const events: DeliveredSizeEvent[] = [];
    const maxPageReloads = CONFIG.playback.maxPageReloads;
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: (index < 9) ? { height: 0, width: 0 } : ((index === 9) ? SIZE_720 : SIZE_270),
      time: index + 1 }), recoveryReads: "answered" });

    CONFIG.playback.maxPageReloads = 0;

    try {

      const handle = startMonitor(fake.page, "observe-resolution-deferred-1", 9420, clock, { onDeliveredSize: (event): void => { events.push(event); },
        settings: makeStreamSettings({ monitorInterval: 3000 }) });

      await advanceSettled({ clock, totalMs: 105000 });

      handle.dispose();
    } finally {

      CONFIG.playback.maxPageReloads = maxPageReloads;
    }

    assert.ok(countMessages(messages, "Resolution recovery deferred") >= 1, "precondition: the resolution reload was deferred");
    assert.equal(fake.navigations.length, 0, "without navigating");
    assert.equal(events.length, 0, "nothing was learned");
  });

  test("the proactive reload, which fails", async () => {

    // Ticking every twelve seconds on a site that cuts playback at three minutes: open at twelve, and the reload two minutes before the cut, at sixty.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "observe-proactive-1", 9416, clock, { onDeliveredSize: (event): void => { events.push(event); },
      profile: makeProfile({ maxContinuousPlayback: 0.05 }), settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 96000 });

    assert.ok(fake.navigations.length >= 1, "precondition: the proactive reload navigated");
    assert.equal(fake.navigations[0]?.at, 60000, "first inside the window");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });

  test("a recovery begun later in the tick that opened the window", async () => {

    /* A source reload at twelve seconds, before the window opens, leaves the post-recovery check watching for segments, and the registered capture's segmenter
     * never advances. The readings carry no intrinsic size until forty-eight seconds, so the window opens on that tick's reading, and the same tick finds the
     * pipeline stalled and replaces the tab - the one disruption inside the window. On a clock that has not moved since the window opened, the replacement stamps
     * the opening instant itself, so the observation must count a disruption that began at its opening instant, not only one after it.
     */
    const clock = new TestClock();

    const numericStreamId = 9419;
    const segmenter = { getSegmentIndex: (): number => 0, markDiscontinuity: (): void => undefined } as unknown as FMP4SegmenterResult;
    const captureSession = { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), segmenter } as unknown as CaptureSession;
    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 0) ? { ...playing({ size: SIZE_720, time: 1 }), error: true } :
      playing({ size: (index < 3) ? { height: 0, width: 0 } : SIZE_720, time: index + 1 })), recoveryReads: "answered" });

    let replacedAt: Nullable<number> = null;

    registerStream({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(), captureSession } });

    const handle = startMonitor(fake.page, "observe-opening-1", numericStreamId, clock, {

      onDeliveredSize: (event): void => { events.push(event); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacedAt ??= clock.now();

        return { context: fake.page, page: fake.page };
      },
      settings: makeStreamSettings({ monitorInterval: 12000 })
    });

    try {

      await advanceSettled({ clock, totalMs: 120000 });

      assert.equal(replacedAt, 48000, "precondition: the stalled pipeline was replaced at the instant the window opened");
      assert.equal(events.length, 0, "nothing was learned");
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }
  });

  test("the proactive reload deferred by the page-reload limit, which began the attempt", async (t) => {

    /* The reload limit stands at zero, so the reload at sixty is deferred before it navigates. The attempt had already begun, and a deferral arms a grace window
     * on its way out, so the observation counts it as a disruption: a deferral is rare, and the cost is a channel that learns on a later stream.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const events: DeliveredSizeEvent[] = [];
    const maxPageReloads = CONFIG.playback.maxPageReloads;
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });

    CONFIG.playback.maxPageReloads = 0;

    try {

      const handle = startMonitor(fake.page, "observe-deferred-1", 9417, clock, { onDeliveredSize: (event): void => { events.push(event); },
        profile: makeProfile({ maxContinuousPlayback: 0.05 }), settings: makeStreamSettings({ monitorInterval: 12000 }) });

      await advanceSettled({ clock, totalMs: 96000 });

      handle.dispose();
    } finally {

      CONFIG.playback.maxPageReloads = maxPageReloads;
    }

    assert.ok(countMessages(messages, "Proactive reload deferred") >= 1, "precondition: the proactive reload was deferred");
    assert.equal(fake.navigations.length, 0, "without navigating");
    assert.equal(events.length, 0, "nothing was learned");
  });

  test("a tab replacement", async () => {

    // Ticking every twelve seconds: open at twelve, then three unanswered reads - the first lapsing at the full bound, the next two at the short probe - and the
    // replacement on the third timeout at sixty-two, after which the replaced tab plays on.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? HANG : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });

    let replacements = 0;

    const handle = startMonitor(fake.page, "observe-replacement-1", 9418, clock, {

      onDeliveredSize: (event): void => { events.push(event); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return { context: fake.page, page: fake.page };
      },
      settings: makeStreamSettings({ monitorInterval: 12000 })
    });

    await advanceSettled({ clock, totalMs: 108000 });

    assert.equal(replacements, 1, "precondition: the tab was replaced once");
    assert.equal(events.length, 0, "nothing was learned");

    handle.dispose();
  });
});
