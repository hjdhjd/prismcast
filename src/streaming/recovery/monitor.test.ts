/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * monitor.test.ts: Unit tests for the playback health monitor. monitorPlaybackHealth takes its browser-boundary collaborators through MonitorDeps (the clock, the
 * capture-impairment mark and the window sync) and its hand-offs to the stream's owner through its callbacks object (the ending that gives up on the source, the
 * delivered-size recorder and the tab replacement), so the coverage here is everything those injection points make drivable without a live Chrome: how the
 * monitor schedules and bounds its health reads, what it does with a read that fails or a recovery that finishes after the stream is already gone, the status it
 * emits, the page navigation a video that never becomes ready to play reaches and the ticks and resets that end its wait, the resolution ladder's decisions and
 * the counts it keeps for the stream's end line, the first-minute observation and every recovery that disqualifies it, the tab-replacement and breaker decisions
 * on a browser that is or is not marked as unable to start captures, the breaker's window and the sustained-health reset that clears it on a video capture, a
 * static capture and a native stream alike, the stalled-production flag a capture delivering again lowers, and the fullscreen reinforcement's pass and warnings.
 * The assertions run the real module against a Page double and a virtual clock, so what they exercise is the shipped code path, not a re-implementation of it.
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
 * and stay with the integration tier. The pure decision helpers the monitor rests on - checkCircuitBreaker, getIssueCategory, formatIssueType,
 * recordRecoveryAttempt/Success, getRecoveryMethod - live in recovery.ts and are covered by recovery.test.ts.
 */

import type { DeliveredSizeEvent, MonitorHandle, TabReplacementResult } from "./recovery.ts";
import { EvaluateAbortError, EvaluateTimeoutError, LOG, formatError, formatProseDuration, initDebugFilter, registerAbortController,
  unregisterAbortController } from "../../utils/index.ts";
import { FakeCdpSession, assertNoUnhandledRejections, collectStreamStatuses, flushMicrotasks, makeCaptureSessionDouble, makeDocumentResponse,
  makeFakePage } from "../../testing.helpers.ts";
import type { Frame, Page } from "puppeteer-core";
import type { Nullable, PixelSize, ResolvedSiteProfile } from "../../types/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { clearClients, registerClient } from "../clients.ts";
import { describe, test } from "node:test";
import { makeNativeIdentity, makeRegistryEntry } from "../registry.helpers.ts";
import { makePendingCaptureIdentity, registerStream, unregisterStream } from "../registry.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureImpairment } from "../../browser/chrome/browserSupervisor.ts";
import type { CaptureSurface } from "../../config/captureSurface.ts";
import type { FMP4SegmenterResult } from "../packaging/fmp4Segmenter.ts";
import type { MonitorDeps } from "./monitor.ts";
import type { NativeProxy } from "../../native/proxy.ts";
import { STREAM_END_REASONS } from "./monitor/endings.ts";
import type { StreamEndKind } from "./monitor/endings.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import type { StreamStatus } from "../statusEmitter.shared.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { format } from "node:util";
import { formatRecoveryMetricsSummary } from "./recovery.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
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

// How long the resolution ladder waits for a degraded picture to climb before it takes a step. Held here as a literal on purpose: the monitor's own constant
// is closure scoped, so asserting the contracted value from outside is what makes a change to it visible.
const RESOLUTION_NO_CLIMB_PERIOD = 300000;

// The readings that wait takes at the default interval, the count a resolution row steps its ticks by.
const NO_CLIMB_READINGS = RESOLUTION_NO_CLIMB_PERIOD / MONITOR_INTERVAL;

// How long the resolution ladder holds a deferred step, and how long it leaves the picture unjudged after a step, before it reads the picture again. Held here
// as a literal on purpose: the monitor's own constant is closure scoped, so asserting the contracted value from outside is what makes a change to it visible.
const RESOLUTION_GRACE_PERIOD = 30000;

// A video state with no video element present, which is what sends the tick down the video-not-found ladder.
const NO_VIDEO = null;

// What the presence check returns when the DOM holds no video at all.
const NO_PRESENCE = { anyVideoExists: false, readyVideoFound: false, videoCount: 0 };

// What the validation read returns when the re-search finds no usable video.
const NOT_VALIDATED = { found: false };

// The resolution ladder's counts on a monitor whose ladder issued no step, the record a resolution row spreads the counts it expects over.
const NO_RESOLUTION_COUNTS = { accepted: 0, pageReloads: 0, restoredByPageReload: 0, restoredByTabReplacement: 0, tabReplacements: 0 };

// The step of the time of day the wall-step rows take, and the steps they run across, an hour each way with the word each row's name carries.
const HOUR_MS = 3600000;
const STEPS = [ [ "forward", HOUR_MS ], [ "back", -HOUR_MS ] ] as const;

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
 * @param options - The collaborators an assertion substitutes: the callbacks the monitor hands off to (an ending stub, a delivered-size recorder, an answer to a
 *                  page navigation's limit screen, a tab-replacement handler), the browser-boundary deps, the site profile, the stream's settings, its monotonic
 *                  and wall-clock starts, and the video's context. Each is optional and defaults to an ending that does nothing, no recorder, no answer, no
 *                  handler, the unmarked-browser reads over the row's clock, the minimal profile, the default settings, the clock's readings as the monitor
 *                  starts, and the page itself as the context.
 * @returns The monitor handle.
 */
function startMonitor(page: ReturnType<typeof makeFakePage>["page"], streamId: string, numericStreamId: number, clock: TestClock, options: {
  context?: Frame | Page;
  deps?: MonitorDeps;
  onSourceFailed?: (ending: StreamEndKind) => void;
  onDeliveredSize?: (event: DeliveredSizeEvent) => void;
  onStreamLimit?: () => boolean;
  onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>;
  profile?: ResolvedSiteProfile;
  replacementClosesFirst?: boolean;
  settings?: StreamSettings;
  startMonotonic?: number;
  startTime?: number;
} = {}): MonitorHandle {

  return monitorPlaybackHealth(page, options.context ?? page, options.profile ?? makeProfile(), "https://monitor.test/watch", streamId, {

    channelName: "Monitor Test",
    numericStreamId,
    serviceName: "monitor-test",
    settings: options.settings ?? makeStreamSettings(),
    startMonotonic: options.startMonotonic ?? clock.monotonic(),
    startTime: options.startTime ?? clock.now()
  }, {

    onDeliveredSize: options.onDeliveredSize,
    onSourceFailed: options.onSourceFailed ?? ((): void => { /* The ending hand-off is not what these assertions exercise. */ }),
    onStreamLimit: options.onStreamLimit,
    onTabReplacement: options.onTabReplacement,
    replacementClosesFirst: options.replacementClosesFirst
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

// A state of the Last issue line a status carried: the issue it names and how long the recovery that answered it took.
type IssueState = readonly [Nullable<string>, Nullable<number>];

/**
 * Reads the states of the Last issue line a stream's statuses carried, in order, a run of statuses that carry one state read once, so a row reads where the
 * recovery figure is set and where it returns to null.
 * @param statuses - The statuses the stream emitted.
 * @returns Each state the line took, as its issue and its recovery figure.
 */
function issueStates(statuses: readonly StreamStatus[]): IssueState[] {

  const states: IssueState[] = [];

  for(const { lastIssueType, lastRecoveryDurationMs } of statuses) {

    const last = states.at(-1);

    if((last?.[0] !== lastIssueType) || (last[1] !== lastRecoveryDurationMs)) {

      states.push([ lastIssueType, lastRecoveryDurationMs ]);
    }
  }

  return states;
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

    const collector = collectStreamStatuses(numericStreamId);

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

      const reported = collector.statuses.map((status) => status.captureResolution);

      assert.equal(fake.evaluations.length, 4, "four ticks issued four health reads");
      assert.ok(reported.length >= 4, "every tick emitted a status update");
      assert.deepEqual(new Set(reported), new Set(["1024x576"]), "every update reports the entry's surface and never the running preset");
    } finally {

      CONFIG.streaming.qualityPreset = configured;
      collector[Symbol.dispose]();
      unregisterStream(numericStreamId);
    }
  });

  test("emits status on the firings it skips, so subscribers stay current during a long read", async () => {

    // The skip path is the common case under a hung tab, so it has to keep feeding the status stream that the web UI reads. The stream is registered with the
    // emitter first because the emitter drops updates for streams it has never seen.
    const clock = new TestClock();

    const numericStreamId = 9002;

    using collector = collectStreamStatuses(numericStreamId);

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "skip-status-1", numericStreamId, clock);

    await advance(clock, MONITOR_INTERVAL * 4);

    const healthEvents = collector.statuses.length;

    assert.equal(fake.evaluations.length, 1, "the read is still outstanding");
    assert.ok(healthEvents >= 3, "the skipped firings emitted status, giving " + String(healthEvents) + " updates");

    handle.dispose();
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

    using collector = collectStreamStatuses(numericStreamId);

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-report-1", numericStreamId, clock);

    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[0]?.resolve({ ...readableState(1), videoHeight: 1080, videoWidth: 1920 });
    await flushMicrotasks();

    const reported = collector.statuses.at(-1);

    assert.ok(reported, "the tick emitted a status update");
    assert.equal(reported.sourceResolution, "1920x1080", "the source size is the reading the tick took");
    assert.equal(reported.captureResolution, "1024x576", "the capture size is the surface the entry carries");
    assert.equal(reported.captureSurfaceReason, "fitted", "with the reason the entry's surface has that size");

    handle.dispose();
    unregisterStream(numericStreamId);
  });

  test("reports the frame rate the capture's encoder settled on beside the rate the page delivered", async () => {

    /* The frame rates are the encoder's latest rate report, which the capture session holds and the status reads through the registry. The fixture's rates
     * differ, so a projection that swapped them or reported one in the other's place cannot pass. The session double is typed whole rather than cast, so the
     * member the projection reads is the one the session's own interface declares.
     */
    const clock = new TestClock();

    const numericStreamId = 9008;
    const captureSession = makeCaptureSessionDouble({ lastSampleArrivals: null, segmenter: null, videoRate: Object.freeze({ configuredFps: 30, deliveredFps: 29 }) });

    // The emitter drops updates for streams it has never seen, and the rate is the registry's, so the stream is registered with the emitter and the registry
    // before the monitor starts.
    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession } }));

    using collector = collectStreamStatuses(numericStreamId);

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "frame-rate-report-1", numericStreamId, clock);

    await advance(clock, MONITOR_INTERVAL);
    fake.evaluations[0]?.resolve(readableState(1));
    await flushMicrotasks();

    const reported = collector.statuses.at(-1);

    assert.ok(reported, "the tick emitted a status update");
    assert.equal(reported.captureFrameRate, 30, "the capture's frame rate is the one its encoder settled on");
    assert.equal(reported.sourceFrameRate, 29, "beside the rate the page delivered");

    handle.dispose();
    unregisterStream(numericStreamId);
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
     * percent of that peak by area. The ladder's first step still fires, on the reading that completes the wait from the run's first, and it issues exactly one
     * page navigation.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-drop-1", 9013, clock);

    let warnTick = -1;

    for(let tick = 0; tick < (25 + NO_CLIMB_READINGS); tick++) {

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
    assert.equal(warnTick, 15 + NO_CLIMB_READINGS, "the warn landed on the reading that completed the wait");

    await flushMicrotasks();

    assert.equal(fake.navigations.length, 1, "the warn was followed by exactly one page navigation");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  });

  test("still recovers the field's collapse from a 1080p peak", async (t) => {

    /* The collapse the ladder is kept for: sixteen readings at 1920x1080 establish the peak, then the player sticks on 480x270 - 6 percent of that peak by
     * area - for the readings the wait takes at the default interval. The last of them fires the ladder's first step: one degradation warning and one page
     * navigation.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-collapse-1", 9017, clock);

    for(let tick = 0; tick < (16 + NO_CLIMB_READINGS); tick++) {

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

    /* The same drop on a stream that reads every second rather than at the default interval. The warning fires once the degraded readings span the wait at
     * this stream's interval, twice as many readings as the default takes, so the time it reports is that count of readings at this interval. A wait counted at
     * the default interval would fire at half the time, and a duration taken from the default interval would report twice the time that passed.
     */
    const clock = new TestClock();
    const intervalMs = 1000;
    const noClimbReadings = RESOLUTION_NO_CLIMB_PERIOD / intervalMs;
    const warnings: { args: unknown[]; message: string }[] = [];

    t.mock.method(LOG, "warn", (message: string, ...args: unknown[]): void => { warnings.push({ args, message }); });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-interval-1", 9014, clock, { settings: makeStreamSettings({ monitorInterval: intervalMs }) });
    const isDegradedWarning = (warning: { message: string }): boolean => warning.message.startsWith("Video resolution has been degraded to");

    for(let tick = 0; (tick < (80 + noClimbReadings)) && !warnings.some(isDegradedWarning); tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, intervalMs);
      fake.evaluations[tick]?.resolve((tick < 16) ? resolutionReadableState(tick + 1) : { ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.deepEqual(warnings.find(isDegradedWarning)?.args, [ "480x270", "1280x720", formatProseDuration(noClimbReadings * intervalMs), "page navigation" ],
      "the warning carries the degraded time at this stream's interval beside the resolutions and the recovery it attempts");

    await flushMicrotasks();

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  });

  test("counts only consecutive degraded readings, so a reading back at the peak ends the run", async (t) => {

    /* Sixteen readings at 1280x720 establish the peak, then the source dips to 480x270 in runs fifty readings short of the wait, with one reading back at the
     * peak between the runs, the shape of an ad break's low rendition healing on its own. No run waits out the period, so the ladder never fires, where a wait
     * carried across the good readings would complete inside the second run, and each run that heals logs the self-healed line once. A whole wait of dips in a
     * row afterwards does fire the ladder, which shows the drive reaches it, and the drive runs on past the failed reload until that run too climbs back, so the
     * run the ladder acted on is seen to end with the restore line and never the self-healed one.
     */
    const clock = new TestClock();

    const messages = captureRenderedLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-reset-1", 9015, clock);
    const dip = (tick: number): Record<string, unknown> => ({ ...readableState(tick + 1), videoHeight: 270, videoWidth: 480 });
    const runLength = NO_CLIMB_READINGS - 50;
    const interleaved = (tick: number): Record<string, unknown> => ((tick < 16) || (((tick - 16) % (runLength + 1)) === runLength)) ?
      resolutionReadableState(tick + 1) : dip(tick);
    const healedRunsEnd = 16 + (3 * (runLength + 1));
    const stepEnd = healedRunsEnd + NO_CLIMB_READINGS;

    for(let tick = 0; tick < healedRunsEnd; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve(interleaved(tick));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 0, "no run of dips between readings at the peak waited out the period");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
    assert.equal(countMessages(messages, "Video resolution recovered on its own"), 3, "and each run that healed on its own logged the self-healed line once");

    for(let tick = healedRunsEnd; tick < stepEnd; tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve(dip(tick));

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 1, "a whole wait of dips in a row fired the ladder");
    assert.equal(fake.navigations.length, 1, "and issued one page navigation");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the drive goes on.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    // The dips go on through the grace window the failed reload armed, three are counted after it, and the picture then climbs back to the peak.
    for(let tick = stepEnd; tick < (stepEnd + 20); tick++) {

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[tick]?.resolve((tick < (stepEnd + 17)) ? dip(tick) : resolutionReadableState(tick + 1));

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
    assert.equal(countMessages(lines, "Video resolution has been degraded to"), 0, "and no trigger line, because the run never waited out the period");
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

  test("logs a check that failed because its stream was stopped at debug level, though termination has unregistered the stream's signal", async (t) => {

    // Termination aborts the stream's signal and then unregisters it, as disposeStreamResources does, while the check's read is in flight. The tick reads the
    // signal it held from its start, so the failure that follows is the stopped stream's, logged at debug level with no error line.
    const clock = new TestClock();
    const stream = new AbortController();

    registerAbortController("stopped-1", stream);
    t.after(() => { unregisterAbortController("stopped-1"); });

    const messages = captureLogs(t);
    const debug = t.mock.method(LOG, "debug", () => { /* Read below. */ });
    const fake = makeFakePage({ onEvaluate: (call, index) => {

      if(index === 0) {

        stream.abort();
        unregisterAbortController("stopped-1");
        call.reject(new Error("Protocol error: something unrelated"));
      }
    } });

    const handle = startMonitor(fake.page, "stopped-1", 9007, clock);

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(countMessages(messages, "Monitor check failed"), 0, "the stopped stream's failure wrote no error line");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === "Monitor check aborted: %s.").length, 1, "and was logged at debug level once");

    handle.dispose();
  });

  test("logs a check that failed on a stream still live at error level, even when its failure says it was aborted", async (t) => {

    // The stream's own signal never aborts, so a failure whose words name an abort is still a live stream's failure, logged at error level.
    const clock = new TestClock();

    registerAbortController("live-1", new AbortController());
    t.after(() => { unregisterAbortController("live-1"); });

    const messages = captureLogs(t);
    const fake = makeFakePage({ onEvaluate: (call, index) => {

      if(index === 0) {

        call.reject(new Error("The request was aborted by the page."));
      }
    } });

    const handle = startMonitor(fake.page, "live-1", 9008, clock);

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(countMessages(messages, "Monitor check failed"), 1, "the live stream's failure went to the error line");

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
      onSourceFailed: (): void => { breaks++; },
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
    let breaks = 0;
    let replacements = 0;

    // The session reads ended through the row's flag, so the drive can end the recording on its schedule, and is otherwise a healthy capture's: its segmenter's
    // index advances on every read, so the staleness trigger stays quiet across the healthy stretch, and its sound arrives at every read.
    const session = makeCaptureSessionDouble({ clock, ended: (): boolean => ended });

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession: session } }));

    const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(readableState(++playhead)); } });
    const handle = startMonitor(fake.page, "breaker-sustained-" + String(numericStreamId), numericStreamId, clock, {

      onSourceFailed: (): void => { breaks++; },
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

  /* Runs the monitor until the ladder announces its second step or the tick budget runs out. The budget covers the readings that establish the peak, the first
   * step's wait, the grace window it arms afterwards, and the second step's wait that follows.
   * @param clock - The clock the row's monitor runs on.
   * @param messages - The captured log messages.
   * @returns How many ticks ran.
   */
  async function runUntilSecondStep(clock: TestClock, messages: string[]): Promise<number> {

    for(let tick = 0; tick < (16 + (2 * NO_CLIMB_READINGS) + 60); tick++) {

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

  test("skips the ladder's tab-replacement step on a stream whose replacement closes its tab first, which keeps playing at the lower resolution", async (t) => {

    /* A one-stream service's replacement closes the stream's tab before it tunes, which costs a playing stream a gap and ends it when the replacement fails, so the
     * ladder takes no replacement there and accepts the picture, as on a browser that can start none. The browser here can still start captures, which is what
     * makes the skip the stream's own decision.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeDegradingPage(clock);

    let replacements = 0;

    const handle = startMonitor(fake.page, "close-first-resolution-1", 9119, clock, {

      deps: makeHealthyDeps(clock),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      },
      replacementClosesFirst: true
    });

    const reached = await runUntilSecondStep(clock, messages);

    assert.equal(reached, -1, "the ladder never announced its second step");
    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 1, "though its first step ran, so the drive did reach the ladder");
    assert.equal(countMessages(messages, "Video resolution remains degraded"), 1, "and it accepted the picture");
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

describe("monitorPlaybackHealth: the resolution ladder's wait for a climb", () => {

  /* The peak each row establishes over its opening readings, and the renditions the rows read after it, named for the height each carries. Against that peak,
   * 480x270, 416x234 and 320x180 fall below the degradation line and 1024x576 stays above it.
   */
  const PEAK: PixelSize = { height: 1080, width: 1920 };
  const SIZE_576: PixelSize = { height: 576, width: 1024 };
  const SIZE_270: PixelSize = { height: 270, width: 480 };
  const SIZE_234: PixelSize = { height: 234, width: 416 };
  const SIZE_180: PixelSize = { height: 180, width: 320 };

  // The readings at the peak before a row's drop, enough that the drop's first reading falls past the grace window from the monitor's start.
  const PEAK_TICKS = 16;

  // The tick that completes a wait begun on the drop's first reading.
  const FIRST_STEP_TICK = PEAK_TICKS + NO_CLIMB_READINGS - 1;

  // The ticks a deferred step's hold spans at the default interval: the monitor holds it for its resolution grace period.
  const HOLD_TICKS = RESOLUTION_GRACE_PERIOD / MONITOR_INTERVAL;

  /**
   * Drives a row's monitor through a span of ticks at the stream's interval, answering each tick's state read with a playing reading at the size the row's
   * program names for that tick.
   * @param options - The row's clock and Page double, its stream's interval, its reading program, the span of ticks, and an observer told of each tick once its
   *                  reading settles.
   * @param options.clock - The clock the row's monitor runs on.
   * @param options.fake - The row's Page double.
   * @param options.from - The first tick to drive.
   * @param options.intervalMs - The stream's monitor interval. Defaults to the default settings'.
   * @param options.onTick - Called with each tick once its reading has settled.
   * @param options.size - The row's reading program: the intrinsic size of the reading at each tick.
   * @param options.until - The tick the drive stops before.
   */
  async function drive({ clock, fake, from = 0, intervalMs = MONITOR_INTERVAL, onTick = (): void => undefined, size, until }: { clock: TestClock;
    fake: ReturnType<typeof makeFakePage>; from?: number; intervalMs?: number; onTick?: (tick: number) => void; size: (tick: number) => PixelSize;
    until: number; }): Promise<void> {

    for(let tick = from; tick < until; tick++) {

      const reading = size(tick);

      // Sequential by definition: each tick's read must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, intervalMs);
      fake.evaluations[tick]?.resolve({ ...readableState(tick + 1), videoHeight: reading.height, videoWidth: reading.width });

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();

      onTick(tick);
    }
  }

  /**
   * Drives a row whose ladder takes its first step on a given tick and asserts the step lands there: no degradation warning and no navigation through the tick
   * before it, then one warning carrying the given values and one page navigation on the step's own tick.
   * @param options - The row's test context, its stream's ids and interval, its reading program, the step's tick and the values its warning carries.
   * @param options.intervalMs - The stream's monitor interval. Defaults to the default settings'.
   * @param options.numericStreamId - The numeric stream id the row's monitor runs under.
   * @param options.size - The row's reading program: the intrinsic size of the reading at each tick.
   * @param options.stepTick - The tick the first step is expected on.
   * @param options.streamId - The stream id string the row's monitor runs under.
   * @param options.t - The row's test context, whose mock registry restores the warning capture at test end.
   * @param options.warning - The values the step's warning carries: the reading, the peak, how long the picture has been degraded and the recovery attempted.
   */
  async function assertFirstStep({ intervalMs = MONITOR_INTERVAL, numericStreamId, size, stepTick, streamId, t, warning }: { intervalMs?: number;
    numericStreamId: number; size: (tick: number) => PixelSize; stepTick: number; streamId: string; t: TestContext; warning: unknown[]; }): Promise<void> {

    const clock = new TestClock();
    const warnings: unknown[][] = [];

    t.mock.method(LOG, "warn", (message: string, ...args: unknown[]): void => {

      if(message.startsWith("Video resolution has been degraded to")) {

        warnings.push(args);
      }
    });

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, streamId, numericStreamId, clock, { settings: makeStreamSettings({ monitorInterval: intervalMs }) });

    await drive({ clock, fake, intervalMs, size, until: stepTick });

    assert.deepEqual(warnings, [], "no step was announced through the tick before the step's");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");

    await drive({ clock, fake, from: stepTick, intervalMs, size, until: stepTick + 1 });
    await flushMicrotasks();

    assert.deepEqual(warnings, [warning], "the step was announced once, on its own tick, with the reading, the peak, the degraded time and the recovery");
    assert.equal(fake.navigations.length, 1, "and issued one page navigation");

    // The navigation is left pending by the double, so it is failed here and allowed to settle before the monitor is disposed.
    fake.navigations[0]?.reject(new Error("net::ERR_ABORTED"));

    await flushMicrotasks();

    handle.dispose();
  }

  test("takes the first step on the reading that completes a whole period without a climb", async (t) => {

    // The drop sticks on 416x234 from its first reading, so the wait runs from there with nothing to start it again, and the step reports the whole period.
    await assertFirstStep({ numericStreamId: 9111, size: (tick) => ((tick < PEAK_TICKS) ? PEAK : SIZE_234), stepTick: FIRST_STEP_TICK, streamId: "resolution-wait-1",
      t, warning: [ "416x234", "1920x1080", formatProseDuration(RESOLUTION_NO_CLIMB_PERIOD), "page navigation" ] });
  });

  test("rounds the wait up to whole readings at an interval that does not divide the period, so the step never comes short of it", async (t) => {

    /* At a seven-second interval the period spans 42 and six sevenths readings, so the wait takes 43 and the step lands on the drop's forty-third reading, its
     * warning reporting 43 intervals of degradation. A wait rounded down would step on the forty-second, six seconds short of the period.
     */
    const intervalMs = 7000;
    const readings = 43;

    await assertFirstStep({ intervalMs, numericStreamId: 9117, size: (tick) => ((tick < PEAK_TICKS) ? PEAK : SIZE_270), stepTick: PEAK_TICKS + readings - 1,
      streamId: "resolution-wait-7", t, warning: [ "480x270", "1920x1080", formatProseDuration(readings * intervalMs), "page navigation" ] });
  });

  test("starts the wait again at a climb that leaves the picture degraded", async (t) => {

    /* The drop reads 320x180 for 120 readings, short of the wait, then climbs to 416x234, still below the line. The climb starts the wait again, so the step
     * comes a whole period after it, and its warning reports the whole run from the drop's first reading.
     */
    const climbTick = PEAK_TICKS + 120;
    const stepTick = climbTick + NO_CLIMB_READINGS - 1;

    await assertFirstStep({ numericStreamId: 9112, size: (tick) => ((tick < PEAK_TICKS) ? PEAK : ((tick < climbTick) ? SIZE_180 : SIZE_234)), stepTick,
      streamId: "resolution-wait-2", t, warning: [ "416x234", "1920x1080", formatProseDuration((stepTick + 1 - PEAK_TICKS) * MONITOR_INTERVAL), "page navigation" ] });
  });

  test("keeps the wait when the picture returns to a size the run already reached", async (t) => {

    /* The drop wavers between 416x234 and 320x180, twenty readings at a time, starting at 416x234. A return to 416x234 is no larger than the run's largest
     * reading, so it is no climb, the wait runs from the drop's first reading, and the step lands on a 320x180 reading a whole period later. A climb judged
     * against the reading before it would start the wait again at every return and hold the ladder off for as long as the picture wavered.
     */
    const wavering = (tick: number): PixelSize => (((Math.floor((tick - PEAK_TICKS) / 20) % 2) === 0) ? SIZE_234 : SIZE_180);

    await assertFirstStep({ numericStreamId: 9113, size: (tick) => ((tick < PEAK_TICKS) ? PEAK : wavering(tick)), stepTick: FIRST_STEP_TICK,
      streamId: "resolution-wait-3", t, warning: [ "320x180", "1920x1080", formatProseDuration(RESOLUTION_NO_CLIMB_PERIOD), "page navigation" ] });
  });

  test("takes no step for a picture that climbs back above the line one reading short of the period", async (t) => {

    /* The drop sticks on 416x234 one reading short of the wait, then the player climbs on its own to 1024x576, above the line against the peak, and stays there
     * past another whole period. The ladder takes no step and counts nothing, and the run ends in one self-healed line, its length one reading short of the
     * period.
     */
    const clock = new TestClock();

    const lines = captureRenderedLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-wait-4", 9114, clock);

    await drive({ clock, fake, size: (tick) => ((tick < PEAK_TICKS) ? PEAK : ((tick < FIRST_STEP_TICK) ? SIZE_234 : SIZE_576)),
      until: PEAK_TICKS + (2 * NO_CLIMB_READINGS) });

    handle.dispose();

    assert.equal(countMessages(lines, "Video resolution has been degraded to"), 0, "no step was announced");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
    assert.deepEqual(handle.getMetrics().resolution, NO_RESOLUTION_COUNTS, "and the resolution ladder counted nothing");
    assert.deepEqual(lines.filter((line) => line.startsWith("Video resolution recovered on its own")),
      ["Video resolution recovered on its own to 1024x576 after " + formatProseDuration((NO_CLIMB_READINGS - 1) * MONITOR_INTERVAL) + " at 416x234 (peak 1920x1080)."],
      "and the run that healed logged one self-healed line");
  });

  test("never counts a stream that stays at its best past the period", async (t) => {

    // Every reading is the peak, so none is degraded, no run begins, and the drive passes two whole periods with nothing to report.
    const clock = new TestClock();

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "resolution-wait-5", 9115, clock);

    await drive({ clock, fake, size: () => PEAK, until: PEAK_TICKS + (2 * NO_CLIMB_READINGS) });

    handle.dispose();

    assert.equal(countMessages(messages, "Video resolution has been degraded to"), 0, "no step was announced");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
    assert.deepEqual(handle.getMetrics().resolution, NO_RESOLUTION_COUNTS, "and the resolution ladder counted nothing");
  });

  test("tries a first step the page navigation limit deferred again once its hold ends, keeping the wait", async (t) => {

    /* The reload limit is zero, so every first step is deferred without navigating. The hold keeps the run, so the picture, still stuck on 416x234, has already
     * waited out the period when the hold ends, and the step is tried again on that tick: one hold after each deferral rather than a whole period after it.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);
    const maxPageReloads = CONFIG.playback.maxPageReloads;
    const fake = makeFakePage({ clock });
    const deferredAt: number[] = [];
    const recordDeferral = (tick: number): void => {

      if(countMessages(messages, "Resolution recovery deferred") > deferredAt.length) {

        deferredAt.push(tick);
      }
    };

    CONFIG.playback.maxPageReloads = 0;

    try {

      const handle = startMonitor(fake.page, "resolution-wait-6", 9116, clock);

      await drive({ clock, fake, onTick: recordDeferral, size: (tick) => ((tick < PEAK_TICKS) ? PEAK : SIZE_234), until: PEAK_TICKS + (2 * NO_CLIMB_READINGS) });

      handle.dispose();
    } finally {

      CONFIG.playback.maxPageReloads = maxPageReloads;
    }

    assert.deepEqual(deferredAt.slice(0, 3), [ FIRST_STEP_TICK, FIRST_STEP_TICK + HOLD_TICKS, FIRST_STEP_TICK + (2 * HOLD_TICKS) ],
      "the first step was deferred once the wait completed, and tried again as each hold ended");
    assert.equal(fake.navigations.length, 0, "and no recovery navigation was issued");
  });

  test("accepts a picture still degraded after a tab replacement that succeeds only once the grace after it and a whole wait have passed", async (t) => {

    /* The page navigation fails and the ladder's second step replaces the tab, onto a fresh tab whose capture reads the same 416x234. The replacement leaves the
     * picture unjudged for the resolution grace period, and the acceptance waits out a whole period without a climb after it like every step before it, so
     * it lands the grace plus one reading short of the period's readings after the replacement. An acceptance that skipped the wait would land on the first
     * reading the replacement's recovery grace lets through.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);

    const replacedAt: number[] = [];

    let reads = 0;

    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => {

        const index = reads++;
        const reading = (index < PEAK_TICKS) ? PEAK : SIZE_234;

        call.resolve({ ...readableState(index + 1), videoHeight: reading.height, videoWidth: reading.width });
      },
      onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED")),
      onWaitForSelector: (call): void => call.resolve(null)
    });
    const handle = startMonitor(fake.page, "resolution-wait-8", 9118, clock, {

      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacedAt.push(clock.now());

        return { context: fake.page, page: fake.page };
      }
    });

    let acceptedAt: Nullable<number> = null;

    for(let tick = 0; (tick < (PEAK_TICKS + (3 * NO_CLIMB_READINGS) + 60)) && (acceptedAt === null); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);

      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();

      if(countMessages(messages, "Video resolution remains degraded") > 0) {

        acceptedAt = clock.now();
      }
    }

    handle.dispose();

    assert.equal(replacedAt.length, 1, "precondition: the ladder's second step replaced the tab once");
    assert.equal(countMessages(messages, "Video resolution remains degraded"), 1, "the ladder accepted the picture once");
    assert.equal((acceptedAt ?? 0) - (replacedAt[0] ?? 0), RESOLUTION_GRACE_PERIOD + ((NO_CLIMB_READINGS - 1) * MONITOR_INTERVAL),
      "the grace and one reading short of a whole period's readings after the replacement");
  });

  test("starts a held tab's grace on its first tick on the stream's page, while a monitor never held off keeps the grace from its start", async (t) => {

    /* Each monitor reads the peak and then a degraded rendition, and a degraded reading counts, writing its resolution line, from the first tick at its grace's
     * end. A monitor whose entry holds its own page counts from the grace its creation set. A monitor whose entry holds another page past that grace reads
     * nothing while held, and once the entry holds its page it counts only a whole grace after its first tick there, not at its first degraded reading.
     */
    const clock = new TestClock();
    const counted: number[] = [];
    const size = (tick: number): PixelSize => ((tick < 2) ? PEAK : SIZE_234);

    t.mock.method(LOG, "debug", (category: string): void => {

      if(category === "recovery:resolution") {

        counted.push(clock.now());
      }
    });

    const own = makeFakePage({ clock });

    registerStream(makeRegistryEntry({ id: 9123, page: own.page }));
    t.after(() => { unregisterStream(9123); });

    const startedAt = clock.now();
    const ownHandle = startMonitor(own.page, "resolution-wait-9", 9123, clock);

    await drive({ clock, fake: own, size, until: HOLD_TICKS + 2 });
    ownHandle.dispose();

    assert.equal(counted[0], startedAt + RESOLUTION_GRACE_PERIOD, "a monitor never held off counts its first degraded reading at the grace from its start");

    counted.length = 0;

    const held = makeFakePage({ clock });
    const entry = makeRegistryEntry({ id: 9124, page: makeFakePage({ clock }).page });

    registerStream(entry);
    t.after(() => { unregisterStream(9124); });

    const handle = startMonitor(held.page, "resolution-wait-10", 9124, clock);

    await advance(clock, RESOLUTION_GRACE_PERIOD + (5 * MONITOR_INTERVAL));

    assert.equal(held.evaluations.length, 0, "precondition: the monitor read nothing while its entry held another page past its grace");

    entry.page = held.page;

    const tickedAt: number[] = [];

    await drive({ clock, fake: held, onTick: (): void => { tickedAt.push(clock.now()); }, size, until: HOLD_TICKS + 2 });
    handle.dispose();

    assert.equal(tickedAt.length, HOLD_TICKS + 2, "precondition: the monitor ticked on the stream's page");
    assert.equal(counted[0], (tickedAt[0] ?? 0) + RESOLUTION_GRACE_PERIOD, "and the held monitor counts its first a whole grace after its first tick there");
  });
});

// The first-minute observation.

// The sizes the observation rows read, named for the height each carries.
const SIZE_480: PixelSize = { height: 480, width: 854 };
const SIZE_720: PixelSize = { height: 720, width: 1280 };
const SIZE_1080: PixelSize = { height: 1080, width: 1920 };
const SIZE_1440: PixelSize = { height: 1440, width: 2560 };

// The marker an observed page's reading program answers for a state read the row leaves unanswered, which is how a row times the tab out.
const HANG = Symbol("an unanswered state read");

// The marker an observed page's reading program answers for a state read whose frame detached, which is how a row sends the tick into its context re-search.
const DETACHED = Symbol("a state read whose frame detached");

// The marker an observed page's reading program answers for a state read that fails with an error no page-death pattern matches, which is how a row sends the
// tick to its general error handling.
const FAILED = Symbol("a state read that fails");

/**
 * The construction options of an observed page.
 */
interface ObservedPageOptions {

  // The clock the double stamps its calls with.
  readonly clock: TestClock;

  // Whether the styling's read is left unanswered on the double's record of evaluations, for the row to settle, in place of the answer a recovery's reads take.
  // Defaults to false.
  readonly heldStyling?: boolean;

  // Whether each navigation loads its document, so a page navigation can succeed, is rejected, so each one fails, meets a stream limit screen, so each one
  // fails on the service's limit, or is held, its goto call left unanswered on the double's record of navigations for the row to settle. Defaults to rejected.
  readonly navigations?: "held" | "limited" | "loaded" | "rejected";

  // What the presence read of the given index answers, the read a tick that found no video state makes to tell a video that is not ready from no video at all.
  // Defaults to the answer a recovery's reads take, which names no video, so the tick takes the video-not-found ladder.
  readonly presence?: (index: number) => Record<string, unknown>;

  // Whether a recovery's own reads are answered, so ensurePlayback settles, or time out, rejecting with an evaluate's timeout, which the styling passes on, so
  // ensurePlayback rejects.
  readonly recoveryReads: "answered" | "timedOut";

  // What the state read of the given index answers: a video state, null for no video at all, HANG to leave it unanswered, DETACHED to fail it as a destroyed
  // execution context, or FAILED to fail it with an ordinary error.
  readonly reading: (index: number) => Nullable<Record<string, unknown>> | typeof DETACHED | typeof FAILED | typeof HANG;

  // What every read of the reloaded video's ready state answers, the read the wait after a source reload polls until the video is ready to play. Defaults to
  // the answer a recovery's other reads take, which never reads ready, so the wait runs to the Source Reload Delay.
  readonly reloadedReadyState?: number;

  // Whether the validation read of the given index finds the video, the read a re-search or a page navigation makes of the context it found. Defaults to
  // finding it on a document a navigation loaded, and in the context a re-search found after a state read the program answered DETACHED.
  readonly validation?: (index: number) => boolean;

  // How the volume write a muted reading draws answers: at once, failing on a frame that detached while the page stays open, an error the session-closed patterns
  // match, or not at all, left for the row to settle. Defaults to answered.
  readonly volumeWrites?: "answered" | "detached" | "held";
}

/**
 * Builds a Page double for the observation rows that answers every call itself, so a row drives the monitor's whole timeline by advancing its clock. The state
 * read, the one page function that reads the playhead, answers from the row's reading program by its index. Every other evaluate is a recovery's own read - play
 * and unmute, the styling, the fullscreen check, the presence and validation probes - and is answered or times out as the row says, which decides whether
 * ensurePlayback settles or rejects, and the styling's read stays unanswered when the row holds it. A read of the reloaded video's ready state answers the
 * row's figure when it gives one, and so does a presence read. Each navigation is rejected, so each page navigation the monitor issues fails, on a stream
 * limit screen when the row asks for limited navigations, unless the row asks for loaded navigations, whose documents load at once, or for held navigations,
 * whose goto calls stay unanswered on the double's record of navigations for the row to settle. A validation probe answers from the row's validation program
 * when it gives one, and otherwise finds the video on a document a navigation loaded, so a re-search before the navigation finds none, and in the context the
 * tick's re-search validates after a state read the program answered DETACHED. The volume write a muted reading draws fails on a detached frame or stays open
 * when the row asks for that, and is otherwise answered as a recovery's read is.
 * @param options - The row's clock, its reading, presence and validation programs, how its navigations answer, how a recovery's reads answer, whether the
 *                  styling's read is held, what the reloaded video's ready state reads, and how a muted reading's volume write does.
 * @returns The double, beside a count of the recovery reads it answered, timed out or held.
 */
function makeObservedPage({ clock, heldStyling = false, navigations = "rejected", presence, reading, recoveryReads, reloadedReadyState, validation,
  volumeWrites = "answered" }: ObservedPageOptions): { fake: ReturnType<typeof makeFakePage>; recoveryReadCount: () => number } {

  let stateReads = 0;
  let otherReads = 0;
  let presenceReads = 0;
  let validationReads = 0;
  let lastReading: ReturnType<ObservedPageOptions["reading"]> = null;

  // Whether a navigation has loaded a document, which is what lets a validation probe find the video.
  let navigated = false;

  const fake: ReturnType<typeof makeFakePage> = makeFakePage({

    clock,
    documentReadyState: (navigations === "loaded") ? "complete" : undefined,
    onEvaluate: (call): void => {

      if(String(call.args[0]).includes("currentTime")) {

        const answer = reading(stateReads++);

        lastReading = answer;

        if(answer === DETACHED) {

          call.reject(new Error("Execution context was destroyed, most likely because of a navigation"));

          return;
        }

        if(answer === FAILED) {

          call.reject(new Error("Protocol error: something unrelated"));

          return;
        }

        if(answer !== HANG) {

          call.resolve(answer);
        }

        return;
      }

      if((volumeWrites !== "answered") && (typeof lastReading === "object") && (lastReading?.["muted"] === true) &&
        String(call.args[0]).includes("video.volume = 1")) {

        if(volumeWrites === "detached") {

          call.reject(new Error("Attempted to use detached Frame 'F1'."));
        }

        return;
      }

      otherReads++;

      if((reloadedReadyState !== undefined) && String(call.args[0]).includes("?.readyState ?? -1")) {

        call.resolve(reloadedReadyState);

        return;
      }

      if(presence && String(call.args[0]).includes("anyVideoExists")) {

        call.resolve(presence(presenceReads++));

        return;
      }

      // The styling is the one read that raises the video into the top layer, which is what tells it apart from a recovery's other reads.
      if(heldStyling && String(call.args[0]).includes("showPopover")) {

        return;
      }

      if(recoveryReads === "answered") {

        // A validation probe answers from the row's program when it gives one. Otherwise the probe of a document a navigation loaded finds its video, which is
        // what lets a page navigation report success, and so does the validation of the context a re-search found after a detached frame.
        const validates = (): boolean => validation?.(validationReads++) ?? (navigated || (lastReading === DETACHED));

        call.resolve((String(call.args[0]).includes("found: true") && validates()) ? { found: true, readyState: 4 } : true);

        return;
      }

      call.reject(new EvaluateTimeoutError(15000));
    },
    onGoto: (call): void => {

      if(navigations === "held") {

        return;
      }

      if(navigations !== "loaded") {

        call.reject((navigations === "limited") ? new StreamLimitError("Monitor TV") : new Error("net::ERR_ABORTED"));

        return;
      }

      navigated = true;

      fake.commitNavigation(String(call.args[0]));
      call.resolve(makeDocumentResponse(200));
    },

    // A loaded document holds a video that is playable at once, so each phase of the tune's video wait settles on its first read.
    onWaitForFunction: (call): void => {

      if(navigations === "loaded") {

        call.resolve(true);
      }
    },
    onWaitForSelector: (call): void => {

      if(navigations === "loaded") {

        call.resolve({});
      }
    }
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

    const collector = collectStreamStatuses(numericStreamId);
    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "observe-static-1", numericStreamId, clock, { onDeliveredSize: (event): void => { events.push(event); },
      profile: makeProfile({ staticCapture: true }) });

    try {

      await advanceSettled({ clock, totalMs: 80000 });

      const healthEvents = collector.statuses.length;

      assert.equal(healthEvents, 40, "precondition: every tick ran and emitted its status");
      assert.equal(fake.evaluations.length, 0, "without reading the page");
      assert.equal(events.length, 0, "nothing was reported");
    } finally {

      handle.dispose();
      collector[Symbol.dispose]();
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
      getLastSegmentTime: (): number => clock.monotonic(),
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

describe("monitorPlaybackHealth: a page navigation's page listings", () => {

  test("gives up a page listing that never answers at its bound on the monitor's clock, failing the navigation so the ladder carries on", async (t) => {

    /* Ticking every twelve seconds: open at twelve, no video at twenty-four, thirty-six and forty-eight, the third escalating to a page navigation whose first
     * page listing never answers. The video-not-found ladder holds no catch of its own around the navigation, so a listing given up at its bound has to fail the
     * navigation the way any of its steps failing does, after which the ladder counts the failure and lowers its recovery flag.
     */
    const BOUND_MS = 15000;
    const clock = new TestClock();
    const warnings: unknown[][] = [];

    t.mock.method(LOG, "warn", (...args: unknown[]) => { warnings.push(args); });

    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? null : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });

    (fake.page as unknown as { browser: () => unknown }).browser = (): unknown => ({ pages: async (): Promise<never> => new Promise(() => { /* Never answers. */ }) });

    const handle = startMonitor(fake.page, "listing-stall-1", 9416, clock, { settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 108000 });

    assert.ok(warnings.some(([ message, detail ]) => (message === "Failed to reinitialize video after page navigation: %s.") &&
      (detail === "Evaluate timed out after " + formatProseDuration(BOUND_MS))), "the listing was given up at its bound, which failed the navigation");
    assert.ok(warnings.some(([message]) => message === "Page navigation did not restore playback."), "and the ladder counted the failure and carried on");
    assert.equal(fake.navigations.length, 0, "with no navigation issued behind the listing");

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: a stream limit screen a page navigation meets", () => {

  // The warning a failed navigation's tune writes, which names the limit through the error's message, and the warning a navigation that restored nothing writes.
  const TUNE_FAILED_LINE = "Failed to reinitialize video after page navigation: %s.";
  const NOT_RESTORED_LINE = "Page navigation did not restore playback.";

  /**
   * Runs a stream whose player goes missing into the page navigation the video-not-found ladder takes, whose tune meets the service's stream limit screen, with
   * the owner's answer to the limit as the row gives it. Ticking every twelve seconds: open at twelve, no video at twenty-four, thirty-six and forty-eight, the
   * third escalating to the navigation.
   * @param t - The test context whose mock registry restores the log methods at row end.
   * @param options - The row's stream id and the owner's answer.
   * @param options.endsSource - Whether the owner answers that the limit ends the source.
   * @param options.numericStreamId - The stream's id.
   * @returns The hand-offs the monitor made in order, each ending by its kind and each ask as "asked", beside every warning and error line's arguments.
   */
  async function navigateIntoLimit(t: TestContext, { endsSource, numericStreamId }: { endsSource: boolean; numericStreamId: number }): Promise<{
    calls: string[]; lines: unknown[][]; }> {

    const clock = new TestClock();
    const calls: string[] = [];
    const lines: unknown[][] = [];

    t.mock.method(LOG, "warn", (...args: unknown[]) => { lines.push(args); });
    t.mock.method(LOG, "error", (...args: unknown[]) => { lines.push(args); });

    const { fake } = makeObservedPage({ clock, navigations: "limited", reading: (index) => (((index >= 1) && (index <= 3)) ? NO_VIDEO :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "nav-limit-" + String(numericStreamId), numericStreamId, clock, {

      onSourceFailed: (ending): void => { calls.push(ending); },
      onStreamLimit: (): boolean => {

        calls.push("asked");

        return endsSource;
      },
      settings: makeStreamSettings({ monitorInterval: 12000 })
    });

    t.after(() => { handle.dispose(); });

    await advanceSettled({ clock, totalMs: 108000 });

    return { calls, lines };
  }

  test("asks the stream's owner whether the limit ends the source, and gives up on the source with the limit's ending when it does", async (t) => {

    const { calls, lines } = await navigateIntoLimit(t, { endsSource: true, numericStreamId: 9801 });

    assert.ok(lines.some(([ message, detail ]) => (message === TUNE_FAILED_LINE) && String(detail).includes("is at its stream limit")),
      "precondition: the navigation's tune met the limit, its warning naming it");
    assert.deepEqual(calls, [ "asked", "streamLimit" ], "the owner is asked first, and the monitor then gives up on the source with the limit's ending");
    assert.ok(!lines.some(([message]) => message === NOT_RESTORED_LINE), "the navigation's caller applying nothing once the monitor stopped");
    assert.ok(!lines.some(([message]) => String(message).endsWith("giving up on this source.")), "and the monitor writing no give-up line of its own");
  });

  test("fails the navigation with no ending when the owner answers that the limit does not end the source", async (t) => {

    const { calls, lines } = await navigateIntoLimit(t, { endsSource: false, numericStreamId: 9802 });

    assert.ok(lines.some(([ message, detail ]) => (message === TUNE_FAILED_LINE) && String(detail).includes("is at its stream limit")),
      "precondition: the navigation's tune met the limit, its warning naming it");
    assert.ok(calls.includes("asked"), "the owner is asked");
    assert.ok(!calls.includes("streamLimit"), "and no ending follows");
    assert.ok(lines.some(([message]) => message === NOT_RESTORED_LINE), "the navigation failing as any failed navigation does, the ladder carrying on");
  });

  test("asks the owner nothing and hands no ending for a navigation whose tune meets the limit after the monitor stopped", async (t) => {

    const clock = new TestClock();
    const calls: string[] = [];
    const lines: unknown[][] = [];

    t.mock.method(LOG, "warn", (...args: unknown[]) => { lines.push(args); });
    t.mock.method(LOG, "error", (...args: unknown[]) => { lines.push(args); });

    const { fake } = makeObservedPage({ clock, navigations: "held", reading: (index) => (((index >= 1) && (index <= 3)) ? NO_VIDEO :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "nav-limit-9803", 9803, clock, {

      onSourceFailed: (ending): void => { calls.push(ending); },
      onStreamLimit: (): boolean => {

        calls.push("asked");

        return true;
      },
      settings: makeStreamSettings({ monitorInterval: 12000 })
    });

    t.after(() => { handle.dispose(); });

    for(let elapsed = 0; (elapsed < 108000) && (fake.navigations.length === 0); elapsed += OBSERVATION_STEP_MS) {

      // Sequential by definition: each step must let the work it released settle before the next step fires.
      // eslint-disable-next-line no-await-in-loop
      await advanceSettled({ clock, totalMs: OBSERVATION_STEP_MS });
    }

    const [navigation] = fake.navigations;

    assert.ok(navigation, "precondition: the navigation's tune waits on its page load");

    handle.dispose();
    navigation.reject(new StreamLimitError("Monitor TV"));
    await advanceSettled({ clock, totalMs: OBSERVATION_STEP_MS });

    assert.ok(lines.some(([ message, detail ]) => (message === TUNE_FAILED_LINE) && String(detail).includes("is at its stream limit")),
      "precondition: the navigation's tune met the limit once the monitor stopped, its warning naming it");
    assert.deepEqual(calls, [], "the owner is asked nothing, and no ending follows");
  });
});

describe("monitorPlaybackHealth: the window pass after a page load", () => {

  /**
   * Builds the unmarked-browser deps over the row's clock with a window sync that counts the passes it ran.
   * @param clock - The clock the row's monitor runs on.
   * @returns The deps, beside the count of the passes the sync ran.
   */
  function makeRecordingDeps(clock: TestClock): { deps: MonitorDeps; passes: { count: number } } {

    const passes = { count: 0 };

    return { deps: { ...makeHealthyDeps(clock), syncWindowVisibility: async (): Promise<void> => { passes.count++; } }, passes };
  }

  test("runs one pass after a page navigation whose load fails", async () => {

    // The page navigation rung's timeline: an errored reading at twelve runs the source reload, a second at forty-eight escalates to a page navigation, which fails.
    const clock = new TestClock();

    const { deps, passes } = makeRecordingDeps(clock);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index === 0) || (index === 3)) ? { ...playing({ size: SIZE_720, time: index + 1 }),
      error: true } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "window-nav-failed-1", 9431, clock, { deps, settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 120000 });

    assert.equal(fake.navigations.length, 1, "precondition: the ladder escalated to one page navigation");
    assert.equal(passes.count, 1, "one pass ran after the navigation");

    handle.dispose();
  });

  test("runs one pass after a page navigation that recovers playback", async (t) => {

    // Ticking every twelve seconds: errored readings at twelve and forty-eight, the second escalating to a page navigation whose document loads and whose video
    // validates, playing readings everywhere else.
    const clock = new TestClock();

    const messages = captureRenderedLogs(t);
    const { deps, passes } = makeRecordingDeps(clock);
    const { fake } = makeObservedPage({ clock, navigations: "loaded", reading: (index) => (((index === 0) || (index === 3)) ?
      { ...playing({ size: SIZE_720, time: index + 1 }), error: true } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "window-nav-recovered-1", 9432, clock, { deps, settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 120000 });

    assert.equal(fake.navigations.length, 1, "precondition: the ladder escalated to one page navigation");
    assert.ok(!messages.some((line) => line.startsWith("Page navigation did not restore playback")), "precondition: and the navigation itself recovered playback");
    assert.equal(passes.count, 1, "one pass ran after the navigation");

    handle.dispose();
  });

  test("carries the figure a page navigation that recovers playback measures, and no earlier recovery's figure from the navigation's issue on", async (t) => {

    /* The source reload at twelve is confirmed at twenty-four, so its figure stands when the errored reading at forty-eight begins the navigation's issue, and the
     * navigation loads at once, so the first status after its issue is the one its confirmation writes, timed from the errored reading. The first tick is the
     * errored one, so no status precedes the first issue.
     */
    const clock = new TestClock();
    const messages = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, navigations: "loaded", reading: (index) => (((index === 0) || (index === 3)) ?
      { ...playing({ size: SIZE_720, time: index + 1 }), error: true } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });

    using collector = collectStreamStatuses(9435);
    using handle = startMonitor(fake.page, "window-nav-recovered-2", 9435, clock, { settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 120000 });

    assert.deepEqual(messages.filter((line) => line.startsWith("Recovered in ")), [ "Recovered in 12.0s via source reload.",
      "Recovered in 0.0s via page navigation." ], "precondition: the source reload's line and the navigation's");
    assert.deepEqual(issueStates(collector.statuses), [ [ "error", null ], [ "error", 12000 ], [ "error", 0 ] ],
      "the navigation's status carries its own figure, never the source reload's");
  });

  test("runs one pass when the page listing ahead of the navigation is given up at its bound", async () => {

    // The listing-stall row's timeline: no video at twelve, twenty-four and thirty-six escalates to a page navigation whose first listing never answers.
    const clock = new TestClock();

    const { deps, passes } = makeRecordingDeps(clock);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? null : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });

    (fake.page as unknown as { browser: () => unknown }).browser = (): unknown => ({ pages: async (): Promise<never> => new Promise(() => { /* Never answers. */ }) });

    const handle = startMonitor(fake.page, "window-listing-1", 9433, clock, { deps, settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 108000 });

    assert.equal(fake.navigations.length, 0, "precondition: no navigation was issued behind the listing");
    assert.equal(passes.count, 1, "and the recovery's exit still ran one pass");

    handle.dispose();
  });

  test("runs one pass after a tab replacement that fails and leaves its stream running", async (t) => {

    // Ticking every twelve seconds: three timed-out state reads at twelve, twenty-four and thirty-six mark the tab unresponsive, and the replacement's two
    // attempts both answer nothing.
    const clock = new TestClock();

    captureLogs(t);

    const { deps, passes } = makeRecordingDeps(clock);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 0) && (index <= 2)) ? HANG : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });
    let replacements = 0;
    const handle = startMonitor(fake.page, "window-replacement-1", 9434, clock, { deps, onTabReplacement: async (): Promise<null> => {

      replacements++;

      return null;
    }, settings: makeStreamSettings({ monitorInterval: 12000 }) });

    await advanceSettled({ clock, totalMs: 96000 });

    assert.equal(replacements, 2, "precondition: one replacement ran both its attempts, each failing");
    assert.equal(passes.count, 1, "one pass ran for the stream that continues");

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: a play or source-reload recovery is confirmed once playback holds through its grace", () => {

  /* Each row ticks every two seconds unless it names its own interval. An errored reading at index one, four seconds in, runs the source reload, whose own work
   * runs past the six-second tick, so the read of index two lands at eight seconds and each later index two seconds after the one before. The reload's
   * ten-second grace runs from its end; a row's later readings decide what the playback does inside that grace and after it.
   */
  const INTERVAL_MS = 2000;

  /**
   * Starts a monitor on an observed page whose readings play from the start, error at index one, and then follow the row's program.
   * @param t - The row's test context, whose mocks capture the rendered lines.
   * @param id - The numeric stream id.
   * @param after - What the read of a given index from two on answers.
   * @param options - The row's own interval, what the reloaded video's ready state reads, and how a muted reading's volume write answers.
   * @param options.intervalMs - The stream's monitor interval. Defaults to INTERVAL_MS.
   * @param options.reloadedReadyState - What every read of the reloaded video's ready state answers. Defaults to the observed page's answer, never ready.
   * @param options.volumeWrites - How the volume write a muted reading draws answers. Defaults to answered.
   * @returns The clock, the handle and the rendered lines.
   */
  function startErroredOnce(t: TestContext, id: number, after: ObservedPageOptions["reading"], { intervalMs = INTERVAL_MS, reloadedReadyState,
    volumeWrites = "answered" }: { intervalMs?: number; reloadedReadyState?: number; volumeWrites?: ObservedPageOptions["volumeWrites"] } = {}): {
    clock: TestClock; handle: MonitorHandle; lines: string[]; } {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) :
      ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } : after(index))), recoveryReads: "answered", reloadedReadyState, volumeWrites });
    const handle = startMonitor(fake.page, "held-" + String(id), id, clock, { settings: makeStreamSettings({ monitorInterval: intervalMs }) });

    return { clock, handle, lines };
  }

  // The rendered recovery lines a row reads.
  const recoveredLines = (lines: string[]): string[] => lines.filter((line) => line.startsWith("Recovered in "));

  test("confirms a source reload whose playback holds at its grace's end, timed to the first progress", async (t) => {

    const { clock, handle, lines } = startErroredOnce(t, 9441, (index) => playing({ size: SIZE_720, time: index + 1 }));

    await advanceSettled({ clock, totalMs: 13000 });

    assert.deepEqual(recoveredLines(lines), [], "nothing is confirmed while the grace runs, though playback progressed from eight seconds");

    await advanceSettled({ clock, totalMs: 7000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 4.0s via source reload."], "the first tick past the grace confirms it, timed to eight seconds");
    assert.equal(handle.getMetrics().sourceReloadSuccesses, 1, "counting one success");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 4000, "of the time playback was out");

    handle.dispose();
  });

  test("carries no recovery figure on any status before a source reload's confirmation, the monitor's first among them, and the line's after it", async (t) => {

    using collector = collectStreamStatuses(9454);
    const { clock, handle, lines } = startErroredOnce(t, 9454, (index) => playing({ size: SIZE_720, time: index + 1 }));

    await advanceSettled({ clock, totalMs: 20000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 4.0s via source reload."], "precondition: the source reload's line");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "error", null ], [ "error", 4000 ] ],
      "every status carries no figure until the confirmation, and the first after it carries the line's");

    handle.dispose();
  });

  test("carries no recovery figure from a timed-out read after a confirmed source reload, which measures no recovery when playback answers again", async (t) => {

    // The source reload is confirmed at sixteen seconds with its figure; the read at twenty never answers and its bound begins the timed-out issue, and every
    // read after it plays.
    using collector = collectStreamStatuses(9455);
    const { clock, handle, lines } = startErroredOnce(t, 9455, (index) => ((index === 8) ? HANG : playing({ size: SIZE_720, time: index + 1 })));

    await advanceSettled({ clock, totalMs: 60000 });

    assert.ok(lines.some((line) => line.startsWith("Monitor check timed out (1 consecutive).")), "precondition: the read at twenty seconds timed out");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 4.0s via source reload."], "precondition: only the source reload is confirmed");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "error", null ], [ "error", 4000 ], [ "tab timing out", null ] ],
      "the timed-out issue starts with no figure, and playback answering again measures none");

    handle.dispose();
  });

  test("opens a source reload's grace once its video reads ready, rather than at the Source Reload Delay", async (t) => {

    /* Ticking every three and a half seconds, with the reloaded video reading ready at its first read: the reload at seven seconds restarts playback at once,
     * so its grace runs from about seven seconds and ends before the tick at seventeen and a half, whether or not the fullscreen check after the play recovery
     * pauses before it reads. Playback progresses from ten and a half. A wait that ran to the Source Reload Delay however the video read would hold the grace
     * past that tick, and the reload would be confirmed a tick later.
     */
    const { clock, handle, lines } = startErroredOnce(t, 9453, (index) => playing({ size: SIZE_720, time: index + 1 }), { intervalMs: 3500,
      reloadedReadyState: 4 });

    await advanceSettled({ clock, totalMs: 17000 });

    assert.deepEqual(recoveredLines(lines), [], "nothing is confirmed through seventeen seconds, while the grace runs");

    await advanceSettled({ clock, totalMs: 500 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 3.5s via source reload."], "the tick at seventeen and a half confirms it, timed to ten and a half seconds");

    handle.dispose();
  });

  test("confirms nothing when playback stalls again inside the grace, and the next recovery reads the source reload as unresolved", async (t) => {

    // Playback moves once, at eight seconds, and then holds still at the same playhead, so the stall count runs past its threshold as the grace ends.
    const { clock, handle, lines } = startErroredOnce(t, 9442, () => playing({ size: SIZE_720, time: 3 }));

    await advanceSettled({ clock, totalMs: 20000 });

    assert.deepEqual(recoveredLines(lines), [], "no recovery line for the source reload");
    assert.ok(lines.includes("Source reload did not resolve the issue - escalating to page navigation."), "and the next recovery says it did not resolve");
    assert.equal(handle.getMetrics().sourceReloadSuccesses, 0, "counting no success");

    handle.dispose();
  });

  test("confirms a stall that clears inside the grace once, timed to the progress that followed it", async (t) => {

    // Progress at eight seconds, the playhead held at ten, and progress again from twelve.
    const { clock, handle, lines } = startErroredOnce(t, 9443, (index) => playing({ size: SIZE_720, time: (index <= 3) ? 3 : index }));

    await advanceSettled({ clock, totalMs: 20000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 8.0s via source reload."], "one line, timed to the progress at twelve seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 8000, "and the success counts that time");

    handle.dispose();
  });

  test("times a source reload to the progress after a tick that found no video inside the grace", async (t) => {

    // Progress at eight seconds, no video at all at ten, and progress again from twelve.
    const { clock, handle, lines } = startErroredOnce(t, 9448, (index) => ((index === 3) ? null : playing({ size: SIZE_720, time: index + 1 })));

    await advanceSettled({ clock, totalMs: 20000 });

    assert.ok(lines.some((line) => line.startsWith("Video element not found (attempt 1/3).")), "precondition: the tick at ten seconds found no video");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 8.0s via source reload."], "one line, timed to the progress at twelve seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 8000, "and the success counts that time");

    handle.dispose();
  });

  test("times a source reload to the progress after a tick whose state read timed out", async (t) => {

    // Progress at eight seconds, a state read at ten that runs out its bound, and progress again from the first tick after the lapse.
    const { clock, handle, lines } = startErroredOnce(t, 9449, (index) => ((index === 3) ? HANG : playing({ size: SIZE_720, time: index + 1 })));

    await advanceSettled({ clock, totalMs: 30000 });

    assert.ok(lines.some((line) => line.startsWith("Monitor check timed out (1 consecutive).")), "precondition: the tick at ten seconds timed out");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 22.0s via source reload."], "one line, timed to the progress after the lapse");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 22000, "and the success counts that time");

    handle.dispose();
  });

  test("times a source reload to the progress after a tick that found its video again after a frame detached", async (t) => {

    // Progress at eight seconds, a state read at ten whose frame detached and whose re-search finds the video, and progress again from twelve.
    const { clock, handle, lines } = startErroredOnce(t, 9450, (index) => ((index === 3) ? DETACHED : playing({ size: SIZE_720, time: index + 1 })));

    await advanceSettled({ clock, totalMs: 20000 });

    assert.ok(lines.some((line) => line.startsWith("Video found in new context after detachment.")), "precondition: the tick at ten seconds found the video again");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 8.0s via source reload."], "one line, timed to the progress at twelve seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 8000, "and the success counts that time");

    handle.dispose();
  });

  test("times a source reload to the progress after a tick whose check failed", async (t) => {

    // Progress at eight seconds, a state read at ten that fails with an error no page-death pattern matches, and progress again from twelve.
    const { clock, handle, lines } = startErroredOnce(t, 9451, (index) => ((index === 3) ? FAILED : playing({ size: SIZE_720, time: index + 1 })));

    await advanceSettled({ clock, totalMs: 20000 });

    assert.ok(lines.some((line) => line.startsWith("Monitor check failed: ")), "precondition: the tick at ten seconds failed");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 8.0s via source reload."], "one line, timed to the progress at twelve seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 8000, "and the success counts that time");

    handle.dispose();
  });

  test("times a registered capture stream's source reload to the progress after a tick that met a closed session", async (t) => {

    /* Progress at eight seconds; at ten a muted reading whose volume write fails on a detached frame, which the session-closed patterns match while the page
     * stays open, so the registered capture stream's monitor keeps ticking; and progress again from twelve.
     */
    const numericStreamId = 9452;

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: makePendingCaptureIdentity() }));

    try {

      const { clock, handle, lines } = startErroredOnce(t, numericStreamId, (index) => ((index === 3) ? { ...playing({ size: SIZE_720, time: index + 1 }),
        muted: true } : playing({ size: SIZE_720, time: index + 1 })), { volumeWrites: "detached" });

      await advanceSettled({ clock, totalMs: 20000 });

      assert.equal(countMessages(lines, "Monitor check failed"), 0, "precondition: the tick at ten seconds met the closed session rather than failing");
      assert.deepEqual(recoveredLines(lines), ["Recovered in 8.0s via source reload."], "one line, timed to the progress at twelve seconds");
      assert.equal(handle.getMetrics().totalRecoveryTimeMs, 8000, "and the success counts that time");

      handle.dispose();
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("ends a stream stopped inside the grace with its recovery attempted and none succeeded", async (t) => {

    const { clock, handle, lines } = startErroredOnce(t, 9444, (index) => playing({ size: SIZE_720, time: index + 1 }));

    await advanceSettled({ clock, totalMs: 10000 });
    handle.dispose();

    assert.deepEqual(recoveredLines(lines), [], "no recovery line before the stream stopped");
    assert.equal(formatRecoveryMetricsSummary(handle.getMetrics()), "Recoveries: 1 attempted, 0 succeeded.", "and the stream's end line counts no success");
  });

  test("confirms a play/unmute whose playback holds at its own grace's end", async (t) => {

    // Paused readings at four, six and eight seconds run the play/unmute rung at eight, whose three-second grace runs to eleven; playback progresses from ten.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? { ...playing({ size: SIZE_720, time: 1 }), paused: true,
      readyState: 4 } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "held-l1-1", 9445, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 11000 });

    assert.deepEqual(recoveredLines(lines), [], "nothing is confirmed inside the grace");

    await advanceSettled({ clock, totalMs: 2000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 6.0s via play/unmute."], "the first tick past it confirms the rung, timed from four seconds to ten");

    handle.dispose();
  });

  test("confirms a failed page navigation whose playback comes back only once the navigation's grace has passed", async (t) => {

    /* Ticking every three and a half seconds, so neither grace ends on a tick: the source reload at seven seconds ends its grace at nineteen, or a fifth of a
     * second later when the fullscreen check after its play recovery pauses, and errored readings run past it, so the tick at twenty-one navigates the page,
     * whose load fails. Playback progresses from the read after it, at twenty-four and a half, inside the navigation's ten-second grace, which ends at
     * thirty-one.
     */
    const { clock, handle, lines } = startErroredOnce(t, 9446, (index) => ((index <= 5) ? { ...playing({ size: SIZE_720, time: index + 1 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), { intervalMs: 3500 });

    await advanceSettled({ clock, totalMs: 31000 });

    assert.ok(lines.includes("Page navigation did not restore playback (attempt 1/2)."), "precondition: the navigation failed");
    assert.deepEqual(recoveredLines(lines), [], "nothing is confirmed inside the navigation's grace");

    await advanceSettled({ clock, totalMs: 1000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 17.5s via page navigation."], "the first tick past the grace confirms it, timed from seven seconds on");

    handle.dispose();
  });

  test("confirms nothing after a tab replacement that failed, its exhaustion having cleared the pending recovery", async (t) => {

    // The source reload's playback progresses at eight seconds; the three unanswered reads after it mark the tab unresponsive, the replacement's two attempts
    // fail, and playback progresses again afterwards.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      (((index >= 3) && (index <= 5)) ? HANG : playing({ size: SIZE_720, time: index + 1 }))), recoveryReads: "answered" });
    let replacements = 0;
    const handle = startMonitor(fake.page, "held-exhausted-1", 9447, clock, { onTabReplacement: async (): Promise<null> => {

      replacements++;

      return null;
    }, settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 80000 });

    assert.equal(replacements, 2, "precondition: one replacement ran both its attempts, each failing");
    assert.deepEqual(recoveredLines(lines), [], "no recovery is confirmed afterwards, though playback progressed");

    const metrics = handle.getMetrics();

    assert.deepEqual([ metrics.currentRecoveryStartTime, metrics.currentRecoveryMethod, metrics.currentRecoveryProgressTime ], [ null, null, null ],
      "the exhaustion cleared the pending recovery and its stamp");
    assert.deepEqual([ metrics.sourceReloadSuccesses, metrics.tabReplacementSuccesses ], [ 0, 0 ], "and no success was counted");

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: a source reload whose styling rejects", () => {

  /* Each row ticks at INTERVAL_MS and plays at its first tick, and an errored reading runs the source reload. ensurePlayback swallows the reload's own failures,
   * so a rejection out of it comes from the styling after the reload: the reload has run, and the next recovery navigates the page rather than reloading the
   * source again. That settlement is the source reload's alone, so a play/unmute whose styling rejects settles nothing, and a rejection leaves the resolution
   * state as it was. The stream's segmenter counts the discontinuities the monitor marks.
   */
  const INTERVAL_MS = 2000;

  test("marks the reload attempted and the stream discontinuous when its styling times out, so the next errored tick navigates the page", async (t) => {

    // The styling times out at the second tick, which arms no grace window, so the errored reading at the third runs the next recovery at once.
    const clock = new TestClock();
    const numericStreamId = 9481;
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index === 1) || (index === 2)) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "timedOut" });
    const stream = registerReplaceableStream(numericStreamId, clock, { context: fake.page, page: fake.page });

    try {

      const handle = startMonitor(fake.page, "styling-timeout-" + String(numericStreamId), numericStreamId, clock,
        { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

      await advanceSettled({ clock, totalMs: 5000 });

      assert.equal(countMessages(lines, "Recovery via source reload failed"), 1, "precondition: the source reload at the second tick rejected");
      assert.equal(stream.discontinuities(), 1, "the rejected reload marked one discontinuity");
      assert.deepEqual(fake.navigations.map(({ at }) => at), [], "and navigated nothing");

      await advanceSettled({ clock, totalMs: 2000 });

      handle.dispose();

      assert.ok(lines.includes("Source reload did not resolve the issue - escalating to page navigation."), "the next recovery escalated past the reload");
      assert.deepEqual(fake.navigations.map(({ at }) => at), [6000], "to a page navigation at the third tick");
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("marks nothing when the monitor stops while the reload's styling is held", async (t) => {

    // The styling the reload runs at the second tick is held, the monitor stops, and the styling then rejects with the stream's end, as termination's abort makes it.
    const clock = new TestClock();
    const numericStreamId = 9482;
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, heldStyling: true, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered", reloadedReadyState: 4 });
    const stream = registerReplaceableStream(numericStreamId, clock, { context: fake.page, page: fake.page });

    try {

      const handle = startMonitor(fake.page, "styling-stopped-" + String(numericStreamId), numericStreamId, clock,
        { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

      await advanceSettled({ clock, totalMs: 5000 });

      const styling = fake.evaluations.find((call) => String(call.args[0]).includes("showPopover"));

      assert.ok(styling, "precondition: the reload's styling is held");

      handle.dispose();
      styling.reject(new EvaluateAbortError());

      await settle();

      assert.equal(countMessages(lines, "Recovery via source reload failed"), 1, "the recovery resumed and reported its failure");
      assert.equal(stream.discontinuities(), 0, "and marked no discontinuity for a monitor that has stopped");
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("settles nothing when a play/unmute's styling times out, so the next recovery reloads the source rather than navigating the page", async (t) => {

    // Paused readings at the four-, six- and eight-second ticks run the play/unmute at the last of them, whose styling times out and arms no grace window, so
    // the paused reading at the ten-second tick runs the next recovery at once.
    const clock = new TestClock();
    const numericStreamId = 9483;
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 4)) ? { ...playing({ size: SIZE_720, time: 1 }), paused: true,
      readyState: 4 } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "timedOut" });
    const stream = registerReplaceableStream(numericStreamId, clock, { context: fake.page, page: fake.page });

    try {

      const handle = startMonitor(fake.page, "styling-l1-" + String(numericStreamId), numericStreamId, clock,
        { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

      await advanceSettled({ clock, totalMs: 9000 });

      assert.equal(countMessages(lines, "Recovery via play/unmute failed"), 1, "precondition: the play/unmute at the eight-second tick rejected");
      assert.equal(stream.discontinuities(), 0, "the rejected play/unmute marked no discontinuity");

      await advanceSettled({ clock, totalMs: 2000 });

      handle.dispose();

      assert.ok(lines.includes("Play/unmute did not resolve the issue - escalating to source reload."), "the next recovery reloaded the source");
      assert.deepEqual(fake.navigations, [], "and navigated nothing");
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("leaves the resolution state as it was, so a degraded run counted before the rejection counts on after it", async (t) => {

    /* Readings at 1920x1080 set the peak through the resolution grace window, and readings at 854x480 from the thirty-two-second tick count a degraded run. An
     * errored reading at the thirty-eight-second tick runs the source reload, whose styling times out, and the run counts on through the readings at 854x480
     * after it until the picture climbs back, so the self-healed line times every reading at 854x480 but the errored one. A resolution reset at the rejection
     * would zero the run and open a fresh grace window, so the climb would end no counted run.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => ({ ...playing({ size: ((index >= 15) && (index <= 20)) ? SIZE_480 : SIZE_1080, time: index + 1 }),
      error: (index === 18) }), recoveryReads: "timedOut" });
    const handle = startMonitor(fake.page, "styling-resolution-9484", 9484, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 50000 });

    handle.dispose();

    assert.equal(countMessages(lines, "Recovery via source reload failed"), 1, "precondition: the source reload at the thirty-eight-second tick rejected");
    assert.deepEqual(lines.filter((line) => line.startsWith("Video resolution recovered on its own")),
      ["Video resolution recovered on its own to 1920x1080 after " + formatProseDuration(5 * INTERVAL_MS) + " at 854x480 (peak 1920x1080)."],
      "the run counted on through the rejection");
  });
});

// A line a timeline row captured, beside the instant of the step it was read at.
interface TimedLine {

  readonly at: number;
  readonly line: string;
}

/**
 * Advances the row's clock in two-second observation steps until the given instant, or until the row's stop condition holds after a step, recording each line
 * the row captured with the instant its step ended at. A row whose interval is a whole number of steps reads each line a tick writes before its first await at
 * that tick's instant.
 * @param options - The row's clock, its captured lines, its stop condition and the instant it runs to.
 * @param options.clock - The clock the row's monitor runs on.
 * @param options.lines - The lines the row captures.
 * @param options.stop - Ends the recording early once it holds. Defaults to never.
 * @param options.untilMs - The instant the recording runs to.
 * @returns The lines with their instants, in order.
 */
async function recordTimeline({ clock, lines, stop = (): boolean => false, untilMs }: { clock: TestClock; lines: readonly string[]; stop?: () => boolean;
  untilMs: number; }): Promise<TimedLine[]> {

  const timeline: TimedLine[] = [];

  while((clock.now() < untilMs) && !stop()) {

    const seen = lines.length;

    // Sequential by definition: each step's lines are read at the instant it ends, before the next step fires.
    // eslint-disable-next-line no-await-in-loop
    await advanceSettled({ clock, totalMs: 2000 });

    timeline.push(...lines.slice(seen).map((line) => ({ at: clock.now(), line })));
  }

  return timeline;
}

describe("monitorPlaybackHealth: the circuit breaker's window", () => {

  test("gives up on a source whose recoveries are too slow for the threshold at the first recovery at or past the window's end", async (t) => {

    /* Every reading is errored and the page-reload budget is zero, as a full window, so every page navigation the ladder reaches meets the rate limit. The
     * Source Reload Delay and the monitor interval sit at their ceilings, and the reloaded video never reads ready, so each reload holds its tick for the
     * whole delay and the recoveries come too slowly to reach the breaker's threshold inside its window. The breaker gives up on the source at the first
     * recovery at or past the window's end from the first recovery, and its line counts every recovery since the first and the seconds between them, read
     * here from the row's own timeline. The row runs to three windows, so a breaker whose lapsed window restarted its count would never give up inside it.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const breaks: { at: number; ending: StreamEndKind }[] = [];
    const { maxPageReloads, sourceReloadDelay } = CONFIG.playback;
    const windowMs = CONFIG.recovery.circuitBreakerWindow;

    CONFIG.playback.maxPageReloads = 0;
    CONFIG.playback.sourceReloadDelay = 30000;
    t.after(() => { Object.assign(CONFIG.playback, { maxPageReloads, sourceReloadDelay }); });

    const { fake } = makeObservedPage({ clock, reading: () => ({ ...playing({ size: SIZE_720, time: clock.now() / 1000 }), error: true }),
      recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "breaker-window-9131", 9131, clock, { onSourceFailed: (ending): void => { breaks.push({ at: clock.now(), ending }); },
      settings: makeStreamSettings({ monitorInterval: 30000 }) });

    const timeline = await recordTimeline({ clock, lines, stop: (): boolean => (breaks.length > 0), untilMs: 3 * windowMs });

    handle.dispose();

    // The instants of the recoveries the ladder ran, each of which writes the line naming its rung before its first await.
    const rungPhrases = [ " - recovering via ", " did not resolve the issue - escalating to " ];
    const recoveries = [...new Set(timeline.filter(({ line }) => rungPhrases.some((phrase) => line.includes(phrase))).map(({ at }) => at))];
    const first = recoveries[0];
    const trip = breaks[0];

    assert.ok(first !== undefined, "precondition: the ladder ran a recovery");
    assert.ok(trip !== undefined, "the breaker gave up on the source inside three windows");
    assert.deepEqual(breaks, [{ at: trip.at, ending: "breakerTripped" }], "once, through the breaker");
    assert.ok(recoveries.every((at) => at < (first + windowMs)), "every recovery before it fell inside the window from the first");
    assert.ok(trip.at >= (first + windowMs), "and it gave up at the first recovery at or past the window's end");
    assert.ok((recoveries.length + 1) < CONFIG.recovery.circuitBreakerThreshold, "below the breaker's threshold, so the window's end is what tripped it");

    const tripLine = "Recovery failed after " + String(recoveries.length + 1) + " attempts in " + String(Math.round((trip.at - first) / 1000)) +
      "s - giving up on this source.";

    assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Recovery failed after")), [{ at: trip.at, line: tripLine }],
      "its line counting every recovery since the first and the seconds since it");
  });

  // How far apart the recurring rows' failures come: inside the sustained interval, so no reset clears the breaker between them, and long enough after a
  // replacement for its capture's delivery window to hold, so a static capture's death counts through the breaker rather than as an undelivered round.
  const RECUR_MS = 40000;

  // An ending the stream's owner was handed, beside the instant it was handed at.
  interface TimedEnding {

    readonly at: number;
    readonly ending: StreamEndKind;
  }

  // What a drive met: the instants of the replacements or fallback attempts the handler answered, the endings the stream's owner was handed, and the lines
  // the drive captured, each with its instant.
  interface Drive {

    readonly answered: number[];
    readonly endings: TimedEnding[];
    readonly timeline: TimedLine[];
  }

  /**
   * Drives a capture stream whose recordings each end at the instant the row's program gives, every death answered by a replacement onto a fresh recording,
   * until the given instant or until the stream's owner is handed an ending. Every read answers a progressing video, and the session double's segment index
   * advances on every read with its sound arriving at each, so a replacement's delivery window holds a staleness window after its swap and recovers the stream.
   * @param t - The test context the drive's log capture is restored through.
   * @param options - The row's clock, its death program, the stream's kind, the id the monitor and the registry agree on, and the instant the drive runs to.
   * @param options.clock - The clock the monitor runs on.
   * @param options.deathAt - The instant the current recording ends, given the instants of the replacements so far.
   * @param options.numericStreamId - The id the monitor and the registry agree on.
   * @param options.staticCapture - Whether the stream is a static capture, whose ticks read no video.
   * @param options.untilMs - The instant the drive runs to.
   * @returns The replacements' instants, the endings and the captured lines.
   */
  async function driveDeaths(t: TestContext, { clock, deathAt, numericStreamId, staticCapture, untilMs }: { clock: TestClock;
    deathAt: (swaps: readonly number[]) => number; numericStreamId: number; staticCapture: boolean; untilMs: number; }): Promise<Drive> {

    const lines = captureRenderedLogs(t);
    const endings: TimedEnding[] = [];
    const swaps: number[] = [];
    const session = makeCaptureSessionDouble({ clock, ended: (): boolean => (clock.now() >= deathAt(swaps)) });

    let playhead = 0;

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession: session } }));

    const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(readableState(++playhead)); } });
    const handle = startMonitor(fake.page, "breaker-deaths-" + String(numericStreamId), numericStreamId, clock, {

      onSourceFailed: (ending): void => { endings.push({ at: clock.now(), ending }); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        swaps.push(clock.now());

        return { context: fake.page, page: fake.page };
      },
      profile: makeProfile({ staticCapture })
    });

    try {

      const timeline = await recordTimeline({ clock, lines, stop: (): boolean => (endings.length > 0), untilMs });

      return { answered: swaps, endings, timeline };
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }
  }

  /**
   * Drives a native stream whose relay reads errored at the instants the row's program gives and delivers a segment every second otherwise, every capture
   * fallback its errors draw failing on its attempt and on its retry, until the given instant or until the stream's owner is handed an ending.
   * @param t - The test context the drive's log capture is restored through.
   * @param options - The row's clock, its error program, the id the monitor and the registry agree on, and the instant the drive runs to.
   * @param options.clock - The clock the monitor runs on.
   * @param options.erroredAt - Whether the relay reads errored at the given instant.
   * @param options.numericStreamId - The id the monitor and the registry agree on.
   * @param options.untilMs - The instant the drive runs to.
   * @returns The fallback attempts' instants, the endings and the captured lines.
   */
  async function driveFailedFallbacks(t: TestContext, { clock, erroredAt, numericStreamId, untilMs }: { clock: TestClock; erroredAt: (now: number) => boolean;
    numericStreamId: number; untilMs: number; }): Promise<Drive> {

    const lines = captureRenderedLogs(t);
    const attempts: number[] = [];
    const endings: TimedEnding[] = [];

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: makeNativeIdentity({ nativeProxy: makeRelay(clock, erroredAt) }) }));

    const fake = makeFakePage({ clock });
    const handle = startMonitor(fake.page, "breaker-fallbacks-" + String(numericStreamId), numericStreamId, clock, {

      onSourceFailed: (ending): void => { endings.push({ at: clock.now(), ending }); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts.push(clock.now());

        return null;
      }
    });

    try {

      const timeline = await recordTimeline({ clock, lines, stop: (): boolean => (endings.length > 0), untilMs });

      return { answered: attempts, endings, timeline };
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }
  }

  /**
   * Builds a relay double that reads errored at the instants the row's program gives and otherwise delivers a segment every second, its last segment always
   * current, so the monitor's classification reads it healthy whenever it has not errored.
   * @param clock - The clock the relay's readings run on.
   * @param erroredAt - Whether the relay reads errored at the given instant.
   * @returns The relay double.
   */
  function makeRelay(clock: TestClock, erroredAt: (now: number) => boolean): NativeProxy {

    return {

      getConsecutiveErrors: (): number => 0,
      getLastSegmentTime: (): number => clock.monotonic(),
      getSegmentIndex: (): number => Math.floor(clock.now() / 1000),
      getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => erroredAt(clock.now()),
      isStopped: (): boolean => false,
      stop: (): void => { /* The relay double holds nothing to release. */ }
    } as unknown as NativeProxy;
  }

  for(const staticCapture of [ true, false ]) {

    test("keeps a " + (staticCapture ? "static capture" : "video capture, the control,") + " whose replacement played the sustained interval through a death " +
      "past the window's end", async (t) => {

      /* The recording dies at four seconds and again a sustained interval past the breaker's window, and each death is answered by a replacement whose
       * capture delivers. The stream played that whole stretch, so the sustained-health reset cleared the breaker's count of the first death, and the second
       * death is answered by a replacement rather than giving up on the source. A static capture reads no video, so its reset reads the replacement's delivery
       * instead of a playing video. The video capture is the control: its tick's reset reads the playing video, so its second death is answered as well.
       */
      const clock = new TestClock();
      const secondDeath = CONFIG.recovery.circuitBreakerWindow + CONFIG.playback.sustainedPlaybackRequired;
      const { answered: swaps, endings, timeline } = await driveDeaths(t, { clock, deathAt: (made) => ([ 4000, secondDeath ][made.length] ?? Infinity),
        numericStreamId: staticCapture ? 9132 : 9133, staticCapture, untilMs: secondDeath + CONFIG.playback.sustainedPlaybackRequired });
      const recoveries = timeline.filter(({ line }) => line.startsWith("Recovered in")).map(({ at }) => at);

      assert.ok((recoveries[0] ?? Infinity) < secondDeath, "precondition: the first replacement's capture delivered and recovered the stream");
      assert.deepEqual(endings, [], "the death past the window's end did not give up on the source");
      assert.deepEqual(swaps, [ 4000, secondDeath ], "each death was answered by a replacement on the tick that read it");
      assert.equal(recoveries.filter((at) => at > secondDeath).length, 1, "and the second replacement's capture delivered too");
    });
  }

  test("keeps a static capture whose deaths recur inside the sustained interval giving up on the source at the first death at or past the window's " +
    "end", async (t) => {

    /* Each recording dies forty seconds after the replacement that started it, long enough for the replacement's capture to deliver and recover the stream,
     * and too soon for the sustained-health reset, so the breaker keeps counting every death and gives up on the source at the first one at or past its
     * window's end, below its threshold. Its line counts every death since the first and the seconds between them.
     */
    const clock = new TestClock();
    const windowMs = CONFIG.recovery.circuitBreakerWindow;
    const { answered: swaps, endings, timeline } = await driveDeaths(t, { clock,
      deathAt: (made) => ((made.length === 0) ? 4000 : ((made.at(-1) ?? 0) + RECUR_MS)),
      numericStreamId: 9134, staticCapture: true, untilMs: 2 * windowMs });
    const trip = endings[0];
    const deaths = [ ...swaps, trip?.at ?? Infinity ];

    assert.ok(RECUR_MS < CONFIG.playback.sustainedPlaybackRequired, "precondition: the deaths recur inside the sustained interval");
    assert.equal(timeline.filter(({ line }) => line.startsWith("Recovered in")).length, swaps.length,
      "precondition: every replacement's capture delivered and recovered the stream before the next death");
    assert.ok(trip !== undefined, "the breaker gave up on the source");
    assert.deepEqual(endings, [{ at: trip.at, ending: "breakerTripped" }], "once, through the breaker");
    assert.ok(swaps.every((at) => at < (4000 + windowMs)), "every death before it fell inside the window from the first");
    assert.ok(trip.at >= (4000 + windowMs), "and it gave up at the first death at or past the window's end");
    assert.ok(deaths.length < CONFIG.recovery.circuitBreakerThreshold, "below the breaker's threshold, so the window's end is what tripped it");
    assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Recovery failed after")), [{ at: trip.at, line: "Recovery failed after " +
      String(deaths.length) + " attempts in " + String(Math.round((trip.at - 4000) / 1000)) + "s - giving up on this source." }],
    "its line counting every death since the first and the seconds since it");
  });

  test("keeps a native stream whose relay outlived a failed capture fallback past the sustained interval on its relay through a failed fallback past the " +
    "window's end", async (t) => {

    /* The relay reads errored from two to four seconds and again for two seconds a sustained interval past the breaker's window, and each error draws a
     * capture fallback whose attempt and retry fail, so the stream continues on its relay, which delivers between the errors. The relay read healthy that
     * whole stretch, so the sustained-health reset cleared the breaker's count of the first failed fallback, and the second leaves the stream on its relay
     * rather than giving up on the source.
     */
    const clock = new TestClock();
    const secondError = CONFIG.recovery.circuitBreakerWindow + CONFIG.playback.sustainedPlaybackRequired;
    const { answered: attempts, endings, timeline } = await driveFailedFallbacks(t, { clock,
      erroredAt: (now) => (((now >= 2000) && (now < 4000)) || ((now >= secondError) && (now < (secondError + 2000)))), numericStreamId: 9138,
      untilMs: secondError + CONFIG.playback.sustainedPlaybackRequired });

    assert.deepEqual(attempts, [ 2000, 2000, secondError, secondError ], "each error drew a fallback whose attempt and retry failed");
    assert.deepEqual(endings, [], "the failed fallback past the window's end did not give up on the source");
    assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Capture fallback failed for")).map(({ at }) => at), [ 2000, secondError ],
      "and each failed fallback left the stream on its relay");
  });

  test("keeps a native stream whose capture fallbacks fail inside the sustained interval giving up on the source at the first one at or past the " +
    "window's end", async (t) => {

    /* The relay reads errored for two seconds every forty seconds from two seconds on, and each error draws a capture fallback whose attempt and retry fail.
     * The relay delivers between the errors, but each failed fallback comes too soon after the last for the sustained-health reset, so the breaker keeps
     * counting them and gives up on the source at the first one at or past its window's end, below its threshold.
     */
    const clock = new TestClock();
    const windowMs = CONFIG.recovery.circuitBreakerWindow;
    const { answered: attempts, endings, timeline } = await driveFailedFallbacks(t, { clock,
      erroredAt: (now) => ((now >= 2000) && (((now - 2000) % RECUR_MS) < 2000)),
      numericStreamId: 9139, untilMs: 2 * windowMs });
    const trip = endings[0];
    const fallbacks = [...new Set(attempts)];

    assert.ok(trip !== undefined, "the breaker gave up on the source");
    assert.deepEqual(endings, [{ at: trip.at, ending: "breakerTripped" }], "once, through the breaker");
    assert.equal(fallbacks.at(-1), trip.at, "at a failed fallback");
    assert.ok(fallbacks.slice(0, -1).every((at) => at < (2000 + windowMs)), "every failed fallback before it fell inside the window from the first");
    assert.ok(trip.at >= (2000 + windowMs), "and it gave up at the first one at or past the window's end");
    assert.ok(fallbacks.length < CONFIG.recovery.circuitBreakerThreshold, "below the breaker's threshold, so the window's end is what tripped it");
    assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Recovery exhausted")),
      [{ at: trip.at, line: "Recovery exhausted (tab replacement unsuccessful) - giving up on this source." }], "with the exhausted round's line");
  });

  test("keeps a failed capture fallback a native stream's relay outlived past the sustained interval out of the capture it later falls back to", async (t) => {

    /* The relay reads errored from two to four seconds, drawing a capture fallback whose attempt and retry fail, and delivers until a sustained interval past
     * the breaker's window, when it errors for good and the fallback it draws swaps in a capture. That capture's recording dies thirty seconds later, after
     * its delivery window held and before its own sustained interval. The relay's healthy stretch cleared the breaker's count of the first fallback, so the
     * death is the capture's first counted failure and is answered by a replacement rather than giving up on the source.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const switchAt = CONFIG.recovery.circuitBreakerWindow + CONFIG.playback.sustainedPlaybackRequired;
    const deathAt = switchAt + 30000;
    const attempts: number[] = [];
    const endings: TimedEnding[] = [];
    const session = makeCaptureSessionDouble({ clock, ended: (): boolean => ((attempts.length === 3) && (clock.now() >= deathAt)) });
    const entry = makeRegistryEntry({ id: 9137,
      identity: makeNativeIdentity({ nativeProxy: makeRelay(clock, (now) => (((now >= 2000) && (now < 4000)) || (now >= switchAt))) }) });

    let playhead = 0;

    registerStream(entry);

    const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(readableState(++playhead)); } });
    const handle = startMonitor(fake.page, "breaker-native-capture-9137", 9137, clock, {

      onSourceFailed: (ending): void => { endings.push({ at: clock.now(), ending }); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts.push(clock.now());

        if(attempts.length <= 2) {

          return null;
        }

        // Stands in for the real handler's swap: it installs the capture pipeline on the entry and hands back the new page.
        entry.identity = { ...makePendingCaptureIdentity(), captureSession: session };

        return { context: fake.page, page: fake.page };
      }
    });

    try {

      const timeline = await recordTimeline({ clock, lines, stop: (): boolean => (endings.length > 0), untilMs: deathAt + CONFIG.playback.sustainedPlaybackRequired });

      assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Capture fallback failed for")).map(({ at }) => at), [2000],
        "precondition: the first fallback failed and left the stream on its relay");
      assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Switched to capture mode")).map(({ at }) => at), [switchAt],
        "precondition: the fallback at the relay's second error swapped in a capture");
      assert.deepEqual(endings, [], "the capture's death did not give up on the source");
      assert.deepEqual(attempts, [ 2000, 2000, switchAt, deathAt ], "and was answered by a replacement on the tick that read it");
    } finally {

      handle.dispose();
      unregisterStream(9137);
    }
  });

  for(const refreshSucceeds of [ true, false ]) {

    test("gives up on a native stream whose relay freezes forty seconds after each failed capture fallback, its page refresh " +
      (refreshSucceeds ? "succeeding" : "failing"), async (t) => {

      /* The relay delivers a segment a second for forty seconds after each capture fallback and then freezes. The freeze draws a page refresh, which revives
       * nothing, and then a capture fallback whose attempt and retry fail, so the relay never plays the sustained interval through. A refresh that succeeds
       * restarts the relay's staleness clock, and the reset times from the refresh as a recovery, so the healthy reading that window gives clears nothing. The
       * breaker keeps counting the failed fallbacks and gives up on the source at the first one at or past its window's end.
       */
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const numericStreamId = refreshSucceeds ? 9140 : 9141;
      const attempts: number[] = [];
      const endings: TimedEnding[] = [];
      const runLength = 40000;

      let base = 0;
      let runStart = 0;

      const deliveredUntil = (): number => Math.min(clock.now(), runStart + runLength);
      const index = (): number => base + Math.floor((deliveredUntil() - runStart) / 1000);
      const relay = {

        clearRefreshFailures: (): void => { /* The relay double keeps no refresh failures to clear. */ },
        getConsecutiveErrors: (): number => 0,
        getLastSegmentTime: (): number => clock.monotonic() - (clock.now() - deliveredUntil()),
        getPendingRefresh: (): Promise<boolean> => Promise.resolve(refreshSucceeds),
        getSegmentIndex: (): number => index(),
        getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
        getTargetDuration: (): number => 6,
        hasErrored: (): boolean => false,
        isStopped: (): boolean => false,
        setPendingRefresh: (): void => { /* The relay double answers every refresh from the row's setting. */ },
        stop: (): void => { /* The relay double holds nothing to release. */ }
      } as unknown as NativeProxy;

      // The refresh runs only for an entry holding the identity its tune established, so the entry carries one.
      registerStream(makeRegistryEntry({ id: numericStreamId, identity: makeNativeIdentity({ nativeProxy: relay }),
        probeIdentity: { key: "breaker-native-freeze", stamp: "breaker-native-freeze-stamp" } }));

      const fake = makeFakePage({ clock });
      const handle = startMonitor(fake.page, "breaker-native-freeze-" + String(numericStreamId), numericStreamId, clock, {

        onSourceFailed: (ending): void => { endings.push({ at: clock.now(), ending }); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          attempts.push(clock.now());
          base = index();
          runStart = clock.now();

          return null;
        }
      });

      try {

        await recordTimeline({ clock, lines, stop: (): boolean => (endings.length > 0), untilMs: 3 * CONFIG.recovery.circuitBreakerWindow });

        const fallbacks = [...new Set(attempts)];
        const trip = endings[0];

        assert.ok(fallbacks.length > 1, "precondition: the relay's freezes drew more than one failed capture fallback");
        assert.ok(trip !== undefined, "the breaker gave up on the source");
        assert.deepEqual(endings, [{ at: trip.at, ending: "breakerTripped" }], "once, through the breaker");
        assert.equal(fallbacks.at(-1), trip.at, "at a failed fallback");
        assert.ok(trip.at >= ((fallbacks[0] ?? 0) + CONFIG.recovery.circuitBreakerWindow), "at or past the window's end from the first");
      } finally {

        handle.dispose();
        unregisterStream(numericStreamId);
      }
    });
  }

  test("gives up on a static capture whose slow failed rounds alternate with replacements whose recordings die inside the sustained interval", async (t) => {

    /* Each recording dies forty seconds after the replacement that started it. The death draws a round whose attempt and retry each take twenty-eight seconds
     * and fail, and the next death's round delivers, so a delivering round always comes between failed ones and the stuck-round tally never ends the stream.
     * A failed round opens a recovery grace while the recording is still dead, past the sustained interval since the attempt that began it, and the reset stands
     * aside inside that grace, so the breaker keeps counting and gives up on the source at the first failure at or past its window's end.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const endings: TimedEnding[] = [];

    let deathAt = 4000;
    let failNext = true;
    let failedAttempts = 0;
    let playhead = 0;

    const session = makeCaptureSessionDouble({ clock, ended: (): boolean => (clock.now() >= deathAt) });

    registerStream(makeRegistryEntry({ id: 9142, identity: { ...makePendingCaptureIdentity(), captureSession: session } }));

    const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(readableState(++playhead)); } });
    const handle = startMonitor(fake.page, "breaker-slow-rounds-9142", 9142, clock, {

      onSourceFailed: (ending): void => { endings.push({ at: clock.now(), ending }); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        if(failNext) {

          await clock.delay(28000);
          failedAttempts++;

          if(failedAttempts === 2) {

            failedAttempts = 0;
            failNext = false;
          }

          return null;
        }

        deathAt = clock.now() + RECUR_MS;
        failNext = true;

        return { context: fake.page, page: fake.page };
      },
      profile: makeProfile({ staticCapture: true })
    });

    try {

      const timeline = await recordTimeline({ clock, lines, stop: (): boolean => (endings.length > 0), untilMs: 3 * CONFIG.recovery.circuitBreakerWindow });
      const trip = endings[0];

      assert.ok(timeline.some(({ line }) => line.startsWith("Recovered in")), "precondition: a delivering round recovered the stream between failed ones");
      assert.ok(trip !== undefined, "the breaker gave up on the source");
      assert.deepEqual(endings, [{ at: trip.at, ending: "breakerTripped" }], "once, through the breaker");
      assert.ok(trip.at >= (4000 + CONFIG.recovery.circuitBreakerWindow), "at or past the window's end from the first death");
    } finally {

      handle.dispose();
      unregisterStream(9142);
    }
  });
});

describe("monitorPlaybackHealth: a page navigation's fallback to a source reload", () => {

  /* Each row ticks every two seconds, and its reloaded video reads ready at once, so a source reload opens its ten-second grace on the tick that runs it. The
   * reading errors from four seconds, whose source reload is the episode's first recovery, through the fallback's tick and the tick after it, and plays from two
   * ticks after the fallback. The fallback's own source reload therefore opens a grace that holds off any recovery at the tick after it, and playback comes
   * back on that reload, which is confirmed at the first tick at or past its grace's close. Each page navigation the double is asked for is rejected.
   */
  const INTERVAL_MS = 2000;

  // How long a source reload's grace lasts, the entry of the monitor's grace table for level 2, which is local to monitorPlaybackHealth's closure.
  const SOURCE_RELOAD_GRACE_MS = 10000;

  /**
   * Runs a monitor through a fallback at the given tick and records its timeline, with the instants of the reloaded video's ready-state reads, the read only a
   * source reload's wait makes.
   * @param t - The row's test context, whose mocks capture the rendered lines.
   * @param options - The row's stream id and the instant of its fallback's tick.
   * @param options.fallbackAt - The tick the fallback is reached on, from which the reading's program runs.
   * @param options.id - The numeric stream id.
   * @returns The timeline, the ready-state reads' instants and the instants of the page navigations made.
   */
  async function runFallback(t: TestContext, { fallbackAt, id }: { fallbackAt: number; id: number }): Promise<{ navigatedAt: number[]; readyStateReadsAt: number[];
    timeline: TimedLine[]; }> {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const playsFrom = fallbackAt + (2 * INTERVAL_MS);
    const { fake } = makeObservedPage({ clock, reading: () => ({ ...playing({ size: SIZE_720, time: clock.now() / 1000 }), error: (clock.now() >= 4000) &&
      (clock.now() < playsFrom) }), recoveryReads: "answered", reloadedReadyState: 4 });
    const handle = startMonitor(fake.page, "fallback-" + String(id), id, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    const timeline = await recordTimeline({ clock, lines, untilMs: fallbackAt + (2 * SOURCE_RELOAD_GRACE_MS) });

    handle.dispose();

    return {

      navigatedAt: fake.navigations.map(({ at }) => at),
      readyStateReadsAt: fake.evaluations.filter(({ args }) => String(args[0]).includes("?.readyState ?? -1")).map(({ at }) => at),
      timeline
    };
  }

  // The lines a timeline holds at the given instant, in order.
  const linesAt = (timeline: readonly TimedLine[], at: number): string[] => timeline.filter((entry) => entry.at === at).map(({ line }) => line);

  test("runs the source reload on the tick the page navigation rate limit turns the navigation back", async (t) => {

    // A page-reload budget of zero, as a full window, so the errored reading at fourteen seconds escalates past the source reload at four to a page navigation
    // the rate limit turns back.
    const fallbackAt = 14000;
    const maxPageReloads = CONFIG.playback.maxPageReloads;

    CONFIG.playback.maxPageReloads = 0;
    t.after(() => { CONFIG.playback.maxPageReloads = maxPageReloads; });

    const { readyStateReadsAt, timeline } = await runFallback(t, { fallbackAt, id: 9135 });

    assert.deepEqual(linesAt(timeline, fallbackAt), [ "Page navigation rate limit reached (0 in 15 minutes) - falling back to source reload.",
      "Source reload did not resolve the issue - escalating to source reload." ], "the fallback's line, then the recovery's naming the source reload it runs");
    assert.deepEqual(readyStateReadsAt, [ 4000, fallbackAt ], "which reloads the source on that tick");
    assert.deepEqual(linesAt(timeline, fallbackAt + INTERVAL_MS), [], "and opens its grace, so the errored tick after it runs no recovery");
    assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Recovered in ")), [{ at: fallbackAt + SOURCE_RELOAD_GRACE_MS,
      line: "Recovered in 14.0s via source reload." }], "the reload is confirmed at its grace's close, timed from the episode's start to the progress at eighteen");
  });

  test("runs the source reload on the tick two consecutive failed page navigations turn the next one back", async (t) => {

    // The default configuration. The errored readings at fourteen and twenty-four seconds each navigate the page, and each navigation fails, so the reading at
    // thirty-four turns the next navigation back.
    const fallbackAt = 34000;
    const { navigatedAt, readyStateReadsAt, timeline } = await runFallback(t, { fallbackAt, id: 9136 });

    assert.deepEqual(navigatedAt, [ 14000, 24000 ], "precondition: two page navigations ran ahead of the fallback");
    assert.deepEqual(linesAt(timeline, fallbackAt), [ "Page navigation has failed 2 consecutive times - falling back to source reload.",
      "Page navigation did not resolve the issue - escalating to source reload." ], "the fallback's line, then the recovery's naming the source reload it runs");
    assert.deepEqual(readyStateReadsAt, [ 4000, fallbackAt ], "which reloads the source on that tick");
    assert.deepEqual(linesAt(timeline, fallbackAt + INTERVAL_MS), [], "and opens its grace, so the errored tick after it runs no recovery");
    assert.deepEqual(timeline.filter(({ line }) => line.startsWith("Recovered in ")), [{ at: fallbackAt + SOURCE_RELOAD_GRACE_MS,
      line: "Recovered in 34.0s via source reload." }], "the reload is confirmed at its grace's close, timed from the episode's start to the progress at thirty-eight");
  });
});

describe("monitorPlaybackHealth: a recovery's time runs from the start of its failure", () => {

  /* Each row ticks every two seconds and reads by index, the read of index zero landing at two seconds, and a firing a recovery holds takes no index, so a read after
   * a rung lands later than its index alone says. Every row reads the recovery line beside the total the stream's end line averages, which read one start.
   */
  const INTERVAL_MS = 2000;

  // A reading of a video that is paused and otherwise ready to play.
  const PAUSED = { ...playing({ size: SIZE_720, time: 1 }), paused: true, readyState: 4 };

  // The rendered recovery lines a row reads.
  const recoveredLines = (lines: string[]): string[] => lines.filter((line) => line.startsWith("Recovered in "));

  // What a hung tab's row answers for each replacement attempt, handed the attempt's count and the stream's own answer, the swap.
  type ReplaceAttempt = (attempt: number, swap: () => Promise<Nullable<TabReplacementResult>>) => Promise<Nullable<TabReplacementResult>>;

  /**
   * Starts a monitor on a tab that answers its first read and hangs on every read after it, on a registered capture stream whose replacement the row answers.
   * @param t - The row's test context, whose mocks capture the rendered lines and whose teardown stops the monitor and unregisters the stream.
   * @param id - The numeric stream id.
   * @param replace - Answers each replacement attempt the handler is asked for.
   * @returns The clock, the handle and the rendered lines.
   */
  function startHungTab(t: TestContext, id: number, replace: ReplaceAttempt): { clock: TestClock; handle: MonitorHandle; lines: string[] } {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const replacement = makeSteadyPage(clock);
    const stream = registerReplaceableStream(id, clock, { context: replacement.fake.page, page: replacement.fake.page });
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) : HANG), recoveryReads: "answered" });

    let attempts = 0;

    const handle = startMonitor(fake.page, "failure-start-" + String(id), id, clock, {

      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => replace(++attempts, stream.onTabReplacement),
      settings: makeStreamSettings({ monitorInterval: INTERVAL_MS })
    });

    t.after(() => {

      handle.dispose();
      unregisterStream(id);
    });

    return { clock, handle, lines };
  }

  test("times a hung tab from the read that hung, through the bound and the probes that noticed it", async (t) => {

    // The read at four seconds never answers. Its bound lapses at nineteen, the short probes after it run out by twenty-six, and the swap lands there, its
    // capture's first segment read at twenty-eight and its window holding a staleness timeout later.
    const { clock, handle, lines } = startHungTab(t, 9711, async (_attempt, swap) => swap());

    await advanceSettled({ clock, totalMs: 50000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 24.0s via tab replacement."], "the line runs from the read's issue to the tick that read the capture deliver");
    assert.equal(formatRecoveryMetricsSummary(handle.getMetrics()), "Recoveries: 1 (1x tab replacement), avg 24.0s.", "and the end line's average reads the same time");
  });

  test("carries no recovery figure from a hung tab's replacement until its window holds, and then the figure its line reads", async (t) => {

    using collector = collectStreamStatuses(9722);
    const { clock, lines } = startHungTab(t, 9722, async (_attempt, swap) => swap());

    await advanceSettled({ clock, totalMs: 50000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 24.0s via tab replacement."], "precondition: the replacement's line");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "tab timing out", null ], [ "tab unresponsive", null ], [ "tab unresponsive", 24000 ] ],
      "the replacement's issue carries no figure until its window holds, and then the line's");
  });

  test("keeps a hung tab's start through a replacement that failed, for the attempt that follows it", async (t) => {

    // The replacement at twenty-six fails its attempts and arms its grace, so the next one swaps at thirty-eight, its capture's first segment read at forty. The
    // failure began at four seconds all along.
    const { clock, handle, lines } = startHungTab(t, 9712, async (attempt, swap) => ((attempt <= 2) ? null : swap()));

    await advanceSettled({ clock, totalMs: 60000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 36.0s via tab replacement."], "the line runs from the read's issue to the delivery after the retry's swap");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 36000, "and the total reads the same time");
  });

  test("carries no recovery figure through a replacement that failed, until the retry's window holds", async (t) => {

    // The failed round's exhaustion clears the pending recovery and begins no issue, so nothing is confirmed until the retry's window holds.
    using collector = collectStreamStatuses(9723);
    const { clock, lines } = startHungTab(t, 9723, async (attempt, swap) => ((attempt <= 2) ? null : swap()));

    await advanceSettled({ clock, totalMs: 60000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 36.0s via tab replacement."], "precondition: the retry's line");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "tab timing out", null ], [ "tab unresponsive", null ], [ "tab timing out", null ],
      [ "tab unresponsive", null ], [ "tab unresponsive", 36000 ] ], "every issue carries no figure through the failed round, until the retry's window holds");
  });

  /**
   * Starts a monitor on a page that finds no video at four, six and eight seconds, whose navigation at eight finds it at once.
   * @param t - The row's test context, whose mocks capture the rendered lines and whose teardown stops the monitor.
   * @param id - The numeric stream id.
   * @returns The clock, the handle and the rendered lines.
   */
  function startUnfoundVideo(t: TestContext, id: number): { clock: TestClock; handle: MonitorHandle; lines: string[] } {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, navigations: "loaded", reading: (index) => (((index >= 1) && (index <= 3)) ? null :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-" + String(id), id, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    t.after(() => { handle.dispose(); });

    return { clock, handle, lines };
  }

  test("times a video that cannot be found from the first tick that found none", async (t) => {

    const { clock, handle, lines } = startUnfoundVideo(t, 9713);

    await advanceSettled({ clock, totalMs: 20000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 4.0s via page navigation."], "the line runs from four seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 4000, "and the total reads the same time");
  });

  test("carries the figure its line reads on the status after a navigation that finds a video that could not be found", async (t) => {

    using collector = collectStreamStatuses(9724);
    const { clock, lines } = startUnfoundVideo(t, 9724);

    await advanceSettled({ clock, totalMs: 20000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 4.0s via page navigation."], "precondition: the navigation's line");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "video not found", 4000 ] ], "the status after the navigation carries the line's figure");
  });

  for(const [ index, [ direction, stepMs ] ] of STEPS.entries()) {

    test("a video that cannot be found keeps its recovery figure when the time of day steps " + direction + " an hour", async (t) => {

      // The step lands at five seconds, between the first tick that found no video and the navigation at eight.
      using collector = collectStreamStatuses(9725 + index);
      const { clock, lines } = startUnfoundVideo(t, 9725 + index);

      await advanceSettled({ clock, totalMs: 5000 });
      clock.stepWall(stepMs);
      await advanceSettled({ clock, totalMs: 15000 });

      assert.deepEqual(recoveredLines(lines), ["Recovered in 4.0s via page navigation."], "the line reads the four seconds playback was out");
      assert.equal(collector.statuses.at(-1)?.lastRecoveryDurationMs, 4000, "and the status carries the same figure");
    });
  }

  test("times a video that never becomes ready from the first tick that found none ready", async (t) => {

    // A video none of whose readings is ready from four seconds, which outlasts the gentle ladder's wait and navigates at twenty-eight.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, navigations: "loaded", presence: (): Record<string, unknown> => ({ anyVideoExists: true, maxReadyState: 1,
      readyVideoFound: false, videoCount: 1 }), reading: (index) => (((index >= 1) && (index <= 14)) ? null : playing({ size: SIZE_720, time: index + 1 })),
    recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-9714", 9714, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 40000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 24.0s via page navigation."], "the line runs from four seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 24000, "and the total reads the same time");

    handle.dispose();
  });

  test("times a video buffering in place from the first tick that read it still", async (t) => {

    // A video buffering at one playhead from four seconds, which outlasts the buffering grace before the source reload runs.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 9)) ? { ...playing({ size: SIZE_720, time: 1 }), networkState: 2,
      readyState: 2 } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-9715", 9715, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 60000 });

    assert.ok(lines.includes("Playback buffering - recovering via source reload."), "precondition: the buffering reached the source reload");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 20.0s via source reload."], "the line runs from four seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 20000, "and the total reads the same time");

    handle.dispose();
  });

  test("keeps a pending recovery's start through a blip inside its grace and the escalation after it", async (t) => {

    // Paused readings at four, six and eight seconds run the play/unmute rung, playback moves at ten inside its grace, and paused readings from twelve escalate.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => ((((index >= 1) && (index <= 3)) || ((index >= 5) && (index <= 8))) ? PAUSED :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-9716", 9716, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 40000 });

    assert.ok(lines.includes("Play/unmute did not resolve the issue - escalating to source reload."), "precondition: the rung was read as unresolved");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 18.0s via source reload."], "the line runs from the first paused reading at four seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 18000, "and the total reads the same time");

    handle.dispose();
  });

  test("starts a later failure fresh once playback progressed past an earlier reading of no progress", async (t) => {

    // The playhead holds for one reading at four seconds and moves on, and it holds again from thirty-four until a source reload answers it. Nothing at four seconds
    // is any part of that later failure.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: (index === 1) ? 1 : (((index >= 16) && (index <= 18)) ? 16 :
      index + 1) }), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-9717", 9717, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 70000 });

    assert.deepEqual(recoveredLines(lines), ["Recovered in 8.0s via source reload."], "the line runs from thirty-four seconds");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 8000, "and the total reads the same time");

    handle.dispose();
  });

  /**
   * Starts a monitor on a tab that answers its first read and hangs on every read after it, on a registered capture stream whose swap at twenty-six answers the
   * hung tab from four seconds. The fresh page plays through its capture's window, which holds at forty-eight, and then holds its playhead still into a failure
   * of its own, which outlasts the source reload's grace, so the page navigation after it answers the failure.
   * @param t - The row's test context, whose mocks capture the rendered lines and whose teardown stops the monitor and unregisters the stream.
   * @param id - The numeric stream id.
   * @returns The clock, the handle and the rendered lines.
   */
  function startFreshPageFailure(t: TestContext, id: number): { clock: TestClock; handle: MonitorHandle; lines: string[] } {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const replacement = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: ((index >= 11) && (index <= 18)) ? 11 : index + 1 }),
      recoveryReads: "answered" });
    const stream = registerReplaceableStream(id, clock, { context: replacement.fake.page, page: replacement.fake.page });
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) : HANG), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-" + String(id), id, clock, { onTabReplacement: stream.onTabReplacement,
      settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    t.after(() => {

      handle.dispose();
      unregisterStream(id);
    });

    return { clock, handle, lines };
  }

  test("starts a fresh page's failure fresh after a swap that answered a hung tab", async (t) => {

    const { clock, handle, lines } = startFreshPageFailure(t, 9718);

    await advanceSettled({ clock, totalMs: 110000 });

    assert.deepEqual(recoveredLines(lines), [ "Recovered in 24.0s via tab replacement.", "Recovered in 18.0s via page navigation." ],
      "the fresh page's line runs from its own first still reading");
    assert.equal(handle.getMetrics().totalRecoveryTimeMs, 42000, "and the total sums the lines");
  });

  test("carries a swap's figure until the fresh page's own issue begins, and then that issue's figure once its recovery is confirmed", async (t) => {

    using collector = collectStreamStatuses(9727);
    const { clock, lines } = startFreshPageFailure(t, 9727);

    await advanceSettled({ clock, totalMs: 110000 });

    assert.deepEqual(recoveredLines(lines), [ "Recovered in 24.0s via tab replacement.", "Recovered in 18.0s via page navigation." ], "precondition: each line");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "tab timing out", null ], [ "tab unresponsive", null ], [ "tab unresponsive", 24000 ],
      [ "stalled", null ], [ "stalled", 18000 ] ], "the swap's figure stands until the fresh page's issue begins with none, and then that issue's own");
  });

  /**
   * Starts a monitor whose errored reading at four seconds runs a source reload, which playback confirms, while the segment index never moves. The staleness
   * check, timed from the last advance the monitor holds, which is the first tick that read the capture's segmenter at two seconds, reaches its timeout at
   * twenty-four, and the replacement swaps there. Its time runs from that last advance to the replacement's capture cutting its first segment at twenty-six, so
   * the swap's instant and the line's time together hold the start at two seconds, past the reload. That capture cuts one on every read after the swap.
   * @param t - The row's test context, whose mocks capture the rendered lines and whose teardown stops the monitor and unregisters the stream.
   * @param id - The numeric stream id.
   * @returns The clock, the rendered lines and the instant the replacement swapped at, null before it swaps.
   */
  function startStalledPipeline(t: TestContext, id: number): { clock: TestClock; lines: string[]; swappedAt: () => Nullable<number> } {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const replacement = makeSteadyPage(clock);

    let delivered = 0;
    let swappedAt: Nullable<number> = null;

    const captureSession = makeCaptureSessionDouble({ clock, segmentIndex: (): number => (((swappedAt !== null) && (clock.now() > swappedAt)) ? ++delivered : 0) });

    registerStream(makeRegistryEntry({ id, identity: { ...makePendingCaptureIdentity(), captureSession } }));

    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-" + String(id), id, clock, {

      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        swappedAt = clock.now();

        return { context: replacement.fake.page, page: replacement.fake.page };
      },
      settings: makeStreamSettings({ monitorInterval: INTERVAL_MS })
    });

    t.after(() => {

      handle.dispose();
      unregisterStream(id);
    });

    return { clock, lines, swappedAt: (): Nullable<number> => swappedAt };
  }

  test("times a stalled capture pipeline from the segment index's last advance, past the source reload it followed", async (t) => {

    const { clock, lines, swappedAt } = startStalledPipeline(t, 9719);

    await advanceSettled({ clock, totalMs: 60000 });

    assert.ok(lines.includes("No new segments produced for 20s - capture pipeline may have stalled."), "precondition: the stalled pipeline reached the replacement");
    assert.equal(swappedAt(), 24000, "the staleness check timed the stall from the first tick that read the segmenter, past the source reload");
    assert.deepEqual(recoveredLines(lines), [ "Recovered in 4.0s via source reload.", "Recovered in 24.0s via tab replacement." ],
      "the replacement's line runs from the first tick that read the segmenter");
  });

  test("carries no figure from a tab replacement a stalled capture begins beside a confirmed recovery's figure, until its own window holds", async (t) => {

    // The source reload's figure stands when the staleness check begins the replacement's issue, which starts the figure over.
    using collector = collectStreamStatuses(9728);
    const { clock, lines } = startStalledPipeline(t, 9728);

    await advanceSettled({ clock, totalMs: 60000 });

    assert.deepEqual(recoveredLines(lines), [ "Recovered in 4.0s via source reload.", "Recovered in 24.0s via tab replacement." ], "precondition: each line");
    assert.deepEqual(issueStates(collector.statuses), [ [ null, null ], [ "error", null ], [ "error", 4000 ], [ "segment staleness", null ],
      [ "segment staleness", 24000 ] ], "the replacement's issue carries no figure until its window holds, and then its own");
  });

  test("times a check that failed late from the read's issue, whenever its failure ended the tick", async (t) => {

    // The read issued at four seconds fails at nine with an error no page-death pattern matches, and the playhead stays still until a source reload answers it.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? HANG : playing({ size: SIZE_720, time: (index <= 4) ? 1 : index + 1 })),
      recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "failure-start-9720", 9720, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 9000 });

    fake.evaluations.at(-1)?.reject(new Error("Protocol error: something unrelated"));

    await advanceSettled({ clock, totalMs: 31000 });

    assert.ok(lines.some((line) => line.startsWith("Monitor check failed: ")), "precondition: the read's failure ended the tick");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 14.0s via source reload."], "the line runs from the read's issue at four seconds");

    handle.dispose();
  });

  test("times a closed session that ended a tick late from the tick's start", async (t) => {

    // The muted reading at four seconds draws a volume write that fails at nine on a detached frame, which the session-closed patterns match on a page still open, so the
    // registered capture stream's monitor keeps ticking, and the playhead stays still until a source reload answers it.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);

    registerStream(makeRegistryEntry({ id: 9721, identity: makePendingCaptureIdentity() }));
    t.after(() => { unregisterStream(9721); });

    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 1 }), muted: true } :
      playing({ size: SIZE_720, time: (index <= 4) ? 1 : index + 1 })), recoveryReads: "answered", volumeWrites: "held" });
    const handle = startMonitor(fake.page, "failure-start-9721", 9721, clock, { settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    await advanceSettled({ clock, totalMs: 9000 });

    fake.evaluations.at(-1)?.reject(new Error("Attempted to use detached Frame 'F1'."));

    await advanceSettled({ clock, totalMs: 31000 });

    assert.equal(countMessages(lines, "Monitor check failed"), 0, "precondition: the tick met the closed session rather than failing");
    assert.deepEqual(recoveredLines(lines), ["Recovered in 14.0s via source reload."], "the line runs from the tick's start at four seconds");

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: the capture tracks at a stalled capture", () => {

  test("logs how long each capture track has gone without a frame right after the staleness warning on a capture a source reload left stalled", async (t) => {

    /* An errored reading at four seconds runs the source reload, whose video reads ready at once, and playback holds after it. The registered capture cuts its
     * last segment on that tick, so the staleness check times the stall from it, and its timeout runs out at twenty-six seconds, past the reload's grace, which
     * closes at fourteen.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const numericStreamId = 9450;
    const captureSession = makeCaptureSessionDouble({ lastSampleArrivals: (): { audio: number; video: number } => ({ audio: clock.monotonic() - 500,
      video: clock.monotonic() - 9000 }), segmentIndex: (): number => ((clock.now() >= 4000) ? 1 : 0) });

    initDebugFilter("streaming:capture");
    t.after(() => { initDebugFilter(""); });
    t.mock.method(LOG, "debug", (category: string, message: string, ...args: unknown[]): void => {

      if(category === "streaming:capture") {

        lines.push(format(message, ...args));
      }
    });

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession } }));

    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered", reloadedReadyState: 4 });
    const handle = startMonitor(fake.page, "stalled-capture-tracks-1", numericStreamId, clock, { settings: makeStreamSettings({ monitorInterval: 2000 }) });

    try {

      await advanceSettled({ clock, totalMs: 36000 });

      const at = lines.indexOf("No new segments produced for 20s - capture pipeline may have stalled.");

      assert.ok(at >= 0, "precondition: the staleness warning fired");
      assert.equal(lines[at + 1], "Capture tracks at the stall: video its last frame 9 seconds ago, audio its last frame 500ms ago.", "the track line follows it");
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }
  });
});

describe("monitorPlaybackHealth: a stalled capture that delivers again", () => {

  test("lowers the stalled-production flag once the capture delivers again, so a failed replacement leaves the delivering stream playing", async (t) => {

    /* The reading at four seconds is errored, which runs a source reload, and the capture cuts no segment from four seconds on. The browser reads marked from
     * ten seconds through the staleness warning at twenty-four, so the staleness check raises the stalled-production flag rather than replacing the tab, and
     * the mark clears before the recovery action reads the flag, which then takes the replacement it can start. Its attempt and its retry fail, the stream
     * continues on its capture, and the capture delivers again from the first attempt on, which lowers the flag at the first tick that reads its index risen.
     * The grace's close at thirty-four then finds nothing stalled, and the stream plays on. A flag left standing would replace the delivering capture's tab
     * again there, and that second failed round would end the stream as a stuck tab.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const endings: { at: number; ending: StreamEndKind }[] = [];
    const attempts: number[] = [];

    let resumed = false;
    let cut = 0;
    let readsAfterWarning = 0;

    const captureSession = makeCaptureSessionDouble({ clock, segmentIndex: (): number => (((clock.now() < 4000) || resumed) ? ++cut : cut) });
    const warned = (): boolean => lines.some((line) => line.startsWith("No new segments produced"));

    registerStream(makeRegistryEntry({ id: 9990, identity: { ...makePendingCaptureIdentity(), captureSession } }));
    t.after(() => { unregisterStream(9990); });

    // The mark stands from ten seconds through the staleness check's own reads of it on the warning's tick, and clears at the recovery action's read.
    const deps: MonitorDeps = {

      clock,
      getCaptureImpairment: (): Nullable<CaptureImpairment> => {

        if(clock.now() < 10000) {

          return null;
        }

        if(!warned()) {

          return IMPAIRED;
        }

        readsAfterWarning++;

        return (readsAfterWarning <= 2) ? IMPAIRED : null;
      },
      syncWindowVisibility: async (): Promise<void> => undefined
    };

    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered", reloadedReadyState: 4 });
    const handle = startMonitor(fake.page, "stalled-flag-9990", 9990, clock, { deps,
      onSourceFailed: (ending): void => { endings.push({ at: clock.now(), ending }); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts.push(clock.now());
        resumed = true;

        return null;
      },
      settings: makeStreamSettings({ monitorInterval: 2000 }) });

    const timeline = await recordTimeline({ clock, lines, untilMs: 70000 });

    handle.dispose();

    const at = (prefix: string): number[] => timeline.filter(({ line }) => line.startsWith(prefix)).map((entry) => entry.at);

    assert.deepEqual(at("No new segments produced for 20s"), [24000], "precondition: the staleness warning fired at twenty-four seconds");
    assert.deepEqual(at("Capture pipeline still stalled - escalating to tab replacement."), [24000],
      "the recovery action took the replacement the cleared mark let it start, once");
    assert.deepEqual(attempts, [ 24000, 24000 ], "whose attempt and retry failed, and no replacement followed");
    assert.deepEqual(at("Tab replacement was unsuccessful."), [24000], "the stream continued on its capture");
    assert.deepEqual(endings, [], "and played on once the capture delivered again");
  });
});

describe("monitorPlaybackHealth: a capture whose sound stops arriving", () => {

  // The rows tick every two seconds, and a capture's sound reads as stopped once it has gone six seconds without a frame, whatever the stream's segment duration.
  const INTERVAL_MS = 2000;
  const STALL_MS = 6000;

  /**
   * Runs a monitor over a playing page and a capture whose picture arrives at every tick and whose segment index advances at every read, so only the sound
   * track's arrivals the row programs can decide anything, and answers what the run replaced and logged.
   * @param t - The row's test context.
   * @param options - The run's options.
   * @param options.audioAt - When the capture's sound last delivered a frame at the given instant, or null for a sound track that has delivered none.
   * @param options.segmentDuration - The stream's own segment duration, in seconds. Defaults to two.
   * @param options.totalMs - How long the run lasts.
   * @param options.videoAt - When the capture's picture last delivered a frame at the given instant, the instant itself when absent.
   * @returns The instants the tab was replaced at and the rendered log lines.
   */
  async function runCapture(t: TestContext, { audioAt, segmentDuration = 2, totalMs, videoAt = (now): number => now }: { audioAt: (now: number) => Nullable<number>;
    segmentDuration?: number; totalMs: number; videoAt?: (now: number) => number; }): Promise<{ lines: string[]; replacedAt: number[] }> {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const numericStreamId = 9480;
    const replacedAt: number[] = [];
    // The row programs each track's arrivals on the run's own timeline from zero, and the capture stamps them on the clock's monotonic reading, as the muxer does.
    const origin = clock.monotonic();
    const elapsed = (): number => clock.monotonic() - origin;
    const captureSession = makeCaptureSessionDouble({ lastSampleArrivals: (): { audio: Nullable<number>; video: number } => {

      const audio = audioAt(elapsed());

      return { audio: (audio === null) ? null : (origin + audio), video: origin + videoAt(elapsed()) };
    } });

    registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession } }));

    const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "audio-stall-" + String(numericStreamId), numericStreamId, clock, {

      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacedAt.push(clock.now());

        return { context: fake.page, page: fake.page };
      },
      settings: makeStreamSettings({ monitorInterval: INTERVAL_MS, segmentDuration })
    });

    try {

      await advanceSettled({ clock, totalMs });
    } finally {

      handle.dispose();
      unregisterStream(numericStreamId);
    }

    return { lines, replacedAt };
  }

  test("replaces the tab once the capture's sound has delivered nothing for six seconds while its picture keeps arriving", async (t) => {

    // The sound delivers until four seconds and never again, so the first tick at or past ten seconds reads it six seconds silent and replaces the tab.
    const { lines, replacedAt } = await runCapture(t, { audioAt: (now) => Math.min(now, 4000), totalMs: 16000 });

    assert.equal(replacedAt.length, 1, "the stopped sound was answered by one replacement");
    assert.ok((replacedAt[0] ?? 0) >= (4000 + STALL_MS), "no sooner than six seconds after the sound's last frame");
    assert.ok((replacedAt[0] ?? Infinity) < (4000 + STALL_MS + INTERVAL_MS), "on the first tick past them");
    assert.ok(lines.some((line) => line.startsWith("This stream's capture has delivered no sound for 6 seconds while its picture kept arriving")),
      "the warning says how long the sound has been missing");
  });

  test("reads a stopped sound at six seconds on one-second and ten-second segments alike", async (t) => {

    // The sound delivers until four seconds and never again, and the limit is one span whatever the segment duration, so the first tick at or past ten seconds
    // replaces the tab on one-second and ten-second segments alike.
    for(const segmentDuration of [ 1, 10 ]) {

      // Sequential by definition: each segment duration's run owns the stream id and the log mocks until it ends.
      // eslint-disable-next-line no-await-in-loop
      const { replacedAt } = await runCapture(t, { audioAt: (now) => Math.min(now, 4000), segmentDuration, totalMs: 16000 });

      assert.equal(replacedAt.length, 1, "the stopped sound on " + String(segmentDuration) + "-second segments was answered by one replacement");
      assert.ok((replacedAt[0] ?? 0) >= (4000 + STALL_MS), "no sooner than six seconds after the sound's last frame on " + String(segmentDuration) +
        "-second segments");
      assert.ok((replacedAt[0] ?? Infinity) < (4000 + STALL_MS + INTERVAL_MS), "and on the first tick past them on " + String(segmentDuration) + "-second segments");
    }
  });

  test("replaces the tab when the capture's sound has delivered no frame six seconds after the check first read it", async (t) => {

    const { replacedAt } = await runCapture(t, { audioAt: () => null, totalMs: 16000 });

    assert.equal(replacedAt.length, 1, "a capture that never started its sound is answered too");
    assert.ok((replacedAt[0] ?? 0) >= STALL_MS, "no sooner than six seconds after the check first read the capture");
    assert.ok((replacedAt[0] ?? Infinity) < (STALL_MS + (2 * INTERVAL_MS)), "and on the first tick past them");
  });

  test("leaves a capture whose sound keeps arriving alone, however quiet the sound is", async (t) => {

    // Chrome hands a capture its tab's silence as frames, so a quiet page's sound track reads as arriving.
    const { lines, replacedAt } = await runCapture(t, { audioAt: (now) => now - 20, totalMs: 30000 });

    assert.equal(replacedAt.length, 0, "nothing was replaced");
    assert.ok(!lines.some((line) => line.startsWith("This stream's capture has delivered no sound")), "and nothing was warned");
  });

  test("leaves a capture whose sound stops for less than six seconds and returns", async (t) => {

    // The sound misses from four seconds until ten, so the tick at eight reads it four seconds old, short of the six that read as stopped, and it arrives again
    // at ten.
    const { replacedAt } = await runCapture(t, { audioAt: (now) => (((now >= 4000) && (now < 10000)) ? 4000 : now), totalMs: 30000 });

    assert.equal(replacedAt.length, 0, "a short gap that ends is left alone");
  });

  test("leaves a capture whose picture stopped with its sound to the checks that read the picture", async (t) => {

    // Both tracks stop at four seconds, which is no sound stall: the sound reads as stopped only while the picture keeps arriving.
    const { lines, replacedAt } = await runCapture(t, { audioAt: (now) => Math.min(now, 4000), totalMs: 16000, videoAt: (now) => Math.min(now, 4000) });

    assert.equal(replacedAt.length, 0, "nothing was replaced for the sound");
    assert.ok(!lines.some((line) => line.startsWith("This stream's capture has delivered no sound")), "and nothing was warned");
  });
});

describe("monitorPlaybackHealth: a video that never becomes ready to play", () => {

  /* Each row ticks every three seconds on a profile that selects a ready video, so a tick whose video exists but is not ready to play reads no video state, and
   * its presence read finds the video with none of it ready unless the row says otherwise. The first reading, at three seconds, plays, and no video is ready from
   * six unless the row says otherwise, so the episode opens at six, and its wait - the buffering grace and the play and source-reload rungs' graces - has passed
   * by the tick at thirty at the default settings. Each page navigation is rejected, so each one fails.
   */
  const INTERVAL_MS = 3000;

  // What the presence read answers for a page whose video exists but is not ready to play.
  const NOT_READY = { anyVideoExists: true, maxReadyState: 2, readyVideoFound: false, videoCount: 1 };

  // The reading program the rows start from: playing at three seconds, and no ready video after it.
  const readyOnce = (index: number): ReturnType<ObservedPageOptions["reading"]> => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) : null);

  // The instants the given page doubles were navigated at, in order.
  const navigatedAt = (...fakes: ReturnType<typeof makeFakePage>[]): number[] => fakes.flatMap(({ navigations }) => navigations.map(({ at }) => at));

  /**
   * Starts a row's monitor on its own observed page, on a profile that selects a ready video.
   * @param options - The row's clock, its stream's id, its reading, presence and validation programs, what its reloaded video's ready state reads, and its
   *                  tab replacement.
   * @param options.clock - The clock the row drives.
   * @param options.id - The numeric stream id.
   * @param options.onTabReplacement - The replacement handler, for a row that replaces the tab. Defaults to none.
   * @param options.presence - What each presence read answers, by its index. Defaults to a video none of which is ready.
   * @param options.reading - The reading program. Defaults to readyOnce.
   * @param options.reloadedReadyState - What every read of the reloaded video's ready state answers. Defaults to the observed page's answer, never ready.
   * @param options.validation - Whether each validation read finds the video, by its index. Defaults to the observed page's answer.
   * @returns The reasons the monitor ended the stream on, the row's page double and the monitor handle.
   */
  function startEpisode({ clock, id, onTabReplacement, presence = (): Record<string, unknown> => NOT_READY, reading = readyOnce, reloadedReadyState, validation }: {
    clock: TestClock; id: number; onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>; presence?: (index: number) => Record<string, unknown>;
    reading?: ObservedPageOptions["reading"]; reloadedReadyState?: number; validation?: ObservedPageOptions["validation"]; }): { breaks: string[];
    fake: ReturnType<typeof makeFakePage>; handle: MonitorHandle; } {

    const breaks: string[] = [];
    const { fake } = makeObservedPage({ clock, presence, reading, recoveryReads: "answered", reloadedReadyState, validation });
    const handle = startMonitor(fake.page, "never-ready-" + String(id), id, clock, { onSourceFailed: (ending): void => { breaks.push(STREAM_END_REASONS[ending]); },
      onTabReplacement, profile: makeProfile({ selectReadyVideo: true }), settings: makeStreamSettings({ monitorInterval: INTERVAL_MS }) });

    return { breaks, fake, handle };
  }

  test("navigates once no video has been ready to play for the gentle ladder's wait, and again a whole wait after a navigation that fails", async (t) => {

    /* The episode opens at six and navigates at thirty. The failed navigation ends the episode it was taken for, so the next opens at thirty-three and navigates
     * at fifty-seven. The status reads the stream as buffering through the first episode, and names the episode as the stream's last issue once a navigation
     * has taken it.
     */
    const clock = new TestClock();
    const numericStreamId = 9460;

    using collector = collectStreamStatuses(numericStreamId);

    const lines = captureRenderedLogs(t);
    const { fake, handle } = startEpisode({ clock, id: numericStreamId });

    await advanceSettled({ clock, totalMs: 60000 });

    handle.dispose();

    const warning = "No video has been ready to play for " + formatProseDuration(24000) + ", so recovery will be attempted by page navigation.";

    assert.deepEqual(navigatedAt(fake), [ 30000, 57000 ], "the page was navigated at thirty and at fifty-seven seconds");
    assert.deepEqual(lines.filter((line) => line.startsWith("No video has been ready to play")), [ warning, warning ],
      "each navigation was announced with how long no video had been ready to play");
    assert.ok(collector.statuses.some((status) => (status.health === "buffering") && (status.lastIssueType === null)),
      "the status read the stream as buffering before any navigation");
    assert.deepEqual([ collector.statuses.at(-1)?.lastIssueType, collector.statuses.at(-1)?.lastIssueTime ], [ "buffering", 57000 ],
      "and named the episode as the stream's last issue, at the navigation that last took it");
  });

  test("ends the episode at a tick that reads a ready video, timing the next from the tick after it", async () => {

    // A ready reading at fifteen ends the episode opened at six, the next opens at eighteen, and its wait has passed by the tick at forty-two.
    const clock = new TestClock();
    const { fake, handle } = startEpisode({ clock, id: 9461, reading: (index) => (((index === 0) || (index === 4)) ? playing({ size: SIZE_720, time: index + 1 }) :
      null) });

    await advanceSettled({ clock, totalMs: 45000 });

    handle.dispose();

    assert.deepEqual(navigatedAt(fake), [42000], "the page was navigated once, at forty-two seconds");
  });

  test("keeps the episode running through a tick that finds no video at all", async (t) => {

    // The presence read at twelve finds no video, a tick the video-not-found ladder counts, and the episode opened at six still navigates at thirty.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake, handle } = startEpisode({ clock, id: 9462, presence: (index) => ((index === 2) ? NO_PRESENCE : NOT_READY) });

    await advanceSettled({ clock, totalMs: 33000 });

    handle.dispose();

    assert.equal(countMessages(lines, "Video element not found (attempt 1/3)."), 1, "precondition: the tick at twelve found no video");
    assert.deepEqual(navigatedAt(fake), [30000], "and the page was navigated at thirty seconds");
  });

  test("navigates once the wait has passed when ticks with no video ready and ticks with no video at all alternate", async () => {

    /* From six the presence reads alternate between a video none of which is ready and no video at all. Neither kind of tick ends the episode, and each not-found
     * count an absent tick raises is zeroed by the unready tick after it, so the ladder never reaches its re-search and the unready tick at thirty navigates.
     */
    const clock = new TestClock();
    const { fake, handle } = startEpisode({ clock, id: 9463, presence: (index) => (((index % 2) === 1) ? NO_PRESENCE : NOT_READY) });

    await advanceSettled({ clock, totalMs: 33000 });

    handle.dispose();

    assert.deepEqual(navigatedAt(fake), [30000], "the page was navigated at thirty seconds");
  });

  test("times an episode that follows a source reload from its own first tick, whatever the reload's grace", async () => {

    /* An errored reading at six runs the source reload, whose reloaded video reads below ready for the whole Source Reload Delay, two seconds at the defaults,
     * so the reload ends at eight and its grace at eighteen, or a fifth of a second later when the fullscreen check after its play recovery pauses. No video is
     * ready from nine, the episode's first tick, and its wait has passed by the tick at thirty-three.
     */
    const clock = new TestClock();
    const { fake, handle } = startEpisode({ clock, id: 9464, reading: (index) => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) :
      ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } : null)), reloadedReadyState: 2 });

    await advanceSettled({ clock, totalMs: 36000 });

    handle.dispose();

    assert.deepEqual(navigatedAt(fake), [33000], "the page was navigated once, at thirty-three seconds");
  });

  test("ends the episode at a tab replacement that succeeds, timing the fresh page's own from its first tick", async () => {

    /* The recording ends at seven and a half seconds, so the tick at nine replaces the tab, onto a fresh page whose video is never ready either. The replacement
     * ends the episode the first page opened at six, the fresh page's opens at twelve and navigates at thirty-six, and that navigation ends it in turn, so no
     * second navigation comes before the drive ends at sixty.
     */
    const clock = new TestClock();
    const numericStreamId = 9465;
    const fresh = makeObservedPage({ clock, presence: (): Record<string, unknown> => NOT_READY, reading: (): null => null, recoveryReads: "answered" }).fake;
    const stream = registerReplaceableStream(numericStreamId, clock, { context: fresh.page, page: fresh.page });

    try {

      const { fake, handle } = startEpisode({ clock, id: numericStreamId, onTabReplacement: stream.onTabReplacement });

      await advanceSettled({ clock, totalMs: 7500 });

      stream.end();

      await advanceSettled({ clock, totalMs: 52500 });

      handle.dispose();

      assert.equal(stream.replacements(), 1, "precondition: the dead recording drew one replacement");
      assert.deepEqual(navigatedAt(fake, fresh), [36000], "and the fresh page was navigated once, at thirty-six seconds");
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("holds the episode's navigation inside the grace a failed tab replacement arms", async () => {

    /* The recording ends at twenty-seven and a half seconds, so the tick at thirty, where the episode opened at six has waited long enough, answers the dead
     * recording instead, with a replacement whose two attempts both fail. The grace the failure arms runs to forty, so the ticks at thirty-three, thirty-six and
     * thirty-nine, each past the episode's wait, navigate nothing.
     */
    const clock = new TestClock();
    const numericStreamId = 9466;

    let replacements = 0;

    const { fake, handle } = startEpisode({ clock, id: numericStreamId, onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

      replacements++;

      return null;
    } });
    const stream = registerReplaceableStream(numericStreamId, clock, { context: fake.page, page: fake.page });

    try {

      await advanceSettled({ clock, totalMs: 27500 });

      stream.end();

      await advanceSettled({ clock, totalMs: 12000 });

      handle.dispose();

      assert.equal(replacements, 2, "precondition: the dead recording drew one replacement, whose two attempts both failed");
      assert.deepEqual(navigatedAt(fake), [], "and no navigation was made inside the grace its failure armed");
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("ends the episode at a re-search after a detached frame that validates a video", async (t) => {

    // The state read at fifteen fails on a detached frame and the re-search validates a video in the context it finds, ending the episode opened at six. The
    // next opens at eighteen, and its wait has passed by the tick at forty-two.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake, handle } = startEpisode({ clock, id: 9467, reading: (index) => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) :
      ((index === 4) ? DETACHED : null)) });

    await advanceSettled({ clock, totalMs: 45000 });

    handle.dispose();

    assert.ok(lines.some((line) => line.startsWith("Video found in new context after detachment.")), "precondition: the re-search at fifteen validated a video");
    assert.deepEqual(navigatedAt(fake), [42000], "and the page was navigated once, at forty-two seconds");
  });

  test("ends the episode at the frame re-search of a second tick with no video at all, once it validates a video", async (t) => {

    /* Inside the episode opened at six, the presence reads at twelve and fifteen find no video at all, so the tick at fifteen re-searches the frames, and the
     * re-search's validation, the row's first, finds a video, ending the episode. The next opens at eighteen, and its wait has passed by the tick at forty-two.
     */
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake, handle } = startEpisode({ clock, id: 9470, presence: (index) => (((index === 2) || (index === 3)) ? NO_PRESENCE : NOT_READY),
      validation: (index) => (index === 0) });

    await advanceSettled({ clock, totalMs: 45000 });

    handle.dispose();

    assert.equal(countMessages(lines, "Video found in different context after re-search."), 1, "precondition: the re-search at fifteen validated a video");
    assert.deepEqual(navigatedAt(fake), [42000], "and the page was navigated once, at forty-two seconds");
  });

  test("recovers the stream once at a video-not-found navigation that loads and validates, marking, counting and holding the recovery", async (t) => {

    /* On a profile that selects the first video: playing at three, no video at six, nine and twelve, and playing again from fifteen. The re-search at nine finds
     * no video, because the double validates a video only on a document a navigation loaded, so the tick at twelve navigates the page, whose document loads and
     * whose video validates. The recording ends at thirteen, inside the navigation's ten-second grace, so the replacement that answers it waits for the first
     * tick past the grace, at twenty-four.
     */
    const clock = new TestClock();
    const numericStreamId = 9468;
    const lines = captureRenderedLogs(t);
    const replacedAt: number[] = [];
    const { fake } = makeObservedPage({ clock, navigations: "loaded", reading: (index) => (((index >= 1) && (index <= 3)) ? null :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered" });
    const stream = registerReplaceableStream(numericStreamId, clock, { context: fake.page, page: fake.page });

    try {

      const handle = startMonitor(fake.page, "never-ready-" + String(numericStreamId), numericStreamId, clock, {

        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacedAt.push(clock.now());

          return stream.onTabReplacement();
        },
        settings: makeStreamSettings({ monitorInterval: INTERVAL_MS })
      });

      await advanceSettled({ clock, totalMs: 13000 });

      stream.end();

      await advanceSettled({ clock, totalMs: 14000 });

      handle.dispose();

      const metrics = handle.getMetrics();

      assert.deepEqual(navigatedAt(fake), [12000], "precondition: the tick at twelve navigated the page");
      assert.equal(lines.filter((line) => line.startsWith("Recovered in ") && line.endsWith(" via page navigation.")).length, 1, "the navigation logged one recovery");
      assert.equal(stream.discontinuities(), 1, "marked one discontinuity");
      assert.deepEqual([ metrics.pageNavigationAttempts, metrics.pageNavigationSuccesses ], [ 1, 1 ], "counted one attempt and one success");
      assert.deepEqual(replacedAt, [24000], "and held the recording that ended inside its grace until the first tick past it");
    } finally {

      unregisterStream(numericStreamId);
    }
  });

  test("ends the stream at the page-reload limit on a reason naming a video that never became ready", async (t) => {

    // A page-reload budget of zero, so the tick at thirty meets the page-reload limit in place of its navigation.
    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const maxPageReloads = CONFIG.playback.maxPageReloads;

    CONFIG.playback.maxPageReloads = 0;

    try {

      const { breaks, fake, handle } = startEpisode({ clock, id: 9469 });

      await advanceSettled({ clock, totalMs: 33000 });

      handle.dispose();

      assert.deepEqual(lines.filter((line) => line.startsWith("Page navigation rate limit reached")),
        ["Page navigation rate limit reached (0 in 15 minutes) - cannot recover without a video ready to play."], "the episode met the page-reload limit");
      assert.deepEqual(breaks, ["video never became ready"], "and ended the stream naming a video that never became ready");
      assert.deepEqual(navigatedAt(fake), [], "with no navigation made");
      assert.equal(handle.getMetrics().pageNavigationAttempts, 0, "and no navigation attempt counted");
      assert.equal(formatRecoveryMetricsSummary(handle.getMetrics()), null, "so the stream's end summary reads no recovery");
    } finally {

      CONFIG.playback.maxPageReloads = maxPageReloads;
    }
  });

  test("names the missing video as the stream's last issue at a video-not-found navigation", async () => {

    // No presence read finds a video, so the tick at twelve, the not-found ladder's third, navigates the page, and the status names the missing video as the
    // stream's last issue at that navigation.
    const clock = new TestClock();
    const numericStreamId = 9471;

    using collector = collectStreamStatuses(numericStreamId);

    const { fake, handle } = startEpisode({ clock, id: numericStreamId, presence: (): Record<string, unknown> => NO_PRESENCE });

    await advanceSettled({ clock, totalMs: 14000 });

    handle.dispose();

    assert.deepEqual(navigatedAt(fake), [12000], "precondition: the tick at twelve navigated the page");
    assert.deepEqual([ collector.statuses.at(-1)?.lastIssueType, collector.statuses.at(-1)?.lastIssueTime ], [ "video not found", 12000 ],
      "and the status named the missing video as the stream's last issue, at that navigation");
  });
});

describe("monitorPlaybackHealth: a recovery begun inside the first minute disqualifies the observation", () => {

  /* Each row opens the window on a playing reading, runs one disruptive path inside it, and plays on past the minute without learning. Wherever the path allows,
   * the monitor ticks at an interval longer than the grace window the path arms, so the tick after the recovery reads the stream as healthy and outside every
   * grace: the disruption's stamp is the only trace left, and an observation that ignored it would learn at the window's close.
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

  test("the source reload rung, whose styling times out so it arms no grace window", async () => {

    // Ticking every four seconds: open at four, an errored reading at eight that runs the source reload, whose reads time out so the styling after it rejects
    // and arms no grace window, playing again from twelve.
    const clock = new TestClock();

    const events: DeliveredSizeEvent[] = [];
    const { fake, recoveryReadCount } = makeObservedPage({ clock, reading: (index) => ((index === 1) ? { ...playing({ size: SIZE_720, time: 2 }), error: true } :
      playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "timedOut" });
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

    /* A source reload at twelve seconds, before the window opens, and the registered capture's segmenter never advances, so the staleness check, timed from
     * the first tick that read the segmenter at twelve, runs out at thirty-six, past the reload's grace. The readings carry no intrinsic size until thirty-six
     * seconds, so the window opens on that tick's reading, and the same tick finds the pipeline stalled and replaces the tab - the one disruption inside the
     * window. On a clock that has not moved since the window opened, the replacement stamps the opening instant itself, so the observation must
     * count a disruption that began at its opening instant, not only one after it.
     */
    const clock = new TestClock();

    const numericStreamId = 9419;
    const captureSession = makeCaptureSessionDouble({ lastSampleArrivals: null, segmentIndex: (): number => 0 });
    const events: DeliveredSizeEvent[] = [];
    const { fake } = makeObservedPage({ clock, reading: (index) => ((index === 0) ? { ...playing({ size: SIZE_720, time: 1 }), error: true } :
      playing({ size: (index < 2) ? { height: 0, width: 0 } : SIZE_720, time: index + 1 })), recoveryReads: "answered", reloadedReadyState: 4 });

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

      assert.equal(replacedAt, 36000, "precondition: the stalled pipeline was replaced at the instant the window opened");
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

// The reinforcement's warnings.

/**
 * The plural suffix a counted line carries.
 * @param count - The count the line states.
 * @returns The suffix.
 */
function plural(count: number): string {

  return (count === 1) ? "" : "s";
}

/**
 * Renders the reinforcement's counted lines the way the logger renders them.
 */
const lineH = (count: number): string => format("Video still does not fill viewport after %d styling attempts.", count);
const lineJ = (count: number): string => format("Video fullscreen restored after %d styling attempt%s.", count, plural(count));

// The openings that tell the reinforcement's lines apart from every other line a row's monitor writes.
const REINFORCEMENT_LINE_OPENINGS = [ "Video no longer fills viewport", "Basic fullscreen styling did not hold", "Video still does not fill viewport",
  "Video fullscreen restored" ];

/**
 * Captures the info, warn and error lines, and the debug lines under browser:video, for the life of a row, each rendered the way the logger renders it, in
 * emission order.
 * @param t - The test context whose mock registry restores the methods at row end.
 * @returns The array the rendered lines accumulate into.
 */
function captureStylingLines(t: TestContext): string[] {

  const lines: string[] = [];
  const record = (message: string, ...args: unknown[]): void => { lines.push(format(message, ...args)); };

  t.mock.method(LOG, "info", record);
  t.mock.method(LOG, "warn", record);
  t.mock.method(LOG, "error", record);
  t.mock.method(LOG, "debug", (category: string, message: string, ...args: unknown[]): void => {

    if(category === "browser:video") {

      lines.push(format(message, ...args));
    }
  });

  return lines;
}

/**
 * The lines among the captured ones that open with any of the given openings, in order.
 * @param lines - The captured lines.
 * @param openings - The openings to keep.
 * @returns The kept lines.
 */
function linesOpening(lines: string[], openings: readonly string[]): string[] {

  return lines.filter((line) => openings.some((opening) => line.startsWith(opening)));
}

/**
 * A steady reading: progressing, ready, neither paused, errored nor ended, with a zero intrinsic size so the resolution check returns before it measures.
 * @param currentTime - The playback position to report.
 * @returns The state object a getVideoState read resolves with.
 */
function steadyState(currentTime: number): Record<string, unknown> {

  return { ...readableState(currentTime), readyState: 3 };
}

/**
 * Builds a Page double for the steady rows that answers every call itself. A state read answers the row's reading, steady unless the row says otherwise,
 * with the playhead advancing on every read. The styling branch's fill check answers as the row says, true unless the row drives the reinforcement, every
 * other evaluate - the styling itself, a recovery's own reads - answers at once, and the object heap read answers a healthy twenty megabytes.
 * @param clock - The clock the double stamps its calls with.
 * @param options - The row's script.
 * @param options.cdpSession - What the page's createCDPSession answers. Defaults to a session answering the healthy object heap.
 * @param options.fills - What the fill check of the given index answers. Defaults to true.
 * @param options.reading - What the state read of the given index answers. Defaults to a steady reading.
 * @returns The double, beside counts of its state reads and its fill checks.
 */
function makeSteadyPage(clock: TestClock, options: { cdpSession?: unknown; fills?: (index: number) => boolean;
  reading?: (index: number) => Record<string, unknown>; } = {}): { fake: ReturnType<typeof makeFakePage>; stateReads: () => number; verifies: () => number } {

  let stateReads = 0;
  let verifies = 0;

  const fake = makeFakePage({

    cdpSession: options.cdpSession ?? new FakeCdpSession(null, { "Runtime.getHeapUsage": async (): Promise<unknown> => ({ embedderHeapUsedSize: 20971520 }) }),
    clock,
    onEvaluate: (call): void => {

      const source = String(call.args[0]);

      if(source.includes("currentTime")) {

        const index = stateReads++;

        call.resolve(options.reading?.(index) ?? steadyState(index + 1));

        return;
      }

      if(source.includes("innerWidth")) {

        const index = verifies++;

        call.resolve(options.fills?.(index) ?? true);

        return;
      }

      call.resolve(undefined);
    }
  });

  return { fake, stateReads: (): number => stateReads, verifies: (): number => verifies };
}

/**
 * Runs the given count of the monitor's ticks, each one interval apart, letting every tick body come to rest before the next firing.
 * @param clock - The clock the row's monitor runs on.
 * @param count - How many ticks to run.
 * @param intervalMs - The stream's monitor interval. Defaults to the default settings'.
 */
async function runTicks(clock: TestClock, count: number, intervalMs = MONITOR_INTERVAL): Promise<void> {

  for(let tick = 0; tick < count; tick++) {

    clock.advance(intervalMs);

    // Sequential by definition: each tick must come to rest before the next firing.
    // eslint-disable-next-line no-await-in-loop
    await settle();
  }
}

/**
 * A capture stream a row can replace: its recording ends when the row says, so the next tick outside the recovery grace answers the dead recording with a tab
 * replacement onto the fresh page the row handed over, its segmenter's index advances on every read, so the staleness trigger stays quiet, and its segmenter
 * counts the discontinuities a recovery marks.
 */
interface ReplaceableStream {

  // How many discontinuities the monitor marked on the stream's segmenter.
  readonly discontinuities: () => number;

  // Ends the recording. The replacement's swap starts a fresh one.
  readonly end: () => void;

  // A gate the next replacement waits on until the row opens it, or null for a replacement that swaps at once.
  hold: Nullable<PromiseWithResolvers<undefined>>;

  // The replacement handler to hand the monitor.
  readonly onTabReplacement: () => Promise<Nullable<TabReplacementResult>>;

  // How many replacements the monitor asked for.
  readonly replacements: () => number;
}

/**
 * Registers a capture stream a row can replace, its sound arriving at every read as a healthy capture's does.
 * @param numericStreamId - The id the monitor and registry agree on.
 * @param clock - The row's clock, on which the capture's sound arrives.
 * @param fresh - The fresh page and context each replacement swaps onto.
 * @returns The stream's controls.
 */
function registerReplaceableStream(numericStreamId: number, clock: TestClock, fresh: TabReplacementResult): ReplaceableStream {

  let discontinuities = 0;
  let ended = false;
  let replacements = 0;
  let segmentIndex = 0;

  const segmenter = { getSegmentIndex: (): number => ++segmentIndex, markDiscontinuity: (): void => { discontinuities++; } } as unknown as FMP4SegmenterResult;
  const session = makeCaptureSessionDouble({ clock, ended: (): boolean => ended, segmenter });

  registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession: session } }));

  const stream: ReplaceableStream = {

    discontinuities: (): number => discontinuities,
    end: (): void => {

      ended = true;
    },
    hold: null,
    onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

      replacements++;

      await stream.hold?.promise;

      ended = false;

      return fresh;
    },
    replacements: (): number => replacements
  };

  return stream;
}

/**
 * Starts a monitor on the row's page over an unmarked browser's deps, and lets its start come to rest.
 * @param options - The row's monitor.
 * @param options.clock - The clock the monitor runs on.
 * @param options.id - The numeric stream id.
 * @param options.onTabReplacement - The replacement handler, for a row that replaces the tab.
 * @param options.page - The page double.
 * @param options.profile - The profile's overrides. Defaults to none.
 * @param options.settings - The stream's settings. Defaults to the default settings.
 * @returns The monitor handle.
 */
async function startSteadyMonitor(options: { clock: TestClock; id: number; onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>;
  page: ReturnType<typeof makeFakePage>["page"]; profile?: Partial<ResolvedSiteProfile>; settings?: StreamSettings; }): Promise<MonitorHandle> {

  const handle = startMonitor(options.page, "styling-" + String(options.id), options.id, options.clock, {

    onTabReplacement: options.onTabReplacement,
    profile: makeProfile(options.profile ?? {}),
    settings: options.settings
  });

  await settle();

  return handle;
}

describe("monitorPlaybackHealth: the reinforcement's warnings", () => {

  test("checks the fill on every steady tick and re-applies the styling", async (t) => {

    const lines = captureStylingLines(t);
    const clock = new TestClock();
    const { fake, verifies } = makeSteadyPage(clock, { fills: (index: number): boolean => (index === 2) });
    const handle = await startSteadyMonitor({ clock, id: 9550, page: fake.page });

    await runTicks(clock, 3);

    const reinforcement = linesOpening(lines, REINFORCEMENT_LINE_OPENINGS);

    assert.equal(verifies(), 3, "every steady tick checked the fill");
    assert.equal(reinforcement.length, 3, "and each short reading re-applied the styling, with a line apiece and one for the restore");
    assert.equal(reinforcement.at(-1), lineJ(2), "which counts the attempts the fill took");

    handle.dispose();
  });

  test("warns at the stuck onset and again only after fifteen minutes, keeping its re-apply and escalation lines", async (t) => {

    const lines = captureStylingLines(t);
    const clock = new TestClock();
    const { fake } = makeSteadyPage(clock, { fills: (): boolean => false });
    const handle = await startSteadyMonitor({ clock, id: 9551, page: fake.page });

    await runTicks(clock, 29);

    assert.equal(linesOpening(lines, ["Video still does not fill viewport"]).length, 0, "no warning before the onset");

    await runTicks(clock, 1);

    assert.deepEqual(linesOpening(lines, REINFORCEMENT_LINE_OPENINGS), [ "Video no longer fills viewport. Re-applying fullscreen styling.",
      "Basic fullscreen styling did not hold. Escalating to !important priority.", lineH(30) ], "the re-apply and escalation lines, then line H at the onset");

    await runTicks(clock, 449);

    assert.equal(linesOpening(lines, ["Video still does not fill viewport"]).length, 1, "no second warning inside fifteen minutes");

    await runTicks(clock, 1);

    assert.deepEqual(linesOpening(lines, ["Video still does not fill viewport"]), [ lineH(30), lineH(480) ], "and the repeat once they have passed");

    handle.dispose();
  });

  test("warns only on its repeat for a problem that lasts across a recovery's counter reset", async (t) => {

    /* At a thirty-second interval the stuck onset, a minute of ticks, is reached within a few attempts, so the fresh page's attempts climb back to it inside
     * the minute after the replacement, before the sustained-healthy reset, which runs the same counter reset, could zero them again.
     */
    const lines = captureStylingLines(t);
    const clock = new TestClock();
    const intervalMs = 30000;
    const { fake } = makeSteadyPage(clock, { fills: (): boolean => false });
    const replacement = makeSteadyPage(clock, { fills: (): boolean => false });
    const stream = registerReplaceableStream(9552, clock, { context: replacement.fake.page, page: replacement.fake.page });

    try {

      const handle = await startSteadyMonitor({ clock, id: 9552, onTabReplacement: stream.onTabReplacement, page: fake.page,
        settings: makeStreamSettings({ monitorInterval: intervalMs }) });

      await runTicks(clock, 2, intervalMs);

      assert.deepEqual(linesOpening(lines, ["Video still does not fill viewport"]), [lineH(2)], "precondition: the onset warned");

      stream.end();

      await runTicks(clock, 3, intervalMs);

      assert.equal(linesOpening(lines, ["Basic fullscreen styling did not hold"]).length, 2,
        "precondition: the reset zeroed the attempts, and the fresh page's attempts reached the onset again");
      assert.deepEqual(linesOpening(lines, ["Video still does not fill viewport"]), [lineH(2)], "and the stamp the reset left held the warning back");

      handle.dispose();
    } finally {

      unregisterStream(9552);
    }
  });

  test("clears its stamp on a fill read, so a later problem warns at its own onset and not before, and states the attempts its restore took", async (t) => {

    const lines = captureStylingLines(t);
    const clock = new TestClock();
    const { fake } = makeSteadyPage(clock, { fills: (index: number): boolean => (index === 30) });
    const handle = await startSteadyMonitor({ clock, id: 9553, page: fake.page });

    await runTicks(clock, 31);

    assert.deepEqual(linesOpening(lines, [ "Video still does not fill viewport", "Video fullscreen restored" ]), [ lineH(30), lineJ(30) ],
      "the onset warned, and the restore states its count");

    await runTicks(clock, 29);

    assert.equal(linesOpening(lines, ["Video still does not fill viewport"]).length, 1, "the later problem does not warn before its own onset");

    await runTicks(clock, 1);

    assert.deepEqual(linesOpening(lines, ["Video still does not fill viewport"]), [ lineH(30), lineH(30) ], "and warns at it");

    handle.dispose();
  });

  test("states a single attempt's restore in the singular", async (t) => {

    const lines = captureStylingLines(t);
    const clock = new TestClock();
    const { fake } = makeSteadyPage(clock, { fills: (index: number): boolean => (index !== 0) });
    const handle = await startSteadyMonitor({ clock, id: 9554, page: fake.page });

    await runTicks(clock, 2);

    assert.deepEqual(linesOpening(lines, ["Video fullscreen restored"]), [lineJ(1)]);

    handle.dispose();
  });
});

describe("monitorPlaybackHealth: the stream page's metrics", () => {

  /* Every five minutes of ticks at the stream's cadence the monitor reads the page's object heap, and then its metrics while recovery:tab is enabled, without
   * awaiting them. The page double holds each metrics call open until the row answers it, and a row's session answers the object heap as the row says, so a row
   * decides whether each read answers, fails or lapses, and reads the rendered lines that follow.
   */
  const FIVE_MINUTES_OF_TICKS = Math.ceil(300000 / MONITOR_INTERVAL);

  // The object heap size the monitor warns at. Held here as a literal on purpose: the monitor's own constant is closure scoped, so asserting the contracted value
  // from outside is what makes a change to it visible.
  const OBJECT_HEAP_LIMIT = 536870912;

  // The warning at that size, each of its values read through the one megabyte formatter.
  const LIMIT_WARNING = "The stream page's object heap has reached 512.0 MB, past the 512.0 MB a healthy page stays under, and the page may crash.";

  // A session whose object heap read answers as the row says.
  const heapSession = (answer: () => Promise<unknown>): FakeCdpSession => new FakeCdpSession(null, { "Runtime.getHeapUsage": answer });

  // The object heap lines among a row's rendered lines.
  const heapWarnings = (lines: string[]): string[] => lines.filter((line) => line.includes("object heap"));

  /**
   * Enables recovery:tab for the life of a row and captures its rendered debug lines, in emission order.
   * @param t - The test context whose mock registry restores the method, and whose teardown clears the filter, at row end.
   * @returns The array the rendered lines accumulate into.
   */
  const captureTabLines = (t: TestContext): string[] => {

    const lines: string[] = [];

    initDebugFilter("recovery:tab");
    t.after(() => { initDebugFilter(""); });

    t.mock.method(LOG, "debug", (category: string, message: string, ...args: unknown[]): void => {

      if(category === "recovery:tab") {

        lines.push(format(message, ...args));
      }
    });

    return lines;
  };

  test("reads the page's metrics once five minutes of ticks have run, and logs what it read", async (t) => {

    const clock = new TestClock();
    const lines = captureTabLines(t);
    const { fake } = makeSteadyPage(clock);
    const handle = startMonitor(fake.page, "metrics-1", 9601, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS - 1);

    assert.equal(fake.metricsReads.length, 0, "no read before five minutes of ticks");

    await runTicks(clock, 1);

    assert.equal(fake.metricsReads.length, 1, "one read at the fifth minute");

    fake.metricsReads[0]?.resolve({ JSEventListeners: 210, JSHeapUsedSize: 52428800, Nodes: 4321, TaskDuration: 12.5 });
    await settle();

    assert.deepEqual(lines, ["Stream page metrics: heap 50.0 MB, object heap 20.0 MB, 4321 DOM nodes, 210 listeners, 12.5 second task time so far."]);

    handle.dispose();
  });

  test("with tab recovery debugging off, reads no metrics while each tick's own reads run as before", async () => {

    // The debug line is the metrics read's only reader, so with the category off a Performance.getMetrics round trip every five minutes would tell nobody anything.
    const clock = new TestClock();
    const { fake, stateReads, verifies } = makeSteadyPage(clock);
    const handle = startMonitor(fake.page, "metrics-off-1", 9605, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS + 1);

    assert.equal(fake.metricsReads.length, 0, "no metrics read at the fifth minute or after it");
    assert.deepEqual([ stateReads(), verifies() ], [ FIVE_MINUTES_OF_TICKS + 1, FIVE_MINUTES_OF_TICKS + 1 ],
      "and every tick read the video's state and its fill as before");

    handle.dispose();
  });

  test("logs a read that lapses while the page is still the stream's page", async (t) => {

    const clock = new TestClock();
    const lines = captureTabLines(t);
    const { fake } = makeSteadyPage(clock);
    const handle = startMonitor(fake.page, "metrics-2", 9602, clock);

    // The tick after the read lands as the read's bound, the confirmation probe's, runs out.
    await runTicks(clock, FIVE_MINUTES_OF_TICKS + 1);

    assert.equal(fake.metricsReads.length, 1, "precondition: one read, never answered");
    assert.deepEqual(lines, ["Could not read the stream page's metrics: " + formatError(new EvaluateTimeoutError(UNRESPONSIVE_PROBE_TIMEOUT)) + "."]);

    handle.dispose();
  });

  test("logs nothing for a read that fails after the monitor stopped", async (t) => {

    const clock = new TestClock();
    const lines = captureTabLines(t);
    const { fake } = makeSteadyPage(clock);
    const handle = startMonitor(fake.page, "metrics-3", 9603, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.equal(fake.metricsReads.length, 1, "precondition: the read is in flight");

    handle.dispose();
    fake.metricsReads[0]?.reject(new Error("Target closed."));
    await settle();

    assert.deepEqual(lines, [], "a read the stop overtook is not reported");
  });

  test("logs nothing for a read that fails after a replacement moved the stream onto a fresh page", async (t) => {

    // At a one-second cadence the replacement's tick lands inside the read's two-second bound, so the read is still in flight when the stream changes pages.
    const clock = new TestClock();
    const lines = captureTabLines(t);
    const { fake } = makeSteadyPage(clock);
    const replacement = makeSteadyPage(clock);
    const stream = registerReplaceableStream(9604, clock, { context: replacement.fake.page, page: replacement.fake.page });
    const intervalMs = 1000;

    try {

      const handle = startMonitor(fake.page, "metrics-4", 9604, clock, { onTabReplacement: stream.onTabReplacement,
        settings: makeStreamSettings({ monitorInterval: intervalMs }) });

      await runTicks(clock, Math.ceil(300000 / intervalMs), intervalMs);

      assert.equal(fake.metricsReads.length, 1, "precondition: the first page's read is in flight");

      stream.end();
      await runTicks(clock, 1, intervalMs);

      assert.equal(stream.replacements(), 1, "precondition: the dead recording was answered by a replacement");

      fake.metricsReads[0]?.reject(new Error("Target closed."));
      await settle();

      assert.deepEqual(lines, [], "a read a replacement overtook is not reported");

      handle.dispose();
    } finally {

      unregisterStream(9604);
    }
  });

  test("warns once a page's object heap reaches its limit, nothing a byte under it and nothing more on a later read, each read on its own session", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);

    let size = OBJECT_HEAP_LIMIT - 1;

    const session = heapSession(async () => ({ embedderHeapUsedSize: size }));
    const { fake } = makeSteadyPage(clock, { cdpSession: session });

    let attaches = 0;

    Object.assign(fake.page, { createCDPSession: async (): Promise<unknown> => {

      attaches++;

      return session;
    } });

    const handle = startMonitor(fake.page, "object-heap-1", 9611, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.deepEqual(lines, [], "a byte under the limit warns nothing");
    assert.deepEqual([ session.sent.map(({ method }) => method), attaches, session.detachCalls ], [ ["Runtime.getHeapUsage"], 1, 1 ],
      "from one read, whose session is detached");

    size = OBJECT_HEAP_LIMIT;

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.deepEqual(lines, [LIMIT_WARNING], "the read at the limit warns, stating each value");
    assert.deepEqual([ session.sent.length, attaches, session.detachCalls ], [ 2, 2, 2 ], "from a second read on a session of its own");

    size = OBJECT_HEAP_LIMIT * 2;

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.deepEqual(lines, [LIMIT_WARNING], "a later read past the limit warns nothing more for this page");
    assert.deepEqual([ session.sent.length, attaches, session.detachCalls ], [ 3, 3, 3 ], "though it still reads, each time on a session of its own");

    handle.dispose();
  });

  test("warns again on the fresh page a replacement brings", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeSteadyPage(clock, { cdpSession: heapSession(async () => ({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT })) });
    const replacement = makeSteadyPage(clock, { cdpSession: heapSession(async () => ({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT })) });
    const stream = registerReplaceableStream(9612, clock, { context: replacement.fake.page, page: replacement.fake.page });

    try {

      const handle = startMonitor(fake.page, "object-heap-2", 9612, clock, { onTabReplacement: stream.onTabReplacement });

      await runTicks(clock, FIVE_MINUTES_OF_TICKS);

      assert.deepEqual(heapWarnings(lines), [LIMIT_WARNING], "precondition: the first page warned");

      stream.end();

      await runTicks(clock, FIVE_MINUTES_OF_TICKS + 7);

      assert.equal(stream.replacements(), 1, "precondition: the dead recording was answered by a replacement");
      assert.deepEqual(heapWarnings(lines), [ LIMIT_WARNING, LIMIT_WARNING ], "and the fresh page warned in its turn");

      handle.dispose();
    } finally {

      unregisterStream(9612);
    }
  });

  test("reads the object heap with debugging off, on a static capture's page and a native stream's as on any other", async () => {

    const clock = new TestClock();
    const answer = async (): Promise<unknown> => ({ embedderHeapUsedSize: 20971520 });
    const captureSession = heapSession(answer);
    const nativeSession = heapSession(answer);
    const staticSession = heapSession(answer);
    const capturePage = makeSteadyPage(clock, { cdpSession: captureSession }).fake;
    const nativePage = makeSteadyPage(clock, { cdpSession: nativeSession }).fake;
    const staticPage = makeSteadyPage(clock, { cdpSession: staticSession }).fake;

    let segmentIndex = 0;

    const nativeProxy = {

      getConsecutiveErrors: (): number => 0,
      getLastSegmentTime: (): number => clock.monotonic(),
      getSegmentIndex: (): number => ++segmentIndex,
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => false
    } as unknown as NativeProxy;

    registerStream({ ...makeRegistryEntry({ id: 9615 }), identity: makeNativeIdentity({ nativeProxy }) });

    try {

      const handles = [

        startMonitor(capturePage.page, "object-heap-3", 9613, clock),
        startMonitor(staticPage.page, "object-heap-4", 9614, clock, { profile: makeProfile({ staticCapture: true }) }),
        startMonitor(nativePage.page, "object-heap-5", 9615, clock)
      ];

      await runTicks(clock, FIVE_MINUTES_OF_TICKS);

      assert.deepEqual([ captureSession, staticSession, nativeSession ].map(({ detachCalls, sent }) => [ sent.length, detachCalls ]), [ [ 1, 1 ], [ 1, 1 ], [ 1, 1 ] ],
        "each stream read the object heap once at the fifth minute, and detached its session");
      assert.deepEqual([ capturePage, staticPage, nativePage ].map(({ metricsReads }) => metricsReads.length), [ 0, 0, 0 ], "while the metrics read stays off");

      for(const handle of handles) {

        handle.dispose();
      }
    } finally {

      unregisterStream(9615);
    }
  });

  test("costs no tick for an object heap read held past its bound, and detaches its session at the lapse", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const held = Promise.withResolvers<unknown>();
    const session = heapSession(async () => held.promise);
    const { fake, stateReads } = makeSteadyPage(clock, { cdpSession: session });
    const handle = startMonitor(fake.page, "object-heap-6", 9616, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.deepEqual([ session.sent.length, session.detachCalls, stateReads() ], [ 1, 0, FIVE_MINUTES_OF_TICKS ], "the read is out, and every tick read the video");

    await runTicks(clock, 2);

    assert.deepEqual([ session.detachCalls, stateReads() ], [ 1, FIVE_MINUTES_OF_TICKS + 2 ], "the lapse detaches the session, and the ticks kept on through it");

    held.resolve({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT });
    await settle();

    assert.deepEqual(lines, [], "and an answer after the lapse warns nothing");

    handle.dispose();
  });

  test("costs no tick for an attach held past its bound, and detaches the session that arrives after the lapse, unread", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const attach = Promise.withResolvers<unknown>();
    const late = heapSession(async () => ({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT }));
    const { fake, stateReads } = makeSteadyPage(clock);

    Object.assign(fake.page, { createCDPSession: async (): Promise<unknown> => attach.promise });

    const handle = startMonitor(fake.page, "object-heap-7", 9617, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS + 2);

    assert.equal(stateReads(), FIVE_MINUTES_OF_TICKS + 2, "every tick read the video through the attach and its lapse");

    attach.resolve(late);
    await settle();

    assert.deepEqual([ late.detachCalls, late.sent.length ], [ 1, 0 ], "the late session is detached and never read");
    assert.deepEqual(lines, [], "and nothing warned");

    handle.dispose();
  });

  test("warns nothing for a read answered after the monitor stopped, nor for a read refused", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const held = Promise.withResolvers<unknown>();
    const stopped = makeSteadyPage(clock, { cdpSession: heapSession(async () => held.promise) });
    const stoppedHandle = startMonitor(stopped.fake.page, "object-heap-8", 9618, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);
    stoppedHandle.dispose();
    held.resolve({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT });
    await settle();

    assert.deepEqual(lines, [], "a read the stop overtook warns nothing");

    const refused = makeSteadyPage(clock, { cdpSession: heapSession(async () => { throw new Error("Target closed."); }) });
    const refusedHandle = startMonitor(refused.fake.page, "object-heap-9", 9619, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.deepEqual(lines, [], "and a refused read warns nothing");

    refusedHandle.dispose();
  });

  test("logs a refused object heap read on a live page, and the metrics line that follows reads it as unknown", async (t) => {

    const clock = new TestClock();
    const lines = captureTabLines(t);
    const session = heapSession(async () => { throw new Error("Target closed."); });
    const { fake } = makeSteadyPage(clock, { cdpSession: session });
    const handle = startMonitor(fake.page, "object-heap-10", 9620, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    fake.metricsReads[0]?.resolve({ JSEventListeners: 210, JSHeapUsedSize: 52428800, Nodes: 4321, TaskDuration: 12.5 });
    await settle();

    assert.deepEqual(lines, [ "Could not read the stream page's object heap: Target closed.",
      "Stream page metrics: heap 50.0 MB, object heap unknown, 4321 DOM nodes, 210 listeners, 12.5 second task time so far." ]);
    assert.equal(session.detachCalls, 1, "and the refused read's session is detached");

    handle.dispose();
  });

  test("reads no metrics after a stop overtook the object heap read", async (t) => {

    const clock = new TestClock();
    const lines = captureTabLines(t);
    const held = Promise.withResolvers<unknown>();
    const { fake } = makeSteadyPage(clock, { cdpSession: heapSession(async () => held.promise) });
    const handle = startMonitor(fake.page, "object-heap-11", 9621, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);
    handle.dispose();
    held.resolve({ embedderHeapUsedSize: 20971520 });
    await settle();

    assert.equal(fake.metricsReads.length, 0, "no metrics read for a stream that stopped");
    assert.deepEqual(lines, [], "and nothing reported");
  });

  test("reads no metrics after a replacement overtook the object heap read", async (t) => {

    // At a one-second cadence the replacement's tick lands inside the read's two-second bound, so the read is still in flight when the stream changes pages.
    const clock = new TestClock();
    const lines = captureTabLines(t);
    const held = Promise.withResolvers<unknown>();
    const { fake } = makeSteadyPage(clock, { cdpSession: heapSession(async () => held.promise) });
    const replacement = makeSteadyPage(clock);
    const stream = registerReplaceableStream(9622, clock, { context: replacement.fake.page, page: replacement.fake.page });
    const intervalMs = 1000;

    try {

      const handle = startMonitor(fake.page, "object-heap-12", 9622, clock, { onTabReplacement: stream.onTabReplacement,
        settings: makeStreamSettings({ monitorInterval: intervalMs }) });

      await runTicks(clock, Math.ceil(300000 / intervalMs), intervalMs);

      stream.end();

      await runTicks(clock, 1, intervalMs);

      assert.equal(stream.replacements(), 1, "precondition: the dead recording was answered by a replacement");

      held.resolve({ embedderHeapUsedSize: 20971520 });
      await settle();

      assert.equal(fake.metricsReads.length, 0, "no metrics read of the page the stream left");
      assert.deepEqual(lines, [], "and nothing reported");

      handle.dispose();
    } finally {

      unregisterStream(9622);
    }
  });

  test("holds the object heap read's bound for its whole two seconds", async () => {

    const clock = new TestClock();
    const held = Promise.withResolvers<unknown>();
    const session = heapSession(async () => held.promise);
    const { fake } = makeSteadyPage(clock, { cdpSession: session });
    const handle = startMonitor(fake.page, "object-heap-13", 9623, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    clock.advance(1999);
    await settle();

    assert.equal(session.detachCalls, 0, "still reading a millisecond short of the bound");

    clock.advance(1);
    await settle();

    assert.equal(session.detachCalls, 1, "and detached at it");

    handle.dispose();
  });

  test("raises nothing for a fired detach that rejects, and the read's warning stands", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const session = heapSession(async () => ({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT }));
    const checkRejections = assertNoUnhandledRejections();

    Object.assign(session, { detach: async (): Promise<void> => { throw new Error("Session already detached."); } });

    const { fake } = makeSteadyPage(clock, { cdpSession: session });
    const handle = startMonitor(fake.page, "object-heap-14", 9624, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);
    await settle();

    checkRejections();

    assert.deepEqual(heapWarnings(lines), [LIMIT_WARNING], "the warning stands behind the rejected detach");

    handle.dispose();
  });

  test("holds nothing behind a fired detach that never answers", async (t) => {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const session = heapSession(async () => ({ embedderHeapUsedSize: OBJECT_HEAP_LIMIT }));

    Object.assign(session, { detach: async (): Promise<void> => Promise.withResolvers<undefined>().promise });

    const { fake } = makeSteadyPage(clock, { cdpSession: session });
    const handle = startMonitor(fake.page, "object-heap-15", 9625, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);

    assert.deepEqual(heapWarnings(lines), [LIMIT_WARNING], "the warning does not wait on the detach");

    handle.dispose();
  });

  test("logs nothing for an object heap read refused after the monitor stopped", async (t) => {

    const clock = new TestClock();
    const lines = captureTabLines(t);
    const held = Promise.withResolvers<unknown>();
    const { fake } = makeSteadyPage(clock, { cdpSession: heapSession(async () => held.promise) });
    const handle = startMonitor(fake.page, "object-heap-16", 9626, clock);

    await runTicks(clock, FIVE_MINUTES_OF_TICKS);
    handle.dispose();
    held.reject(new Error("Target closed."));
    await settle();

    assert.deepEqual(lines, [], "a read the stop overtook reports nothing");
  });
});

describe("monitorPlaybackHealth: the running time a status counts through a step of the wall clock", () => {

  // The 65 seconds the stream has run on the monotonic clock.
  const RUN_MS = 65000;

  /* Each form places the stream's wall start against the clock's now() at the first tick, which comes one monitor interval after the monitor starts: a forward
   * step of the wall clock leaves the wall start an hour and 65 seconds back, and a backward step leaves it an hour less 65 seconds ahead, while the monotonic
   * start stands 65 seconds back in each.
   */
  const FORMS = [ [ "forward", -(HOUR_MS + RUN_MS) ], [ "backward", HOUR_MS - RUN_MS ] ] as const;

  /**
   * Starts a monitor on the registered stream with the form's starts, runs its first tick, and reads the running time that tick's status carries.
   * @param options - The row's clock and page, the stream's ids, and the form's wall offset.
   * @param options.clock - The row's clock.
   * @param options.fake - The Page double the monitor reads.
   * @param options.numericStreamId - The registered stream's id.
   * @param options.streamId - The stream's string id.
   * @param options.wallOffsetMs - Where the wall start stands from the clock's now() at the first tick.
   * @returns The duration the first tick's status carries.
   */
  async function firstTickDuration({ clock, fake, numericStreamId, streamId, wallOffsetMs }: { clock: TestClock; fake: ReturnType<typeof makeFakePage>;
    numericStreamId: number; streamId: string; wallOffsetMs: number; }): Promise<number | undefined> {

    const collector = collectStreamStatuses(numericStreamId);
    const handle = startMonitor(fake.page, streamId, numericStreamId, clock, { startMonotonic: clock.monotonic() + MONITOR_INTERVAL - RUN_MS,
      startTime: clock.now() + MONITOR_INTERVAL + wallOffsetMs });

    try {

      await advance(clock, MONITOR_INTERVAL);
      fake.evaluations[0]?.resolve(readableState(1));
      await flushMicrotasks();

      assert.equal(collector.statuses.length, 1, "precondition: the first tick emitted one status");

      return collector.statuses[0]?.duration;
    } finally {

      handle.dispose();
      collector[Symbol.dispose]();
    }
  }

  for(const [ index, [ form, wallOffsetMs ] ] of FORMS.entries()) {

    test("a capture stream's status counts 65 seconds after a " + form + " step of the wall clock", async () => {

      const clock = new TestClock();
      const numericStreamId = 9851 + index;

      registerStream(makeRegistryEntry({ id: numericStreamId }));

      try {

        assert.equal(await firstTickDuration({ clock, fake: makeFakePage({ clock }), numericStreamId, streamId: "running-time-capture-" + form, wallOffsetMs }), 65,
          "the status counts the monotonic clock, which the step left alone");
      } finally {

        unregisterStream(numericStreamId);
      }
    });

    test("a native stream's status counts 65 seconds after a " + form + " step of the wall clock", async () => {

      // The relay double delivers a fresh segment on every read, so each tick reads the relay healthy and emits its status.
      const clock = new TestClock();
      const numericStreamId = 9853 + index;

      let segmentIndex = 0;

      const nativeProxy = {

        getConsecutiveErrors: (): number => 0,
        getLastSegmentTime: (): number => clock.monotonic(),
        getSegmentIndex: (): number => ++segmentIndex,
        getTargetDuration: (): number => 2,
        hasErrored: (): boolean => false
      } as unknown as NativeProxy;

      registerStream({ ...makeRegistryEntry({ id: numericStreamId }), identity: makeNativeIdentity({ nativeProxy }) });

      try {

        assert.equal(await firstTickDuration({ clock, fake: makeFakePage({ clock }), numericStreamId, streamId: "running-time-native-" + form, wallOffsetMs }), 65,
          "the status counts the monotonic clock, which the step left alone");
      } finally {

        unregisterStream(numericStreamId);
      }
    });
  }
});

describe("monitorPlaybackHealth: the client count a status carries through a step of the wall clock", () => {

  // How long an HLS client counts past its last request, a copy of clients.ts's HLS_CLIENT_TTL, which the module does not export.
  const HLS_CLIENT_TTL = 30000;

  // The last tick at or inside an HLS client's time to live from the monitor's start, at which the strict comparison still counts the client.
  const LAST_TICK_INSIDE = Math.floor(HLS_CLIENT_TTL / MONITOR_INTERVAL);

  /* An HLS client's time to live is a difference of monotonic readings: its last-seen, the reading a served playlist hands the client table, and the status's
   * own reading of the monitor's clock, so a step of the time of day neither drops a client still polling nor keeps one that left. The window is read on the
   * monitor's tick, so its two points are ticks: the last one at or inside the time to live, and the first one past it. The client registers as the monitor
   * starts, at the reading its first tick counts from.
   */
  for(const [ index, [ direction, stepMs ] ] of STEPS.entries()) {

    test("a status counts an HLS client through its time to live and drops it at the first tick past it when the time of day steps " + direction + " an hour",
      async () => {

        const clock = new TestClock();
        const numericStreamId = 9861 + index;
        const { fake } = makeSteadyPage(clock);

        registerStream(makeRegistryEntry({ id: numericStreamId }));

        const collector = collectStreamStatuses(numericStreamId);
        const handle = await startSteadyMonitor({ clock, id: numericStreamId, page: fake.page });

        try {

          registerClient(numericStreamId, "192.168.1.81", "hls", clock.monotonic());
          clock.stepWall(stepMs);

          await runTicks(clock, LAST_TICK_INSIDE);

          assert.equal(collector.statuses.length, LAST_TICK_INSIDE, "precondition: every tick emitted its status");
          assert.equal(collector.statuses.at(-1)?.clientCount, 1, "the last tick inside the time to live still counts the client");

          await runTicks(clock, 1);

          assert.equal(collector.statuses.at(-1)?.clientCount, 0, "and the first tick past it drops the client");
        } finally {

          handle.dispose();
          collector[Symbol.dispose]();
          clearClients(numericStreamId);
          unregisterStream(numericStreamId);
        }
      });
  }
});

describe("monitorPlaybackHealth: the playback windows through a step of the time of day", () => {

  /* Every window the monitor keeps is a difference of its clock's monotonic readings, so a step of the time of day moves none of them. Each row arms its window
   * through the monitor's own path, steps the wall reading an hour forward or back, and reads the decision the window makes at its two points on the monitor's
   * ticks: not taken at the last tick short of the window's span, and taken at the first tick at or past it. A row ticks every two seconds unless it says
   * otherwise, the read of index zero landing at two seconds.
   */

  // The grace a page navigation arms, which spaces a deferred proactive reload's tries. Held here as a literal on purpose: the monitor's own table is closure
  // scoped, so asserting the contracted value from outside is what makes a change to it visible.
  const PAGE_NAVIGATION_GRACE_MS = 10000;

  // How long a capture's sound may go without a frame before the monitor reads it as stopped, a copy of the monitor's closure-scoped constant.
  const AUDIO_STALL_LIMIT_MS = 6000;

  // The rendered recovery lines a row reads.
  const recoveredLines = (lines: string[]): string[] => lines.filter((line) => line.startsWith("Recovered in "));

  // A reading of a video that is paused and otherwise ready to play.
  const PAUSED = { ...playing({ size: SIZE_720, time: 1 }), paused: true, readyState: 4 };

  /**
   * Starts a monitor whose paused readings at four, six and eight seconds run the play/unmute rung at eight, its three-second grace running to eleven, and whose
   * playback progresses from ten.
   * @param t - The row's test context, whose mocks capture the rendered lines.
   * @param id - The numeric stream id.
   * @returns The clock, the handle and the rendered lines.
   */
  function startPausedOnce(t: TestContext, id: number): { clock: TestClock; handle: MonitorHandle; lines: string[] } {

    const clock = new TestClock();
    const lines = captureRenderedLogs(t);
    const { fake } = makeObservedPage({ clock, reading: (index) => (((index >= 1) && (index <= 3)) ? PAUSED : playing({ size: SIZE_720, time: index + 1 })),
      recoveryReads: "answered" });
    const handle = startMonitor(fake.page, "wall-step-" + String(id), id, clock);

    t.after(() => { handle.dispose(); });

    return { clock, handle, lines };
  }

  /**
   * Builds a relay double whose segment index rises once, at the first tick that reads it, and never again, and whose consecutive fetch errors the row programs.
   * @param clock - The clock the relay's last segment reads.
   * @param errorsAt - The consecutive fetch errors the relay reports at the given monotonic reading.
   * @returns The relay double.
   */
  function makeStalledRelay(clock: TestClock, errorsAt: (monotonic: number) => number = (): number => 0): NativeProxy {

    const deliveredAt = clock.monotonic();

    return {

      getConsecutiveErrors: (): number => errorsAt(clock.monotonic()),
      getLastSegmentTime: (): number => deliveredAt,
      getSegmentIndex: (): number => 1,
      getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => false,
      isStopped: (): boolean => false,
      stop: (): void => { /* The relay double holds nothing to release. */ }
    } as unknown as NativeProxy;
  }

  test("an issue's time on the status reads the time of day at the tick that met it when the time of day steps forward an hour", async (t) => {

    // The step lands at seven, and the rung at eight names the paused video as the stream's last issue at that tick's time of day.
    const numericStreamId = 9905;

    using collector = collectStreamStatuses(numericStreamId);

    const { clock } = startPausedOnce(t, numericStreamId);

    await advanceSettled({ clock, totalMs: 7000 });
    clock.stepWall(HOUR_MS);

    const issueAt = clock.now() + 1000;

    await advanceSettled({ clock, totalMs: 3500 });

    assert.deepEqual([ collector.statuses.at(-1)?.lastIssueType, collector.statuses.at(-1)?.lastIssueTime ], [ "paused, stalled", issueAt ],
      "the status names the issue at the time of day the rung met it");
  });

  for(const [ index, [ direction, stepMs ] ] of STEPS.entries()) {

    test("the recovery grace holds a play/unmute's confirmation to its first tick past the grace when the time of day steps " + direction + " an hour",
      async (t) => {

        // The rung at eight arms its three-second grace, the step lands inside it, and the tick at ten is the last short of the grace's end at eleven.
        const { clock, lines } = startPausedOnce(t, 9901 + index);

        await advanceSettled({ clock, totalMs: 9000 });
        clock.stepWall(stepMs);
        await advanceSettled({ clock, totalMs: 2000 });

        assert.deepEqual(recoveredLines(lines), [], "the tick at ten, inside the grace, confirms nothing");

        await advanceSettled({ clock, totalMs: 2000 });

        assert.deepEqual(recoveredLines(lines), ["Recovered in 6.0s via play/unmute."], "and the tick at twelve, past it, confirms the rung");
      });

    test("the sustained-playback reset clears a play/unmute's escalation at its first tick past the sustained interval when the time of day steps " + direction +
      " an hour", async (t) => {

      // The rung at eight is the latest recovery, so the reset reads the tick at sixty-eight as exactly the sustained interval after it and the tick at seventy
      // as the first past it.
      const numericStreamId = 9903 + index;

      using collector = collectStreamStatuses(numericStreamId);

      const { clock } = startPausedOnce(t, numericStreamId);

      await advanceSettled({ clock, totalMs: 9000 });
      clock.stepWall(stepMs);
      await advanceSettled({ clock, totalMs: 59500 });

      assert.equal(collector.statuses.at(-1)?.escalationLevel, 1, "the tick at sixty-eight keeps the rung's escalation");

      await advanceSettled({ clock, totalMs: 2000 });

      assert.equal(collector.statuses.at(-1)?.escalationLevel, 0, "and the tick at seventy clears it");
    });

    test("a capture's segment staleness reaches its timeout at its first tick past it when the time of day steps " + direction + " an hour", async (t) => {

      /* The registered capture's segment index never rises, so the staleness check times the stall from the first tick that read its segmenter, at two seconds:
       * the tick at twenty-two reads it exactly the timeout old and the tick at twenty-four is the first past it.
       */
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const numericStreamId = 9907 + index;
      const captureSession = makeCaptureSessionDouble({ clock, segmentIndex: (): number => 0 });

      registerStream(makeRegistryEntry({ id: numericStreamId, identity: { ...makePendingCaptureIdentity(), captureSession } }));
      t.after(() => { unregisterStream(numericStreamId); });

      const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
      const handle = startMonitor(fake.page, "wall-step-" + String(numericStreamId), numericStreamId, clock);

      t.after(() => { handle.dispose(); });

      await advanceSettled({ clock, totalMs: 3000 });
      clock.stepWall(stepMs);
      await advanceSettled({ clock, totalMs: 20000 });

      const stalled = (): number => countMessages(lines, "No new segments produced for 20s");

      assert.equal(stalled(), 0, "the tick at twenty-two reads the capture inside the timeout");

      await advanceSettled({ clock, totalMs: 1500 });

      assert.equal(stalled(), 1, "and the tick at twenty-four reads it stalled");
    });

    test("a relay's staleness reads stalled past twice its target duration and reloads past four times it when the time of day steps " + direction + " an hour",
      async (t) => {

        /* The relay delivers its one segment at the first tick, at two seconds, and nothing after it, on a two-second target duration: the tick at six reads it
         * exactly twice the target stale and the tick at eight past it, and the tick at ten reads it exactly four times the target stale and the tick at twelve
         * past it, where the reload is attempted.
         */
        const clock = new TestClock();
        const lines = captureRenderedLogs(t);
        const numericStreamId = 9909 + index;

        using collector = collectStreamStatuses(numericStreamId);

        registerStream({ ...makeRegistryEntry({ id: numericStreamId }), identity: makeNativeIdentity({ nativeProxy: makeStalledRelay(clock) }) });
        t.after(() => { unregisterStream(numericStreamId); });

        const handle = startMonitor(makeFakePage({ clock }).page, "wall-step-" + String(numericStreamId), numericStreamId, clock);

        t.after(() => { handle.dispose(); });

        const healths = (): string[] => collector.statuses.map((status) => status.health);
        const reloads = (): number => countMessages(lines, "Native stream stalled for");

        await advanceSettled({ clock, totalMs: 3000 });
        clock.stepWall(stepMs);
        await advanceSettled({ clock, totalMs: 3500 });

        assert.deepEqual(healths(), [ "healthy", "healthy", "healthy" ], "the ticks through six read the relay inside twice its target duration");

        await advanceSettled({ clock, totalMs: 2000 });

        assert.deepEqual(healths(), [ "healthy", "healthy", "healthy", "stalled" ], "and the tick at eight reads it stalled");

        await advanceSettled({ clock, totalMs: 2000 });

        assert.deepEqual([ healths().at(-1), healths().length, reloads() ], [ "stalled", 5, 0 ], "the tick at ten reads it stalled and attempts no reload");

        await advanceSettled({ clock, totalMs: 2000 });

        assert.equal(reloads(), 1, "and the tick at twelve attempts one");
      });

    test("a native stream's issue time reads the time of day at the tick that met it and holds across the ticks after it when the time of day steps " +
      direction + " an hour", async (t) => {

      // The relay reports fetch errors from the tick at eight, which names them as the stream's issue at that tick's time of day, and every tick after it keeps it.
      const clock = new TestClock();
      const numericStreamId = 9911 + index;
      const origin = clock.monotonic();

      using collector = collectStreamStatuses(numericStreamId);

      registerStream({ ...makeRegistryEntry({ id: numericStreamId }), identity: makeNativeIdentity({ nativeProxy: makeStalledRelay(clock,
        (monotonic) => (((monotonic - origin) >= 8000) ? 3 : 0)) }) });
      t.after(() => { unregisterStream(numericStreamId); });

      captureLogs(t);

      const handle = startMonitor(makeFakePage({ clock }).page, "wall-step-" + String(numericStreamId), numericStreamId, clock);

      t.after(() => { handle.dispose(); });

      await advanceSettled({ clock, totalMs: 7000 });
      clock.stepWall(stepMs);

      const issueAt = clock.now() + 1000;

      await advanceSettled({ clock, totalMs: 1500 });

      assert.deepEqual([ collector.statuses.at(-1)?.lastIssueType, collector.statuses.at(-1)?.lastIssueTime ], [ "fetch errors", issueAt ],
        "the tick at eight names the issue at its time of day");

      await advanceSettled({ clock, totalMs: 4000 });

      assert.deepEqual([ collector.statuses.at(-1)?.lastIssueType, collector.statuses.at(-1)?.lastIssueTime ], [ "fetch errors", issueAt ],
        "and the ticks after it keep that time");
    });

    test("the proactive reload comes at its first tick past the site's limit less its margin when the time of day steps " + direction + " an hour", async (t) => {

      // A site that cuts playback at three minutes is reloaded two minutes before the cut, so the tick at fifty-eight is the last short of the reload at sixty.
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
      const handle = startMonitor(fake.page, "wall-step-" + String(9913 + index), 9913 + index, clock, { profile: makeProfile({ maxContinuousPlayback: 0.05 }) });

      t.after(() => { handle.dispose(); });

      await advanceSettled({ clock, totalMs: 1000 });
      clock.stepWall(stepMs);
      await advanceSettled({ clock, totalMs: 57500 });

      const reloads = (): number => countMessages(lines, "Proactive reload after");

      assert.equal(reloads(), 0, "the tick at fifty-eight reloads nothing");

      await advanceSettled({ clock, totalMs: 2000 });

      assert.equal(reloads(), 1, "and the tick at sixty reloads the page");
    });

    test("the page navigation limit turns a proactive reload back until the window from the first navigation has passed when the time of day steps " + direction +
      " an hour", async (t) => {

      /* The limit allows one navigation in its window. The site's limit brings a proactive reload at sixty, whose navigation fails, so each tick after the
       * reload's grace tries again, and the limit turns each try back until the window from the first navigation has passed. The row records each navigation
       * and each try the limit turned back at its instant on the monotonic clock.
       */
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const origin = clock.monotonic();
      const maxPageReloads = CONFIG.playback.maxPageReloads;
      const windowMs = CONFIG.playback.pageReloadWindow;

      CONFIG.playback.maxPageReloads = 1;
      t.after(() => { CONFIG.playback.maxPageReloads = maxPageReloads; });

      const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
      const handle = startMonitor(fake.page, "wall-step-" + String(9915 + index), 9915 + index, clock, { profile: makeProfile({ maxContinuousPlayback: 0.05 }) });

      t.after(() => { handle.dispose(); });

      const navigatedAt: number[] = [];
      const deferredAt: number[] = [];
      const record = async (totalMs: number): Promise<void> => {

        for(let elapsed = 0; elapsed < totalMs; elapsed += MONITOR_INTERVAL) {

          const navigations = fake.navigations.length;
          const deferrals = countMessages(lines, "Proactive reload deferred");

          // Sequential by definition: each tick's navigation and deferral are read at the instant it ends, before the next tick fires.
          // eslint-disable-next-line no-await-in-loop
          await advanceSettled({ clock, totalMs: MONITOR_INTERVAL });

          navigatedAt.push(...Array.from({ length: fake.navigations.length - navigations }, () => clock.monotonic() - origin));
          deferredAt.push(...Array.from({ length: countMessages(lines, "Proactive reload deferred") - deferrals }, () => clock.monotonic() - origin));
        }
      };

      await record(62000);

      const first = navigatedAt[0];

      assert.ok(first !== undefined, "precondition: the proactive reload navigated");

      clock.stepWall(stepMs);
      await record(windowMs + 30000);

      const second = navigatedAt[1];
      const turnedBack = deferredAt.filter((at) => at < (second ?? Infinity));

      assert.ok(turnedBack.length > 0, "precondition: the limit turned tries back");
      assert.ok(turnedBack.every((at) => at < (first + windowMs)), "every try the limit turned back came inside the window from the first navigation");
      assert.ok((second !== undefined) && (second >= (first + windowMs)), "and the next navigation came at or past the window's end");
      assert.ok(second < (first + windowMs + PAGE_NAVIGATION_GRACE_MS + MONITOR_INTERVAL), "on the first try at or past it");
    });

    test("the first-minute observation learns at its first tick a minute past its first reading when the time of day steps " + direction + " an hour", async () => {

      // The window opens on the first tick at two seconds, so the tick at sixty is the last inside it and the tick at sixty-two closes it.
      const clock = new TestClock();
      const events: DeliveredSizeEvent[] = [];
      const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
      const handle = startMonitor(fake.page, "wall-step-" + String(9917 + index), 9917 + index, clock, { onDeliveredSize: (event): void => { events.push(event); } });

      try {

        await advanceSettled({ clock, totalMs: 3000 });
        clock.stepWall(stepMs);
        await advanceSettled({ clock, totalMs: 58000 });

        assert.deepEqual(events, [], "the tick at sixty learns nothing");

        await advanceSettled({ clock, totalMs: 1500 });

        assert.deepEqual(events, [{ kind: "learned", size: SIZE_720 }], "and the tick at sixty-two learns the size");
      } finally {

        handle.dispose();
      }
    });

    test("the buffering grace counts no stall until its first tick past the grace when the time of day steps " + direction + " an hour", async (t) => {

      /* The video buffers at one playhead from four seconds, so the grace runs to fourteen: the tick at twelve is the last inside it and the tick at fourteen the
       * first stall counted, and the source reload follows once the count passes its threshold, at eighteen.
       */
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const { fake } = makeObservedPage({ clock, reading: (index) => ((index >= 1) ? { ...playing({ size: SIZE_720, time: 1 }), networkState: 2, readyState: 2 } :
        playing({ size: SIZE_720, time: 1 })), recoveryReads: "answered" });
      const handle = startMonitor(fake.page, "wall-step-" + String(9919 + index), 9919 + index, clock);

      t.after(() => { handle.dispose(); });

      await advanceSettled({ clock, totalMs: 5000 });
      clock.stepWall(stepMs);
      await advanceSettled({ clock, totalMs: 12500 });

      const reloads = (): number => countMessages(lines, "Playback buffering - recovering via source reload.");

      assert.equal(reloads(), 0, "the tick at sixteen has counted the stalls from fourteen alone, short of the threshold");

      await advanceSettled({ clock, totalMs: 1000 });

      assert.equal(reloads(), 1, "and the tick at eighteen reloads the source");
    });

    test("a page navigation that settles after the time of day steps " + direction + " an hour logs the recovery's time on the monotonic clock", async (t) => {

      /* An errored reading at four seconds runs the source reload, whose video reads ready at once, and errored readings run on through its grace, so the tick
       * at fourteen escalates to a page navigation whose document loads and whose video validates, ten seconds after the failure began. The step lands inside
       * the reload's grace.
       */
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const { fake } = makeObservedPage({ clock, navigations: "loaded", reading: (index) => (((index >= 1) && (index <= 6)) ?
        { ...playing({ size: SIZE_720, time: index + 1 }), error: true } : playing({ size: SIZE_720, time: index + 1 })), recoveryReads: "answered",
      reloadedReadyState: 4 });
      const handle = startMonitor(fake.page, "wall-step-" + String(9921 + index), 9921 + index, clock);

      t.after(() => { handle.dispose(); });

      await advanceSettled({ clock, totalMs: 6000 });
      clock.stepWall(stepMs);
      await advanceSettled({ clock, totalMs: 30000 });

      assert.deepEqual(recoveredLines(lines), ["Recovered in 10.0s via page navigation."], "the line reads the span the clock advanced from the failure's start");
    });

    test("a video that never becomes ready navigates at its first tick past the gentle ladder's wait when the time of day steps " + direction + " an hour",
      async (t) => {

        /* Ticking every three seconds on a profile that selects a ready video: the reading at three seconds plays and no video is ready from six, so the episode
         * opens at six and its wait has passed by the tick at thirty, the tick at twenty-seven the last short of it. Each page navigation is rejected.
         */
        const clock = new TestClock();

        captureLogs(t);

        const { fake } = makeObservedPage({ clock, presence: (): Record<string, unknown> => ({ anyVideoExists: true, maxReadyState: 2, readyVideoFound: false,
          videoCount: 1 }), reading: (index) => ((index === 0) ? playing({ size: SIZE_720, time: 1 }) : null), recoveryReads: "answered" });
        const handle = startMonitor(fake.page, "wall-step-" + String(9923 + index), 9923 + index, clock, { profile: makeProfile({ selectReadyVideo: true }),
          settings: makeStreamSettings({ monitorInterval: 3000 }) });

        t.after(() => { handle.dispose(); });

        await advanceSettled({ clock, totalMs: 7000 });
        clock.stepWall(stepMs);
        await advanceSettled({ clock, totalMs: 21000 });

        assert.equal(fake.navigations.length, 0, "the tick at twenty-seven navigates nothing");

        await advanceSettled({ clock, totalMs: 2500 });

        assert.equal(fake.navigations.length, 1, "and the tick at thirty navigates the page");
      });

    test("the resolution grace counts no degraded reading until its first tick at the grace's end when the time of day steps " + direction + " an hour",
      async (t) => {

        /* The grace runs thirty seconds from the monitor's start. The picture drops from its peak for the readings at twenty-eight and thirty and climbs back at
         * thirty-two, so only the reading at thirty is counted, and the run that heals is one reading long.
         */
        const clock = new TestClock();
        const lines = captureRenderedLogs(t);
        const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: ((index === 13) || (index === 14)) ? SIZE_480 : SIZE_1080, time: index + 1 }),
          recoveryReads: "answered" });
        const handle = startMonitor(fake.page, "wall-step-" + String(9925 + index), 9925 + index, clock);

        t.after(() => { handle.dispose(); });

        await advanceSettled({ clock, totalMs: 1000 });
        clock.stepWall(stepMs);
        await advanceSettled({ clock, totalMs: 32000 });

        assert.deepEqual(lines.filter((line) => line.startsWith("Video resolution recovered on its own")), ["Video resolution recovered on its own to 1920x1080 " +
          "after " + formatProseDuration(MONITOR_INTERVAL) + " at 854x480 (peak 1920x1080)."],
        "the reading at twenty-eight counted nothing and the one at thirty counted");
      });

    test("a first resolution step the page navigation limit deferred is tried again at its first tick past the hold when the time of day steps " + direction +
      " an hour", async (t) => {

      // The reload limit is zero, so the first step is deferred once the wait completes and tried again as its thirty-second hold ends, fifteen ticks later.
      const clock = new TestClock();
      const lines = captureRenderedLogs(t);
      const origin = clock.monotonic();
      const maxPageReloads = CONFIG.playback.maxPageReloads;

      CONFIG.playback.maxPageReloads = 0;
      t.after(() => { CONFIG.playback.maxPageReloads = maxPageReloads; });

      const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: (index < 16) ? SIZE_1080 : SIZE_480, time: index + 1 }),
        recoveryReads: "answered" });
      const handle = startMonitor(fake.page, "wall-step-" + String(9927 + index), 9927 + index, clock);

      t.after(() => { handle.dispose(); });

      const deferredAt: number[] = [];
      const record = async (totalMs: number): Promise<void> => {

        for(let elapsed = 0; elapsed < totalMs; elapsed += MONITOR_INTERVAL) {

          const deferrals = countMessages(lines, "Resolution recovery deferred");

          // Sequential by definition: each tick's deferral is read at the instant it ends, before the next tick fires.
          // eslint-disable-next-line no-await-in-loop
          await advanceSettled({ clock, totalMs: MONITOR_INTERVAL });

          deferredAt.push(...Array.from({ length: countMessages(lines, "Resolution recovery deferred") - deferrals }, () => clock.monotonic() - origin));
        }
      };

      await record((16 + NO_CLIMB_READINGS) * MONITOR_INTERVAL);

      const first = deferredAt[0];

      assert.ok(first !== undefined, "precondition: the first step was deferred");

      clock.stepWall(stepMs);
      await record(RESOLUTION_GRACE_PERIOD - MONITOR_INTERVAL);

      assert.deepEqual(deferredAt, [first], "the tick short of the hold's end tries nothing");

      await record(MONITOR_INTERVAL);

      assert.deepEqual(deferredAt, [ first, first + RESOLUTION_GRACE_PERIOD ], "and the tick at its end tries the step again");
    });

    test("a replacement's delivery window reads the capture's sound as arriving inside the sound limit and stopped at it when the time of day steps " + direction +
      " an hour", async (t) => {

      /* The capture's sound stops at four seconds, so the tick at ten replaces the tab, and the swap's capture delivers its first segment at twelve, so its window
       * closes at thirty-two. The sound arrives again from the swap and stops once more, either four seconds before the close or six, the sound limit: the window
       * holds at its close while the sound reads arriving, and a sound that has gone the limit without a frame reads stopped and holds nothing there.
       */
      const readHold = async (silentForMs: number, id: number): Promise<number> => {

        const clock = new TestClock();
        const lines = captureRenderedLogs(t);
        const origin = clock.monotonic();
        const elapsed = (): number => clock.monotonic() - origin;

        let swappedAt: Nullable<number> = null;

        const soundAt = (at: number): number => ((swappedAt === null) ? Math.min(at, 4000) : Math.min(at, 32000 - silentForMs));
        const captureSession = makeCaptureSessionDouble({ lastSampleArrivals: (): { audio: number; video: number } => ({ audio: origin + soundAt(elapsed()),
          video: origin + elapsed() }) });

        registerStream(makeRegistryEntry({ id, identity: { ...makePendingCaptureIdentity(), captureSession } }));

        const { fake } = makeObservedPage({ clock, reading: (index) => playing({ size: SIZE_720, time: index + 1 }), recoveryReads: "answered" });
        const handle = startMonitor(fake.page, "wall-step-" + String(id), id, clock, { onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          swappedAt ??= elapsed();

          return { context: fake.page, page: fake.page };
        } });

        try {

          await advanceSettled({ clock, totalMs: 29000 });

          assert.equal(swappedAt, 10000, "precondition: the stopped sound replaced the tab at ten seconds");

          clock.stepWall(stepMs);
          await advanceSettled({ clock, totalMs: 3500 });

          return recoveredLines(lines).filter((line) => line.endsWith("via tab replacement.")).length;
        } finally {

          handle.dispose();
          unregisterStream(id);
        }
      };

      assert.equal(await readHold(4000, 9929 + (2 * index)), 1, "a sound four seconds silent at the close reads arriving, and the window holds");
      assert.equal(await readHold(AUDIO_STALL_LIMIT_MS, 9930 + (2 * index)), 0, "and one silent for the sound limit reads stopped, and holds nothing");
    });

    test("the circuit breaker gives up on a source at the first recovery at or past its window's end when the time of day steps " + direction + " an hour",
      async (t) => {

        /* The circuit breaker's window row, timed on the monotonic clock: every reading is errored, the page-reload budget is zero and the reloads hold their ticks
         * for the whole Source Reload Delay, so the recoveries come too slowly to reach the threshold, and the breaker gives up on the source at the first
         * recovery at or past the window's end from the first recovery. The step lands just after the first recovery.
         */
        const clock = new TestClock();
        const lines = captureRenderedLogs(t);
        const origin = clock.monotonic();
        const breaks: number[] = [];
        const { maxPageReloads, sourceReloadDelay } = CONFIG.playback;
        const windowMs = CONFIG.recovery.circuitBreakerWindow;

        CONFIG.playback.maxPageReloads = 0;
        CONFIG.playback.sourceReloadDelay = 30000;
        t.after(() => { Object.assign(CONFIG.playback, { maxPageReloads, sourceReloadDelay }); });

        const { fake } = makeObservedPage({ clock, reading: (index) => ({ ...playing({ size: SIZE_720, time: index + 1 }), error: true }), recoveryReads: "answered" });
        const handle = startMonitor(fake.page, "wall-step-" + String(9933 + index), 9933 + index, clock, { onSourceFailed: (): void => {

          breaks.push(clock.monotonic() - origin);
        }, settings: makeStreamSettings({ monitorInterval: 30000 }) });

        t.after(() => { handle.dispose(); });

        // The instants of the recoveries the ladder ran, each of which writes the line naming its rung before its first await, read at the end of each step.
        const rungPhrases = [ " - recovering via ", " did not resolve the issue - escalating to " ];
        const recoveries: number[] = [];
        const record = async (untilMs: number, done: () => boolean): Promise<void> => {

          while(((clock.monotonic() - origin) < untilMs) && (breaks.length === 0) && !done()) {

            const seen = lines.length;

            // Sequential by definition: each step's lines are read at the instant it ends, before the next step fires.
            // eslint-disable-next-line no-await-in-loop
            await advanceSettled({ clock, totalMs: 2000 });

            if(lines.slice(seen).some((line) => rungPhrases.some((phrase) => line.includes(phrase)))) {

              recoveries.push(clock.monotonic() - origin);
            }
          }
        };

        await record(windowMs, () => (recoveries.length > 0));

        const first = recoveries[0];

        assert.ok(first !== undefined, "precondition: the ladder ran a recovery");

        clock.stepWall(stepMs);
        await record(first + (2 * windowMs), () => false);

        const trip = breaks[0];

        assert.ok(trip !== undefined, "the breaker gave up on the source");
        assert.ok(recoveries.filter((at) => at < trip).every((at) => at < (first + windowMs)), "every recovery before it fell inside the window from the first");
        assert.ok(trip >= (first + windowMs), "and it gave up at the first recovery at or past the window's end");
        assert.ok(lines.includes("Recovery failed after " + String(recoveries.filter((at) => at < trip).length + 1) + " attempts in " +
          String(Math.round((trip - first) / 1000)) + "s - giving up on this source."), "its line counting every recovery since the first and the seconds since it");
      });
  }
});
