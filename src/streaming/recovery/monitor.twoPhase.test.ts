/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * monitor.twoPhase.test.ts: Tests for the monitor half of the two-phase replacement - the grace window that throttles a stream whose replacement did not cure it,
 * and the native capture fallback's per-outcome handling of the proxy it is leaving behind.
 *
 * Both subjects share a shape: the thing that can go wrong is invisible in a single pass and only shows up in counts across several. A replacement that keeps
 * re-firing looks identical to one that fired once unless the count is read, and a fallback that leaks its relay looks identical to one that released it unless
 * the stop calls are counted. So every row here counts, and every throttle row carries its own positive control - a later pass, outside the window, that shows the
 * trigger was still satisfied all along and the throttle is what held it.
 *
 * The file also holds the monitor's reading of the stream's settings: its tick interval, which only a running monitor's cadence shows. And it holds the
 * replacement's one retry, counted the same way: made once on a browser that can still start a capture, a handler's throw included, and declined on a marked
 * browser or a stopped monitor. And it holds the reason each ending hands the stream's termination, read through the callback's double on every call that ends a
 * stream, and the end of an episode with no video ready to play when the stream turns native.
 */

import { LOG, initDebugFilter } from "../../utils/index.ts";
import type { MonitorHandle, TabReplacementResult } from "./recovery.ts";
import type { SourceAttempt, StreamRegistryEntry } from "../registry.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { collectStreamStatuses, flushMicrotasks, makeCaptureSessionDouble, makeFakePage, withDocument } from "../../testing.helpers.ts";
import { getStream, getStreamSegmenter, makePendingCaptureIdentity, registerStream, unregisterStream } from "../registry.ts";
import { makeNativeIdentity, makeRegistryEntry, makeSourceAttempt } from "../registry.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureImpairment } from "../../browser/chrome/browserSupervisor.ts";
import type { CaptureSessionDoubleOptions } from "../../testing.helpers.ts";
import type { MonitorDeps } from "./monitor.ts";
import type { MonitorStreamInfo } from "./monitor/contract.ts";
import type { NativeProxy } from "../../native/proxy.ts";
import type { Nullable } from "../../types/index.ts";
import type { ResolvedEncoder } from "../../capture/index.ts";
import { STREAM_END_REASONS } from "./monitor/endings.ts";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import type { StreamStatus } from "../statusEmitter.shared.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createInitialStreamStatus } from "../statusEmitter.ts";
import { createRecoveryMetrics } from "./recovery.ts";
import { format } from "node:util";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { monitorPlaybackHealth } from "./monitor.ts";

// The tick step: the interval of the default settings the streamInfo helper hands a row's monitor unless the row states its own.
const MONITOR_INTERVAL = makeStreamSettings().monitorInterval;

// The window a level-3 recovery arms, a copy of that entry of the monitor's grace table, which is local to monitorPlaybackHealth's closure where no import can
// reach it. Every throttle row spends less than this and then more.
const RECOVERY_GRACE_MS = 10000;

// The evaluate wrapper's default bound, which is what turns an unanswered read into a timeout strike.
const DEFAULT_EVALUATE_TIMEOUT = 15000;

// The short bound a read carries once a timeout streak is open, which is the cadence every strike after the first lapses at.
const UNRESPONSIVE_PROBE_TIMEOUT = 2000;

// The monitor's segment staleness bound, from its own constant. A row about an ended recording must reach its outcome well inside it, which is what tells that
// trigger from the staleness one on the same frozen segmenter.
const SEGMENT_STALENESS_TIMEOUT_MS = 20000;

/**
 * Advances the clock in interval-sized steps, letting each tick body settle before the next firing.
 * @param clock - The clock the row's monitor runs on.
 * @param totalMs - How much time to advance.
 */
async function advance(clock: TestClock, totalMs: number): Promise<void> {

  let remaining = totalMs;

  while(remaining > 0) {

    const step = Math.min(MONITOR_INTERVAL, remaining);

    clock.advance(step);
    remaining -= step;

    // Sequential by definition: each step must let the work it caused settle before the next step fires.
    // eslint-disable-next-line no-await-in-loop
    await settle();
  }
}

/**
 * Lets an in-flight tick body run to completion. A tick that awaits a read, a recovery, and a status emission needs several microtask turns before the monitor is
 * idle again, and a firing that lands while the previous body is still running is skipped - so a drive that did not settle would silently exercise half the ticks
 * it appears to.
 */
async function settle(): Promise<void> {

  for(let turn = 0; turn < 6; turn++) {

    // Sequential by definition: each turn drains what the previous one released.
    // eslint-disable-next-line no-await-in-loop
    await flushMicrotasks();
  }
}

/**
 * Captures the monitor's warning and error lines for the life of a row.
 * @param t - The test context whose mock registry restores the methods at row end.
 * @returns The array the captured format strings accumulate into.
 */
function captureLogs(t: TestContext): string[] {

  const messages: string[] = [];

  t.mock.method(LOG, "warn", (message: string) => { messages.push(message); });
  t.mock.method(LOG, "error", (message: string) => { messages.push(message); });

  return messages;
}

/**
 * Counts captured messages beginning with the supplied prefix.
 * @param messages - The captured messages.
 * @param prefix - The prefix to count.
 * @returns The count.
 */
function countMessages(messages: string[], prefix: string): number {

  return messages.filter((message) => message.startsWith(prefix)).length;
}

/* The deps every row starts from: an unmarked browser, so tab replacement is on the table. The clock is the row's own, because the monitor arms its tick and
 * reads every instant through it.
 * @param clock - The clock the row drives.
 * @returns The dependency set.
 */
function makeUnmarkedDeps(clock: TestClock): MonitorDeps {

  return {

    clock,
    getCaptureImpairment: (): null => null,
    syncWindowVisibility: async (): Promise<void> => { syncs++; }
  };
}

// The mark a browser carries once it can no longer start a capture, and the deps object that reports it. Every replacement decision consults that read, so a
// frozen mark is what puts a row on a browser where no replacement can start. The mark is the only thing that differs from the deps every other row starts from.
const MARK: CaptureImpairment = { reason: "Could not start video source", since: 0 };

/**
 * Builds the deps a marked browser reports through, over the row's own clock.
 * @param clock - The clock the row drives.
 * @returns The dependency set.
 */
function makeMarkedDeps(clock: TestClock): MonitorDeps {

  return {

    clock,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => MARK,
    syncWindowVisibility: async (): Promise<void> => { syncs++; }
  };
}

// How many window syncs the fallback asked for.
let syncs: number;

// The video playhead a healthy drive reports, advancing monotonically for the life of a row so the stall detector stays quiet.
let playheadSeconds = 0;

/**
 * Builds a native proxy double that records the calls the rows read: the stop that the leak matrix is about, and the health reads that show a restored proxy is
 * being consulted again.
 * @param options - Whether the proxy reports itself errored, and what its segment clock says.
 * @returns The double plus its recorded counts.
 */
function makeProxyDouble(options: { errored: boolean; lastSegmentTime?: number }): { healthReads: () => number; proxy: NativeProxy; stops: () => number } {

  let healthReads = 0;
  let stops = 0;

  const proxy = {

    getConsecutiveErrors: (): number => 0,
    getLastSegmentTime: (): Nullable<number> => options.lastSegmentTime ?? null,
    getSegmentIndex: (): number => 0,
    getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
    getTargetDuration: (): number => 2,
    hasErrored: (): boolean => {

      healthReads++;

      return options.errored;
    },
    isStopped: (): boolean => false,
    stop: (): void => { stops++; }
  } as unknown as NativeProxy;

  return { healthReads: (): number => healthReads, proxy, stops: (): number => stops };
}

/**
 * Answers a run of health reads with a progressing, healthy video state. Every outstanding read is answered on each pass rather than one indexed read, so the
 * drive stays correct whichever tick a given read belongs to; a read that is already settled ignores a second answer.
 * @param clock - The clock the row's monitor runs on.
 * @param fake - The Page double whose reads are answered.
 * @param ticks - How many ticks to drive.
 */
async function driveHealthyTicks(clock: TestClock, fake: ReturnType<typeof makeFakePage>, ticks: number): Promise<void> {

  for(let tick = 0; tick < ticks; tick++) {

    // Sequential by definition: each tick's read must settle before the next firing.
    // eslint-disable-next-line no-await-in-loop
    await advance(clock, MONITOR_INTERVAL);

    /* The playhead advances monotonically across the whole drive, not within one call. A drive that restarted it would report a stalled video, which sends the
     * general recovery ladder down a path this row is not about and takes the segment trigger out of reach entirely.
     */
    playheadSeconds++;

    for(const pending of fake.evaluations) {

      pending.resolve({ currentTime: playheadSeconds, ended: false, error: false, muted: false, networkState: 2, paused: false, readyState: 3, videoHeight: 0,
        videoWidth: 0, volume: 1 });
    }

    // eslint-disable-next-line no-await-in-loop
    await settle();
  }
}

/**
 * A reading of a video whose ready state sits below the fullscreen check's threshold, so a tick on it issues the state read alone.
 * @param currentTime - The playhead.
 * @param size - The intrinsic size. Defaults to none, which keeps the resolution check out of the row.
 * @returns The state object a getVideoState read resolves with.
 */
function answeringState(currentTime: number, size: { height: number; width: number } = { height: 0, width: 0 }): Record<string, unknown> {

  return { currentTime, ended: false, error: false, muted: false, networkState: 1, paused: false, readyState: 2, videoHeight: size.height, videoWidth: size.width,
    volume: 1 };
}

/**
 * Builds a page double that answers every read the moment it is issued with a progressing video whose ready state sits below the fullscreen check's threshold,
 * so each tick issues the state read alone and runs to completion inside its own firing. A row that reads which tick a trigger fires on needs every tick to
 * reach the segment check, which a drive that leaves a read outstanding across a firing does not give it.
 * @param clock - The clock the double stamps its issue times from.
 * @returns The page double.
 */
function makeAnsweringPage(clock: TestClock): ReturnType<typeof makeFakePage> {

  return makeFakePage({

    clock,
    onEvaluate: (call): void => {

      playheadSeconds++;

      call.resolve(answeringState(playheadSeconds));
    }
  });
}

/**
 * Builds the registry entry a row registers under the id its monitor was started with.
 * @param numericStreamId - The id the monitor and registry agree on.
 * @returns The entry.
 */
function makeEntry(numericStreamId: number): StreamRegistryEntry {

  return makeRegistryEntry({ id: numericStreamId });
}

// The registry entry and monitor handle each row builds.
let entry: StreamRegistryEntry;
let handle: Nullable<MonitorHandle>;

const streamInfo = (numericStreamId: number, clock: TestClock, settings: StreamSettings = makeStreamSettings()): MonitorStreamInfo => ({

  channelName: "Two Phase Test",
  numericStreamId,
  serviceName: "two-phase-test",
  settings,
  startMonotonic: clock.monotonic(),
  startTime: clock.now()
});

beforeEach(() => {

  handle = null;
  playheadSeconds = 0;
  syncs = 0;
});

afterEach(() => {

  handle?.dispose();
  unregisterStream(entry.id);
});

describe("monitorPlaybackHealth: a failed replacement throttles the next attempt", () => {

  test("a hung tab is re-attempted once per grace window", async (t) => {

    /* The grace window throttles the hung-tab trigger, the trigger with the sharpest consequence. Evaluate timeouts against a page mid-establishment are
     * ordinary, so a monitor that escalated on them inside the settling window would spend attempts - and eventually terminate the stream - on evidence the
     * window exists to discount.
     */
    const clock = new TestClock();

    entry = makeEntry(9302);
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "hung-grace-1", streamInfo(9302, clock), {

      onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeUnmarkedDeps(clock));

    const episodes = (): number => countMessages(messages, "Tab unresponsive - recovering via");

    // Three unanswered reads take the tab past its timeout streak and fire the first replacement.
    await driveTimeoutStrike(clock, true);
    await driveTimeoutStrike(clock, false);
    await driveTimeoutStrike(clock, false);

    assert.equal(episodes(), 1, "the hung tab was replaced, once");
    assert.equal(replacements, 2, "and the replacement handler was reached twice, the one retry made on a browser that can still start a capture");
    assert.equal(handle.getMetrics().tabReplacementAttempts, 1, "for one logical attempt in the metrics");

    const openedAt = clock.now();
    const attemptsAtFirstEscalation = replacements;

    // A further strike inside the window. The timeout tally keeps climbing, so the trigger condition is satisfied on it too.
    await driveTimeoutStrike(clock, false);

    assert.ok((clock.now() - openedAt) < RECOVERY_GRACE_MS, "the strike landed inside the window, which is what this row is about");
    assert.equal(episodes(), 1, "no second escalation inside the window");
    assert.equal(replacements, attemptsAtFirstEscalation, "and the handler was not reached again");

    // The control: past the window, the same strike escalates.
    await advance(clock, RECOVERY_GRACE_MS);
    await driveTimeoutStrike(clock, false);

    assert.equal(episodes(), 2, "the window closing releases exactly one more escalation");
  });

  test("a hung tab waits for its setup's first segmenter, and the first timeout after the attach replaces it", async (t) => {

    /* The setup's window. The setup installs its capture session on the entry before the native attempt runs and attaches the first segmenter only after it, so
     * the tab can stop answering while the session waits. A replacement then would dispose the session the setup is about to attach to, so the hung-tab trigger
     * holds its replacement, and its warning, until the attach.
     */
    const clock = new TestClock();
    const session = makeCaptureSessionDouble({ lastSampleArrivals: null, segmenter: null });

    entry = { ...makeEntry(9308), identity: { ...makePendingCaptureIdentity(), captureSession: session } };
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "setup-window-1", streamInfo(9308, clock), {

      onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeUnmarkedDeps(clock));

    const episodes = (): number => countMessages(messages, "Tab unresponsive - recovering via");

    // Four unanswered reads take the tab past its timeout streak while the session holds no segmenter.
    await driveTimeoutStrike(clock, true);
    await driveTimeoutStrike(clock, false);
    await driveTimeoutStrike(clock, false);
    await driveTimeoutStrike(clock, false);

    assert.equal(replacements, 0, "no replacement is attempted while the setup's session waits for its segmenter");
    assert.equal(episodes(), 0, "and the hung-tab warning stays quiet");
    assert.equal(handle.getMetrics().tabReplacementAttempts, 0, "with no attempt counted");

    // The setup attaches its first segmenter, a fresh one at index 0, and the tab still does not answer.
    entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ lastSampleArrivals: null,
      segmentIndex: (): number => 0 }) };
    await driveTimeoutStrike(clock, false);

    assert.equal(episodes(), 1, "the first timeout after the attach replaces the tab, once");
    assert.equal(replacements, 2, "the handler reached for that replacement and its one retry");
    assert.equal(handle.getMetrics().tabReplacementAttempts, 1, "for one logical attempt in the metrics");
  });

  test("a failure that marks the browser arms no window, so the hung tab terminates on its next strike", async (t) => {

    /* The condition the window is armed for, absent. A window throttles the next replacement attempt, and on a browser that can start no replacement there is no
     * next attempt to throttle - every trigger reaches its no-replacement arm instead of the handler. Arming one there only holds the arm that terminates, and
     * holding that holds every other recording's re-tune behind this stream, because the relaunch that cures the browser waits on the last stream's end.
     *
     * The row directly above is the negative control: the same drive on an unmarked browser still waits the window out before it escalates again. The one thing
     * that differs here is the mark the replacement itself lands, which is why the deps object is mutable rather than one of the file's frozen ones.
     */
    const clock = new TestClock();

    entry = makeEntry(9303);
    registerStream(entry);

    const messages = captureLogs(t);
    const breadcrumbs: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string) => { breadcrumbs.push(message); });

    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let impairment: Nullable<CaptureImpairment> = null;
    let replacements = 0;

    // The deps every row starts from, with the impairment read made live so the mark the replacement lands is visible to every later read.
    const markableDeps: MonitorDeps = {

      clock,
      getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
      syncWindowVisibility: async (): Promise<void> => { syncs++; }
    };

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "hung-marked-1", streamInfo(9303, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        /* Chrome refusing the capture start mid-attempt is what marks the browser, so the mark lands while this attempt is still settling - before the exhaustion
         * that follows it reads whether another replacement could start.
         */
        impairment = { reason: "Could not start video source", since: clock.now() };

        return null;
      }
    }, markableDeps);

    // Three unanswered reads take the tab past its timeout streak and fire the first replacement.
    await driveTimeoutStrike(clock, true);
    await driveTimeoutStrike(clock, false);
    await driveTimeoutStrike(clock, false);

    assert.equal(countMessages(messages, "Tab unresponsive - recovering via"), 1, "the hung tab was replaced, once");
    assert.equal(replacements, 1, "and the replacement handler was reached once, with no retry on the browser that attempt had just marked");
    assert.equal(countMessages(breadcrumbs, "Tab replacement attempt 1/2 failed and the browser can no longer start captures, so no retry is made."), 1,
      "the declined retry is noted once");
    assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 1, "the attempt was exhausted, on the browser it had just marked");

    const failedAt = clock.now();
    const attemptsAtFailure = replacements;

    // The next strike, at an instant a window would still have been covering had one been armed.
    await driveTimeoutStrike(clock, false);

    assert.ok((clock.now() - failedAt) < RECOVERY_GRACE_MS, "the strike landed inside what would have been the window, which is what this row is about");
    assert.equal(countMessages(messages, "Tab unresponsive and tab replacement is unavailable"), 1, "and the unrecoverable stream terminated on it");
    assert.deepEqual(reasons, ["tab stopped responding"], "through the breaker, exactly once, naming the tab that stopped responding");
    assert.equal(replacements, attemptsAtFailure, "with no further attempt made, because none could start");
  });

  test("a hung tab on a browser that can start no replacement ends inside its setup's window, on the strike that completes its timeout streak", async (t) => {

    /* The setup's window holds back the replacement alone. On a browser that can start no replacement, waiting for the setup's first segmenter cannot recover the
     * stream, and holding it would hold open the relaunch the marked browser needs, so the strike that completes the timeout streak terminates the stream though
     * its session has no segmenter yet. The row that waits for the setup's first segmenter is the control: the same session on an unmarked browser holds every
     * strike quietly until the attach.
     */
    const clock = new TestClock();

    entry = { ...makeEntry(9309), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ lastSampleArrivals: null, segmenter: null }) } };
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "setup-window-marked", streamInfo(9309, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeMarkedDeps(clock));

    // The unanswered reads below take the tab through its timeout streak while the session holds no segmenter.
    await driveTimeoutStrike(clock, true);
    await driveTimeoutStrike(clock, false);
    await driveTimeoutStrike(clock, false);

    assert.deepEqual(reasons, ["tab stopped responding"], "the stream ends through the breaker, exactly once, naming the tab that stopped responding");
    assert.equal(countMessages(messages, "Tab unresponsive and tab replacement is unavailable"), 1, "through the arm that terminates, once");
    assert.equal(replacements, 0, "with no replacement attempted, because none could start");
  });

  test("a mark cleared after the marking attempt's exhaustion lets the next strike replace the tab again", async (t) => {

    /* The other half of the markable row above, built on its rig. A re-check that captures clears the mark in place, and the replacement gate reads the mark on
     * each decision, so the next strike reaches the handler again rather than the no-replacement arm. The exhaustion that marked the browser armed no grace
     * window, so that strike is free to attempt at once. The row above is this one's control: the same strike on a browser still marked terminates the stream,
     * because every no-replacement arm a marked stream reaches terminates it. That strike's replacement fails as the first did, a second counted round on a page
     * still open, so the stream ends under the stuck-round rule, whose reason tells it from the arm that terminates.
     */
    const clock = new TestClock();

    entry = makeEntry(9305);
    registerStream(entry);

    const messages = captureLogs(t);

    t.mock.method(LOG, "debug", () => undefined);

    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let impairment: Nullable<CaptureImpairment> = null;
    let replacements = 0;

    // The deps every row starts from, with the impairment read made live so the mark the replacement lands, and the clear the row makes, reach every later read.
    const markableDeps: MonitorDeps = {

      clock,
      getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
      syncWindowVisibility: async (): Promise<void> => { syncs++; }
    };

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "hung-cleared-1", streamInfo(9305, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        // Chrome refusing the capture start mid-attempt marks the browser, as in the row above.
        impairment = { reason: "Could not start video source", since: clock.now() };

        return null;
      }
    }, markableDeps);

    // Three unanswered reads take the tab past its timeout streak and fire the first replacement, which marks the browser and exhausts.
    await driveTimeoutStrike(clock, true);
    await driveTimeoutStrike(clock, false);
    await driveTimeoutStrike(clock, false);

    assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 1, "precondition: the attempt was exhausted, on the browser it had just marked");

    const attemptsAtFailure = replacements;

    // A re-check captured on the marked browser and cleared the mark, before the next strike.
    impairment = null;

    await driveTimeoutStrike(clock, false);

    assert.equal(replacements, attemptsAtFailure + 1, "the next strike reached the handler again");
    assert.equal(countMessages(messages, "Tab unresponsive and tab replacement is unavailable"), 0, "rather than the arm that terminates");
    assert.deepEqual(reasons, ["tab stayed stuck"], "and its failure, the second counted round, ended the stream as a tab still stuck rather than through that arm");
  });

  /**
   * Drives one evaluate timeout strike against a page that never answers. The first strike of a streak lapses at the evaluate wrapper's full bound; every strike
   * after it lapses at the short confirmation probe the streak arms, which is the cadence a genuinely hung tab produces.
   * @param clock - The clock the row's monitor runs on.
   * @param first - Whether this is the strike that opens the streak.
   */
  async function driveTimeoutStrike(clock: TestClock, first: boolean): Promise<void> {

    await advance(clock, MONITOR_INTERVAL);
    await advance(clock, first ? DEFAULT_EVALUATE_TIMEOUT : UNRESPONSIVE_PROBE_TIMEOUT);
  }
});

describe("monitorPlaybackHealth: the replacement's one retry", () => {

  test("a handler that throws is answered as a failed attempt, named in its debug line, and retried once", async (t) => {

    /* The attempt helper answers a handler's throw the way it answers a null result, so the throw neither escapes the replacement nor costs it its retry on a
     * browser that can still start a capture. The dead relay's fast path is the trigger, because it reaches the replacement on its first tick.
     */
    const clock = new TestClock();
    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9304), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const breadcrumbs: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string, ...args: unknown[]) => { breadcrumbs.push(format(message, ...args)); });

    const fake = makeFakePage({ clock });

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "retry-throw-1", streamInfo(9304, clock), {

      onSourceFailed: (): void => { /* The breaker does not trip on a single failure. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        if(replacements === 1) {

          throw new Error("The stream's registry entry could not be read.");
        }

        return null;
      }
    }, makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(countMessages(breadcrumbs, "Tab replacement attempt 1/2 failed: The stream's registry entry could not be read."), 1,
      "the throw is noted once, naming the attempt it ended");
    assert.equal(replacements, 2, "and the retry was made");
  });

  test("a failed round on a stream whose replacement closes its tab first ends the stream as a failed replacement", async (t) => {

    /* A one-stream service's replacement closes the stream's tab before it tunes, so a round whose attempt and retry each fail leaves the stream nothing to
     * continue on. The stand-in handler closes the page as that replacement does and then fails, and the failed-replacement net ends the stream at the round's
     * end rather than leaving it to a later round.
     */
    const clock = new TestClock();

    entry = makeEntry(9306);
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "close-first-fail", streamInfo(9306, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;
        fake.setClosed(true);

        return null;
      },
      replacementClosesFirst: true
    }, makeUnmarkedDeps(clock));

    // Unanswered reads take the tab past its timeout streak and fire the round, the first lapsing at the evaluate wrapper's bound and the rest at the probe's.
    for(const bound of [ DEFAULT_EVALUATE_TIMEOUT, UNRESPONSIVE_PROBE_TIMEOUT, UNRESPONSIVE_PROBE_TIMEOUT ]) {

      // Sequential by definition: each strike's tick must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);

      // eslint-disable-next-line no-await-in-loop
      await advance(clock, bound);
    }

    assert.equal(replacements, 2, "the hung tab's round made its attempt and its one retry");
    assert.deepEqual(reasons, ["tab replacement failed"], "and the round's failure ended the stream through the net");
    assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 0, "with no line saying the stream continues");
  });

  test("a failed round on a stream whose replacement closes its tab first ends the stream though the tab stays open", async (t) => {

    /* The release disposes the stream's capture before every tune, so a round whose attempt and retry each fail leaves nothing to continue on even when the tab's
     * close lapsed its bound or was refused and the page still reads open. The stand-in handler leaves the page open and fails, and the net ends the stream at the
     * round's end on what the monitor was told of the replacement, never on the page's closed state alone.
     */
    const clock = new TestClock();

    entry = makeEntry(9307);
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "close-first-open", streamInfo(9307, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      },
      replacementClosesFirst: true
    }, makeUnmarkedDeps(clock));

    // Unanswered reads take the tab past its timeout streak and fire the round, the first lapsing at the evaluate wrapper's bound and the rest at the probe's.
    for(const bound of [ DEFAULT_EVALUATE_TIMEOUT, UNRESPONSIVE_PROBE_TIMEOUT, UNRESPONSIVE_PROBE_TIMEOUT ]) {

      // Sequential by definition: each strike's tick must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);

      // eslint-disable-next-line no-await-in-loop
      await advance(clock, bound);
    }

    assert.equal(fake.page.isClosed(), false, "precondition: the stream's page still reads open");
    assert.equal(replacements, 2, "the hung tab's round made its attempt and its one retry");
    assert.deepEqual(reasons, ["tab replacement failed"], "and the round's failure ended the stream through the net");
    assert.equal(countMessages(messages, "Tab replacement failed and the original page is no longer available"), 1, "under the net's one error line");
    assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 0, "with no line saying the stream continues");
  });
});

describe("monitorPlaybackHealth: a dead pipeline on a browser that can start no replacement", () => {

  // The line the stall arm's terminate emits, which is what every staleness row here counts.
  const TERMINATION_LINE = "Capture pipeline stalled and tab replacement is unavailable";

  // The line an ended recording earns in place of the staleness line.
  const ENDED_LINE = "The tab's recording ended while the stream still held it";

  // The line a tab closed ahead of its recording's end earns, in place of the ended line.
  const CLOSED_LINE = "The tab closed while the stream still held it";

  // The line the dead-recording check's terminate emits, which is what every dead-recording row that terminates counts.
  const ENDED_TERMINATION_LINE = "The tab's recording ended and tab replacement is unavailable";

  // The line the dead-recording check's terminate emits for a tab closed ahead of its recording's end, in place of the ended termination line.
  const CLOSED_TERMINATION_LINE = "The tab closed and tab replacement is unavailable";

  // The line the circuit breaker's trip emits.
  const BREAKER_LINE = "Recovery failed after";

  // The index a stalled capture's segmenter reads throughout: past its first segment and not moved since, which the staleness trigger reads as stalled once its
  // timeout passes.
  const stalledIndex = (): number => 1;

  /**
   * Builds the index reader of a capture that stands at one until the row's first swap and cuts a segment every monitor interval from the first instant after it,
   * so every capture a swap brings in has delivered a segment by the next tick and keeps delivering through its window.
   * @param clock - The clock the row's monitor runs on.
   * @param swaps - The instants of the row's swaps, which its handler appends to.
   * @returns The index reader.
   */
  function makeDeliveringIndex(clock: TestClock, swaps: readonly number[]): () => number {

    return (): number => {

      const firstSwap = swaps[0];

      return ((firstSwap === undefined) || (clock.now() <= firstSwap)) ? 1 : (2 + Math.floor((clock.now() - firstSwap) / MONITOR_INTERVAL));
    };
  }

  /**
   * Builds the index reader of the frozen capture a stalled pipeline or an ended recording leaves behind, recording each tick on which the monitor read its
   * segment index, so a row can tell the tick a trigger fired on from the ticks the segment check ran on.
   * @param currentTick - Reads the tick the row is driving.
   * @param index - The index the capture reads throughout. Defaults to one, a capture past its first segment.
   * @returns The index reader and the ticks it was read on, in order.
   */
  function makeCheckedIndex(currentTick: () => number, index = 1): { checkTicks: () => number[]; segmentIndex: () => number } {

    const checkTicks: number[] = [];

    const segmentIndex = (): number => {

      if(checkTicks.at(-1) !== currentTick()) {

        checkTicks.push(currentTick());
      }

      return index;
    };

    return { checkTicks: (): number[] => checkTicks, segmentIndex };
  }

  /**
   * Registers the row's entry carrying the capture session double the row states, which is what the monitor reads every segment fact, the recording's end
   * and each track's last arrival through.
   * @param numericStreamId - The id the monitor and registry agree on.
   * @param session - What the row states of the session: the clock its sound arrives on, its segmenter, its recording's end and its track arrivals.
   */
  function registerCapturing(numericStreamId: number, session: CaptureSessionDoubleOptions): void {

    entry = { ...makeEntry(numericStreamId), identity: { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble(session) } };
    registerStream(entry);
  }

  test("the staleness trigger terminates the stream on the tick it fires", async (t) => {

    /* The arm read as counts on one tick. A capture that died on a browser which can start no replacement has nothing left that would revive it: every rung of
     * the in-page ladder spends an attempt and part of the breaker's window on a stream it cannot save, and holds the relaunch that would cure the browser behind
     * a stream still sitting in the registry. A frozen segment index leaves the video element looking perfectly healthy - the playhead advances and nothing
     * errors - so only the segment facts say the capture is gone. The row demands the termination land on the trigger's first firing - one error line, the
     * breaker reached once, no replacement attempted, and no ladder announcement at all. The row below is the control: the same double and the same drive on an
     * unmarked browser reach the replacement handler instead.
     */
    const clock = new TestClock();

    registerCapturing(9321, { clock, segmentIndex: stalledIndex });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "stale-marked-1", streamInfo(9321, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeMarkedDeps(clock));

    // Drive one tick at a time until the stream terminates, so nothing but the trigger's own firing decides which tick the assertions read.
    const terminations = (): number => countMessages(messages, TERMINATION_LINE);

    for(let tick = 0; (tick < 80) && (terminations() === 0); tick++) {

      // Sequential by definition: the staleness clock advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(terminations(), 1, "the unrecoverable stream was terminated, once");
    assert.equal(countMessages(messages, "No new segments produced"), 1, "on the trigger's first firing rather than a later one");
    assert.deepEqual(reasons, ["capture stalled"], "through the breaker, exactly once, naming the stalled capture");
    assert.equal(replacements, 0, "with no replacement attempted, because none could start");
    assert.equal(countMessages(messages, "Playback"), 0, "and with no rung of the in-page ladder announced");

    const evaluationsAtTermination = fake.evaluations.length;

    // The positive control on the termination itself: a monitor that logged and broke without stopping would keep reading the page on every later tick.
    await driveHealthyTicks(clock, fake, 5);

    assert.equal(fake.evaluations.length, evaluationsAtTermination, "and the monitor stopped, so no later tick read the page");
  });

  test("the staleness trigger reaches the replacement handler on a browser that can still start one", async (t) => {

    /* The control for the row above, and the one that keeps it meaningful. The double and the drive are identical and the mark is the only difference, so a row
     * that terminated here would be saying the double never reached the trigger at all rather than that the mark is what decides the outcome.
     */
    const clock = new TestClock();

    registerCapturing(9322, { clock, segmentIndex: stalledIndex });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;
    let breaks = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "stale-able-1", streamInfo(9322, clock), {

      onSourceFailed: (): void => { breaks++; },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeUnmarkedDeps(clock));

    for(let tick = 0; (tick < 80) && (replacements === 0); tick++) {

      // Sequential by definition: the staleness clock advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(countMessages(messages, "No new segments produced"), 1, "the trigger fired, once");
    assert.ok(replacements > 0, "and reached the replacement handler");
    assert.equal(countMessages(messages, TERMINATION_LINE), 0, "with no termination, because a replacement could still start");
    assert.equal(breaks, 0, "so the breaker was never reached");
  });

  test("a stalled pipeline read inside the recovery grace fires nothing until the window closes, and is answered on the first segment check after it", async (t) => {

    /* The staleness branch's own grace term, read through the timeout it waits out. A replacement that succeeds resets the staleness tracker as it opens the
     * window, so the timeout can never elapse inside a window a success armed, and the drive is the frozen segmenter of the rows above with a handler that
     * refuses every replacement instead. The timeout elapses and fires the staleness line, the exhausted replacement arms the window and leaves the tracker
     * where the timeout found it, and the trigger then stays satisfied on every tick of the window. The staleness line held at one inside the window is the
     * proof, the segmenter's reads show the check ran on every one of those ticks, and the line firing again on the first segment check after the window is the
     * control that shows the trigger stayed live throughout. The replacement attempts held inside the window are a confirmation only, because the
     * replacement's own grace check defers any attempt there whatever this branch does.
     */
    const clock = new TestClock();

    let tick = 0;

    const stalled = makeCheckedIndex(() => tick);

    registerCapturing(9328, { clock, segmentIndex: stalled.segmentIndex });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "stale-grace-1", streamInfo(9328, clock), {

      onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeUnmarkedDeps(clock));

    const staleLines = (): number => countMessages(messages, "No new segments produced");

    while((tick < 80) && (staleLines() === 0)) {

      tick++;

      // Sequential by definition: the staleness clock advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(staleLines(), 1, "the staleness line fired, once");
    assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 1, "and its replacement was exhausted, which armed the window");

    const firedAt = tick;
    const openedAt = clock.now();
    const attemptsAtFiring = replacements;
    const readsAtFiring = stalled.checkTicks().length;

    // Every tick whose instant falls inside the window the exhausted replacement armed.
    while((clock.now() + MONITOR_INTERVAL) < (openedAt + RECOVERY_GRACE_MS)) {

      tick++;

      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(stalled.checkTicks().length - readsAtFiring, tick - firedAt, "the segment check read the stalled segmenter on every tick inside the window");
    assert.equal(staleLines(), 1, "the window held the staleness line at one across those ticks");
    assert.equal(replacements, attemptsAtFiring, "and no replacement was attempted inside it, a confirmation the replacement's own grace check holds");

    // Past the window, where the timeout that still holds is free to fire the line again.
    while((tick < 80) && (staleLines() === 1)) {

      tick++;

      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(staleLines(), 2, "the window closing released the staleness line once more");
    assert.equal(tick, firedAt + (RECOVERY_GRACE_MS / MONITOR_INTERVAL), "on the first firing's tick plus the window in ticks, the first segment check after it");
    assert.ok(replacements > attemptsAtFiring, "which reached the replacement handler again");
  });

  test("an ended recording reaches the dead-recording check at the head of the next tick and terminates the stream when no replacement can start", async (t) => {

    /* The dead-recording check at the head of the tick, reached through the recording's own end. A session that reads ended has lost the socket its recording
     * arrived on, so nothing will ever feed the segmenter again and there is no timeout to wait out. The frozen segmenter is the staleness row's own, so the
     * check is told apart from the staleness trigger by its line, by the tick it fires on, ahead of any segment check, and by the outcome landing well inside
     * the staleness bound.
     */
    const clock = new TestClock();

    let tick = 0;
    let firedAt = 0;

    const ended = makeCheckedIndex(() => tick);

    registerCapturing(9325, { clock, ended: true, segmentIndex: ended.segmentIndex });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-marked-1", streamInfo(9325, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeMarkedDeps(clock));

    const terminations = (): number => countMessages(messages, ENDED_TERMINATION_LINE);

    while((tick < 80) && (terminations() === 0)) {

      tick++;

      // Sequential by definition: the trigger's own state advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);

      firedAt ||= (countMessages(messages, ENDED_LINE) > 0) ? tick : 0;
    }

    assert.equal(terminations(), 1, "the stream whose recording ended was terminated, once");
    assert.equal(countMessages(messages, ENDED_LINE), 1, "under the ended recording's own line");
    assert.equal(countMessages(messages, "No new segments produced"), 0, "rather than the staleness line");
    assert.equal(firedAt, 1, "the line fired on the monitor's next tick");
    assert.deepEqual(ended.checkTicks(), [], "ahead of any segment check, at the head of the tick");
    assert.ok((tick * MONITOR_INTERVAL) < SEGMENT_STALENESS_TIMEOUT_MS, "and the stream ended well inside the staleness bound, so the end itself is what fired");
    assert.deepEqual(reasons, ["recording ended"], "through the breaker, exactly once, naming the ended recording");
    assert.equal(replacements, 0, "with no replacement attempted, because none could start");
  });

  test("an ended recording reaches the replacement handler on the next tick on a browser that can still start one", async (t) => {

    /* The control for the row above: the same session and drive on an unmarked browser, so the mark is the only thing that decides between replacing the tab and
     * terminating the stream. The segment checks are read as the handler is first called, because the round's own end reads the segmenter's index after the
     * handler returns, which is no segment check.
     */
    const clock = new TestClock();

    let tick = 0;

    const ended = makeCheckedIndex(() => tick);

    registerCapturing(9326, { clock, ended: true, segmentIndex: ended.segmentIndex });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let checksAtHandler: Nullable<number[]> = null;
    let replacements = 0;
    let breaks = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-able-1", streamInfo(9326, clock), {

      onSourceFailed: (): void => { breaks++; },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;
        checksAtHandler ??= [...ended.checkTicks()];

        return null;
      }
    }, makeUnmarkedDeps(clock));

    while((tick < 80) && (replacements === 0)) {

      tick++;

      // Sequential by definition: the trigger's own state advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(countMessages(messages, ENDED_LINE), 1, "the ended recording's line fired, once");
    assert.ok(replacements > 0, "and reached the replacement handler");
    assert.equal(tick, 1, "on the monitor's next tick");
    assert.deepEqual(checksAtHandler, [], "ahead of any segment check, at the head of the tick");
    assert.equal(countMessages(messages, ENDED_TERMINATION_LINE), 0, "with no termination, because a replacement could still start");
    assert.equal(breaks, 0, "so the breaker was never reached");
  });

  test("an ended recording read inside the recovery grace fires nothing until the window closes, and is answered on the first tick after it", async (t) => {

    /* The dead-recording check's own grace term, read through the ended recording. A replacement arms the recovery grace, and a session that still reads ended
     * inside that window satisfies the check on every tick of it, so a check that did not read the window would warn and ask for a replacement on each one. The
     * handler returns the stream's own page and leaves the entry's identity in place, so the registered session stays ended across the replacement: that is the
     * drive that keeps the trigger satisfied through the window, not a claim about production, where the handler's swap installs a fresh session. The ended line
     * held at one inside the window is the proof, the segmenter's reads show the check fell through to the segment check on every one of those ticks, and the
     * line firing again on the first tick after the window is the control that shows the trigger stayed live throughout. The replacement count held at one
     * inside the window is a confirmation only, because the replacement's own grace check defers any attempt there whatever this check does.
     */
    const clock = new TestClock();

    let tick = 0;

    const ended = makeCheckedIndex(() => tick);

    registerCapturing(9327, { clock, ended: true, segmentIndex: ended.segmentIndex });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-grace-1", streamInfo(9327, clock), {

      onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return { context: fake.page, page: fake.page };
      }
    }, makeUnmarkedDeps(clock));

    const endedLines = (): number => countMessages(messages, ENDED_LINE);

    while((tick < 80) && (endedLines() === 0)) {

      tick++;

      // Sequential by definition: the trigger's own state advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(endedLines(), 1, "the ended recording's line fired, once");
    assert.equal(replacements, 1, "and its replacement succeeded, which armed the window");

    const firedAt = tick;
    const openedAt = clock.now();
    const readsAtFiring = ended.checkTicks().length;

    // Every tick whose instant falls inside the window the replacement armed.
    while((clock.now() + MONITOR_INTERVAL) < (openedAt + RECOVERY_GRACE_MS)) {

      tick++;

      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(ended.checkTicks().length - readsAtFiring, tick - firedAt, "the segment check read the ended session on every tick inside the window");
    assert.equal(endedLines(), 1, "and the window held the ended line at one across those ticks");
    assert.equal(replacements, 1, "the replacement count held at one as well, a confirmation the replacement's own grace check holds");

    // Past the window, where the session that still reads ended is free to fire the line again.
    while((tick < 80) && (endedLines() === 1)) {

      tick++;

      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, fake, 1);
    }

    assert.equal(endedLines(), 2, "the window closing released the ended line once more");
    assert.equal(tick, firedAt + (RECOVERY_GRACE_MS / MONITOR_INTERVAL), "on the first firing's tick plus the window in ticks, the first tick after it");
    assert.equal(replacements, 2, "which reached the replacement handler again");
  });

  test("a tick that resumed after the monitor stopped neither terminates nor replaces, even with the pipeline judged dead", async (t) => {

    /* The recovery action's entry stop check, read through the resumption it exists for. A tick issues its health read, the monitor is disposed while that read
     * is outstanding, and the read then resolves - so the rest of the tick body runs against a stream that has already ended. Without the check, the resumption
     * reaches the stalled-pipeline arm and, on a browser that can start no replacement, terminates a stream that is already gone and spends a breaker trip on it.
     *
     * The row calibrates rather than encoding the trigger's count. A control monitor built from the same double and driven the same way records which tick the
     * trigger fires on; the subject then stops one tick short and parks that tick at its health read. Encoding the number here would make the row a hostage of
     * the staleness timeout rather than a statement about the stop check.
     */
    const clock = new TestClock();

    const messages = captureLogs(t);

    // The control, run only to learn which tick the trigger fires on. Same double, same deps, same one-tick-at-a-time drive as the rows above.
    registerCapturing(9323, { clock, segmentIndex: stalledIndex });

    const controlEntryId = entry.id;
    const controlPage = makeFakePage({ clock });
    const controlHandle = monitorPlaybackHealth(controlPage.page, controlPage.page, makeProfile(), "https://two-phase.test/watch", "resumed-control-1",
      streamInfo(9323, clock), {

        onSourceFailed: (): void => { /* The control counts ticks and nothing else. */ },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeMarkedDeps(clock));

    const terminations = (): number => countMessages(messages, TERMINATION_LINE);

    let ticksToTrigger = 0;

    for(; (ticksToTrigger < 80) && (terminations() === 0); ticksToTrigger++) {

      // Sequential by definition: the trigger's own state advances one tick at a time.
      // eslint-disable-next-line no-await-in-loop
      await driveHealthyTicks(clock, controlPage, 1);
    }

    controlHandle.dispose();
    unregisterStream(controlEntryId);

    assert.equal(terminations(), 1, "the control reached the termination, so the count it recorded is the trigger's own");

    // The subject: the same drive stopped one tick short, so the trigger fires on a tick whose health read is still outstanding when the monitor is disposed.
    registerCapturing(9324, { clock, segmentIndex: stalledIndex });

    const fake = makeFakePage({ clock });

    let replacements = 0;
    let breaks = 0;

    const subjectHandle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "resumed-subject-1", streamInfo(9324, clock), {

      onSourceFailed: (): void => { breaks++; },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeMarkedDeps(clock));

    handle = subjectHandle;

    const sliceStart = messages.length;

    await driveHealthyTicks(clock, fake, ticksToTrigger - 1);

    // The trigger tick fires and parks at its health read, the monitor stops while that read is outstanding, and only then does the read resolve.
    await advance(clock, MONITOR_INTERVAL);

    subjectHandle.dispose();
    playheadSeconds++;

    /* Answer every outstanding read in turn. The resumed tick issues further reads once the health read settles - the fullscreen verification among them - so a
     * single pass would leave the body parked short of the decision site and the row would pass without ever reaching what it is about.
     */
    for(let pass = 0; pass < 4; pass++) {

      for(const pending of fake.evaluations) {

        pending.resolve({ currentTime: playheadSeconds, ended: false, error: false, muted: false, networkState: 2, paused: false, readyState: 3, videoHeight: 0,
          videoWidth: 0, volume: 1 });
      }

      // Sequential by definition: each pass answers what the previous one released.
      // eslint-disable-next-line no-await-in-loop
      await settle();
    }

    const subjectMessages = messages.slice(sliceStart);

    assert.equal(countMessages(subjectMessages, "No new segments produced"), 1, "the resumption ran the segment check, so the tick did reach the decision site");
    assert.equal(countMessages(subjectMessages, TERMINATION_LINE), 0, "and terminated nothing, because the stream it would terminate has already ended");
    assert.equal(breaks, 0, "so the breaker was never reached");
    assert.equal(replacements, 0, "and no replacement was attempted");
  });

  describe("the dead-recording check at the head of the tick", () => {

    test("an ended recording with no attached segmenter does not fire the check", async (t) => {

      /* A session whose segmenter has not attached yet belongs to a setup still in flight, which terminates a stream whose recording ended before the attach,
       * and a replacement started from here would meet that setup's own attach on a session the swap disposed. So the check holds off however long the session
       * reads ended. The browser can still start a replacement, so a check that ignored the attachment would reach the handler on the first tick.
       */
      const clock = new TestClock();

      registerCapturing(9341, { clock, ended: true, segmenter: null });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);

      let replacements = 0;
      let breaks = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-unattached-1", streamInfo(9341, clock), {

        onSourceFailed: (): void => { breaks++; },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL * 5);

      assert.equal(countMessages(messages, ENDED_LINE), 0, "the ended line never fired");
      assert.equal(replacements, 0, "no replacement was attempted");
      assert.equal(breaks, 0, "and the breaker was never reached");
      assert.equal(fake.evaluations.length, 5, "while the monitor read the page on every tick");
    });

    test("an ended recording on a closed page reaches the replacement handler", async (t) => {

      /* A closed tab and an ended recording are one death, and the check answers it ahead of the closed-page return, which a registered capture stream's closed
       * page would otherwise end the tick on. The replacement succeeds onto a fresh tab, so the net for a failed replacement on a closed page has no part in the
       * outcome.
       */
      const clock = new TestClock();

      registerCapturing(9342, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });

      let replacements = 0;
      let breaks = 0;

      fake.setClosed(true);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-closed-1", streamInfo(9342, clock), {

        onSourceFailed: (): void => { breaks++; },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return { context: fresh.page, page: fresh.page };
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, ENDED_LINE), 1, "the ended recording's line fired on the first tick");
      assert.equal(replacements, 1, "and reached the replacement handler");
      assert.equal(breaks, 0, "with no termination");
    });

    test("a closed page under a live attached stream whose session has not yet read ended reaches the replacement handler on the next tick", async (t) => {

      /* The page closes on the DevTools connection and the recording's socket closes on its own, so a tick can read the tab gone before the session reads ended.
       * The check reads the closed page beside the flag, so that tick is answered rather than left to wait on a socket close it cannot see coming.
       */
      const clock = new TestClock();

      registerCapturing(9343, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });

      let replacements = 0;
      let breaks = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "closed-live-1", streamInfo(9343, clock), {

        onSourceFailed: (): void => { breaks++; },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return { context: fresh.page, page: fresh.page };
        }
      }, makeUnmarkedDeps(clock));

      fake.setClosed(true);

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, CLOSED_LINE), 1, "the closed tab's line fired on the next tick");
      assert.equal(countMessages(messages, ENDED_LINE), 0, "rather than the ended line, the session still reading live");
      assert.equal(replacements, 1, "and reached the replacement handler");
      assert.equal(breaks, 0, "with no termination");
    });

    test("a closed page under a live attached stream terminates the stream on a browser that can start no replacement, naming the closed tab", async (t) => {

      /* The row above on a marked browser, the mark the only difference, so the closed tab meets the arm that terminates rather than the handler. The session
       * still reads live, so the termination's line names the tab that closed rather than an ended recording, and so does the reason it hands the stream's end.
       */
      const clock = new TestClock();

      registerCapturing(9351, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const reasons: string[] = [];

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "closed-marked-1", streamInfo(9351, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeMarkedDeps(clock));

      fake.setClosed(true);

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, CLOSED_LINE), 1, "the closed tab's line fired on the next tick");
      assert.equal(countMessages(messages, CLOSED_TERMINATION_LINE), 1, "and the stream was terminated under the closed tab's own line");
      assert.equal(countMessages(messages, ENDED_TERMINATION_LINE), 0, "rather than the ended recording's");
      assert.deepEqual(reasons, ["tab closed"], "through the breaker, exactly once, naming the closed tab");
      assert.equal(replacements, 0, "with no replacement attempted, because none could start");
    });

    test("a closed page's replacement reports the closed tab as the stream's last issue", async (t) => {

      /* The replacement's context is the issue the stream's status carries to the status page, so a tab closed ahead of its recording's end reports a closed
       * tab rather than an ended recording.
       */
      const clock = new TestClock();

      registerCapturing(9365, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      const collector = collectStreamStatuses(9365, createInitialStreamStatus({ channelName: null, numericStreamId: 9365, serviceName: "two-phase-test",
        startTime: clock.now(), url: "https://two-phase.test/watch" }));
      const { statuses } = collector;

      try {

        const fake = makeFakePage({ clock });
        const fresh = makeFakePage({ clock });

        handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "closed-live-issue", streamInfo(9365, clock), {

          onSourceFailed: (): void => { /* The breaker is not reached on this arm. */ },
          onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => ({ context: fresh.page, page: fresh.page })
        }, makeUnmarkedDeps(clock));

        fake.setClosed(true);

        await advance(clock, MONITOR_INTERVAL * 2);
      } finally {

        collector[Symbol.dispose]();
      }

      assert.equal(statuses.at(-1)?.lastIssueType, "tab closed", "the stream's latest status names the closed tab as its last issue");
    });

    test("a closed page read inside the recovery grace keeps the monitor ticking and is answered on the first tick after the window", async (t) => {

      /* The check falls through inside the recovery grace, so a tab that closes in that window reaches the closed-page return, which keeps a registered capture
       * stream's monitor ticking rather than stopping it with the entry still registered, a stream no tick would ever answer. The first death is an ended
       * recording on the stream's own page, whose replacement swaps a live session onto a fresh tab and arms the window; the row closes that tab inside it.
       */
      const clock = new TestClock();

      let tick = 0;

      registerCapturing(9344, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "closed-grace-1", streamInfo(9344, clock), {

        onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          // Stands in for the real handler's swap: a live session with its segmenter attached, on a fresh tab.
          entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: stalledIndex }) };

          return { context: fresh.page, page: fresh.page };
        }
      }, makeUnmarkedDeps(clock));

      tick++;
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, ENDED_LINE), 1, "precondition: the ended recording was answered on the first tick");
      assert.equal(replacements, 1, "by a replacement that armed the window");

      const openedAt = clock.now();
      const replacedAt = tick;

      fresh.setClosed(true);

      // Every tick whose instant falls inside the window the replacement armed.
      while((clock.now() + MONITOR_INTERVAL) < (openedAt + RECOVERY_GRACE_MS)) {

        tick++;

        // Sequential by definition: the window is read one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.ok(tick > replacedAt, "precondition: ticks landed inside the window");
      assert.equal(countMessages(messages, CLOSED_LINE), 0, "the closed tab fired nothing inside the window");
      assert.equal(replacements, 1, "and no replacement was attempted there");

      tick++;
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, CLOSED_LINE), 1, "the monitor was still ticking, and answered the closed tab once the window closed");
      assert.equal(tick, replacedAt + (RECOVERY_GRACE_MS / MONITOR_INTERVAL), "on the replacement's tick plus the window in ticks, the first tick after it");
      assert.equal(replacements, 2, "through the replacement handler");
    });

    test("a closed page on a stream no longer registered stops the monitor with no termination", async (t) => {

      // The case the closed-page return exists for: a termination or a browser disconnect already removed the stream, so there is nothing left to answer and the
      // monitor stops on the tick that reads the page closed.
      const clock = new TestClock();

      entry = makeEntry(9345);

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });

      let closedReads = 0;
      let replacements = 0;
      let breaks = 0;

      t.mock.method(fake.page, "isClosed", (): boolean => {

        closedReads++;

        return true;
      });

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "closed-gone-1", streamInfo(9345, clock), {

        onSourceFailed: (): void => { breaks++; },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      const readsAtStop = closedReads;

      assert.ok(readsAtStop > 0, "precondition: the tick read the closed page");

      await advance(clock, MONITOR_INTERVAL * 5);

      assert.equal(closedReads, readsAtStop, "the monitor stopped on that tick, so no later tick read the page");
      assert.equal(breaks, 0, "with no termination");
      assert.equal(replacements, 0, "and no replacement");
      assert.equal(countMessages(messages, CLOSED_LINE), 0, "and no dead-recording line");
    });

    test("a detached-frame error thrown by the tick's read on a registered capture stream whose page is open leaves the monitor ticking", async (t) => {

      /* The session-closed patterns the tick's catch reads also match a detached frame, which can fail a read while the page itself stays open. The catch stops the
       * monitor only for a stream the registry no longer holds as a capture stream, so a registered one keeps ticking and its next tick reads the page again.
       */
      const clock = new TestClock();

      registerCapturing(9346, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });

      let replacements = 0;
      let breaks = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "detached-open-1", streamInfo(9346, clock), {

        onSourceFailed: (): void => { breaks++; },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeUnmarkedDeps(clock));

      // How many reads the monitor has issued, read live on each call.
      const reads = (): number => fake.evaluations.length;

      // The first tick's state read reports a muted video, so the tick restores the volume, and that read fails on a detached frame.
      await advance(clock, MONITOR_INTERVAL);

      playheadSeconds++;
      fake.evaluations[0]?.resolve({ currentTime: playheadSeconds, ended: false, error: false, muted: true, networkState: 2, paused: false, readyState: 3,
        videoHeight: 0, videoWidth: 0, volume: 1 });
      await settle();

      assert.equal(reads(), 2, "precondition: the muted state sent the tick to restore the volume");

      fake.evaluations[1]?.reject(new Error("Protocol error (Runtime.callFunctionOn): Attempted to use detached Frame 'F1'."));
      await settle();

      const readsAtError = reads();

      await driveHealthyTicks(clock, fake, 2);

      assert.ok(reads() > readsAtError, "the monitor kept ticking and read the page again");
      assert.equal(countMessages(messages, "Monitor check failed"), 0, "the detached frame was not taken for an ordinary failure");
      assert.equal(breaks, 0, "with no termination");
      assert.equal(replacements, 0, "and no replacement");
    });

    test("an ended recording on a static-capture profile reaches the breaker when no replacement can start", async (t) => {

      /* A static capture's tick returns before every video check, the segment check among them, so a dead recording there is answered only by a check that sits
       * ahead of that return. The browser can start no replacement, so the answer is the termination through the breaker.
       */
      const clock = new TestClock();

      registerCapturing(9349, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });

      let replacements = 0;
      let breaks = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile({ staticCapture: true }), "https://two-phase.test/watch", "ended-static-1",
        streamInfo(9349, clock), {

          onSourceFailed: (): void => { breaks++; },
          onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

            replacements++;

            return null;
          }
        }, makeMarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, ENDED_LINE), 1, "the ended recording's line fired on the first tick");
      assert.equal(countMessages(messages, ENDED_TERMINATION_LINE), 1, "and the stream was terminated, once");
      assert.equal(breaks, 1, "through the breaker");
      assert.equal(replacements, 0, "with no replacement attempted, because none could start");
      assert.equal(fake.evaluations.length, 0, "and with no video read, a static capture having none");
    });

    test("a recording that dies again after each swap, the threshold's count of times inside the window, ends through the breaker", async (t) => {

      /* The bound on a fault that recurs on every fresh capture. Each death is counted through the circuit breaker before the ladder acts, and a replacement's
       * success leaves the count standing, so the deaths accumulate across the swaps and the threshold's last one trips the breaker instead of starting another
       * replacement. The handler returns the stream's own page and leaves the session in place, and each swap's capture keeps delivering until its window holds,
       * so each replacement recovers, and the recording dies again only then, so only the deaths count.
       */
      const clock = new TestClock();
      const threshold = CONFIG.recovery.circuitBreakerThreshold;
      const startedAt = clock.now();
      const swaps: number[] = [];

      registerCapturing(9350, { clock, ended: (): boolean => (handle?.getMetrics().tabReplacementSuccesses ?? 0) === swaps.length,
        segmentIndex: makeDeliveringIndex(clock, swaps) });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-recurring-1", streamInfo(9350, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;
          swaps.push(clock.now());

          return { context: fake.page, page: fake.page };
        }
      }, makeUnmarkedDeps(clock));

      for(let tick = 0; (tick < 200) && (reasons.length === 0); tick++) {

        // Sequential by definition: the deaths accumulate one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.deepEqual(reasons, ["recovery kept failing"], "the recurring death ended through the breaker, once, naming the failures that tripped it");
      assert.equal(countMessages(messages, BREAKER_LINE), 1, "under the breaker's own trip line");
      assert.equal(countMessages(messages, ENDED_LINE), threshold, "on the threshold's count of deaths");
      assert.equal(replacements, threshold - 1, "every death before the last answered by a replacement, and the last by none");
      assert.ok((clock.now() - startedAt) < CONFIG.recovery.circuitBreakerWindow, "all inside the breaker's window");
    });

    /**
     * Drives a recording that dies again after each swap on a capture whose index never moves, so no swap's capture delivers, until the stream ends. The row's
     * entry and monitor are left in the suite's slots, for the row or the suite's teardown to release.
     * @param numericStreamId - The id the monitor and registry agree on.
     * @param messages - The row's captured lines, which this drive's deaths are counted from.
     * @returns The deaths this drive announced, the reasons the stream ended with, and the swaps its handler made.
     */
    async function driveUndeliveredDeaths(numericStreamId: number, messages: string[]): Promise<{ deaths: number; reasons: string[]; replacements: number }> {

      const clock = new TestClock();
      const before = countMessages(messages, ENDED_LINE);

      registerCapturing(numericStreamId, { clock, ended: true, segmentIndex: stalledIndex });

      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "ended-recurring-" + String(numericStreamId),
        streamInfo(numericStreamId, clock), {

          onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
          onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

            replacements++;

            return { context: fake.page, page: fake.page };
          }
        }, makeUnmarkedDeps(clock));

      for(let tick = 0; (tick < 200) && (reasons.length === 0); tick++) {

        // Sequential by definition: the deaths accumulate one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      return { deaths: countMessages(messages, ENDED_LINE) - before, reasons, replacements };
    }

    test("a recording that dies after each swap before its capture delivers ends at its second undelivered round as a stuck tab", async (t) => {

      /* The same recurring death on a capture whose index never moves, so no swap's capture delivers. The first death counts through the breaker, and each death
       * after a swap is that swap's failed round, counted once through the breaker and as a stuck round, so the second undelivered round ends the stream as a
       * stuck tab on the third death, well before the deaths would reach the breaker's threshold. A threshold at a death's number trips the breaker at that death
       * and at none before it, which reads the count each death leaves: one more than the death before it.
       */
      const messages = captureLogs(t);
      const threshold = CONFIG.recovery.circuitBreakerThreshold;

      try {

        for(const death of [ 1, 2, 3 ]) {

          CONFIG.recovery.circuitBreakerThreshold = death;

          // Sequential by definition: each drive reads the threshold the row set for it.
          // eslint-disable-next-line no-await-in-loop
          const counted = await driveUndeliveredDeaths(9351 + death, messages);

          handle?.dispose();
          unregisterStream(entry.id);

          assert.deepEqual(counted, { deaths: death, reasons: ["recovery kept failing"], replacements: death - 1 },
            "a threshold of " + String(death) + " trips the breaker at death " + String(death) + ", so that death leaves the count at " + String(death));
        }
      } finally {

        CONFIG.recovery.circuitBreakerThreshold = threshold;
      }

      const before = countMessages(messages, BREAKER_LINE);
      const counted = await driveUndeliveredDeaths(9351, messages);

      assert.deepEqual(counted.reasons, ["tab stayed stuck"], "the second undelivered round ended the stream as a stuck tab");
      assert.equal(counted.deaths, 3, "on the third death");
      assert.equal(counted.replacements, 2, "after two swaps, neither of whose captures delivered");
      assert.equal(countMessages(messages, BREAKER_LINE) - before, 0, "ahead of the breaker's threshold");
    });
  });

  describe("a renderer crash on the stream's page", () => {

    // The line the crash's terminate emits, in place of the ended and closed termination lines.
    const CRASHED_TERMINATION_LINE = "The tab's renderer crashed and tab replacement is unavailable (%s) - giving up on this source.";

    // The debug line a refused close leaves, read with its category.
    const REFUSED_CLOSE_LINE = "recovery:tab Could not close the page whose renderer crashed";

    // The debug line a tick writes as it re-searches for a video after a read found its context gone, read with its category.
    const SEARCH_LINE = "recovery:context Re-searching for video after context invalidation.";

    // What a read blocked on the page rejects with as the page's session closes.
    const TARGET_CLOSED = "Protocol error (Runtime.callFunctionOn): Target closed.";

    // Raises the event Puppeteer raises for a renderer crash on the page.
    const crash = (fake: ReturnType<typeof makeFakePage>): void => { fake.emit("error", new Error("Page crashed!")); };

    /**
     * Adds to a page double the close a crash's answer calls, counted, because the double has none. A close the double accepts rejects every read still outstanding, as
     * the page's session closing does, and the page reads closed as the close resolves. A refused close rejects and leaves the page open and its reads outstanding.
     * @param fake - The page double.
     * @param options - How the close behaves.
     * @param options.held - What an accepted close waits on after it rejects the reads, which keeps the page reading open until it settles. Defaults to no wait.
     * @param options.refused - Whether the close rejects. Defaults to a close the double accepts.
     * @returns Reads the count of closes asked for.
     */
    function addCountedClose(fake: ReturnType<typeof makeFakePage>, options: { held?: Promise<void>; refused?: boolean } = {}): () => number {

      let closes = 0;

      Object.assign(fake.page, { close: async (): Promise<void> => {

        closes++;

        if(options.refused) {

          throw new Error("Protocol error (Target.closeTarget): the double refused the close.");
        }

        for(const pending of fake.evaluations) {

          pending.reject(new Error(TARGET_CLOSED));
        }

        await options.held;

        fake.setClosed(true);
      } });

      return (): number => closes;
    }

    /**
     * Captures the monitor's debug lines for the life of a row, each with its category ahead of its message.
     * @param t - The test context whose mock registry restores the method at row end.
     * @returns The array the captured lines accumulate into.
     */
    function captureDebugLines(t: TestContext): string[] {

      const lines: string[] = [];

      t.mock.method(LOG, "debug", (category: string, message: string) => { lines.push(category + " " + message); });

      return lines;
    }

    /**
     * Builds a page double whose first read fails on a detached frame and whose later reads find a video, the failure a page still open can raise, which the
     * session-closed patterns match as they match a closed target. A tick that takes it as a moved video reads again and writes the search line.
     * @param clock - The clock the double stamps its issue times from.
     * @returns The page double.
     */
    function makeDetachedFramePage(clock: TestClock): ReturnType<typeof makeFakePage> {

      return makeFakePage({

        clock,
        onEvaluate: (call, index): void => {

          if(index === 0) {

            call.reject(new Error("Protocol error (Runtime.callFunctionOn): Attempted to use detached Frame 'F1'."));

            return;
          }

          call.resolve({ found: true, readyState: 4 });
        }
      });
    }

    test("a crash closes the stream's page before any tick fires", async (t) => {

      /* A tick blocked on a dead renderer's read holds every later firing, so the answer cannot wait for a firing to carry it. The close runs from the crash's own
       * event, and it is what ends that wait.
       */
      const clock = new TestClock();

      registerCapturing(9371, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      const fake = makeFakePage({ clock });
      const closes = addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-close-1", streamInfo(9371, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      crash(fake);

      assert.equal(closes(), 1, "the close was asked for inside the crash's event");

      await settle();

      assert.equal(fake.page.isClosed(), true, "and the page reads closed once it resolves");
    });

    test("a crash on a tab held beside the stream closes that tab's page and writes nothing to the stream's recovery figures", async (t) => {

      const clock = new TestClock();
      const metrics = createRecoveryMetrics();

      registerCapturing(9390, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      // The stream plays another page, and this monitor, handed the stream's figures as a held candidate's is, watches the tab held beside it.
      entry.page = makeFakePage({ clock }).page;

      const fake = makeFakePage({ clock });
      const closes = addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-held-tab", { ...streamInfo(9390, clock), metrics }, {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      clock.advance(1000);
      crash(fake);
      await settle();

      assert.equal(closes(), 1, "the held tab's crash closes its page once");
      assert.equal(metrics.currentFailureStartTime, null, "and writes no failure start to the figures of the source the stream plays");
    });

    test("a crash on a page a swap retired closes neither page", async (t) => {

      /* A page keeps its listeners until it closes, so a retired page can still raise the event. It says nothing about the stream that left it, whose current page must
       * stay open and whose crash value must stay unset, which the row reads through what a later closed tab on the current page is named.
       */
      const clock = new TestClock();

      registerCapturing(9372, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const retired = makeFakePage({ clock });
      const current = makeFakePage({ clock });
      const retiredCloses = addCountedClose(retired);
      const currentCloses = addCountedClose(current);

      handle = monitorPlaybackHealth(retired.page, retired.page, makeProfile(), "https://two-phase.test/watch", "crash-retired-1", streamInfo(9372, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          // Stands in for the real handler's swap: a live session with its segmenter attached, on a fresh tab.
          entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: stalledIndex }) };

          return { context: current.page, page: current.page };
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      crash(retired);
      await settle();

      assert.equal(retiredCloses(), 0, "the retired page's crash closed nothing, the swap owning that page's close");
      assert.equal(currentCloses(), 0, "and left the stream's page alone");

      current.setClosed(true);
      await advance(clock, RECOVERY_GRACE_MS + MONITOR_INTERVAL);

      assert.equal(countMessages(messages, CLOSED_LINE), 1, "and the stream's page reads as a closed tab when it later closes, so the crash value stayed unset");
    });

    test("a crash after the monitor stopped closes nothing", async (t) => {

      // A stopped monitor's stream has been terminated, and its termination owns the page.
      const clock = new TestClock();

      registerCapturing(9373, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      const fake = makeFakePage({ clock });
      const closes = addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-stopped-1", streamInfo(9373, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      handle.dispose();
      crash(fake);
      await settle();

      assert.equal(closes(), 0, "a stopped monitor acts on nothing");
    });

    test("a crash before the segmenter attaches closes nothing", async (t) => {

      /* The registry reads this stream as a capture stream, and it may still turn native, whose monitor a closed page stops with the stream still running. The attached
       * segmenter is the read that tells the two apart, so this crash takes the timeouts instead.
       */
      const clock = new TestClock();

      registerCapturing(9374, { clock, segmenter: null });
      captureLogs(t);

      const fake = makeFakePage({ clock });
      const closes = addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-unattached-1", streamInfo(9374, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();

      assert.equal(closes(), 0, "the page stays open for a stream that may still turn native");
    });

    test("a crash on a native stream's page closes nothing", async (t) => {

      // A native stream serves no capture from the page, and a closed page would stop this monitor with the stream still running and nothing left watching its relay.
      const clock = new TestClock();

      entry = { ...makeEntry(9375), identity: makeNativeIdentity({ nativeProxy: makeProxyDouble({ errored: false, lastSegmentTime: clock.monotonic() }).proxy }) };
      registerStream(entry);
      captureLogs(t);

      const fake = makeFakePage({ clock });
      const closes = addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-native-1", streamInfo(9375, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();

      assert.equal(closes(), 0, "the native stream's page stays open");
    });

    test("a refused close leaves its debug line, and the timeouts then replace the hung tab", async (t) => {

      /* A close that fails leaves an open page no dead-recording check reads as dead and a renderer that answers no read, which is the hung tab the timeouts exist for.
       * The row drives each strike's whole bound, so the replacement it reads is the timeouts' own.
       */
      const clock = new TestClock();

      registerCapturing(9376, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const debugLines = captureDebugLines(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });
      const closes = addCountedClose(fake, { refused: true });

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-refused-1", streamInfo(9376, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return { context: fresh.page, page: fresh.page };
        }
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();

      assert.equal(closes(), 1, "the close was asked for");
      assert.equal(countMessages(debugLines, REFUSED_CLOSE_LINE), 1, "and its refusal was noted at debug");

      await advance(clock, MONITOR_INTERVAL + DEFAULT_EVALUATE_TIMEOUT);
      await advance(clock, MONITOR_INTERVAL + UNRESPONSIVE_PROBE_TIMEOUT);

      assert.equal(replacements, 0, "precondition: the strikes so far started no replacement");

      await advance(clock, MONITOR_INTERVAL + UNRESPONSIVE_PROBE_TIMEOUT);

      assert.equal(countMessages(messages, "Tab unresponsive - recovering via"), 1, "the hung tab reached the timeouts' own replacement");
      assert.equal(replacements, 1, "which reached the handler");
    });

    test("a refused close clears the crash, so a later detached frame still re-searches", async (t) => {

      /* A value a refused close left standing would read every later detached frame on this open page as the crash's close, and each tick would end on it with no search
       * for the video, however long the page lasted.
       */
      const clock = new TestClock();

      registerCapturing(9377, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      const debugLines = captureDebugLines(t);
      const fake = makeDetachedFramePage(clock);

      addCountedClose(fake, { refused: true });

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-refused-frame", streamInfo(9377, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(debugLines, SEARCH_LINE), 1, "the tick re-searched");
      assert.equal(fake.evaluations.length, 2, "through a second read");
    });

    test("a frame detached on a live page with no crash still re-searches", async (t) => {

      // The state read's exit for a read the crash's close rejected reads the crash value beside the error, so a page no crash touched keeps its search for the video.
      const clock = new TestClock();

      registerCapturing(9378, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      const debugLines = captureDebugLines(t);
      const fake = makeDetachedFramePage(clock);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-live-frame", streamInfo(9378, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(debugLines, SEARCH_LINE), 1, "the tick re-searched");
      assert.equal(fake.evaluations.length, 2, "through a second read");
    });

    test("an ended recording on a page the crash closed replaces the tab once, naming the crash", async (t) => {

      /* The close that answers a crash also ends the recording and closes the tab, so the check reads all of them at once. The crash reads first, because it started the
       * death, and the stream's page logging has already announced it, so no other death's line is written.
       */
      const clock = new TestClock();

      registerCapturing(9379, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const collector = collectStreamStatuses(9379, createInitialStreamStatus({ channelName: null, numericStreamId: 9379, serviceName: "two-phase-test",
        startTime: clock.now(), url: "https://two-phase.test/watch" }));
      const { statuses } = collector;

      let replacements = 0;

      try {

        const fake = makeFakePage({ clock });
        const fresh = makeFakePage({ clock });

        addCountedClose(fake);

        handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-cause-1", streamInfo(9379, clock), {

          onSourceFailed: (): void => undefined,
          onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

            replacements++;

            return { context: fresh.page, page: fresh.page };
          }
        }, makeUnmarkedDeps(clock));

        crash(fake);
        await settle();
        await advance(clock, MONITOR_INTERVAL);
      } finally {

        collector[Symbol.dispose]();
      }

      assert.equal(replacements, 1, "the crash reached the replacement on the next firing");
      assert.equal(countMessages(messages, ENDED_LINE), 0, "under neither the ended recording's line");
      assert.equal(countMessages(messages, CLOSED_LINE), 0, "nor the closed tab's");
      assert.equal(statuses.at(-1)?.lastIssueType, "renderer crashed", "and the stream's latest status names the crash");
    });

    test("a recording that ends while the crash's close is still held replaces the tab once, naming the crash", async (t) => {

      /* The page closes on the DevTools connection and the recording's socket closes on its own, in no fixed order, so a firing can read the recording ended with the
       * page still reading open. The crash is named from the value alone, because a name that waited on the page would write the ended recording's warning and issue
       * here.
       */
      const clock = new TestClock();

      registerCapturing(9387, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const collector = collectStreamStatuses(9387, createInitialStreamStatus({ channelName: null, numericStreamId: 9387, serviceName: "two-phase-test",
        startTime: clock.now(), url: "https://two-phase.test/watch" }));
      const { statuses } = collector;
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const closing = Promise.withResolvers<void>();

      addCountedClose(fake, { held: closing.promise });

      let replacements = 0;

      try {

        handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-ended-held", streamInfo(9387, clock), {

          onSourceFailed: (): void => undefined,
          onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

            replacements++;

            return { context: fresh.page, page: fresh.page };
          }
        }, makeUnmarkedDeps(clock));

        crash(fake);
        await settle();
        await advance(clock, MONITOR_INTERVAL);
      } finally {

        collector[Symbol.dispose]();
      }

      assert.equal(fake.page.isClosed(), false, "precondition: the page still reads open");
      assert.equal(replacements, 1, "the firing reached the replacement");
      assert.equal(countMessages(messages, ENDED_LINE), 0, "under no ended recording's line");
      assert.equal(statuses.at(-1)?.lastIssueType, "renderer crashed", "and the stream's latest status names the crash");
    });

    test("a read rejected as a detached frame while the crash's close is held ends the tick with no search", async (t) => {

      /* The state read's exit reads the session-closed family rather than one wording, because the session reaches a read in the close's window through more than one
       * text. This one matches that family and names no closed target, and a search on a page going away would hold the tick.
       */
      const clock = new TestClock();

      registerCapturing(9388, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const debugLines = captureDebugLines(t);
      const fake = makeDetachedFramePage(clock);
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const closing = Promise.withResolvers<void>();

      addCountedClose(fake, { held: closing.promise });

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-held-frame", streamInfo(9388, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(debugLines, SEARCH_LINE), 0, "the tick searched for no video");
      assert.equal(countMessages(messages, "Monitor check failed"), 0, "and wrote no error line, the session-closed catch having taken the read");
    });

    test("a read rejected as a destroyed context while the crash's close is held re-searches, as no session closed", async (t) => {

      /* A read issued as the page's session detaches and before its world is disposed fails with this text, which the page-death patterns match and the session-closed
       * patterns do not. The state read's exit stays with the session-closed family, so this read keeps the search, where an exit on the value alone would write the
       * error line for every such crash.
       */
      const clock = new TestClock();

      registerCapturing(9389, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const debugLines = captureDebugLines(t);
      const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.reject(new Error("Execution context was destroyed")); } });
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const closing = Promise.withResolvers<void>();

      addCountedClose(fake, { held: closing.promise });

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-held-context", streamInfo(9389, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(debugLines, SEARCH_LINE), 1, "the tick searched for the video");
      assert.equal(countMessages(messages, "Monitor check failed"), 0, "and wrote no error line");
    });

    test("a blocked read rejected inside the close, ahead of the page reading closed, ends the tick and the next firing replaces", async (t) => {

      /* The session rejects a blocked read while the close is still settling, so the page reads open when the read fails. The value is set ahead of the close and the
       * state read consults it rather than the page, because a search for the video there would hold the tick on a page that is going away. The session-closed catch is
       * what takes the read, so the row reads the error line too: a text past its patterns would write one on every crash.
       */
      const clock = new TestClock();

      registerCapturing(9380, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const debugLines = captureDebugLines(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const closing = Promise.withResolvers<void>();

      addCountedClose(fake, { held: closing.promise });

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-read-inside", streamInfo(9380, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return { context: fresh.page, page: fresh.page };
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(fake.evaluations.length, 1, "precondition: the tick's read is outstanding");

      crash(fake);
      await settle();

      assert.equal(fake.page.isClosed(), false, "precondition: the read failed with the page still reading open");
      assert.equal(countMessages(debugLines, SEARCH_LINE), 0, "the rejected read wrote no search line");
      assert.equal(countMessages(messages, "Monitor check failed"), 0, "and no error line, the session-closed catch having taken it");
      assert.equal(fake.evaluations.length, 1, "and issued no other read");

      closing.resolve();
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(replacements, 1, "the next firing started the replacement");
    });

    test("a crash during a replacement in flight closes the outgoing page once, and the success clears the crash", async (t) => {

      /* The crash lands on the page a replacement is leaving, while the recovery flag holds every firing. The close runs regardless, as the outgoing page is the one
       * crashing, and the swap retires the value with that page, so a later closed tab on the fresh page reads as a closed tab.
       */
      const clock = new TestClock();

      registerCapturing(9381, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });
      const closes = addCountedClose(fake);
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const gate = Promise.withResolvers<void>();

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-inflight-ok", streamInfo(9381, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          await gate.promise;

          // Stands in for the real handler's swap: a live session with its segmenter attached, on a fresh tab.
          entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: stalledIndex }) };

          return { context: fresh.page, page: fresh.page };
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      crash(fake);
      await settle();

      assert.equal(closes(), 1, "the crash closed the page the replacement is leaving");

      gate.resolve();
      await settle();

      fresh.setClosed(true);
      await advance(clock, RECOVERY_GRACE_MS + MONITOR_INTERVAL);

      assert.equal(closes(), 1, "and closed it once");
      assert.equal(countMessages(messages, CLOSED_LINE), 1, "the fresh page's closed tab reads as a closed tab, so the swap cleared the crash");
    });

    test("a crash during a replacement in flight that then fails ends through the failed-replacement net", async (t) => {

      /* The same crash on a replacement that fails every attempt. With the outgoing page closed there is nothing left for the stream to continue on, and the net ends it
       * rather than leaving a later firing to spend another attempt on the closed tab, so the line saying the stream continues is not written.
       */
      const clock = new TestClock();

      registerCapturing(9382, { clock, ended: true, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const closes = addCountedClose(fake);
      const reasons: string[] = [];
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const gate = Promise.withResolvers<void>();

      let attempts = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-inflight-fail", streamInfo(9382, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          attempts++;

          await gate.promise;

          return null;
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);

      crash(fake);
      await settle();
      gate.resolve();
      await settle();

      assert.equal(closes(), 1, "the crash closed the page once");
      assert.equal(attempts, 2, "the replacement spent its retry");
      assert.deepEqual(reasons, ["tab replacement failed"], "and the failure ended through the net");
      assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 0, "with no line saying the stream continues");
    });

    test("after a swap, a closed fresh page writes the closed tab's line", async (t) => {

      // The swap clears the value with the page it described, so what later happens to the fresh page is named for itself.
      const clock = new TestClock();

      registerCapturing(9383, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });
      const spare = makeFakePage({ clock });
      const pages = [ fresh, spare ];

      addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-swap-1", streamInfo(9383, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          const next = pages.shift();

          return next ? { context: next.page, page: next.page } : null;
        }
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(pages.length, 1, "precondition: the crash reached a swap onto the fresh page");
      assert.equal(countMessages(messages, CLOSED_LINE), 0, "precondition: the crash itself wrote no closed tab's line");

      fresh.setClosed(true);
      await advance(clock, RECOVERY_GRACE_MS + MONITOR_INTERVAL);

      assert.equal(countMessages(messages, CLOSED_LINE), 1, "the closed fresh page reads as a closed tab");
    });

    test("after a swap, a crash on the fresh page closes it", async (t) => {

      // The answer follows the stream onto each page it holds, so the swap arms it on the fresh one.
      const clock = new TestClock();

      registerCapturing(9384, { clock, segmentIndex: stalledIndex });
      captureLogs(t);

      const fake = makeFakePage({ clock });
      const fresh = makeFakePage({ clock });
      const freshCloses = addCountedClose(fresh);

      addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-fresh-1", streamInfo(9384, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => ({ context: fresh.page, page: fresh.page })
      }, makeUnmarkedDeps(clock));

      crash(fake);
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(freshCloses(), 0, "precondition: the first crash left the fresh page open");

      crash(fresh);
      await settle();

      assert.equal(freshCloses(), 1, "the swap armed the crash answer on the fresh page");
    });

    test("a crash on a browser that can start no replacement terminates the stream, naming the crash", async (t) => {

      /* The arm that terminates reads the same cause as the replacement's context. The row reads the messages whole, because the crash writes no warning of its own, so
       * its error line is the one line the monitor writes on this route.
       */
      const clock = new TestClock();

      registerCapturing(9385, { clock, segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeFakePage({ clock });
      const reasons: string[] = [];

      let replacements = 0;

      addCountedClose(fake);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "crash-marked-1", streamInfo(9385, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeMarkedDeps(clock));

      crash(fake);
      await settle();
      await advance(clock, MONITOR_INTERVAL);

      assert.deepEqual(messages, [CRASHED_TERMINATION_LINE], "the crash's error line is the one line written");
      assert.deepEqual(reasons, ["renderer crashed"], "through the breaker, exactly once, naming the crash");
      assert.equal(replacements, 0, "with no replacement attempted, because none could start");
    });

    test("a crash after each swap, the threshold's count of times inside the window, ends through the breaker", async (t) => {

      /* The bound on a page that crashes every fresh capture. Each death is counted through the circuit breaker once, by the check, and a swap leaves the count standing,
       * so the threshold's last crash trips the breaker instead of starting another replacement. Each swap hands back a fresh double that answers its reads, because a
       * page handed back twice would carry a second listener and close twice for one crash, and each swap's capture keeps delivering until its window holds, which
       * the next crash waits for, so each replacement recovers and only the crashes count.
       */
      const clock = new TestClock();
      const threshold = CONFIG.recovery.circuitBreakerThreshold;
      const startedAt = clock.now();
      const swaps: number[] = [];

      registerCapturing(9386, { clock, segmentIndex: makeDeliveringIndex(clock, swaps) });

      const messages = captureLogs(t);
      const reasons: string[] = [];

      let current = makeFakePage({ clock });
      let replacements = 0;

      addCountedClose(current);

      handle = monitorPlaybackHealth(current.page, current.page, makeProfile(), "https://two-phase.test/watch", "crash-recurring-1", streamInfo(9386, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;
          swaps.push(clock.now());
          current = makeAnsweringPage(clock);
          addCountedClose(current);

          return { context: current.page, page: current.page };
        }
      }, makeUnmarkedDeps(clock));

      for(let crashes = 0; (crashes < threshold) && (reasons.length === 0); crashes++) {

        crash(current);

        // Sequential by definition: each crash is answered, and its swap's grace closes and its delivery window holds, before the next crash lands.
        // eslint-disable-next-line no-await-in-loop
        await settle();
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);

        const settling = (): boolean => ((handle?.getMetrics().tabReplacementSuccesses ?? 0) < replacements) ||
          ((clock.now() - (swaps.at(-1) ?? 0)) <= RECOVERY_GRACE_MS);

        for(let tick = 0; (tick < 20) && settling(); tick++) {

          // eslint-disable-next-line no-await-in-loop
          await advance(clock, MONITOR_INTERVAL);
        }
      }

      assert.deepEqual(reasons, ["recovery kept failing"], "the recurring crash ended through the breaker, once, naming the failures that tripped it");
      assert.equal(countMessages(messages, BREAKER_LINE), 1, "under the breaker's own trip line");
      assert.equal(replacements, threshold - 1, "every crash before the last answered by one replacement, and the last by none");
      assert.ok((clock.now() - startedAt) < CONFIG.recovery.circuitBreakerWindow, "all inside the breaker's window");
    });
  });

  describe("the staleness timeout", () => {

    test("a segmenter whose index advances every tick is never judged stale across a run longer than the staleness timeout", async (t) => {

      // An index that keeps advancing restarts the staleness tracker on every tick, however long the run, so a capture that keeps producing is never replaced for
      // staleness. The row below is its control: the same drive on an index that stops.
      const clock = new TestClock();

      let tick = 0;

      registerCapturing(9347, { clock, segmentIndex: (): number => tick });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "advancing-1", streamInfo(9347, clock), {

        onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeUnmarkedDeps(clock));

      while(tick < ((2 * SEGMENT_STALENESS_TIMEOUT_MS) / MONITOR_INTERVAL)) {

        tick++;

        // Sequential by definition: the staleness clock advances one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.ok((tick * MONITOR_INTERVAL) > SEGMENT_STALENESS_TIMEOUT_MS, "precondition: the run outlasted the staleness timeout");
      assert.equal(countMessages(messages, "No new segments produced"), 0, "an advancing index was never judged stale");
      assert.equal(replacements, 0, "so no replacement was asked for");
    });

    // The warning the staleness trigger writes as it fires, which every row below counts.
    const STALE_LINE = "No new segments produced";

    /**
     * Starts the row's monitor on an answering page whose replacements all fail, then drives it a tick at a time, the row's step running ahead of each tick,
     * until the staleness trigger fires or the bound passes.
     * @param options - The drive.
     * @param options.clock - The clock the row's monitor runs on.
     * @param options.messages - The row's captured lines, read for the staleness warning after each tick.
     * @param options.numericStreamId - The id the row registered its capture under.
     * @param options.step - Runs ahead of each tick, handed the tick about to run, which the row's segmenter double and any late attach read.
     * @param options.ticks - The most ticks the drive runs.
     * @returns The tick the drive stopped on.
     */
    async function driveUntilStale({ clock, messages, numericStreamId, step, ticks }: { clock: TestClock; messages: string[]; numericStreamId: number;
      step: (tick: number) => void; ticks: number; }): Promise<number> {

      const fake = makeAnsweringPage(clock);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "stale-" + String(numericStreamId),
        streamInfo(numericStreamId, clock), {

          onSourceFailed: (): void => { /* The breaker is not what these rows read. */ },
          onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
        }, makeUnmarkedDeps(clock));

      let tick = 0;

      while((tick < ticks) && (countMessages(messages, STALE_LINE) === 0)) {

        tick++;
        step(tick);

        // Sequential by definition: the staleness clock advances one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      return tick;
    }

    test("a segmenter frozen after its first segment is judged stale on the first tick past the staleness timeout from its last advance, and not before", async (t) => {

      /* The staleness timeout's figure, read off the tick the trigger fires on. The index advances once, on the first segment check, and never again, so that check
       * is the tracker's last advance; the trigger holds on every tick up to the timeout and fires on the first one past it, so a timeout at any other figure
       * moves the firing tick.
       */
      const clock = new TestClock();

      let tick = 0;

      const frozen = makeCheckedIndex(() => tick);

      registerCapturing(9348, { clock, segmentIndex: frozen.segmentIndex });

      const messages = captureLogs(t);

      tick = await driveUntilStale({ clock, messages, numericStreamId: 9348, step: (next): void => { tick = next; }, ticks: 80 });

      const advancedAt = frozen.checkTicks()[0] ?? 0;

      assert.equal(countMessages(messages, STALE_LINE), 1, "the frozen index was judged stale, once");
      assert.equal(advancedAt, 1, "precondition: its last advance was the first segment check");
      assert.ok(((tick - advancedAt) * MONITOR_INTERVAL) > SEGMENT_STALENESS_TIMEOUT_MS, "on a tick past the staleness timeout from that advance");
      assert.ok(((tick - 1 - advancedAt) * MONITOR_INTERVAL) <= SEGMENT_STALENESS_TIMEOUT_MS, "and on the first such tick, the one before it still inside the timeout");
    });

    test("a segmenter at index zero that cuts nothing is judged stale on the first tick past the staleness timeout from its attach, and not before", async (t) => {

      /* A capture that numbers its segments from zero, as a stream with no placeholder does, and never cuts one. Its index never moves, so the check arms on the
       * attached segmenter alone, its clock starting at the first segment check that read it, and the trigger fires on the first tick past the timeout from there.
       */
      const clock = new TestClock();

      let tick = 0;

      const frozen = makeCheckedIndex(() => tick, 0);

      registerCapturing(9396, { clock, segmentIndex: frozen.segmentIndex });

      const messages = captureLogs(t);

      tick = await driveUntilStale({ clock, messages, numericStreamId: 9396, step: (next): void => { tick = next; }, ticks: 80 });

      const attachedAt = frozen.checkTicks()[0] ?? 0;

      assert.equal(countMessages(messages, STALE_LINE), 1, "the index that never left zero was judged stale, once");
      assert.equal(attachedAt, 1, "precondition: the check first read the segmenter on the first segment check");
      assert.ok(((tick - attachedAt) * MONITOR_INTERVAL) > SEGMENT_STALENESS_TIMEOUT_MS, "on a tick past the staleness timeout from that reading");
      assert.ok(((tick - 1 - attachedAt) * MONITOR_INTERVAL) <= SEGMENT_STALENESS_TIMEOUT_MS, "and on the first such tick, the one before it still inside the timeout");
    });

    test("a segmenter attached after the monitor started is judged stale on the first tick past the staleness timeout from its attach, and not before",
      async (t) => {

        /* The setup attaches its segmenter only once the native attempt declines, past the staleness timeout from the monitor's start here, so a check timed from
         * the start would fire on the attach's first tick. Timed from the tick that first reads the segmenter, it fires a full timeout later.
         */
        const clock = new TestClock();
        const attachTick = 15;

        let tick = 0;

        const frozen = makeCheckedIndex(() => tick, 0);

        registerCapturing(9397, { clock, segmenter: null });

        const messages = captureLogs(t);

        tick = await driveUntilStale({ clock, messages, numericStreamId: 9397, step: (next): void => {

          tick = next;

          if(tick === attachTick) {

            entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: frozen.segmentIndex }) };
          }
        }, ticks: 80 });

        const attachedAt = frozen.checkTicks()[0] ?? 0;

        assert.ok((attachTick * MONITOR_INTERVAL) > SEGMENT_STALENESS_TIMEOUT_MS, "precondition: the attach came past the staleness timeout from the monitor's start");
        assert.equal(attachedAt, attachTick, "precondition: the check first read the segmenter on the attach's tick");
        assert.equal(countMessages(messages, STALE_LINE), 1, "the late segmenter was judged stale, once");
        assert.ok(((tick - attachedAt) * MONITOR_INTERVAL) > SEGMENT_STALENESS_TIMEOUT_MS, "on a tick past the staleness timeout from its attach");
        assert.ok(((tick - 1 - attachedAt) * MONITOR_INTERVAL) <= SEGMENT_STALENESS_TIMEOUT_MS, "and on the first such tick, the one before it still inside the timeout");
      });

    test("a capture whose setup has attached no segmenter is never judged stale across a run longer than the staleness timeout", async (t) => {

      // The control for the rows above: the same drive over a capture session no segmenter has attached to, which the setup's window holds, reads no stall.
      const clock = new TestClock();
      const ticks = (2 * SEGMENT_STALENESS_TIMEOUT_MS) / MONITOR_INTERVAL;

      registerCapturing(9398, { clock, segmenter: null });

      const messages = captureLogs(t);
      const tick = await driveUntilStale({ clock, messages, numericStreamId: 9398, step: (): void => undefined, ticks });

      assert.equal(tick, ticks, "precondition: the run went its whole length, past the staleness timeout");
      assert.equal(countMessages(messages, STALE_LINE), 0, "a capture with no segmenter was never judged stale");
    });
  });

  describe("the capture tracks at a stall", () => {

    /**
     * Records the rendered warnings and streaming:capture debug lines in one sequence, beside which a row's replacement handler records its own call, so the row
     * reads where the track line falls against the warning before it and the replacement after it.
     * @param t - The test context whose mock registry restores the methods at row end.
     * @returns The array the sequence accumulates into.
     */
    const captureSequence = (t: TestContext): string[] => {

      const sequence: string[] = [];

      t.mock.method(LOG, "warn", (message: string, ...args: unknown[]): void => { sequence.push(format(message, ...args)); });
      t.mock.method(LOG, "debug", (category: string, message: string, ...args: unknown[]): void => {

        if(category === "streaming:capture") {

          sequence.push(format(message, ...args));
        }
      });

      return sequence;
    };

    test("logs how long each track has gone without a frame right after the staleness warning, ahead of the replacement", async (t) => {

      const clock = new TestClock();

      initDebugFilter("streaming:capture");
      t.after(() => { initDebugFilter(""); });

      registerCapturing(9349, { lastSampleArrivals: (): { audio: null; video: number } => ({ audio: null, video: clock.monotonic() - 12000 }),
        segmentIndex: stalledIndex });

      const sequence = captureSequence(t);
      const fake = makeAnsweringPage(clock);

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "tracks-1", streamInfo(9349, clock), {

        onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          sequence.push("replacement");

          return null;
        }
      }, makeUnmarkedDeps(clock));

      for(let tick = 0; (tick < 80) && !sequence.includes("replacement"); tick++) {

        // Sequential by definition: the staleness clock advances one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      const at = sequence.indexOf("No new segments produced for 20s - capture pipeline may have stalled.");

      assert.ok(at >= 0, "precondition: the staleness warning fired");
      assert.equal(sequence[at + 1], "Capture tracks at the stall: video its last frame 12 seconds ago, audio has delivered no frame.", "the track line follows it");
      assert.ok(sequence.indexOf("replacement") > (at + 1), "and the replacement came after the track line");
    });

    test("reaches the replacement for a stall while streaming:capture is off", async (t) => {

      const clock = new TestClock();

      registerCapturing(9350, { lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }), segmentIndex: stalledIndex });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);

      let replacements = 0;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "tracks-2", streamInfo(9350, clock), {

        onSourceFailed: (): void => { /* The breaker is not what this row reads. */ },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeUnmarkedDeps(clock));

      for(let tick = 0; (tick < 80) && (replacements === 0); tick++) {

        // Sequential by definition: the staleness clock advances one tick at a time.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.equal(countMessages(messages, "No new segments produced"), 1, "precondition: the staleness warning fired");
      assert.ok(replacements > 0, "the stall reached the replacement");
    });
  });
});

describe("monitorPlaybackHealth: the tick follows the stream's interval", () => {

  test("a monitor whose settings carry a 500 ms interval ticks exactly four times across 2000 ms while the running configuration holds another", async (t) => {

    /* A static-capture tick reads the page's closed state once and returns, so counting those reads counts ticks. The running configuration is assigned an
     * interval four times the stream's as the negative control, so a monitor that armed its tick at the configuration's interval would tick once across the
     * drive rather than four times.
     */
    const clock = new TestClock();
    const settings = makeStreamSettings({ monitorInterval: 500 });
    const fake = makeFakePage({ clock });
    const configuredInterval = CONFIG.playback.monitorInterval;

    let ticks = 0;

    t.mock.method(fake.page, "isClosed", (): boolean => {

      ticks++;

      return false;
    });

    entry = makeEntry(9333);
    registerStream(entry);

    CONFIG.playback.monitorInterval = settings.monitorInterval * 4;

    try {

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile({ staticCapture: true }), "https://two-phase.test/watch", "tick-interval-1",
        streamInfo(9333, clock, settings), {

          onSourceFailed: (): void => { /* The breaker is not what this row reads. */ }
        }, makeUnmarkedDeps(clock));

      clock.advance(2000);
      await settle();
    } finally {

      CONFIG.playback.monitorInterval = configuredInterval;
    }

    assert.equal(ticks, 4, "the monitor ticked once per 500 ms of the stream's interval");
  });
});

describe("monitorPlaybackHealth: the sources a stream's tune tried", () => {

  // The record of a tune that fell back from a limit screen to a source that played, and the rows its status lists.
  const LIMIT_READING = { excused: true, kind: "next", marks: false, phrase: "is at its stream limit", reason: "limit" } as const;
  const FELL_BACK = (): SourceAttempt[] => [ makeSourceAttempt({ durationMs: 1000, key: "hulu", label: "Hulu", outcome: LIMIT_READING, settledAt: 2000 }),
    makeSourceAttempt({ durationMs: 7000, key: "sling", label: "Sling TV", outcome: { kind: "played" }, settledAt: 9000 }) ];
  const FELL_BACK_ROWS = [ { durationMs: 1000, icon: { domain: "hulu.test" }, label: "Hulu", phrase: "is at its stream limit", settledAt: 2000 },
    { durationMs: 7000, icon: { domain: "sling.test" }, label: "Sling TV", phrase: null, settledAt: 9000 } ];

  /**
   * Starts the row's monitor over its registered entry and collects every status it reports across a few ticks, the row's step running after the first.
   * @param clock - The clock the row's monitor runs on.
   * @param numericStreamId - The id the monitor and registry agree on.
   * @param step - Runs once the first tick has reported. Defaults to nothing.
   * @returns The statuses the monitor reported.
   */
  async function collectSourceStatuses(clock: TestClock, numericStreamId: number, step: () => void = (): void => undefined): Promise<StreamStatus[]> {

    const fake = makeAnsweringPage(clock);
    const collector = collectStreamStatuses(numericStreamId, createInitialStreamStatus({ channelName: null, numericStreamId, serviceName: "two-phase-test",
      startTime: clock.now(), url: "https://two-phase.test/watch" }));

    try {

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "sources-tried-" + String(numericStreamId),
        streamInfo(numericStreamId, clock), {

          onSourceFailed: (): void => { /* The breaker is not what these rows read. */ }
        }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL);
      step();
      await advance(clock, MONITOR_INTERVAL * 2);
    } finally {

      collector[Symbol.dispose]();
    }

    return [...collector.statuses];
  }

  test("every status the monitor reports lists the stream's record of its attempts, so the status page's via line stands through each tick", async () => {

    const clock = new TestClock();

    entry = { ...makeEntry(9394), sourceAttempts: FELL_BACK() };
    registerStream(entry);

    const statuses = await collectSourceStatuses(clock, 9394);

    assert.ok(statuses.length > 0, "precondition: the monitor reported");
    assert.deepEqual(statuses.map((status) => status.sourceAttempts), statuses.map(() => FELL_BACK_ROWS), "each status lists the rows the record projects");
  });

  test("a native stream's statuses list the same rows, so its via line stands once the relay takes over", async () => {

    const clock = new TestClock();

    entry = { ...makeEntry(9395), identity: makeNativeIdentity({ nativeProxy: makeProxyDouble({ errored: false, lastSegmentTime: clock.monotonic() }).proxy }),
      sourceAttempts: FELL_BACK() };
    registerStream(entry);

    const statuses = await collectSourceStatuses(clock, 9395);

    assert.ok(statuses.some((status) => status.streamingMode === "native"), "precondition: the monitor reported the native stream");
    assert.deepEqual(statuses.map((status) => status.sourceAttempts), statuses.map(() => FELL_BACK_ROWS), "each status lists the rows the record projects");
  });

  test("a status lists a record settled after its monitor started, and a record still running lists no row", async () => {

    const clock = new TestClock();
    const running = makeSourceAttempt({ key: "sling", label: "Sling TV" });

    entry = { ...makeEntry(9399), sourceAttempts: [running] };
    registerStream(entry);

    const statuses = await collectSourceStatuses(clock, 9399, () => {

      running.durationMs = 7000;
      running.outcome = { kind: "played" };
      running.settledAt = 9000;
    });

    assert.deepEqual(statuses[0]?.sourceAttempts, [], "the status ahead of the settle lists no row for the running record");
    assert.deepEqual(statuses.at(-1)?.sourceAttempts, [{ durationMs: 7000, icon: { domain: "sling.test" }, label: "Sling TV", phrase: null, settledAt: 9000 }],
      "and a status after it lists the record as it settled");
  });
});

describe("executeNativeL3Fallback: the relay is released on exactly the exits that hand the stream on", () => {

  test("a successful fallback releases the relay and labels the identity with the codec the entry carries and the acceleration its capture resolved", async () => {

    /* The success arm. The relay is done - the capture pipeline owns the stream now - so it is stopped, and the identity the handler wrote is labeled with the
     * codec the stream registered with, the one the replacement capture encodes in. Without that label the entry keeps the one read off the service's manifest,
     * describing a feed this stream stopped consuming, for the rest of its life. The entry's codec diverges from the manifest's label, from the pending identity's
     * null, and from the baseline the running decision answers on this GPU-less test process, and the swapped session's resolved encoder diverges from the
     * pending identity's false, so a fallback that skipped the label or read the running decision cannot pass by coincidence.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });
    const swapped = makeCaptureSessionDouble({ lastSampleArrivals: null, segmenter: null });

    entry = { ...makeEntry(9310), bitrateMode: "variable", codec: "hevc", codecString: "hvc1.1.6.L123.B0",
      identity: makeNativeIdentity({ captureCodec: "H264", nativeProxy: relay.proxy }) };
    registerStream(entry);

    const fake = makeFakePage({ clock });
    const deps = makeUnmarkedDeps(clock);

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-success-1", streamInfo(9310, clock), {

      onSourceFailed: (): void => { /* The breaker is not reached on this arm. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        // Stands in for the real handler's swap: it installs the capture pipeline on the entry and hands back the new page.
        entry.identity = { ...makePendingCaptureIdentity(), captureSession: swapped };

        return { context: fake.page, page: fake.page };
      }
    }, deps);

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(relay.stops(), 1, "the relay is released exactly once");
    assert.equal(entry.identity.mode, "capture", "the stream is capturing");
    assert.equal((entry.identity as { captureSession: unknown }).captureSession, swapped, "on the pipeline the handler installed, untouched by the refresh");
    assert.equal(entry.identity.captureCodec, "HEVC", "with the name of the codec the entry carries, not the manifest label it used to carry");
    assert.equal(swapped.encoder.hardware, true, "precondition: the swapped capture resolved a hardware encoder, apart from the pending identity's false");
    assert.equal((entry.identity as { hardwareAccelerated: boolean }).hardwareAccelerated, swapped.encoder.hardware,
      "and the acceleration of the encoder the swapped capture resolved");
  });

  test("a successful fallback whose capture preferred no hardware encoder marks the identity unaccelerated and reports the constant mode it resolved", async () => {

    /* The sibling of the row above, its swapped capture answering the other way: no hardware encoder preferred, at the constant mode. A fallback that wrote a
     * fixed mark rather than the swapped capture's own answer fails this row or the one above. The status the monitor emits once that capture stands carries the
     * mode its encoder resolved beside the stream's own video bitrate, so the status page shows what the encoder accepted, and no frame rate, because the fresh
     * capture's measurement has not settled.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });
    const swapped = makeCaptureSessionDouble({ encoder: Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "constant",
      hardware: false }), lastSampleArrivals: null, segmenter: null });

    entry = { ...makeEntry(9317), bitrateMode: "variable", codec: "hevc", codecString: "hvc1.1.6.L123.B0",
      identity: makeNativeIdentity({ captureCodec: "H264", nativeProxy: relay.proxy }) };
    registerStream(entry);

    const collector = collectStreamStatuses(9317, createInitialStreamStatus({ channelName: null, numericStreamId: 9317, serviceName: "two-phase-test",
      startTime: clock.now(), url: "https://two-phase.test/watch" }));
    const { statuses } = collector;

    try {

      const fake = makeFakePage({ clock });

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-success-2", streamInfo(9317, clock), {

        onSourceFailed: (): void => { /* The breaker is not reached on this arm. */ },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          // Stands in for the real handler's swap: it installs the capture pipeline on the entry and hands back the new page.
          entry.identity = { ...makePendingCaptureIdentity(), captureSession: swapped };

          return { context: fake.page, page: fake.page };
        }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL * 2);
    } finally {

      collector[Symbol.dispose]();
    }

    const reported = statuses.at(-1);

    assert.equal(relay.stops(), 1, "the relay is released exactly once");
    assert.equal((entry.identity as { captureSession: unknown }).captureSession, swapped, "the stream is capturing on the pipeline the handler installed");
    assert.equal(swapped.encoder.hardware, false, "precondition: the swapped capture preferred no hardware encoder, apart from the row above's");
    assert.equal((entry.identity as { hardwareAccelerated: boolean }).hardwareAccelerated, false, "so the identity marks the stream unaccelerated");
    assert.ok(reported, "the monitor emitted a status for the stream");
    assert.equal(reported.captureBitrateMode, "constant", "whose latest names the mode the swapped capture's encoder resolved");
    assert.equal(reported.captureBitrate, entry.settings.videoBitsPerSecond, "beside the stream's own video bitrate");
    assert.equal(swapped.videoRate, null, "precondition: the swapped capture has reported no frame rate");
    assert.equal(reported.captureFrameRate, null, "so the status names no frame rate the encoder settled on");
    assert.equal(reported.sourceFrameRate, null, "nor the page's rate that would have decided one");
  });

  test("a failed fallback keeps the relay running and hands back the very identity it was holding", async (t) => {

    /* The arm the two-phase design creates. Because nothing was disposed before the swap, a fallback that cannot establish its capture hands the stream back
     * exactly as it found it - the same identity object, carrying the same live relay - rather than leaving it native with nothing to relay through. The
     * reference-equality assertion is what says "the same one" rather than "an equivalent one", and the health-read count on the next tick is what says the
     * restored relay is genuinely back in service rather than sitting in a state the monitor no-ops over.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9311), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const held = entry.identity;
    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-failed-1", streamInfo(9311, clock), {

      onSourceFailed: (): void => { /* The breaker does not trip on a single failure. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(relay.stops(), 0, "the relay was never stopped - it is what the stream is still running on");
    assert.equal(entry.identity, held, "and the entry holds the very identity object it started with");
    assert.ok(syncs >= 1, "the window presentation was settled now that no capture is being attempted");
    assert.equal(countMessages(messages, "Capture fallback failed for"), 1, "the failure was announced once");

    const readsAfterFallback = relay.healthReads();

    await advance(clock, MONITOR_INTERVAL);

    assert.ok(relay.healthReads() > readsAfterFallback, "the restored relay is consulted again on the next native tick");
  });

  test("a stall inside the grace window holds the fallback at the ladder and enters nothing", async (t) => {

    /* The staleness ladder's own window read, which is the same discipline the fast path below applies to a dead relay. A stall persists tick after tick, so a
     * ladder that escalated on every one of them would run the whole cycle - the pre-flip, the attempt, the revert, the window sync, the warning - on every tick
     * inside a window every other trigger is respecting. The sync count is the instrument, because it advances once per cycle that actually entered the fallback,
     * and the debug breadcrumb is what says the tick was seen and held rather than never reaching the decision at all.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: false, lastSegmentTime: clock.monotonic() });

    entry = { ...makeEntry(9312), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const held = entry.identity;
    const messages = captureLogs(t);
    const breadcrumbs: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string) => { breadcrumbs.push(message); });

    const fake = makeFakePage({ clock });

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-deferred-1", streamInfo(9312, clock), {

      onSourceFailed: (): void => { /* The breaker does not trip on a single failure. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeUnmarkedDeps(clock));

    /* The staleness ladder needs a lapsed reload attempt before it escalates, and the entry carries no probe identity, so the reload declines and leaves the
     * attempt counted - which is exactly the "the reload did not work" signal the classifier escalates on.
     */
    await advance(clock, MONITOR_INTERVAL * 8);

    assert.equal(countMessages(messages, "Capture fallback failed for"), 1, "the first escalation ran and failed, arming the window");
    assert.equal(syncs, 1, "one cycle ran and reverted");

    const heldBreadcrumb = "Capture fallback for %s waits for the recovery grace window to close.";
    const narrationAfterFailure = messages.length;
    const breadcrumbsAfterFailure = countMessages(breadcrumbs, heldBreadcrumb);

    // Two more stalled ticks, each satisfying the same escalation condition, inside the window the failure armed.
    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(syncs, 1, "and not one of those ticks re-entered the fallback");
    assert.equal(entry.identity, held, "the entry was never even pre-flipped, so it still holds the identity it started with");
    assert.equal(relay.stops(), 0, "and the relay keeps running, because nothing took the stream from it");
    assert.equal(messages.length, narrationAfterFailure, "with nothing narrated at all - a held fallback is the throttle working, not evidence about the stream");
    assert.equal(countMessages(breadcrumbs, heldBreadcrumb) - breadcrumbsAfterFailure, 2, "one breadcrumb for each of the two in-window ticks this drive fired");

    /* Past the window, where the still-stalled stream is free to escalate again. This is the control: without it, a row asserting "nothing happened" would pass
     * just as well against a monitor that had stopped detecting the stall at all.
     */
    await advance(clock, RECOVERY_GRACE_MS);

    assert.equal(countMessages(messages, "Capture fallback failed for"), 2, "the window closing releases exactly one more escalation");
    assert.equal(syncs, 2, "which entered the fallback and reverted out of it, exactly once");
  });

  test("a dead relay does not re-enter the fallback on every tick inside the window", async () => {

    /* The fast path above the fallback reads the window itself rather than leaving it to the replacement primitive, because a relay that stopped itself stays
     * stopped: the condition holds on every tick from then on. Without the read here the whole cycle - the mode pre-flip, the attempt, the revert, the window
     * sync - would run on every tick inside a window every other trigger is respecting. The sync count is the instrument, because it advances once per cycle
     * that actually entered the fallback.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9315), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const held = entry.identity;
    const fake = makeFakePage({ clock });

    let attempts = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-fastpath-grace-1", streamInfo(9315, clock), {

      onSourceFailed: (): void => { /* The breaker does not trip on a single failure. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts++;

        return null;
      }
    }, makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(syncs, 1, "one cycle ran and reverted");

    const attemptsAfterFirstCycle = attempts;
    const openedAt = clock.now();

    // Several more ticks inside the window, with the relay reporting itself dead on every one of them.
    await advance(clock, MONITOR_INTERVAL * 3);

    assert.ok((clock.now() - openedAt) < RECOVERY_GRACE_MS, "those ticks landed inside the window, which is what this row is about");
    assert.equal(syncs, 1, "and not one of them re-entered the fallback");
    assert.equal(attempts, attemptsAfterFirstCycle, "nor reached the replacement handler again");
    assert.equal(entry.identity, held, "the entry was never even pre-flipped, so it still holds the identity it started with");
  });

  test("an exhausted replacement leaves a stream whose page is still open running, and the monitor still ticking", async (t) => {

    /* The boundary the stranded-stream safety net sits on. It exists for the one state that genuinely cannot recover - the page a replacement would have taken
     * over is gone - and a pre-swap failure is not that state: the page is open and still serving, so the net must stay quiet, the breaker simply counts, and the
     * monitor goes on running against the stream it kept. A net that fired here would terminate a live recording, which is the loss this whole shape prevents.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9316), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });

    let breaks = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "exhaustion-open-page-1", streamInfo(9316, clock), {

      onSourceFailed: (): void => { breaks++; },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(countMessages(messages, "Tab replacement was unsuccessful"), 1, "the attempt exhausted");
    assert.equal(breaks, 0, "and the stream was not terminated - its page is still open and still serving");
    assert.equal(countMessages(messages, "Tab replacement failed and the original page"), 0, "so the stranded-stream net never fired");

    const readsAfterExhaustion = relay.healthReads();

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.ok(relay.healthReads() > readsAfterExhaustion, "and the monitor is still running against the stream it kept");
  });

  test("a fallback whose stream terminates mid-attempt releases the relay exactly once", async () => {

    /* The orphan exits, where the stream is gone or going. Termination disposed whatever the registry held, which during the attempt is the pending capture
     * identity - and that holds nothing - so the relay this frame is still carrying would poll and refresh forever if this arm did not release it. The count is
     * the whole assertion: one stop, from the single site that owns the matrix, not one per arm.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9313), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const fake = makeFakePage({ clock });

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-stopped-1", streamInfo(9313, clock), {

      onSourceFailed: (): void => { /* The breaker is not what ends this stream. */ },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        // The stream terminates while the replacement is in flight, which stops the monitor.
        handle?.dispose();

        return null;
      }
    }, makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(relay.stops(), 1, "the relay is released exactly once on the orphan exit");
    assert.equal(replacements, 1, "and the stopped monitor made no retry for the stream it no longer runs for");
  });

  test("a fallback that ends in termination releases the relay exactly once", async () => {

    /* The other orphan exit: the attempt exhausts while the page it would have replaced is already gone, which is the one state that still strands a stream, so
     * the monitor terminates it explicitly. The relay is released on the way out for the same reason as the stop arm.
     */
    const clock = new TestClock();

    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9314), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "l3-terminated-1", streamInfo(9314, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        // The page the stream was running on is gone by the time the attempt exhausts.
        fake.setClosed(true);

        return null;
      }
    }, makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.deepEqual(reasons, ["tab replacement failed"], "the stranded stream was terminated through the breaker, naming the failed replacement");
    assert.equal(relay.stops(), 1, "and the relay was released exactly once");
  });
});

describe("monitorPlaybackHealth: the reason each ending hands the stream's termination", () => {

  /* The endings no row above reaches, each read through the callback's double, which records the reason the stream's end line will carry. The rows above that
   * terminate a stream read the reasons of the endings they reach, so with these every call that ends a stream is read once. A breaker that trips on its first
   * failure or a page-reload budget of zero puts an ending on the first tick that reaches it, each set for its row alone and restored after it.
   */

  /**
   * Builds a page double that answers every read the moment it is issued, each with the answer the row supplies, so every tick runs to completion inside its own
   * firing.
   * @param clock - The clock the double stamps its issue times from.
   * @param answer - The answer every read receives, called once per read.
   * @returns The page double.
   */
  function makeAnswering(clock: TestClock, answer: () => unknown): ReturnType<typeof makeFakePage> {

    return makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(answer()); } });
  }

  /**
   * Builds a page double for a page that never shows a video player, answering every read the moment it is issued with what the read's own page function returns
   * against a document holding no video, so the state read, the presence check and the re-search's validation each answer as they do on such a page.
   * @param clock - The clock the double stamps its issue times from.
   * @returns The page double.
   */
  function makeNoPlayerPage(clock: TestClock): ReturnType<typeof makeFakePage> {

    return makeFakePage({ clock, onEvaluate: (call): void => {

      const [ pageFunction, ...args ] = call.args as [ (...args: unknown[]) => unknown, ...unknown[] ];

      call.resolve(withDocument("", () => pageFunction(...args)));
    } });
  }

  test("a native stream whose relay died on a browser that can start no capture ends naming the unavailable fallback", async (t) => {

    // The fallback's arm ahead of any replacement. One tick, because the owner's termination is what stops the monitor, and the double terminates nothing.
    const clock = new TestClock();
    const relay = makeProxyDouble({ errored: true });

    entry = { ...makeEntry(9360), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "reason-fallback-1", streamInfo(9360, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeMarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(countMessages(messages, "Capture fallback not available for"), 1, "the fallback found no capture it could start");
    assert.deepEqual(reasons, ["capture fallback unavailable"], "and ended the stream naming the unavailable fallback");
  });

  test("a replacement whose failure trips the breaker ends the stream naming the failures", async (t) => {

    // The breaker read at a replacement's exhaustion. A native stream's dead relay reaches the replacement on its first tick with no failure counted before it.
    const clock = new TestClock();
    const relay = makeProxyDouble({ errored: true });
    const threshold = CONFIG.recovery.circuitBreakerThreshold;

    entry = { ...makeEntry(9361), identity: makeNativeIdentity({ nativeProxy: relay.proxy }) };
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    CONFIG.recovery.circuitBreakerThreshold = 1;

    try {

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "reason-exhausted-1", streamInfo(9361, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL * 2);
    } finally {

      CONFIG.recovery.circuitBreakerThreshold = threshold;
    }

    assert.equal(countMessages(messages, "Recovery exhausted"), 1, "the failed replacement tripped the breaker");
    assert.deepEqual(reasons, ["recovery kept failing"], "and ended the stream naming the failures");
  });

  test("a video player the page never shows trips the breaker at its navigation, ending the stream naming the failures", async (t) => {

    // Every read answers that no video exists, so the third tick escalates to the page navigation and reads the breaker there before navigating.
    const clock = new TestClock();
    const threshold = CONFIG.recovery.circuitBreakerThreshold;

    entry = makeEntry(9362);
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeNoPlayerPage(clock);
    const reasons: string[] = [];

    CONFIG.recovery.circuitBreakerThreshold = 1;

    try {

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "reason-notfound-1", streamInfo(9362, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL * 4);
    } finally {

      CONFIG.recovery.circuitBreakerThreshold = threshold;
    }

    assert.equal(countMessages(messages, "Video element not found - recovering via"), 1, "the missing player escalated to the page navigation");
    assert.equal(countMessages(messages, "Recovery failed after"), 1, "where the breaker tripped");
    assert.deepEqual(reasons, ["recovery kept failing"], "and ended the stream naming the failures");
    assert.equal(fake.navigations.length, 0, "with no navigation made");
  });

  test("a video player the page never shows ends the stream at the page-reload limit, naming the missing player", async (t) => {

    // The row above with the breaker at its default and a page-reload budget of zero, so the navigation meets the reload limit instead of the breaker.
    const clock = new TestClock();
    const maxPageReloads = CONFIG.playback.maxPageReloads;

    entry = makeEntry(9363);
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeNoPlayerPage(clock);
    const reasons: string[] = [];

    CONFIG.playback.maxPageReloads = 0;

    try {

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "reason-notfound-2", streamInfo(9363, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL * 4);
    } finally {

      CONFIG.playback.maxPageReloads = maxPageReloads;
    }

    assert.equal(countMessages(messages, "Page navigation rate limit reached"), 1, "the navigation met the page-reload limit");
    assert.equal(countMessages(messages, "Recovery failed after"), 0, "rather than the breaker");
    assert.deepEqual(reasons, ["video player not found"], "and ended the stream naming the missing player");
    assert.equal(fake.navigations.length, 0, "with no navigation made");
  });

  test("a video whose playback errors trips the breaker at its first recovery, ending the stream naming the failures", async (t) => {

    // An errored video calls for recovery on its first tick, and the recovery reads the breaker before it picks a rung.
    const clock = new TestClock();
    const threshold = CONFIG.recovery.circuitBreakerThreshold;

    entry = makeEntry(9364);
    registerStream(entry);

    const messages = captureLogs(t);
    const fake = makeAnswering(clock, () => ({ currentTime: ++playheadSeconds, ended: false, error: true, muted: false, networkState: 1, paused: false,
      readyState: 3, videoHeight: 0, videoWidth: 0, volume: 1 }));
    const reasons: string[] = [];

    CONFIG.recovery.circuitBreakerThreshold = 1;

    try {

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), "https://two-phase.test/watch", "reason-recovery-1", streamInfo(9364, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); }
      }, makeUnmarkedDeps(clock));

      await advance(clock, MONITOR_INTERVAL * 2);
    } finally {

      CONFIG.recovery.circuitBreakerThreshold = threshold;
    }

    assert.equal(countMessages(messages, "Recovery failed after"), 1, "the recovery tripped the breaker");
    assert.deepEqual(reasons, ["recovery kept failing"], "and ended the stream naming the failures");
  });
});

describe("monitorPlaybackHealth: a stream that turns native ends an episode with no video ready to play", () => {

  test("reports no buffering in the status its capture fallback emits once the stream has turned native", async (t) => {

    /* The capture ticks at two and four seconds, on a profile that selects a ready video, find a video none of which is ready, so the status reads the stream as
     * buffering. The stream then turns native with a relay that has stopped itself, so the tick at six runs the capture fallback, whose replacement attempts
     * all fail and whose exhaustion emits the stream's status on the capture identity the fallback declared. That status reports no buffering, because the tick
     * that found the stream native ended the episode.
     */
    const clock = new TestClock();
    const relay = makeProxyDouble({ errored: true });

    entry = makeEntry(9370);
    registerStream(entry);

    using collector = collectStreamStatuses(9370);

    const messages = captureLogs(t);

    // The presence read finds a video none of which is ready, and every other read finds no ready video to read.
    const fake = makeFakePage({ clock, onEvaluate: (call): void => {

      call.resolve(String(call.args[0]).includes("anyVideoExists") ? { anyVideoExists: true, maxReadyState: 2, readyVideoFound: false, videoCount: 1 } : null);
    } });

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile({ selectReadyVideo: true }), "https://two-phase.test/watch", "native-episode-1",
      streamInfo(9370, clock), { onSourceFailed: (): void => undefined, onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null },
      makeUnmarkedDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);

    assert.equal(collector.statuses.at(-1)?.health, "buffering", "precondition: the capture ticks read the stream as buffering");

    entry.identity = makeNativeIdentity({ nativeProxy: relay.proxy });

    await advance(clock, MONITOR_INTERVAL);

    assert.equal(countMessages(messages, "Capture fallback failed for"), 1, "precondition: the native tick ran the capture fallback, which failed");
    assert.notEqual(collector.statuses.at(-1)?.health, "buffering", "and the status its exhaustion emitted reports no buffering in its health");
    assert.equal(collector.statuses.at(-1)?.bufferingDuration, null, "nor in its buffering duration");
  });
});

describe("monitorPlaybackHealth: a replacement's time runs from the start of the failure it answers", () => {

  /**
   * Registers a capture stream whose segmenter reports one segment from the first tick on and never moves again, and whose recording ends when the row says.
   * @param numericStreamId - The id the monitor and registry agree on.
   * @param clock - The row's clock, on which the capture's sound arrives.
   * @param ended - Reads whether the recording has ended.
   */
  function registerRecording(numericStreamId: number, clock: TestClock, ended: () => boolean): void {

    entry = { ...makeEntry(numericStreamId), identity: { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, ended,
      segmentIndex: (): number => 1 }) } };
    registerStream(entry);
  }

  /**
   * Stands in for the real handler's splice: the entry takes a fresh capture whose segmenter continues the index the stream reached, has cut its first segment
   * from the first instant after the swap and cuts another every monitor interval after it, so the tick after the swap reads the replacement's capture
   * delivering and every tick after it reads the capture still delivering.
   * @param clock - The clock the row's monitor runs on.
   * @param numericStreamId - The id the monitor and registry agree on.
   */
  function spliceDeliveringCapture(clock: TestClock, numericStreamId: number): void {

    const stream = getStream(numericStreamId);

    if(!stream) {

      return;
    }

    const swappedAt = clock.now();
    const startIndex = getStreamSegmenter(stream)?.getSegmentIndex() ?? 0;

    stream.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: (): number => startIndex +
      ((clock.now() > swappedAt) ? (1 + Math.floor((clock.now() - swappedAt) / MONITOR_INTERVAL)) : 0) }) };
  }

  /**
   * Captures the recovery lines a row reads, each rendered the way the logger renders it.
   * @param t - The test context whose mock registry restores the method at row end.
   * @returns The array the rendered lines accumulate into.
   */
  function captureRecoveredLines(t: TestContext): string[] {

    const lines: string[] = [];

    t.mock.method(LOG, "info", (message: string, ...args: unknown[]): void => {

      if(message.startsWith("Recovered in ")) {

        lines.push(format(message, ...args));
      }
    });

    return lines;
  }

  /**
   * Advances past a swap's delivery window: the tick after the swap reads the replacement's capture delivering its first segment, and the first tick a whole
   * staleness timeout past that one, which reads the capture still delivering, holds the window and writes the recovery line, timed to that first segment.
   * @param clock - The clock the row's monitor runs on.
   */
  async function readDelivery(clock: TestClock): Promise<void> {

    await advance(clock, MONITOR_INTERVAL + SEGMENT_STALENESS_TIMEOUT_MS);
    await settle();
  }

  /**
   * Starts the row's monitor with a handler that swaps the stream onto a fresh page, one that answers every read with a progressing video, so the ticks through
   * the swap's delivery window run on their cadence and read nothing that starts a recovery of their own.
   * @param options - The row's monitor.
   * @param options.clock - The clock the monitor runs on.
   * @param options.id - The numeric stream id.
   * @param options.page - The page double the monitor starts on.
   * @param options.replace - What the handler runs ahead of its swap. Defaults to nothing.
   * @param options.staticCapture - Whether the profile is a static capture's. Defaults to a profile with a video.
   * @returns The monitor handle, which the suite's teardown also disposes.
   */
  function startSwappable({ clock, id, page, replace = (): void => undefined, staticCapture = false }: { clock: TestClock; id: number;
    page: ReturnType<typeof makeFakePage>["page"]; replace?: () => void; staticCapture?: boolean; }): MonitorHandle {

    const fresh = makeAnsweringPage(clock);

    handle = monitorPlaybackHealth(page, page, makeProfile({ staticCapture }), "https://two-phase.test/watch", "failure-start-" + String(id), streamInfo(id, clock), {

      onSourceFailed: (): void => undefined,
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replace();
        spliceDeliveringCapture(clock, id);

        return { context: fresh.page, page: fresh.page };
      }
    }, makeUnmarkedDeps(clock));

    return handle;
  }

  test("times a frozen segment index from the index's last advance", async (t) => {

    // The index moves on the first tick, at two seconds, and never again, so the staleness trigger's swap lands well past its own timeout.
    const clock = new TestClock();

    registerRecording(9731, clock, () => false);

    const lines = captureRecoveredLines(t);
    const fake = makeFakePage({ clock });

    const monitor = startSwappable({ clock, id: 9731, page: fake.page });

    await driveHealthyTicks(clock, fake, 13);

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 26.0s via tab replacement."], "the line runs from two seconds");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 26000, "and the total reads the same time");
  });

  test("times a recording that ended from the index's last advance", async (t) => {

    // Healthy ticks through six seconds, the index last moving at two, and the recording ends ahead of the tick at eight.
    const clock = new TestClock();

    let ended = false;

    registerRecording(9732, clock, () => ended);

    const lines = captureRecoveredLines(t);

    const monitor = startSwappable({ clock, id: 9732, page: makeAnsweringPage(clock).page });

    await advance(clock, MONITOR_INTERVAL * 3);

    ended = true;

    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 8.0s via tab replacement."], "the line runs from two seconds");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 8000, "and the total reads the same time");
  });

  test("times a static capture's ended recording from its own attempt, because its ticks never track the index's advance", async (t) => {

    // The last advance the monitor holds is the instant it started, ten minutes before the recording ended, which says nothing about this capture's delivery.
    const clock = new TestClock();

    let ended = false;

    registerRecording(9733, clock, () => ended);

    const lines = captureRecoveredLines(t);
    const fake = makeFakePage({ clock });

    const monitor = startSwappable({ clock, id: 9733, page: fake.page, staticCapture: true });

    await advance(clock, 600000);

    ended = true;

    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 2.0s via tab replacement."], "the line runs from the attempt");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 2000, "and the total reads the same time");
  });

  test("times a crash from its own instant, whatever the index last did", async (t) => {

    // Healthy ticks through six seconds, the index last moving at two, and the renderer crashes at 6.7 seconds. The close answers it by ending the recording.
    const clock = new TestClock();

    let ended = false;

    registerRecording(9734, clock, () => ended);

    const lines = captureRecoveredLines(t);
    const fake = makeAnsweringPage(clock);

    Object.assign(fake.page, { close: async (): Promise<void> => { ended = true; } });
    const monitor = startSwappable({ clock, id: 9734, page: fake.page });

    await advance(clock, MONITOR_INTERVAL * 3);

    clock.advance(700);
    fake.emit("error", new Error("Page crashed!"));

    await settle();
    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 4.0s via tab replacement."], "the line runs from the crash");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 4000, "and the total reads the same time");
  });

  test("times a static capture's later death from its own attempt after a crash whose close was refused", async (t) => {

    // A refused close leaves the page open and the crash unrecorded, so nothing marks the crash at ten seconds as the start of a recording that ends ten minutes on.
    const clock = new TestClock();

    let ended = false;

    registerRecording(9735, clock, () => ended);

    const lines = captureRecoveredLines(t);
    const fake = makeFakePage({ clock });

    Object.assign(fake.page, { close: async (): Promise<void> => { throw new Error("Target closed."); } });
    startSwappable({ clock, id: 9735, page: fake.page, staticCapture: true });

    await advance(clock, 10000);

    fake.emit("error", new Error("Page crashed!"));

    await settle();
    await advance(clock, 590000);

    ended = true;

    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 2.0s via tab replacement."], "the line runs from the attempt");
  });

  test("keeps the debug timing line on the replacement's own span beside the recovery line's failure time", async (t) => {

    // The recording ends ahead of the tick at eight seconds, the index last moving at two, and the handler takes half a second over its swap.
    const clock = new TestClock();

    let ended = false;

    registerRecording(9736, clock, () => ended);

    const debug: string[] = [];

    initDebugFilter("timing:recovery");
    t.after(() => { initDebugFilter(""); });
    t.mock.method(LOG, "debug", (category: string, message: string, ...args: unknown[]): void => {

      if(category === "timing:recovery") {

        debug.push(format(message, ...args));
      }
    });

    const lines = captureRecoveredLines(t);

    startSwappable({ clock, id: 9736, page: makeAnsweringPage(clock).page, replace: (): void => { clock.advance(500); } });

    await advance(clock, MONITOR_INTERVAL * 3);

    ended = true;

    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(debug, ["Tab replacement completed. Total: 500ms."], "the timing line reads the replacement alone");
    assert.deepEqual(lines, ["Recovered in 8.5s via tab replacement."], "and the recovery line reads the outage");
  });

  /**
   * Runs a capture fallback from a relay's last segment. The playhead holds from six seconds, so the capture ticks run a source reload whose recovery stands pending
   * from six. The stream then turns native on a relay whose last segment landed at fifteen and which has stopped itself, and the reload's grace holds the fallback
   * until it closes at twenty-two. The fallback's capture keeps delivering, so its window holds a staleness timeout past its first segment.
   * @param t - The row's test context, whose mocks capture the recovery lines.
   * @param id - The numeric stream id.
   * @returns The clock, the monitor, the recovery lines, and how long after the monitor's start the recovery the capture ticks left pending began.
   */
  async function runRelayFallback(t: TestContext, id: number): Promise<{ clock: TestClock; lines: string[]; monitor: MonitorHandle;
    pendingFromMs: Nullable<number>; }> {

    const clock = new TestClock();
    const start = clock.monotonic();
    const lines = captureRecoveredLines(t);

    entry = makeEntry(id);
    registerStream(entry);

    let reads = 0;

    const fake = makeFakePage({ clock, onEvaluate: (call): void => {

      if(String(call.args[0]).includes("currentTime")) {

        reads++;

        call.resolve(answeringState(Math.min(reads, 2)));

        return;
      }

      call.resolve(true);
    } });

    const monitor = startSwappable({ clock, id, page: fake.page });

    await advance(clock, 16000);

    const pendingStart = monitor.getMetrics().currentRecoveryStartTime;

    entry.identity = makeNativeIdentity({ nativeProxy: makeProxyDouble({ errored: true, lastSegmentTime: start + 15000 }).proxy });

    await advance(clock, 16000 + SEGMENT_STALENESS_TIMEOUT_MS);

    return { clock, lines, monitor, pendingFromMs: (pendingStart === null) ? null : (pendingStart - start) };
  }

  test("times a capture fallback from the relay's last segment, past the failure and the recovery its capture ticks left pending", async (t) => {

    const { lines, monitor, pendingFromMs } = await runRelayFallback(t, 9737);

    assert.equal(pendingFromMs, 6000, "precondition: the capture ticks left a recovery pending from six seconds");
    assert.deepEqual(lines, ["Recovered in 9.0s via tab replacement."], "the line runs from the relay's last segment");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 9000, "and the total reads the same time");
  });

  test("carries no recovery figure on the relay's statuses, and the fallback's figure on the first capture status after its window holds", async (t) => {

    using collector = collectStreamStatuses(9743);

    const { lines } = await runRelayFallback(t, 9743);
    const relayStatuses = collector.statuses.filter((status) => status.streamingMode === "native");
    const figured = collector.statuses.find((status) => status.lastRecoveryDurationMs !== null);

    assert.deepEqual(lines, ["Recovered in 9.0s via tab replacement."], "precondition: the fallback's line");
    assert.ok(relayStatuses.length > 0, "precondition: the relay's ticks sent statuses before the fallback");
    assert.ok(relayStatuses.every((status) => status.lastRecoveryDurationMs === null), "the relay's statuses carry no figure");
    assert.deepEqual([ figured?.streamingMode, figured?.lastIssueType, figured?.lastRecoveryDurationMs ], [ "capture", "native fallback to capture", 9000 ],
      "and the first status carrying one is a capture status naming the fallback, carrying the line's figure");
  });

  test("carries no recovery figure on a native stream's statuses beside the relay's own issue, though its capture recovery's figure stood", async (t) => {

    // Once the fallback's figure stands, the stream turns native again on a relay whose segment index rises at every read, so the relay names no issue.
    using collector = collectStreamStatuses(9744);

    const { clock } = await runRelayFallback(t, 9744);

    let relaySegments = 0;

    assert.equal(collector.statuses.at(-1)?.lastRecoveryDurationMs, 9000, "precondition: the capture status carries the fallback's figure");

    const figuredStatuses = collector.statuses.length;
    const relay = { ...makeProxyDouble({ errored: false }).proxy, getLastSegmentTime: (): number => clock.monotonic(), getSegmentIndex: (): number => ++relaySegments };

    entry.identity = makeNativeIdentity({ nativeProxy: relay });

    await advance(clock, MONITOR_INTERVAL * 3);

    const relayStatuses = collector.statuses.slice(figuredStatuses);

    assert.ok((relayStatuses.length > 0) && relayStatuses.every((status) => status.streamingMode === "native"), "precondition: the relay's ticks sent statuses");
    assert.deepEqual(relayStatuses.map((status) => [ status.lastIssueType, status.lastIssueTime, status.lastRecoveryDurationMs ]),
      relayStatuses.map(() => [ null, null, null ]), "each native status names the relay's own issue, none, beside no figure");
  });

  test("times a resolution replacement from its own attempt, past a reading of no progress just before it", async (t) => {

    // The picture sticks well below its peak, the ladder's page reload fails, and the reading just ahead of its second step holds the playhead still. The picture played
    // throughout, so that one reading is no part of what the replacement answers.
    const clock = new TestClock();
    const lines = captureRecoveredLines(t);

    entry = makeEntry(9738);
    registerStream(entry);

    let holdNext = false;
    let holds = 0;
    let playhead = 0;
    let reads = 0;

    const fake = makeFakePage({ clock, onEvaluate: (call): void => {

      if(!String(call.args[0]).includes("currentTime")) {

        call.resolve(true);

        return;
      }

      playhead += holdNext ? 0 : 1;
      holds += holdNext ? 1 : 0;
      holdNext = false;

      call.resolve(answeringState(playhead, (++reads <= 16) ? { height: 1080, width: 1920 } : { height: 270, width: 480 }));
    }, onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED")), onWaitForSelector: (call): void => call.resolve(null) });

    const monitor = startSwappable({ clock, id: 9738, page: fake.page });

    t.mock.method(LOG, "debug", (category: string, _message: string, ...args: unknown[]): void => {

      // The line names each degraded reading's place in the wait. The read after the one a step short of the wait's end is the one to hold, ahead of the step's own.
      if((category === "recovery:resolution") && (monitor.getMetrics().resolution.pageReloads === 1) && (args[6] === String(Number(args[7]) - 1))) {

        holdNext = true;
      }
    });

    for(let tick = 0; (tick < 500) && (monitor.getMetrics().resolution.tabReplacements === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    await settle();

    assert.equal(monitor.getMetrics().resolution.tabReplacements, 1, "precondition: the ladder reached its second step");
    assert.equal(holds, 1, "precondition: and one reading just ahead of the step held the playhead still");
    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 2.0s via tab replacement."], "the line runs from the attempt");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 2000, "and the total reads the same time");
  });

  test("times a closed tab from the index's last advance", async (t) => {

    // Healthy ticks through six seconds, the index last moving at two, and the tab closes ahead of its recording's socket before the tick at eight.
    const clock = new TestClock();

    registerRecording(9739, clock, () => false);

    const lines = captureRecoveredLines(t);
    const fake = makeAnsweringPage(clock);
    const monitor = startSwappable({ clock, id: 9739, page: fake.page });

    await advance(clock, MONITOR_INTERVAL * 3);

    fake.setClosed(true);

    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 8.0s via tab replacement."], "the line runs from two seconds");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 8000, "and the total reads the same time");
  });

  test("times a capture fallback from its own attempt when the relay has delivered no segment", async (t) => {

    // A relay that stopped itself before its first segment reads no last segment time, so it holds no instant of this stream's.
    const clock = new TestClock();
    const lines = captureRecoveredLines(t);

    entry = makeEntry(9740);
    registerStream(entry);

    const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(true); } });
    const monitor = startSwappable({ clock, id: 9740, page: fake.page });

    entry.identity = makeNativeIdentity({ nativeProxy: makeProxyDouble({ errored: true }).proxy });

    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 2.0s via tab replacement."], "the line runs from the attempt");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 2000, "and the total reads the same time");
  });

  test("keeps the earlier instant when a crash lands on a stream already out", async (t) => {

    // The playhead holds from six seconds and the renderer crashes at 6.7, so the failure began at six. The close answers the crash by ending the recording.
    const clock = new TestClock();

    let ended = false;

    registerRecording(9741, clock, () => ended);

    const lines = captureRecoveredLines(t);

    let reads = 0;

    const fake = makeFakePage({ clock, onEvaluate: (call): void => {

      if(String(call.args[0]).includes("currentTime")) {

        reads++;

        call.resolve(answeringState(Math.min(reads, 2)));

        return;
      }

      call.resolve(true);
    } });

    Object.assign(fake.page, { close: async (): Promise<void> => { ended = true; } });

    const monitor = startSwappable({ clock, id: 9741, page: fake.page });

    await advance(clock, MONITOR_INTERVAL * 3);

    clock.advance(700);
    fake.emit("error", new Error("Page crashed!"));

    await settle();
    await advance(clock, MONITOR_INTERVAL);
    await settle();

    await readDelivery(clock);

    assert.deepEqual(lines, ["Recovered in 4.7s via tab replacement."], "the line runs from the still reading at six, ahead of the crash");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 4700, "and the total reads the same time");
  });

  test("keeps a capture stream's earlier instant through a crash whose close was refused", async (t) => {

    /* The playhead holds at four seconds, where the failure begins, and the read at six never answers. The renderer crashes at fourteen and its close is refused, which
     * leaves the page open and the read outstanding, so the timeouts go on to replace the hung tab. That replacement runs from four seconds to its capture's first
     * segment, its window holding a staleness timeout later. A close that cleared the instant here would leave the catch to stamp the read's own issue at six.
     */
    const clock = new TestClock();

    registerRecording(9742, clock, () => false);

    const lines = captureRecoveredLines(t);

    let reads = 0;

    const fake = makeFakePage({ clock, onEvaluate: (call): void => {

      if(!String(call.args[0]).includes("currentTime")) {

        call.resolve(true);

        return;
      }

      reads++;

      if(reads <= 2) {

        call.resolve(answeringState(1));
      }
    } });

    Object.assign(fake.page, { close: async (): Promise<void> => { throw new Error("Target closed."); } });

    const monitor = startSwappable({ clock, id: 9742, page: fake.page });

    await advance(clock, 14000);

    fake.emit("error", new Error("Page crashed!"));

    await settle();
    await advance(clock, 20000 + SEGMENT_STALENESS_TIMEOUT_MS);
    await settle();

    assert.deepEqual(lines, ["Recovered in 28.0s via tab replacement."], "the line runs from four seconds");
    assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 28000, "and the total reads the same time");
  });
});
