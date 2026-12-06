/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * monitor.stuckRounds.test.ts: Tests for the stuck-round rule in monitor.ts: a tab replacement round a stuck tab triggered that fails on a page still open counts
 * toward the stream's end. The contracts exercised:
 *
 *   1. A stuck tab's first failed round leaves the stream running, warns that it continues, and reports an error on every status until the tally clears; its
 *      second failed round ends the stream with its own error line and reason.
 *
 *   2. A round for a degraded resolution and the native fallback's rounds never count, so a later stuck round after them is the stream's first.
 *
 *   3. The tally clears once a replacement's capture keeps delivering for a whole staleness window, and once a capture keeps delivering for a whole window past
 *      the index the round ended at, so the round after a clearing is a first, each window holding only at a reading that finds the capture's sound arriving.
 *      The index is the segmenter's as the round ends, so a segment the round's own attempts cut, or a dead recording's last flush, clears nothing.
 *
 *   4. The sustained-healthy stretch that clears the breaker leaves the tally standing: a staleness round longer than that stretch, on a page whose video keeps
 *      playing, is followed by a second that ends the stream.
 *
 *   5. A replacement recovers the stream only once its fresh capture keeps delivering for a whole staleness window, which writes the recovery line timed to the
 *      capture's first segment. One whose window has not held when the next replacement begins, or when its capture dies, counts as a failed round, whichever
 *      trigger read that stall: through the circuit breaker, and toward the tally when its own trigger counted as stuck, so a stream whose every swap delivers
 *      nothing, or a segment and then nothing, ends rather than replacing its tab without bound.
 *
 *   6. A stuck round short of the end tells the stream's owner the source struggles, and a window that clears a standing tally tells it the source recovered.
 *      The handle reads a window open from its first delivery until it holds or fails, a replacement's and the stream's own resumed capture's alike, and a
 *      capture that delivers its picture with no sound keeps its window open at any monitor interval. While the owner holds a ready tab, a window whose latest
 *      segment stands past the freeze bound, counted in the stream's own segment durations, answers the hold once, as does a capture whose sound has stopped for
 *      the sound limit while its picture keeps arriving, in place of a replacement, and the staleness check reads its timeout only outside a hold. A monitor
 *      whose entry holds another page reports and recovers nothing.
 *
 *   7. A limit the replacement handler learned and threw ends its round with no retry: a stuck or native fallback round gives up on the source with the limit's
 *      ending, and a resolution round fails as an exhausted round does, its stream playing on. The close-first own-slot answer keeps the round's retry.
 *
 * Every row runs the monitor on a TestClock against a Page double, the way the two-phase suite drives a hung tab, with the replacement handler the row states.
 */

import type { MonitorCallbacks, MonitorStreamInfo } from "./monitor/contract.ts";
import type { MonitorHandle, TabReplacementResult } from "./recovery.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { collectStreamStatuses, flushMicrotasks, makeCaptureSessionDouble, makeFakePage } from "../../testing.helpers.ts";
import { makeNativeIdentity, makeRegistryEntry } from "../registry.helpers.ts";
import { makePendingCaptureIdentity, registerStream, unregisterStream } from "../registry.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureSession } from "../setup/captureSession.ts";
import { LOG } from "../../utils/index.ts";
import type { MonitorDeps } from "./monitor.ts";
import type { NativeProxy } from "../../native/proxy.ts";
import type { Nullable } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import type { PendingPageCall } from "../../testing.helpers.ts";
import { STREAM_END_REASONS } from "./monitor/endings.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { StreamStatus } from "../statusEmitter.shared.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createInitialStreamStatus } from "../statusEmitter.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { monitorPlaybackHealth } from "./monitor.ts";

// The tick step, the interval of the default settings every row's monitor runs at.
const MONITOR_INTERVAL = makeStreamSettings().monitorInterval;

// Copies of the monitor's closure-scoped bounds the drives step past: the grace window a failed round arms, the evaluate wrapper's default bound and the short
// probe a timeout streak arms, and the segment staleness bound.
const RECOVERY_GRACE_MS = 10000;
const DEFAULT_EVALUATE_TIMEOUT = 15000;
const UNRESPONSIVE_PROBE_TIMEOUT = 2000;
const SEGMENT_STALENESS_TIMEOUT_MS = 20000;

// How long the resolution ladder waits for a degraded picture to climb before each step, a copy of the monitor's closure-scoped constant.
const RESOLUTION_NO_CLIMB_PERIOD = 300000;

// How many of a stream's own segment durations a held tab's freeze check lets a window's latest segment stand, a copy of the monitor's constant.
const HELD_TAB_FREEZE_SEGMENTS = 3;

// How long a capture's sound may go without a frame before the monitor reads it as stopped, a copy of the monitor's constant.
const AUDIO_STALL_MS = 6000;

// The warnings a stopped sound writes: the one that hands the stream to a held tab, and the one that replaces the tab with no tab held.
const SOUND_HOLD_LINE = "This stream's capture has delivered no sound for %s while its picture kept arriving, so the stream is being handed to the ready tab of " +
  "the channel's next source.";
const SOUND_REPLACEMENT_LINE = "This stream's capture has delivered no sound for %s while its picture kept arriving, so its tab is being replaced with a fresh capture.";

// The lines the rule writes: the warning a failed round that leaves the stream continuing writes, and the error the round that ends the stream writes.
const CONTINUES_LINE = "Tab replacement was unsuccessful. The stream continues on its existing capture.";
const STUCK_LINE = "The tab is still stuck after two failed tab replacements - giving up on this source.";

// The reason the rule's end hands the stream's termination.
const STUCK_REASON = "tab stayed stuck";

// The warning a replacement whose capture did not keep delivering writes as the next replacement begins, and the start of the line that confirms a recovery.
const UNDELIVERED_LINE = "The last tab replacement's capture did not keep delivering, so that replacement counts as failed.";
const RECOVERED_PREFIX = "Recovered in ";

// How long a row's replacement spends on its tune before the swap, and how long a row drives a stream the rule should end, far past the rounds it allows.
const TUNE_MS = 3800;
const UNDELIVERED_DRIVE_MS = 720000;

const URL = "https://stuck-rounds.test/watch";

/**
 * Lets an in-flight tick body run to completion, a read, a recovery and a status emission each taking microtask turns.
 */
async function settle(): Promise<void> {

  for(let turn = 0; turn < 6; turn++) {

    // Sequential by definition: each turn drains what the previous one released.
    // eslint-disable-next-line no-await-in-loop
    await flushMicrotasks();
  }
}

/**
 * Advances the clock in interval-sized steps, letting each tick body settle before the next firing.
 * @param clock - The clock the row's monitor runs on.
 * @param totalMs - How much time to advance.
 */
async function advance(clock: TestClock, totalMs: number): Promise<void> {

  for(let remaining = totalMs; remaining > 0; remaining -= MONITOR_INTERVAL) {

    clock.advance(Math.min(MONITOR_INTERVAL, remaining));

    // Sequential by definition: each step must let the work it caused settle before the next step fires.
    // eslint-disable-next-line no-await-in-loop
    await settle();
  }
}

/**
 * Advances the clock tick by tick until the stream ends or the bound passes, so a row reads the ticks that ended the stream and none after them.
 * @param clock - The clock the row's monitor runs on.
 * @param reasons - The reasons the row's monitor ended the stream with, read after each tick.
 * @param boundMs - How long to drive at most.
 */
async function driveUntilEnded(clock: TestClock, reasons: readonly string[], boundMs: number): Promise<void> {

  for(let elapsed = 0; (elapsed < boundMs) && (reasons.length === 0); elapsed += MONITOR_INTERVAL) {

    // Sequential by definition: each tick's work must settle before the next firing.
    // eslint-disable-next-line no-await-in-loop
    await advance(clock, MONITOR_INTERVAL);
  }
}

/**
 * Drives one evaluate timeout strike against a page that does not answer: the first strike of a streak lapses at the full bound, every later one at the probe.
 * @param clock - The clock the row's monitor runs on.
 * @param first - Whether this strike opens the streak.
 */
async function driveTimeoutStrike(clock: TestClock, first: boolean): Promise<void> {

  await advance(clock, MONITOR_INTERVAL);
  await advance(clock, first ? DEFAULT_EVALUATE_TIMEOUT : UNRESPONSIVE_PROBE_TIMEOUT);
}

/**
 * Drives the strikes that take a tab past its timeout streak, which fires the unresponsive-tab replacement.
 * @param clock - The clock the row's monitor runs on.
 */
async function driveHungTab(clock: TestClock): Promise<void> {

  await driveTimeoutStrike(clock, true);
  await driveTimeoutStrike(clock, false);
  await driveTimeoutStrike(clock, false);
}

/**
 * Captures the monitor's info, warning and error lines for the life of a row, and quiets its debug lines.
 * @param t - The test context whose mock registry restores the methods at row end.
 * @returns The array the captured format strings accumulate into.
 */
function captureLogs(t: TestContext): string[] {

  const messages: string[] = [];

  t.mock.method(LOG, "info", (message: string) => { messages.push(message); });
  t.mock.method(LOG, "warn", (message: string) => { messages.push(message); });
  t.mock.method(LOG, "error", (message: string) => { messages.push(message); });
  t.mock.method(LOG, "debug", () => undefined);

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

/**
 * Builds the deps of an unmarked browser, on which a replacement can always start, over the row's clock.
 * @param clock - The clock the row drives.
 * @returns The dependency set.
 */
function makeDeps(clock: TestClock): MonitorDeps {

  return { clock, getCaptureImpairment: (): null => null, syncWindowVisibility: async (): Promise<void> => undefined };
}

/**
 * A reading of a progressing video whose ready state sits below the fullscreen check's threshold, so a tick on it issues the state read alone.
 * @param currentTime - The playhead.
 * @param size - The intrinsic size. Defaults to none, which keeps the resolution check out of the row.
 * @returns The state a getVideoState read resolves with.
 */
function videoState(currentTime: number, size: { height: number; width: number } = { height: 0, width: 0 }): Record<string, unknown> {

  return { currentTime, ended: false, error: false, muted: false, networkState: 2, paused: false, readyState: 2, videoHeight: size.height, videoWidth: size.width,
    volume: 1 };
}

/**
 * Builds a page double that answers every read the moment it is issued with a progressing video on an idle network, which reads healthy, so every tick reaches
 * the segment check.
 * @param clock - The clock the double stamps its issue times from.
 * @returns The page double.
 */
function makeAnsweringPage(clock: TestClock): ReturnType<typeof makeFakePage> {

  let playhead = 0;

  return makeFakePage({ clock, onEvaluate: (call): void => call.resolve({ ...videoState(++playhead), networkState: 1 }) });
}

// The registry entry and monitor handle each row builds.
let entry: StreamRegistryEntry;
let handle: Nullable<MonitorHandle>;

/**
 * Registers the row's entry, which the monitor reads its stream's identity and segmenter through.
 * @param registered - The entry to register.
 */
function register(registered: StreamRegistryEntry): void {

  entry = registered;
  registerStream(entry);
}

/**
 * Returns the stream information a row's monitor is started with.
 * @param numericStreamId - The id the monitor and registry agree on.
 * @param clock - The row's clock.
 * @returns The stream information.
 */
function streamInfo(numericStreamId: number, clock: TestClock): MonitorStreamInfo {

  return { channelName: "Stuck Rounds Test", numericStreamId, serviceName: "stuck-rounds-test", settings: makeStreamSettings(),
    startMonotonic: clock.monotonic(), startTime: clock.now() };
}

/**
 * Collects every status the stream emits from the row's start.
 * @param numericStreamId - The stream's id.
 * @param clock - The row's clock.
 * @returns The collector.
 */
function collect(numericStreamId: number, clock: TestClock): ReturnType<typeof collectStreamStatuses> {

  return collectStreamStatuses(numericStreamId, createInitialStreamStatus({ channelName: null, numericStreamId, serviceName: "stuck-rounds-test",
    startTime: clock.now(), url: URL }));
}

/**
 * Returns the health of every status emitted after a mark.
 * @param statuses - The collected statuses.
 * @param from - How many statuses preceded the mark.
 * @returns The health of each later status.
 */
function healthSince(statuses: readonly StreamStatus[], from: number): string[] {

  return statuses.slice(from).map((status) => status.health);
}

beforeEach(() => {

  handle = null;
});

afterEach(() => {

  handle?.dispose();
  unregisterStream(entry.id);
});

describe("monitorPlaybackHealth: a tab that stays stuck through failed replacement rounds", () => {

  test("a stuck tab's first failed round leaves the stream running and reporting an error, and its second ends it", async (t) => {

    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9601 }));

    const messages = captureLogs(t);

    using collector = collect(9601, clock);

    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-1", streamInfo(9601, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeDeps(clock));

    await driveHungTab(clock);

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "the first failed round warns that the stream continues");
    assert.deepEqual(reasons, [], "and ends nothing");

    const afterFirst = collector.statuses.length;

    // A strike inside the window the failed round armed, which emits the stream's status and starts no round.
    await driveTimeoutStrike(clock, false);

    assert.ok(healthSince(collector.statuses, afterFirst).length > 0, "precondition: the stream reported its health after the round");
    assert.ok(healthSince(collector.statuses, afterFirst).every((health) => health === "error"), "and every report reads an error while the tab stays stuck");

    await advance(clock, RECOVERY_GRACE_MS);
    await driveTimeoutStrike(clock, false);

    assert.equal(countMessages(messages, STUCK_LINE), 1, "the second failed round writes the stuck tab's error line");
    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "in place of a second warning that the stream continues");
    assert.deepEqual(reasons, [STUCK_REASON], "and ends the stream once, with its own reason");
  });

  test("a round for a degraded resolution never counts, so the stuck round after it is the stream's first", async (t) => {

    /* The resolution ladder's drive to its second step, a tab replacement: sixteen readings at full size set the peak, every later reading is a fraction of it, and
     * navigations reject, so the first step completes as a failed reload. The replacement fails, and then the page stops answering, which fires a stuck round of
     * its own. That round is the stream's first, so the stream continues.
     */
    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9602 }));

    const messages = captureLogs(t);
    const reasons: string[] = [];

    let hung = false;
    let reads = 0;

    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => {

        if(hung) {

          return;
        }

        const index = reads++;

        call.resolve(videoState(index + 1, (index < 16) ? { height: 720, width: 1280 } : { height: 270, width: 480 }));
      },
      onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED")),
      onWaitForSelector: (call): void => call.resolve(null)
    });

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-2", streamInfo(9602, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeDeps(clock));

    for(let tick = 0; (tick < (16 + ((2 * RESOLUTION_NO_CLIMB_PERIOD) / MONITOR_INTERVAL) + 60)) && (countMessages(messages, CONTINUES_LINE) === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, "Video resolution is still degraded at"), 1, "precondition: the ladder reached its replacement step");
    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: and its replacement failed on a page still open");

    hung = true;

    await advance(clock, RECOVERY_GRACE_MS);
    await driveHungTab(clock);

    assert.equal(countMessages(messages, "Tab unresponsive - recovering via"), 1, "precondition: the hung page fired a stuck round");
    assert.equal(countMessages(messages, CONTINUES_LINE), 2, "whose failure leaves the stream continuing");
    assert.deepEqual(reasons, [], "because it is the stream's first stuck round");
  });

  test("the native fallback's failed rounds never count, so a relay whose capture fallback keeps failing runs on", async (t) => {

    const clock = new TestClock();
    const proxy = {

      getConsecutiveErrors: (): number => 0,
      getLastSegmentTime: (): Nullable<number> => null,
      getSegmentIndex: (): number => 0,
      getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => true,
      isStopped: (): boolean => false,
      stop: (): void => undefined
    } as unknown as NativeProxy;

    register({ ...makeRegistryEntry({ id: 9603 }), identity: makeNativeIdentity({ captureCodec: "H264", nativeProxy: proxy }) });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-3", streamInfo(9603, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);
    await advance(clock, RECOVERY_GRACE_MS + MONITOR_INTERVAL);
    await advance(clock, RECOVERY_GRACE_MS + MONITOR_INTERVAL);

    assert.ok(countMessages(messages, "Capture fallback failed for") >= 2, "precondition: the capture fallback failed more than once");
    assert.equal(countMessages(messages, STUCK_LINE), 0, "and no stuck round was counted for any of them");
    assert.deepEqual(reasons, [], "so the stream runs on");
  });
});

describe("monitorPlaybackHealth: what clears the stuck-round tally", () => {

  test("a replacement whose capture keeps delivering for a whole window clears the tally, so the next failed round is the stream's first", async (t) => {

    const clock = new TestClock();

    let deliveringFrom: Nullable<number> = null;
    let freshAnswers = true;
    let playhead = 0;

    // The index stands at one until the row starts the fresh capture's delivery, which cuts a segment every tick from then on.
    const index = (): number => ((deliveringFrom === null) ? 1 : (2 + Math.floor((clock.now() - deliveringFrom) / MONITOR_INTERVAL)));

    register({ ...makeRegistryEntry({ id: 9604 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: index }) } });

    const messages = captureLogs(t);

    using collector = collect(9604, clock);

    const fake = makeFakePage({ clock });
    const fresh = makeFakePage({ clock, onEvaluate: (call): void => {

      if(freshAnswers) {

        call.resolve({ ...videoState(++playhead), networkState: 1 });
      }
    } });
    const reasons: string[] = [];

    let answers: Nullable<TabReplacementResult>[] = [ null, null, { context: fresh.page, page: fresh.page } ];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-4", streamInfo(9604, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        const [ answer = null, ...rest ] = answers;

        answers = rest;

        return answer;
      }
    }, makeDeps(clock));

    // Every attempt of the first round fails, and the second round's first attempt answers the fresh page, which plays while its capture keeps delivering for a
    // whole window, and then hangs as well.
    await driveHungTab(clock);
    await advance(clock, RECOVERY_GRACE_MS);
    await driveTimeoutStrike(clock, false);

    assert.equal(answers.length, 0, "precondition: the second round replaced the tab");

    deliveringFrom = clock.now();

    const afterSwap = collector.statuses.length;

    await advance(clock, MONITOR_INTERVAL + SEGMENT_STALENESS_TIMEOUT_MS + MONITOR_INTERVAL);

    freshAnswers = false;

    await driveHungTab(clock);

    assert.equal(countMessages(messages, "Recovered in"), 1, "precondition: the fresh capture's window held, which confirmed the replacement");
    assert.ok(healthSince(collector.statuses, afterSwap).includes("healthy"), "the replaced stream reported healthy before its fresh tab hung");
    assert.equal(countMessages(messages, CONTINUES_LINE), 2, "the fresh tab's failed round leaves the stream continuing");
    assert.deepEqual(reasons, [], "as the stream's first stuck round since the success");
  });

  test("a capture that keeps delivering for a whole window past a round's index clears the tally, so the next failed round is the stream's first", async (t) => {

    const clock = new TestClock();

    let index = 1;

    register({ ...makeRegistryEntry({ id: 9605 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

    const messages = captureLogs(t);

    using collector = collect(9605, clock);

    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-5", streamInfo(9605, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeDeps(clock));

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the frozen index fired a staleness round, which failed");

    const afterRound = collector.statuses.length;

    // A strike's worth of ticks inside the window the round armed, and then the capture delivers a segment every tick, past the index the round ended at, for a
    // whole staleness window and one tick more, and freezes again.
    await advance(clock, MONITOR_INTERVAL * 2);

    for(let tick = 0; tick < ((SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 2); tick++) {

      index++;

      // Sequential by definition: each segment is read on its own tick.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.ok(healthSince(collector.statuses, afterRound).includes("error"), "precondition: the failed round left the stream reporting an error");
    assert.equal(healthSince(collector.statuses, afterRound).at(-1), "healthy", "and the stream reports healthy once its window past the round has held");

    // Tick by tick to the next frozen stretch's round, which the read stops at, because a failed staleness round fires again once its window closes.
    const budget = (SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 4;

    for(let tick = 0; (tick < budget) && (countMessages(messages, CONTINUES_LINE) < 2) && (reasons.length === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, CONTINUES_LINE), 2, "the next frozen stretch's failed round leaves the stream continuing");
    assert.deepEqual(reasons, [], "as the stream's first stuck round since its segments moved");
  });

  test("a segment cut while a round runs leaves the tally standing, so the stream reports an error and the next round ends it", async (t) => {

    /* The tick skips its checks while a replacement runs, so a segment the capture cuts during the round lands past the last check's reading. The round records
     * the segmenter's index as it ends, so that segment reads as the round's own and clears nothing, where a tally recorded at the last check's reading would read
     * it as the capture delivering again.
     */
    const clock = new TestClock();

    let index = 1;

    register({ ...makeRegistryEntry({ id: 9607 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

    const messages = captureLogs(t);

    using collector = collect(9607, clock);

    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-7", streamInfo(9607, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        index++;

        return null;
      }
    }, makeDeps(clock));

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the frozen index fired a staleness round, which failed");
    assert.ok(index > 1, "precondition: the round's attempts moved the segment index");

    const afterRound = collector.statuses.length;

    await advance(clock, RECOVERY_GRACE_MS + (MONITOR_INTERVAL * 2));

    assert.ok(healthSince(collector.statuses, afterRound).length > 0, "precondition: the stream reported its health after the round");
    assert.ok(healthSince(collector.statuses, afterRound).every((health) => health === "error"), "and every report reads an error, the round's segment clearing nothing");

    // Tick by tick to the next frozen stretch's round, which the read stops at.
    const budget = (SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 4;

    for(let tick = 0; (tick < budget) && (countMessages(messages, CONTINUES_LINE) < 2) && (reasons.length === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, STUCK_LINE), 1, "the next round writes the stuck tab's error line");
    assert.deepEqual(reasons, [STUCK_REASON], "and ends the stream");
  });

  test("a dead recording's last flush before its round leaves the tally standing through the window the round armed, and the second round ends the stream",
    async (t) => {

      /* The segmenter cuts a final segment when its recording ends, so the index stands one past the last segment check's reading as the session reads ended,
       * and the dead-recording check at the head of the next tick starts the round before any segment check reads it. The reset that clears the tally runs on
       * every tick of the window the round arms, so a tally recorded at the last check's reading, or one clearing at the recorded index itself, would clear on
       * that flush and leave the second round the stream's first.
       */
      const clock = new TestClock();

      let ended = false;
      let index = 1;

      register({ ...makeRegistryEntry({ id: 9608 }), identity: { ...makePendingCaptureIdentity(),
        captureSession: makeCaptureSessionDouble({ clock, ended: () => ended, segmentIndex: () => index }) } });

      const messages = captureLogs(t);

      using collector = collect(9608, clock);

      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-8", streamInfo(9608, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
      }, makeDeps(clock));

      // Healthy ticks, each of which reads the index, so the last segment check read the recording's index before it ended.
      await advance(clock, MONITOR_INTERVAL * 3);

      index = 2;
      ended = true;

      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the dead recording's round failed on a page still open");

      const afterRound = collector.statuses.length;

      await advance(clock, RECOVERY_GRACE_MS - MONITOR_INTERVAL);

      assert.deepEqual(reasons, [], "precondition: the window the round armed holds the second round");
      assert.ok(healthSince(collector.statuses, afterRound).length > 0, "precondition: the stream reported its health through the window");
      assert.ok(healthSince(collector.statuses, afterRound).every((health) => health === "error"), "and every report reads an error, the last flush clearing nothing");

      await advance(clock, MONITOR_INTERVAL * 4);

      assert.equal(countMessages(messages, STUCK_LINE), 1, "the second round writes the stuck tab's error line");
      assert.deepEqual(reasons, [STUCK_REASON], "and ends the stream as a stuck tab");
    });

  test("a staleness round longer than the sustained window, on a page whose video keeps playing, leaves the tally standing, and the second round ends the stream",
    async (t) => {

      /* The capture is frozen while the page's video keeps playing, so every tick reads healthy. Each attempt of the round takes longer than half the sustained
       * window, so the round outlasts it, and the first healthy tick after the window the round armed clears the breaker. The tally stands through that clearing,
       * so the round the next frozen stretch fires is the second, and it ends the stream.
       */
      const clock = new TestClock();

      register({ ...makeRegistryEntry({ id: 9606 }), identity: { ...makePendingCaptureIdentity(),
        captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => 1 }) } });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];
      const sustainedMs = CONFIG.playback.sustainedPlaybackRequired;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-6", streamInfo(9606, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          await clock.delay((sustainedMs / 2) + MONITOR_INTERVAL);

          return null;
        }
      }, makeDeps(clock));

      await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2) + sustainedMs + (MONITOR_INTERVAL * 4));

      assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the first staleness round failed after outlasting the sustained window");
      assert.deepEqual(reasons, [], "precondition: and left the stream running");

      await advance(clock, RECOVERY_GRACE_MS + SEGMENT_STALENESS_TIMEOUT_MS + sustainedMs + (MONITOR_INTERVAL * 8));

      assert.equal(countMessages(messages, STUCK_LINE), 1, "the second round writes the stuck tab's error line");
      assert.deepEqual(reasons, [STUCK_REASON], "and ends the stream");
    });
});

describe("monitorPlaybackHealth: a replacement whose capture delivers no segment", () => {

  /**
   * Starts a monitor on a capture whose segment index stands at five and a page whose video plays on every read, with a handler that spends a tune and swaps in
   * a capture that cuts the given count of segments from the first instant after the swap and then freezes.
   * @param numericStreamId - The id the monitor and registry agree on.
   * @param clock - The row's clock.
   * @param segmentsPerSwap - The segments each swap's capture cuts before it freezes. Defaults to none, a capture that delivers nothing.
   * @returns The reasons the stream ended with, the instant of each swap the handler made, and a reader of the capture's segment index.
   */
  function startUndeliveredSwaps(numericStreamId: number, clock: TestClock, segmentsPerSwap = 0): { index: () => number; reasons: string[]; swaps: number[] } {

    const swaps: number[] = [];
    const index = (): number => 5 + (segmentsPerSwap * swaps.filter((swappedAt) => clock.now() > swappedAt).length);

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: index }) } });

    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "undelivered-" + String(numericStreamId), streamInfo(numericStreamId, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        await clock.delay(TUNE_MS);

        swaps.push(clock.now());

        return { context: fake.page, page: fake.page };
      }
    }, makeDeps(clock));

    return { index, reasons, swaps };
  }

  test("a capture whose every replacement swaps in and delivers no segment ends the stream at its second such round, its page playing throughout", async (t) => {

    /* The page's video plays on every read while the capture's segment index stands still, and every replacement swaps in a fresh capture that delivers nothing.
     * Each swap restarts the staleness clock, so each stall is read a staleness timeout after its swap and finds that replacement undelivered. The first such
     * round raises the tally and the second ends the stream as a stuck tab, and no swap is read as a recovery.
     */
    const clock = new TestClock();
    const messages = captureLogs(t);

    using collector = collect(9611, clock);

    const { reasons, swaps } = startUndeliveredSwaps(9611, clock);

    await driveUntilEnded(clock, reasons, UNDELIVERED_DRIVE_MS);

    assert.equal(countMessages(messages, UNDELIVERED_LINE), 2, "each stall after a swap found that replacement undelivered");
    assert.equal(swaps.length, 2, "so the stream took two swaps and no third");
    assert.ok(((swaps[1] ?? 0) - (swaps[0] ?? 0)) >= (SEGMENT_STALENESS_TIMEOUT_MS + TUNE_MS), "the first swap's capture had the whole staleness timeout to deliver");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and read none of them as a recovery");
    assert.ok(collector.statuses.some((status) => status.health === "error"), "the stream reported an error once the first undelivered round counted");
    assert.equal(countMessages(messages, STUCK_LINE), 1, "the second undelivered round writes the stuck tab's error line");
    assert.deepEqual(reasons, [STUCK_REASON], "and ends the stream as a stuck tab");
  });

  test("a capture whose every replacement swaps in and cuts one segment before it freezes ends the stream at its second such round", async (t) => {

    /* Every replacement swaps in a capture that cuts one segment and freezes. That segment opens the swap's window, and no reading past the window's close finds
     * the index rising, so the window never holds, and the stall the freeze leaves finds the replacement undelivered. The first such round raises the tally and
     * the second ends the stream as a stuck tab, where a swap read as recovered at its one segment would clear the tally each time and replace the tab without
     * bound.
     */
    const clock = new TestClock();
    const messages = captureLogs(t);
    const { index, reasons, swaps } = startUndeliveredSwaps(9620, clock, 1);

    await driveUntilEnded(clock, reasons, UNDELIVERED_DRIVE_MS);

    assert.equal(index(), 5 + swaps.length, "precondition: each swap's capture cut its one segment");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 2, "each stall after a swap found that replacement undelivered");
    assert.equal(swaps.length, 2, "so the stream took two swaps and no third");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and read none of them as a recovery");
    assert.equal(countMessages(messages, STUCK_LINE), 1, "the second undelivered round writes the stuck tab's error line");
    assert.deepEqual(reasons, [STUCK_REASON], "and ends the stream as a stuck tab");
  });

  test("a capture that cuts segments through its first ten seconds and then freezes counts as undelivered at its next replacement", async (t) => {

    /* The frozen index fires a round that swaps in a capture which cuts a segment at one, five and nine seconds past the swap and then freezes. No gap as long as
     * the staleness timeout opens before its window closes, yet no reading past the close finds the index rising, so the window never holds, and the stall the
     * freeze leaves fires a round that finds the replacement undelivered.
     */
    const clock = new TestClock();
    const cuts = [ 1000, 5000, 9000 ];
    const swaps: number[] = [];

    register({ ...makeRegistryEntry({ id: 9621 }), identity: { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => {

      const swappedAt = swaps[0];
      const since = (swappedAt === undefined) ? -1 : (clock.now() - swappedAt);

      return 5 + cuts.filter((cut) => since >= cut).length;
    } }) } });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-21", streamInfo(9621, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        if(swaps.length > 0) {

          return null;
        }

        swaps.push(clock.now());

        return { context: fake.page, page: fake.page };
      }
    }, makeDeps(clock));

    // Tick by tick to the round the freeze's stall fires, which the read stops at.
    for(let tick = 0; (tick < 60) && (countMessages(messages, UNDELIVERED_LINE) === 0) && (reasons.length === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    const roundAt = clock.now();

    assert.equal(swaps.length, 1, "precondition: the frozen index fired a round, which swapped");
    assert.ok((roundAt - (swaps[0] ?? 0)) > ((cuts[0] ?? 0) + SEGMENT_STALENESS_TIMEOUT_MS), "precondition: and the next round began past the swap's window's close");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "the next round found the replacement undelivered");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and read no recovery");
  });

  /**
   * Drives a frozen index's round, which swaps in a fresh capture whose recording ends at the instant the row sets, its last flush cutting one segment as it
   * ends, until the stream ends. The swap's handler answers only the first round, so the round the death starts fails.
   * @param options - The drive.
   * @param options.cutsFirstAt - How long past the swap the fresh capture cuts a first segment of its own and freezes, or null for one that cuts none before
   *                              its flush.
   * @param options.diesAt - How long past the swap the fresh capture's recording ends.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns The captured lines, the reasons the stream ended with, and the instant of the swap.
   */
  async function driveDyingCapture({ cutsFirstAt, diesAt, numericStreamId, t }: { cutsFirstAt: Nullable<number>; diesAt: number; numericStreamId: number;
    t: TestContext; }): Promise<{ messages: string[]; reasons: string[]; swappedAt: Nullable<number> }> {

    const clock = new TestClock();

    let swappedAt: Nullable<number> = null;

    const since = (): number => ((swappedAt === null) ? -1 : (clock.now() - swappedAt));
    const dead = (): boolean => since() >= diesAt;
    const freshIndex = (): number => 5 + (((cutsFirstAt !== null) && (since() >= cutsFirstAt)) ? 1 : 0) + (dead() ? 1 : 0);

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => 5 }) } });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId), streamInfo(numericStreamId, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        if(swappedAt !== null) {

          return null;
        }

        swappedAt = clock.now();
        entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, ended: dead, segmentIndex: freshIndex }) };

        return { context: fake.page, page: fake.page };
      }
    }, makeDeps(clock));

    await driveUntilEnded(clock, reasons, UNDELIVERED_DRIVE_MS);

    return { messages, reasons, swappedAt };
  }

  test("a fresh capture that dies inside its window counts as undelivered at its death, its last flush included", async (t) => {

    /* The frozen index fires a round that swaps in a fresh capture whose recording ends six seconds past the swap, its last flush cutting one segment as it ends.
     * A reading inside the recovery grace finds that segment and opens the window, and the death the check answers once the grace closes charges the open record
     * as it stands, so the dying capture's flush never reads as delivery.
     */
    const { messages, reasons, swappedAt } = await driveDyingCapture({ cutsFirstAt: null, diesAt: 6000, numericStreamId: 9622, t });

    assert.ok(swappedAt !== null, "precondition: the frozen index fired a round, which swapped");
    assert.equal(countMessages(messages, "The tab's recording ended while the stream still held it"), 1, "precondition: the fresh capture's recording died");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "its death counted the replacement as undelivered");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "its flushed segment confirming nothing");
    assert.deepEqual(reasons, [STUCK_REASON], "so that stuck round with the death's own failed one ends the stream");
  });

  test("a fresh capture that dies past its window's close with the window open counts as undelivered, the flush that raises its index included", async (t) => {

    /* The fresh capture cuts one segment just past the swap, which opens its window, and freezes, and its recording ends just past the window's close, its last
     * flush raising the index once more. The death reads nothing, so that flush, which a reading past the close would take for the capture still delivering,
     * confirms nothing, and the open record is charged as it stands.
     */
    const { messages, reasons, swappedAt } = await driveDyingCapture({ cutsFirstAt: 1000, diesAt: (MONITOR_INTERVAL + SEGMENT_STALENESS_TIMEOUT_MS + 1000),
      numericStreamId: 9623, t });

    assert.ok(swappedAt !== null, "precondition: the frozen index fired a round, which swapped");
    assert.equal(countMessages(messages, "The tab's recording ended while the stream still held it"), 1, "precondition: the fresh capture's recording died");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "its death counted the replacement as undelivered");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "its flushed segment confirming nothing");
    assert.deepEqual(reasons, [STUCK_REASON], "so that stuck round with the death's own failed one ends the stream");
  });

  test("a replacement whose capture delivers no segment counts on the circuit breaker, which ends the stream at its threshold", async (t) => {

    // The same capture at a threshold of one: the first stall after the swap counts the undelivered round through the breaker, which trips before another swap.
    const clock = new TestClock();
    const messages = captureLogs(t);
    const threshold = CONFIG.recovery.circuitBreakerThreshold;

    CONFIG.recovery.circuitBreakerThreshold = 1;

    try {

      const { reasons, swaps } = startUndeliveredSwaps(9612, clock);

      await driveUntilEnded(clock, reasons, UNDELIVERED_DRIVE_MS);

      assert.equal(swaps.length, 1, "the stream took one swap");
      assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "whose capture the next stall found undelivered");
      assert.equal(countMessages(messages, "Recovery exhausted (%s) - giving up on this source."), 1, "and the breaker's count of that round tripped it");
      assert.deepEqual(reasons, ["recovery kept failing"], "ending the stream through the breaker");
    } finally {

      CONFIG.recovery.circuitBreakerThreshold = threshold;
    }
  });

  test("a fresh tab that hangs after each swap with no segment delivered ends the stream at its second such round", async (t) => {

    /* The unresponsive-tab trigger replaces a hung tab, and every replacement swaps in a tab that hangs as well, its capture delivering nothing. The timeout streak
     * restarts at each swap, so each round begins once the fresh tab has stopped answering, and finds the last replacement undelivered.
     */
    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9613 }));

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let swaps = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-13", streamInfo(9613, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        swaps++;

        return { context: fake.page, page: fake.page };
      }
    }, makeDeps(clock));

    await driveUntilEnded(clock, reasons, UNDELIVERED_DRIVE_MS);

    assert.equal(countMessages(messages, "Tab unresponsive - recovering via"), 3, "the hung tab and each fresh one reached the unresponsive trigger");
    assert.equal(swaps, 2, "the first two rounds swapped, and the third ended the stream before its own began");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 2, "each finding the last replacement undelivered");
    assert.deepEqual(reasons, [STUCK_REASON], "and the second such round ends the stream as a stuck tab");
  });

  test("a replacement whose capture delivers past its window's close recovers there, its line timed to its first segment, and the next round counts nothing for it",
    async (t) => {

      /* The index stands at five until the swap's capture cuts its first segment, and the capture then cuts one every tick past its window's close and freezes,
       * so the staleness trigger fires again after the recovery. The first segment opens the window and confirms nothing, and the first reading a whole staleness
       * window past it, which finds the index still rising, writes the recovery line, timed to that first segment.
       */
      const clock = new TestClock();

      let index = 5;

      register({ ...makeRegistryEntry({ id: 9614 }), identity: { ...makePendingCaptureIdentity(),
        captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];

      let answers: Nullable<TabReplacementResult>[] = [{ context: fake.page, page: fake.page }];

      const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-14", streamInfo(9614, clock), {

        onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          const [ answer = null, ...rest ] = answers;

          answers = rest;

          return answer;
        }
      }, makeDeps(clock));

      handle = monitor;

      await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

      assert.equal(answers.length, 0, "precondition: the frozen index fired a round, which swapped");
      assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and the swap alone is no recovery");

      index = 6;

      await advance(clock, MONITOR_INTERVAL);

      const firstDeliveryAt = clock.now();

      assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "the tick that reads the capture's first segment opens its window and confirms nothing");

      // Tick by tick, a segment each, to the reading that holds the window, which the read stops at.
      for(let tick = 0; (tick < ((SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 4)) && (countMessages(messages, RECOVERED_PREFIX) === 0); tick++) {

        index++;

        // Sequential by definition: each segment is read on its own tick.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.equal(countMessages(messages, RECOVERED_PREFIX), 1, "a reading past the window's close that finds the index still rising writes the recovery line");
      assert.ok((clock.now() - firstDeliveryAt) >= SEGMENT_STALENESS_TIMEOUT_MS, "at a reading a whole staleness window past the first segment");
      assert.equal(monitor.getMetrics().tabReplacementSuccesses, 1, "and counts the replacement's success");
      assert.equal(monitor.getMetrics().totalRecoveryTimeMs, 24000, "timed from the index's last advance at two seconds to the first segment at twenty-six");

      // Tick by tick to the next frozen stretch's round, which the read stops at.
      const budget = (SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 4;

      for(let tick = 0; (tick < budget) && (countMessages(messages, CONTINUES_LINE) === 0) && (reasons.length === 0); tick++) {

        // Sequential by definition: each tick's work must settle before the next firing.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.equal(countMessages(messages, CONTINUES_LINE), 1, "the next stall's round failed and leaves the stream continuing");
      assert.equal(countMessages(messages, UNDELIVERED_LINE), 0, "finding the last replacement delivered, so counting nothing for it");
      assert.deepEqual(reasons, [], "and the round is the stream's first stuck round");
    });

  for(const [ offset, [ direction, stepMs ] ] of ([ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const).entries()) {

    test("a replacement's delivery window holds at its first rising reading a whole staleness window past its first segment when the time of day steps " +
      direction + " an hour", async (t) => {

      /* The frozen index fires a round at twenty-four, which swaps, and the swap's capture cuts its first segment at twenty-six and one every tick after it. The
       * window is a difference of the monitor clock's monotonic readings, so the reading at forty-four, short of its close, confirms nothing and the reading at
       * forty-six, at its close, holds it, whichever way the time of day steps.
       */
      const clock = new TestClock();
      const numericStreamId = 9690 + offset;

      let index = 5;

      register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(),
        captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);

      let answers: Nullable<TabReplacementResult>[] = [{ context: fake.page, page: fake.page }];

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId), streamInfo(numericStreamId, clock), {

        onSourceFailed: (): void => undefined,
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          const [ answer = null, ...rest ] = answers;

          answers = rest;

          return answer;
        }
      }, makeDeps(clock));

      await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

      assert.equal(answers.length, 0, "precondition: the frozen index fired a round, which swapped");

      index = 6;

      await advance(clock, MONITOR_INTERVAL);
      clock.stepWall(stepMs);

      // Tick by tick, a segment each, through the reading short of the window's close.
      for(let tick = 0; tick < ((SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) - 1); tick++) {

        index++;

        // Sequential by definition: each segment is read on its own tick.
        // eslint-disable-next-line no-await-in-loop
        await advance(clock, MONITOR_INTERVAL);
      }

      assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "the reading short of the window's close confirms nothing");

      index++;
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, RECOVERED_PREFIX), 1, "and the reading at its close holds the window and writes the recovery line");
    });
  }

  test("a play/unmute that recovers the fresh page before its capture delivers writes the one recovery line, and the delivery after it writes none", async (t) => {

    /* The frozen index fires a round that swaps in a capture that has not yet delivered, and the fresh page pauses until the ladder's play/unmute answers it.
     * That rung takes the replacement's pending recovery over and is confirmed on the page's progress, so the capture's window, which opens at its first segment
     * after the rung and holds a staleness window later, closes the replacement's record alone, with no line or success of its own.
     */
    const clock = new TestClock();

    let index = 5;
    let paused = false;
    let playhead = 0;

    register({ ...makeRegistryEntry({ id: 9617 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock, onEvaluate: (call): void => call.resolve(paused ? { ...videoState(playhead), networkState: 1, paused: true, readyState: 4 } :
      { ...videoState(++playhead), networkState: 1 }) });
    const reasons: string[] = [];

    let answers: Nullable<TabReplacementResult>[] = [{ context: fake.page, page: fake.page }];

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-17", streamInfo(9617, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        const [ answer = null, ...rest ] = answers;

        answers = rest;

        return answer;
      }
    }, makeDeps(clock));

    handle = monitor;

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(answers.length, 0, "precondition: the frozen index fired a round, which swapped");

    paused = true;

    // Tick by tick to the ladder's rung on the paused fresh page, which the read stops at.
    for(let tick = 0; (tick < 20) && (countMessages(messages, "%s did not resolve the issue") === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, "%s did not resolve the issue"), 1, "precondition: the ladder's rung took over the replacement's pending recovery");

    paused = false;

    // Tick by tick to the rung's confirmation, which the read stops at.
    for(let tick = 0; (tick < 20) && (countMessages(messages, RECOVERED_PREFIX) === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(monitor.getMetrics().playUnmuteSuccesses, 1, "precondition: the page's progress confirmed the rung");

    // A segment every tick past the window's close, so a reading there holds the window.
    for(let tick = 0; tick < ((SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 2); tick++) {

      index++;

      // Sequential by definition: each segment is read on its own tick.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, RECOVERED_PREFIX), 1, "the delivery after the rung's confirmation writes no line of its own");
    assert.equal(monitor.getMetrics().tabReplacementSuccesses, 0, "and counts no success for the replacement");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 0, "precondition: no replacement began before the delivery");

    // The capture freezes again, and tick by tick to the next stall's round, which the read stops at.
    for(let tick = 0; (tick < ((SEGMENT_STALENESS_TIMEOUT_MS / MONITOR_INTERVAL) + 4)) && (countMessages(messages, CONTINUES_LINE) === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the next stall's round failed and leaves the stream continuing");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 0, "finding the window's holding closed the replacement's record, so counting nothing for it");
    assert.deepEqual(reasons, [], "and the stream continues");
  });

  /**
   * Replaces a hung tab with a fresh one that hangs from the swap on, its capture's segment index read from how many state reads the fresh tab has been issued,
   * and drives the fresh tab's timeout streak to the round it begins or the stream's end. A read is counted as it is issued, after the tick's own reading of the
   * index, so a segment the row cuts at a read's issue is first seen by the tick after it, or by the round the streak begins.
   * @param options - The drive.
   * @param options.index - Reads the capture's segment index from the count of the fresh tab's state reads issued, once the swap has landed. The index reads one
   *                        before then.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns The captured lines, the reasons the stream ended with, and the instant each of the fresh tab's state reads was issued.
   */
  async function driveHangingFreshTab({ index, numericStreamId, t }: { index: (freshReads: number) => number; numericStreamId: number; t: TestContext }):
  Promise<{ messages: string[]; readsAt: number[]; reasons: string[] }> {

    const clock = new TestClock();
    const readsAt: number[] = [];

    let swappedAt: Nullable<number> = null;

    const captureIndex = (): number => (((swappedAt === null) || (clock.now() <= swappedAt)) ? 1 : index(readsAt.length));

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: captureIndex }) } });

    const messages = captureLogs(t);
    const stuck = makeFakePage({ clock });
    const fresh = makeFakePage({ clock, onEvaluate: (call): void => {

      if(String(call.args[0]).includes("currentTime")) {

        readsAt.push(clock.now());
      }
    } });
    const reasons: string[] = [];

    let answers: Nullable<TabReplacementResult>[] = [{ context: fresh.page, page: fresh.page }];

    handle = monitorPlaybackHealth(stuck.page, stuck.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId), streamInfo(numericStreamId, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        const [ answer = null, ...rest ] = answers;

        answers = rest;
        swappedAt ??= (answer === null) ? null : clock.now();

        return answer;
      }
    }, makeDeps(clock));

    await driveHungTab(clock);

    assert.equal(answers.length, 0, "precondition: the hung tab's round swapped in the fresh tab");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and the swap alone is no recovery");

    // Tick by tick to the fresh tab's round, which the read stops at.
    for(let tick = 0; (tick < 30) && (countMessages(messages, CONTINUES_LINE) === 0) && (reasons.length === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    return { messages, readsAt, reasons };
  }

  test("a capture that keeps delivering while its fresh tab hangs is confirmed as the hang's round begins past its window's close, which counts nothing for it",
    async (t) => {

      /* The fresh tab hangs from the swap on. Its capture cuts its first segment as the swap lands, which the tick after the swap reads, opening the window, and
       * its next as the last read of the fresh tab's timeout streak is issued, past the window's close and after that tick's own reading of the index. The round
       * the streak begins reads that delivery before it counts anything, so the window holds there and the replacement recovers.
       */
      const { messages, readsAt, reasons } = await driveHangingFreshTab({ index: (freshReads) => ((freshReads >= 3) ? 3 : 2), numericStreamId: 9616, t });
      const roundAt = (readsAt[2] ?? 0) + UNRESPONSIVE_PROBE_TIMEOUT;

      assert.equal(readsAt.length, 3, "precondition: the fresh tab's streak issued three reads, the capture delivering as the last was issued");
      assert.ok((roundAt - (readsAt[0] ?? 0)) >= SEGMENT_STALENESS_TIMEOUT_MS, "precondition: and its round began a whole window past the first segment's reading");
      assert.equal(countMessages(messages, RECOVERED_PREFIX), 1, "the hang's round confirmed the replacement as it began");
      assert.equal(countMessages(messages, UNDELIVERED_LINE), 0, "and counted nothing for it");
      assert.equal(countMessages(messages, CONTINUES_LINE), 1, "its own attempts failing and leaving the stream continuing");
      assert.deepEqual(reasons, [], "as the stream's first stuck round");
    });

  test("a round that begins while the last replacement's window is open counts that replacement as undelivered", async (t) => {

    /* The fresh tab hangs from the swap on. Its capture cuts its first segment as the second read of the fresh tab's timeout streak is issued, which the tick
     * that issues the last read sees, opening the window there, and another as that last read is issued. The round the streak begins finds the index risen inside
     * the window, which confirms nothing, so the replacement counts as undelivered, and that stuck round with the fresh tab's own failed one ends the stream.
     */
    const { messages, readsAt, reasons } = await driveHangingFreshTab({ index: (freshReads) => ((freshReads >= 3) ? 3 : ((freshReads >= 2) ? 2 : 1)),
      numericStreamId: 9619, t });
    const roundAt = (readsAt[2] ?? 0) + UNRESPONSIVE_PROBE_TIMEOUT;

    assert.equal(readsAt.length, 3, "precondition: the fresh tab's streak issued three reads");
    assert.ok((roundAt - (readsAt[1] ?? 0)) < SEGMENT_STALENESS_TIMEOUT_MS, "precondition: and its round began less than a window past the first segment's cut");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "the round counted the replacement as undelivered");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and read no recovery");
    assert.deepEqual(reasons, [STUCK_REASON], "so the stream ended as a stuck tab");
  });

  /**
   * Drives a relay that errors into its capture fallback, every capture the row's handler swaps in reading the segment index the row sets and delivering
   * nothing, until the stream ends or the drive's bound passes.
   * @param options - The drive.
   * @param options.index - The segment index each swapped-in capture's segmenter reads throughout.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns The captured lines, the reasons the stream ended with, and how many swaps the handler made.
   */
  async function driveUndeliveredFallback({ index, numericStreamId, t }: { index: number; numericStreamId: number; t: TestContext }):
  Promise<{ messages: string[]; reasons: string[]; swaps: number }> {

    const clock = new TestClock();
    const proxy = {

      getConsecutiveErrors: (): number => 0,
      getLastSegmentTime: (): Nullable<number> => null,
      getSegmentIndex: (): number => 0,
      getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => true,
      isStopped: (): boolean => false,
      stop: (): void => undefined
    } as unknown as NativeProxy;

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: makeNativeIdentity({ captureCodec: "H264", nativeProxy: proxy }) });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    let swaps = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId), streamInfo(numericStreamId, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        swaps++;

        // Stands in for the real handler's splice: the entry takes a fresh capture that delivers nothing.
        entry.identity = { ...makePendingCaptureIdentity(), captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) };

        return { context: fake.page, page: fake.page };
      }
    }, makeDeps(clock));

    await driveUntilEnded(clock, reasons, UNDELIVERED_DRIVE_MS);

    return { messages, reasons, swaps };
  }

  test("a native fallback whose capture delivers no segment counts on the breaker alone, so the stuck rounds after it end the stream a round later",
    async (t) => {

      /* The relay errors, and the fallback swaps in a capture that delivers nothing, as does every staleness round after it. The fallback's round never counts
       * toward the tally, so the stall after it raises nothing there, and the two stuck rounds after the fallback end the stream at the fourth stall.
       */
      const { messages, reasons, swaps } = await driveUndeliveredFallback({ index: 5, numericStreamId: 9615, t });

      assert.equal(countMessages(messages, "Switched to capture mode for"), 1, "precondition: the relay's fallback swapped in a capture");
      assert.equal(countMessages(messages, UNDELIVERED_LINE), 3, "each stall after a swap found that replacement undelivered");
      assert.equal(swaps, 3, "so the fallback and two stuck rounds swapped, and the third stuck round ended the stream before its own began");
      assert.deepEqual(reasons, [STUCK_REASON], "as a stuck tab");
    });

  test("a native fallback whose capture numbers its segments from zero and delivers none counts on the breaker alone, its stalls read as any capture's",
    async (t) => {

      /* The production splice of a relay that stored no segment carries no continuity, so the fallback's capture starts at index zero. The staleness check arms
       * on that attached segmenter, so the stall after the fallback finds its round undelivered, and the stream ends as the row above's does.
       */
      const { messages, reasons, swaps } = await driveUndeliveredFallback({ index: 0, numericStreamId: 9618, t });

      assert.equal(countMessages(messages, "Switched to capture mode for"), 1, "precondition: the relay's fallback swapped in a capture");
      assert.equal(countMessages(messages, UNDELIVERED_LINE), 3, "each stall after a swap found that replacement undelivered");
      assert.equal(swaps, 3, "so the fallback and two stuck rounds swapped, and the third stuck round ended the stream before its own began");
      assert.deepEqual(reasons, [STUCK_REASON], "as a stuck tab");
    });
});

describe("monitorPlaybackHealth: a struggling source's hand-offs, its delivery window and the ready tab's hold", () => {

  /**
   * Builds the owner hand-offs a row's monitor is started with, each recording what it was told: an ending by its reason, "struggling" and "recovered".
   * @param calls - The array each hand-off records into.
   * @returns The hand-offs.
   */
  function recordingOwner(calls: string[]): Pick<MonitorCallbacks, "onSourceFailed" | "onSourceRecovered" | "onSourceStruggling"> {

    return {

      onSourceFailed: (ending): void => { calls.push(STREAM_END_REASONS[ending]); },
      onSourceRecovered: (): void => { calls.push("recovered"); },
      onSourceStruggling: (): void => { calls.push("struggling"); }
    };
  }

  /**
   * Starts a monitor on a capture whose segment index stands at one until the row moves it and a page whose video plays on every read, with a replacement handler
   * that fails every attempt, and drives the frozen index to its first staleness round, which fails on the page still open and leaves the tally standing at one.
   * @param options - The drive.
   * @param options.clock - The row's clock.
   * @param options.lastSampleArrivals - What the capture answers for each track's last arrival. Defaults to the session double's own default.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.page - The page double the monitor watches. Defaults to one that answers every read at once.
   * @param options.segmentDuration - The stream's own segment duration, in seconds. Defaults to the settings default.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns What the monitor told the owner, a step of the capture's index, the captured lines, the monitor, and how many replacement attempts the handler took.
   */
  async function startStruggling({ clock, lastSampleArrivals, numericStreamId, page, segmentDuration, t }: { clock: TestClock;
    lastSampleArrivals?: CaptureSession["lastSampleArrivals"]; numericStreamId: number; page?: ReturnType<typeof makeFakePage>; segmentDuration?: number;
    t: TestContext; }): Promise<{ calls: string[]; deliver: () => void; messages: string[]; monitor: MonitorHandle; replacements: () => number }> {

    let index = 1;
    let replacements = 0;

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, lastSampleArrivals, segmentIndex: () => index }) } });

    const messages = captureLogs(t);
    const fake = page ?? makeAnsweringPage(clock);
    const calls: string[] = [];
    const settings = (segmentDuration === undefined) ? makeStreamSettings() : makeStreamSettings({ segmentDuration });

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId),
      { ...streamInfo(numericStreamId, clock), settings }, {

        ...recordingOwner(calls),
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          return null;
        }
      }, makeDeps(clock));

    handle = monitor;

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the frozen index fired a staleness round, which failed on the page still open");

    return { calls, deliver: (): void => { index++; }, messages, monitor, replacements: (): number => replacements };
  }

  /**
   * Advances the clock tick by tick until the predicate holds or the bound passes.
   * @param clock - The row's clock.
   * @param done - Reads whether the row has what it waits for.
   * @param boundMs - How long to drive at most.
   * @param step - What the row does before each tick.
   */
  async function tickUntil(clock: TestClock, done: () => boolean, boundMs: number, step: () => void = (): void => undefined): Promise<void> {

    for(let elapsed = 0; (elapsed < boundMs) && !done(); elapsed += MONITOR_INTERVAL) {

      step();

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }
  }

  test("a fresh monitor's delivery window starts closed", (t) => {

    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9630 }));
    captureLogs(t);

    const fake = makeFakePage({ clock });

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-30", streamInfo(9630, clock), { onSourceFailed: (): void => undefined },
      makeDeps(clock));

    assert.equal(handle.deliveryWindowOpen(), false);
  });

  test("a stuck round short of the end tells the owner the source struggles, and the next replacement's window reads open from its first delivery until it " +
    "holds, which tells the owner the source recovered", async (t) => {

    const clock = new TestClock();

    let index = 1;

    register({ ...makeRegistryEntry({ id: 9631 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const calls: string[] = [];

    let answers: Nullable<TabReplacementResult>[] = [ null, null, { context: fake.page, page: fake.page } ];

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-31", streamInfo(9631, clock), {

      ...recordingOwner(calls),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        const [ answer = null, ...rest ] = answers;

        answers = rest;

        return answer;
      }
    }, makeDeps(clock));

    handle = monitor;

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the frozen index's round failed on the page still open");
    assert.deepEqual(calls, ["struggling"], "the round short of the end tells the owner the source struggles, once");
    assert.equal(monitor.deliveryWindowOpen(), false, "with no window open");

    await tickUntil(clock, () => answers.length === 0, SEGMENT_STALENESS_TIMEOUT_MS * 2);

    assert.equal(answers.length, 0, "precondition: the next round swapped in a fresh capture");
    assert.equal(monitor.deliveryWindowOpen(), false, "and the swap alone opens no window");

    index++;
    await advance(clock, MONITOR_INTERVAL);

    const openedAt = clock.now();

    assert.equal(monitor.deliveryWindowOpen(), true, "the fresh capture's first delivery opens its window");

    // A segment every tick, the window reading open before each until the reading that holds it.
    let openThroughout = true;

    await tickUntil(clock, () => calls.includes("recovered"), SEGMENT_STALENESS_TIMEOUT_MS * 2, () => {

      openThroughout &&= monitor.deliveryWindowOpen();
      index++;
    });

    assert.ok(openThroughout, "the window reads open until it holds");
    assert.ok((clock.now() - openedAt) >= SEGMENT_STALENESS_TIMEOUT_MS, "which a reading a whole staleness window past the first delivery finds");
    assert.deepEqual(calls, [ "struggling", "recovered" ], "the held window tells the owner the source recovered, once");
    assert.equal(monitor.deliveryWindowOpen(), false, "and the window reads closed");
  });

  test("a replacement's window that never holds reads open from its first delivery until the next replacement counts it undelivered, a stuck round that " +
    "tells the owner the source struggles", async (t) => {

    const clock = new TestClock();
    const swaps: number[] = [];

    // The capture cuts one segment just past each swap and freezes.
    register({ ...makeRegistryEntry({ id: 9632 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => 5 + swaps.filter((swappedAt) => clock.now() > swappedAt).length }) } });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const calls: string[] = [];

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-32", streamInfo(9632, clock), {

      ...recordingOwner(calls),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        await clock.delay(TUNE_MS);

        swaps.push(clock.now());

        return { context: fake.page, page: fake.page };
      }
    }, makeDeps(clock));

    handle = monitor;

    // Tick by tick to the reading of the first swap's one segment, which opens its window.
    await tickUntil(clock, () => monitor.deliveryWindowOpen(), SEGMENT_STALENESS_TIMEOUT_MS * 2);

    assert.equal(swaps.length, 1, "precondition: the frozen index fired a round, which swapped");
    assert.equal(monitor.deliveryWindowOpen(), true, "the swap's one segment opens its window");
    assert.deepEqual(calls, [], "and the owner has heard nothing");

    // Tick by tick to the next stall's round, the window reading open before each tick until it begins.
    let openThroughout = true;

    await tickUntil(clock, () => calls.length > 0, SEGMENT_STALENESS_TIMEOUT_MS * 2, () => { openThroughout &&= monitor.deliveryWindowOpen(); });

    assert.ok(openThroughout, "the window reads open while its capture stands frozen");
    assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "the next round counts the replacement undelivered");
    assert.deepEqual(calls, ["struggling"], "a stuck round that tells the owner the source struggles");
    assert.equal(monitor.deliveryWindowOpen(), false, "and the window reads closed");
  });

  test("a stuck round's own resumed capture reads open from its first segment past the round's index until its window holds, which tells the owner the " +
    "source recovered, and a hold armed meanwhile never answers", async (t) => {

    const clock = new TestClock();
    const { calls, deliver, monitor } = await startStruggling({ clock, numericStreamId: 9633, t });
    const freezes: number[] = [];

    assert.deepEqual(calls, ["struggling"], "precondition: the failed round told the owner the source struggles");
    assert.equal(monitor.deliveryWindowOpen(), false, "precondition: no window is open before the capture resumes");

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "the resumed capture's first segment past the round's index opens the window, with no replacement behind it");

    monitor.holdReadyTab(() => { freezes.push(clock.now()); });

    await tickUntil(clock, () => calls.includes("recovered"), SEGMENT_STALENESS_TIMEOUT_MS * 2, deliver);

    assert.deepEqual(calls, [ "struggling", "recovered" ], "the window holds and tells the owner the source recovered");
    assert.equal(monitor.deliveryWindowOpen(), false, "and reads closed");
    assert.deepEqual(freezes, [], "the hold's freeze answer never called, the capture delivering throughout");
  });

  /**
   * Starts a monitor on a capture frozen at index one whose sound arrives, and drives its staleness round, whose attempts fail and leave a stuck round standing,
   * and the round after it, whose first attempt swaps in a fresh capture. The fresh capture cuts a segment on each tick the row delivers one, and its sound
   * arrives only once the row turns it on. It reads no picture frame, so the audio stall check leaves it alone and the delivery window alone reads its sound.
   * @param options - The drive.
   * @param options.clock - The row's clock.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns What the monitor told the owner, a step of the fresh capture's index, the captured lines, the monitor, and the switch that turns its sound on.
   */
  async function startSoundlessSwap({ clock, numericStreamId, t }: { clock: TestClock; numericStreamId: number; t: TestContext }): Promise<{ calls: string[];
    deliver: () => void; messages: string[]; monitor: MonitorHandle; soundOn: () => void; }> {

    let index = 1;
    let sound = false;

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const calls: string[] = [];

    let answers: Nullable<TabReplacementResult>[] = [ null, null, { context: fake.page, page: fake.page } ];

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId), streamInfo(numericStreamId, clock), {

      ...recordingOwner(calls),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        const [ answer = null, ...rest ] = answers;

        answers = rest;

        // Stands in for the real handler's splice: the entry takes the fresh capture, whose own sound the monitor reads from here on.
        if(answer !== null) {

          entry.identity = { ...makePendingCaptureIdentity(),
            captureSession: makeCaptureSessionDouble({ lastSampleArrivals: (): { audio: Nullable<number>; video: null } => ({ audio: sound ? clock.monotonic() : null,
              video: null }), segmentIndex: () => index }) };
        }

        return answer;
      }
    }, makeDeps(clock));

    handle = monitor;

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.deepEqual(calls, ["struggling"], "precondition: the frozen index's round failed on the page still open, a stuck round short of the end");

    await tickUntil(clock, () => answers.length === 0, SEGMENT_STALENESS_TIMEOUT_MS * 2);

    assert.equal(answers.length, 0, "precondition: the next round swapped in the fresh capture");

    return { calls, deliver: (): void => { index++; }, messages, monitor, soundOn: (): void => { sound = true; } };
  }

  /**
   * Delivers a segment on each tick from the swap, the fresh capture's sound missing throughout, until a whole staleness timeout past the tick that opened its
   * window has passed, and reads whether the window read open before every tick of it.
   * @param clock - The row's clock.
   * @param monitor - The row's monitor.
   * @param deliver - Cuts the fresh capture's next segment.
   * @returns Whether the window read open throughout, and how long past the tick that opened it the delivery ran.
   */
  async function deliverWithoutSound(clock: TestClock, monitor: MonitorHandle, deliver: () => void): Promise<{ elapsed: number; openThroughout: boolean }> {

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    const openedAt = clock.now();

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the fresh capture's first segment opened its window");

    // The window as each tick of the delivery found it, and as the last one left it.
    const readings: boolean[] = [];

    await tickUntil(clock, () => false, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2), () => {

      readings.push(monitor.deliveryWindowOpen());
      deliver();
    });

    readings.push(monitor.deliveryWindowOpen());

    return { elapsed: clock.now() - openedAt, openThroughout: readings.every(Boolean) };
  }

  test("a replacement whose capture delivers its picture with no sound keeps its window open past the staleness timeout, confirms no recovery, and the next " +
    "round counts it undelivered", async (t) => {

    // The capture the swap retired reports its sound arriving throughout, so a window that stays open reads the swapped capture's own missing sound, never the
    // retired capture's.
    const clock = new TestClock();
    const { calls, deliver, messages, monitor } = await startSoundlessSwap({ clock, numericStreamId: 9642, t });
    const { elapsed, openThroughout } = await deliverWithoutSound(clock, monitor, deliver);

    assert.ok(openThroughout, "the window reads open while the capture delivers its picture with no sound");
    assert.ok(elapsed > SEGMENT_STALENESS_TIMEOUT_MS, "past a whole staleness timeout from its first delivery, every tick of it finding the index risen");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "the window writes no recovery line");
    assert.deepEqual(calls, ["struggling"], "and tells the owner nothing of a recovery");

    // The capture freezes, and tick by tick to the stall's round, which the read stops at.
    await tickUntil(clock, () => countMessages(messages, UNDELIVERED_LINE) > 0, SEGMENT_STALENESS_TIMEOUT_MS * 2);

    assert.equal(countMessages(messages, UNDELIVERED_LINE), 1, "the next round counts the replacement undelivered");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and no recovery was ever read");
    assert.deepEqual(calls, [ "struggling", STUCK_REASON ], "so that round raises the standing tally to the stream's end, the owner told no recovery");
  });

  test("a replacement whose capture delivers its picture with no sound holds its window at the first rise past the staleness timeout once its sound arrives",
    async (t) => {

      const clock = new TestClock();
      const { calls, deliver, messages, monitor, soundOn } = await startSoundlessSwap({ clock, numericStreamId: 9643, t });
      const { elapsed, openThroughout } = await deliverWithoutSound(clock, monitor, deliver);

      assert.ok(openThroughout && (elapsed > SEGMENT_STALENESS_TIMEOUT_MS), "precondition: the window stood open past the staleness timeout with no sound");
      assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "precondition: and confirmed nothing");

      soundOn();
      deliver();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(countMessages(messages, RECOVERED_PREFIX), 1, "the first reading with the sound arriving and the index risen holds the window");
      assert.deepEqual(calls, [ "struggling", "recovered" ], "which tells the owner the source recovered, once");
      assert.equal(monitor.deliveryWindowOpen(), false, "and the window reads closed");
    });

  test("with a ready tab held, a capture frozen inside its window reads as the source's freeze on the first tick past three of the stream's own segment " +
    "durations from its latest segment, and not before, with no staleness replacement", async (t) => {

    const segmentDuration = 3;
    const clock = new TestClock();

    assert.notEqual(CONFIG.hls.segmentDuration, segmentDuration, "precondition: the stream's segment duration differs from the running configuration's");

    const { calls, deliver, messages, monitor, replacements } = await startStruggling({ clock, numericStreamId: 9634, segmentDuration, t });
    const freezes: number[] = [];
    const roundReplacements = replacements();

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

    monitor.holdReadyTab(() => { freezes.push(clock.now()); });

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    const lastSegmentAt = clock.now();
    const freezeMs = HELD_TAB_FREEZE_SEGMENTS * segmentDuration * 1000;
    const lastTickInside = Math.floor(freezeMs / MONITOR_INTERVAL) * MONITOR_INTERVAL;

    // The capture freezes, and tick by tick to the last tick inside the freeze bound.
    await advance(clock, lastTickInside);

    assert.ok(lastTickInside > (HELD_TAB_FREEZE_SEGMENTS * CONFIG.hls.segmentDuration * 1000), "precondition: a bound timed by the running configuration has passed");
    assert.deepEqual(freezes, [], "no freeze reads inside three of the stream's own segment durations");

    await advance(clock, MONITOR_INTERVAL);

    assert.deepEqual(freezes, [lastSegmentAt + lastTickInside + MONITOR_INTERVAL], "the first tick past them reads the freeze and answers it once");
    assert.equal(replacements(), roundReplacements, "with no staleness replacement");
    assert.equal(countMessages(messages, "No new segments produced"), 1, "and no staleness warning past the round's own");
    assert.deepEqual(calls, ["struggling"], "the owner told nothing else");

    await advance(clock, freezeMs);

    assert.equal(freezes.length, 1, "the answered check is disarmed");
  });

  for(const [ offset, [ direction, stepMs ] ] of ([ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const).entries()) {

    test("with a ready tab held, a capture frozen inside its window reads as the source's freeze on the first tick past the freeze bound when the time of day " +
      "steps " + direction + " an hour", async (t) => {

      // The freeze bound is a difference of the monitor clock's monotonic readings from the window's latest segment, so the step moves neither of its points.
      const clock = new TestClock();
      const { deliver, monitor } = await startStruggling({ clock, numericStreamId: 9692 + offset, t });
      const freezes: number[] = [];

      deliver();
      await advance(clock, MONITOR_INTERVAL);

      assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

      monitor.holdReadyTab(() => { freezes.push(clock.monotonic()); });

      deliver();
      await advance(clock, MONITOR_INTERVAL);

      const lastSegmentAt = clock.monotonic();
      const freezeMs = HELD_TAB_FREEZE_SEGMENTS * CONFIG.hls.segmentDuration * 1000;
      const lastTickInside = Math.floor(freezeMs / MONITOR_INTERVAL) * MONITOR_INTERVAL;

      clock.stepWall(stepMs);
      await advance(clock, lastTickInside);

      assert.deepEqual(freezes, [], "the last tick inside the bound reads no freeze");

      await advance(clock, MONITOR_INTERVAL);

      assert.deepEqual(freezes, [lastSegmentAt + lastTickInside + MONITOR_INTERVAL], "and the first tick past it reads the freeze");
    });
  }

  test("a capture frozen inside its window with no tab held reads stale at the staleness timeout and not at the held tab's freeze bound", async (t) => {

    const clock = new TestClock();
    const { deliver, messages, monitor, replacements } = await startStruggling({ clock, numericStreamId: 9635, t });
    const roundReplacements = replacements();

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    const lastSegmentAt = clock.now();

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

    await advance(clock, (HELD_TAB_FREEZE_SEGMENTS * CONFIG.hls.segmentDuration * 1000) + MONITOR_INTERVAL);

    assert.equal(replacements(), roundReplacements, "the held tab's freeze bound passing starts no replacement");

    await tickUntil(clock, () => replacements() > roundReplacements, SEGMENT_STALENESS_TIMEOUT_MS * 2);

    assert.equal(countMessages(messages, "No new segments produced"), 2, "the staleness check reads the freeze");
    assert.equal(clock.now() - lastSegmentAt, SEGMENT_STALENESS_TIMEOUT_MS + MONITOR_INTERVAL, "on the first tick past the staleness timeout");
  });

  test("a disposed hold, and a hold on a disposed monitor, answer no freeze", async (t) => {

    const clock = new TestClock();
    const { deliver, monitor } = await startStruggling({ clock, numericStreamId: 9636, t });
    const freezes: string[] = [];

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

    const released = monitor.holdReadyTab(() => { freezes.push("released"); });

    released[Symbol.dispose]();

    // A later hold stands, and the earlier hold's disposal again leaves it armed.
    monitor.holdReadyTab(() => { freezes.push("standing"); });
    released[Symbol.dispose]();

    await advance(clock, (HELD_TAB_FREEZE_SEGMENTS * CONFIG.hls.segmentDuration * 1000) + MONITOR_INTERVAL);

    assert.deepEqual(freezes, ["standing"], "the disposed hold answers nothing, and the hold that stands answers the freeze");

    monitor.holdReadyTab(() => { freezes.push("late"); });
    monitor.dispose();

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS);

    assert.deepEqual(freezes, ["standing"], "a hold on a disposed monitor answers nothing");
  });

  test("with a ready tab held on a stream of ten-second segments, a frozen capture reads as the source's freeze on the first tick past the staleness timeout " +
    "from its latest segment, the bound its own segment durations set lying past it", async (t) => {

    const segmentDuration = 10;
    const clock = new TestClock();

    assert.ok((HELD_TAB_FREEZE_SEGMENTS * segmentDuration * 1000) > SEGMENT_STALENESS_TIMEOUT_MS,
      "precondition: the freeze bound the stream's own segment durations set lies past the staleness timeout");

    const { calls, deliver, monitor, replacements } = await startStruggling({ clock, numericStreamId: 9638, segmentDuration, t });
    const freezes: number[] = [];
    const roundReplacements = replacements();

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

    // The answer moves the stream off this source, as the owner's switch does, which stops this monitor in the same frame.
    monitor.holdReadyTab(() => {

      freezes.push(clock.now());
      monitor.dispose();
    });

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    const lastSegmentAt = clock.now();

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS);

    assert.deepEqual(freezes, [], "no freeze reads at the staleness timeout itself");

    await advance(clock, MONITOR_INTERVAL);

    assert.deepEqual(freezes, [lastSegmentAt + SEGMENT_STALENESS_TIMEOUT_MS + MONITOR_INTERVAL], "the first tick past it reads the freeze and answers it once");
    assert.equal(replacements(), roundReplacements, "with no staleness replacement");
    assert.deepEqual(calls, ["struggling"], "and the owner told nothing else");
  });

  test("with a ready tab held on a stream of ten-second segments, a replacement's capture whose last segment lands while a tick reads its page starts no " +
    "staleness replacement a tick before the freeze reads", async (t) => {

    const segmentDuration = 10;
    const clock = new TestClock();

    let index = 1;
    let playhead = 0;
    let raiseOnRead = false;

    register({ ...makeRegistryEntry({ id: 9639 }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => index }) } });
    captureLogs(t);

    // A page whose state read cuts the capture's next segment when the row asks, so the segment lands after the tick read the replacement's window at its start
    // and before its staleness check reads the index.
    const fake = makeFakePage({ clock, onEvaluate: (call): void => {

      if(raiseOnRead) {

        raiseOnRead = false;
        index++;
      }

      call.resolve({ ...videoState(++playhead), networkState: 1 });
    } });
    const calls: string[] = [];
    const freezes: number[] = [];

    let answers: Nullable<TabReplacementResult>[] = [{ context: fake.page, page: fake.page }];
    let replacements = 0;

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-39",
      { ...streamInfo(9639, clock), settings: makeStreamSettings({ segmentDuration }) }, {

        ...recordingOwner(calls),
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          replacements++;

          const [ answer = null, ...rest ] = answers;

          answers = rest;

          return answer;
        }
      }, makeDeps(clock));

    handle = monitor;

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(answers.length, 0, "precondition: the frozen index's staleness round swapped in a fresh capture");

    index++;
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the fresh capture's first delivery opened its window");

    monitor.holdReadyTab(() => {

      freezes.push(clock.now());
      monitor.dispose();
    });

    const swapReplacements = replacements;

    raiseOnRead = true;
    await advance(clock, MONITOR_INTERVAL);

    // The window reads the segment the page read cut on the next tick, so its latest rise stands a tick after the staleness clock's.
    await advance(clock, MONITOR_INTERVAL);

    const lastRiseAt = clock.now();

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS);

    assert.equal(replacements, swapReplacements, "the staleness timeout passing on the staleness clock starts no replacement while the hold is armed");
    assert.deepEqual(freezes, [], "and no freeze reads inside the bound from the window's latest rise");

    await advance(clock, MONITOR_INTERVAL);

    assert.deepEqual(freezes, [lastRiseAt + SEGMENT_STALENESS_TIMEOUT_MS + MONITOR_INTERVAL], "the first tick past the bound from that rise reads the freeze");
    assert.equal(replacements, swapReplacements, "with no staleness replacement");
  });

  /**
   * Drives a struggling source's resumed capture, whose picture arrives at every read, to an open window, arms a hold on it, and keeps the capture delivering
   * with its sound through the recovery grace its failed round armed, and then stops its sound, well inside a staleness timeout from the window's first delivery.
   * @param options - The drive.
   * @param options.answer - The hold's answer, handed the monitor.
   * @param options.clock - The row's clock.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns The struggling source's drive, with the clock's monotonic reading at the sound's last frame.
   */
  async function startHeldSoundStall({ answer, clock, numericStreamId, t }: { answer: (monitor: MonitorHandle) => void; clock: TestClock; numericStreamId: number;
    t: TestContext; }): Promise<Awaited<ReturnType<typeof startStruggling>> & { soundStoppedAt: number }> {

    let soundStoppedAt: Nullable<number> = null;

    const struggling = await startStruggling({ clock, lastSampleArrivals: (): { audio: number; video: number } => ({ audio: soundStoppedAt ?? clock.monotonic(),
      video: clock.monotonic() }), numericStreamId, t });
    const { deliver, monitor } = struggling;

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

    monitor.holdReadyTab(() => { answer(monitor); });

    await tickUntil(clock, () => false, RECOVERY_GRACE_MS, deliver);

    soundStoppedAt = clock.monotonic();

    return { ...struggling, soundStoppedAt };
  }

  test("with a ready tab held, a capture whose sound stops while its picture keeps arriving moves the stream to the held tab on the first tick at the sound " +
    "limit, starting no replacement", async (t) => {

    const clock = new TestClock();
    const answers: number[] = [];

    // The answer moves the stream off this source, as the owner's switch does, which stops this monitor in the same frame.
    const { calls, deliver, messages, replacements, soundStoppedAt } = await startHeldSoundStall({ answer: (monitor): void => {

      answers.push(clock.monotonic());
      monitor.dispose();
    }, clock, numericStreamId: 9644, t });
    const roundReplacements = replacements();

    await tickUntil(clock, () => answers.length > 0, AUDIO_STALL_MS * 2, deliver);

    assert.deepEqual(answers, [soundStoppedAt + AUDIO_STALL_MS], "the first tick at the sound limit past the sound's last frame answers the hold");
    assert.equal(countMessages(messages, SOUND_HOLD_LINE), 1, "under the warning that the stream is moving to the held tab");

    await advance(clock, AUDIO_STALL_MS * 2);

    assert.equal(answers.length, 1, "the hold is answered once");
    assert.equal(replacements(), roundReplacements, "and no replacement starts, on the answer's tick or after it");
    assert.equal(countMessages(messages, SOUND_REPLACEMENT_LINE), 0, "nor is one announced");
    assert.deepEqual(calls, ["struggling"], "and the owner is told nothing else");
  });

  test("an answered sound stall that leaves the monitor running disarms the hold and replaces the tab on the answer's own tick", async (t) => {

    const clock = new TestClock();
    const answers: number[] = [];
    const { calls, deliver, messages, replacements } = await startHeldSoundStall({ answer: (): void => { answers.push(clock.now()); }, clock,
      numericStreamId: 9645, t });
    const roundReplacements = replacements();

    await tickUntil(clock, () => answers.length > 0, AUDIO_STALL_MS * 2, deliver);

    assert.equal(answers.length, 1, "precondition: the stopped sound answered the hold");
    assert.ok(replacements() > roundReplacements, "the stall falls through to a replacement on the answer's own tick");
    assert.equal(countMessages(messages, SOUND_HOLD_LINE), 1, "after the hold's own warning");
    assert.equal(countMessages(messages, SOUND_REPLACEMENT_LINE), 1, "under the replacement's own warning");

    await tickUntil(clock, () => calls.length > 1, AUDIO_STALL_MS * 2, deliver);

    assert.equal(answers.length, 1, "the answered hold answers nothing again");
    assert.deepEqual(calls, [ "struggling", STUCK_REASON ], "whose failed round is the second stuck round, which ends the stream");
  });

  // The monitor interval the long-interval rows tick at, every tick of it past the sound limit and past a staleness timeout from the tick before it.
  const LONG_INTERVAL_MS = 20000;

  /**
   * Starts a monitor at the long interval on a capture whose picture arrives at every read and whose sound never does, its index rising every second, with a
   * handler that swaps in a fresh capture of the same kind at every replacement.
   * @param options - The drive.
   * @param options.clock - The row's clock.
   * @param options.numericStreamId - The id the monitor and registry agree on.
   * @param options.t - The row's test context, whose mocks capture the lines.
   * @returns What the monitor told the owner, the captured lines, the monitor, and the instant of each swap.
   */
  function startLongIntervalSoundless({ clock, numericStreamId, t }: { clock: TestClock; numericStreamId: number; t: TestContext }): { calls: string[];
    messages: string[]; monitor: MonitorHandle; swaps: number[]; } {

    const soundless = (): CaptureSession => makeCaptureSessionDouble({ lastSampleArrivals: (): { audio: null; video: number } => ({ audio: null,
      video: clock.monotonic() }), segmentIndex: () => Math.floor(clock.now() / 1000) });

    register({ ...makeRegistryEntry({ id: numericStreamId }), identity: { ...makePendingCaptureIdentity(), captureSession: soundless() } });

    const messages = captureLogs(t);
    const fake = makeAnsweringPage(clock);
    const calls: string[] = [];
    const swaps: number[] = [];

    const monitor = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-" + String(numericStreamId),
      { ...streamInfo(numericStreamId, clock), settings: makeStreamSettings({ monitorInterval: LONG_INTERVAL_MS }) }, {

        ...recordingOwner(calls),
        onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

          swaps.push(clock.now());

          // Stands in for the real handler's splice: the entry takes a fresh capture whose sound is missing as well.
          entry.identity = { ...makePendingCaptureIdentity(), captureSession: soundless() };

          return { context: fake.page, page: fake.page };
        }
      }, makeDeps(clock));

    handle = monitor;

    return { calls, messages, monitor, swaps };
  }

  test("at a twenty-second monitor interval, a source whose sound stays missing ends through the stuck-round tally, no window holding on its picture alone",
    async (t) => {

      const clock = new TestClock();
      const { calls, messages, swaps } = startLongIntervalSoundless({ clock, numericStreamId: 9646, t });

      await tickUntil(clock, () => calls.includes(STUCK_REASON), LONG_INTERVAL_MS * 12);

      assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "no window confirmed a recovery on the picture alone");
      assert.deepEqual(calls, [ "struggling", STUCK_REASON ], "so the stuck-round tally reached the stream's end");
      assert.equal(countMessages(messages, SOUND_REPLACEMENT_LINE), 3, "through the replacement the stopped sound fired on every second tick");
      assert.equal(swaps.length, 2, "the first two of which swapped in fresh captures");
      assert.equal(countMessages(messages, UNDELIVERED_LINE), 2, "each counted undelivered by the replacement after it, its window never holding");
    });

  test("at a twenty-second monitor interval, a source whose sound stays missing moves to the held tab while one is held, no window holding on its picture " +
    "alone", async (t) => {

    const clock = new TestClock();
    const { messages, monitor, swaps } = startLongIntervalSoundless({ clock, numericStreamId: 9647, t });
    const answers: number[] = [];

    // Tick by tick to the first replacement's window opening, which a hold needs.
    await tickUntil(clock, () => monitor.deliveryWindowOpen(), LONG_INTERVAL_MS * 6);

    assert.equal(swaps.length, 1, "precondition: the stopped sound's first replacement swapped in a fresh capture, whose first delivery opened its window");

    // The answer moves the stream off this source, as the owner's switch does, which stops this monitor in the same frame.
    monitor.holdReadyTab(() => {

      answers.push(clock.now());
      monitor.dispose();
    });

    const openedAt = clock.now();

    await tickUntil(clock, () => answers.length > 0, LONG_INTERVAL_MS * 4);

    assert.deepEqual(answers, [openedAt + LONG_INTERVAL_MS], "the next tick, past the sound limit and the window's close alike, answers the hold");
    assert.equal(countMessages(messages, SOUND_HOLD_LINE), 1, "under the warning that the stream is moving to the held tab");
    assert.equal(swaps.length, 1, "with no further replacement");
    assert.equal(countMessages(messages, RECOVERED_PREFIX), 0, "and no window confirmed a recovery on the picture alone");
  });

  test("a tick whose page read resumes after the monitor stopped, a hold armed and its window open past the freeze bound, answers no freeze", async (t) => {

    const clock = new TestClock();

    let playhead = 0;
    let holdNextRead = false;
    let heldRead: Nullable<PendingPageCall<unknown>> = null;

    // A page that answers every read at once, but for the one read the row holds for itself.
    const page = makeFakePage({ clock, onEvaluate: (call): void => {

      if(holdNextRead) {

        holdNextRead = false;
        heldRead = call;

        return;
      }

      call.resolve({ ...videoState(++playhead), networkState: 1 });
    } });
    const { deliver, monitor } = await startStruggling({ clock, numericStreamId: 9640, page, t });
    const freezes: number[] = [];

    deliver();
    await advance(clock, MONITOR_INTERVAL);

    assert.equal(monitor.deliveryWindowOpen(), true, "precondition: the resumed capture opened its window");

    monitor.holdReadyTab(() => { freezes.push(clock.now()); });

    const lastSegmentAt = clock.now();
    const freezeMs = HELD_TAB_FREEZE_SEGMENTS * makeStreamSettings().segmentDuration * 1000;
    const lastTickInside = Math.floor(freezeMs / MONITOR_INTERVAL) * MONITOR_INTERVAL;

    await advance(clock, lastTickInside);

    assert.deepEqual(freezes, [], "precondition: no freeze reads inside the bound");

    // The first tick past the bound issues its read and waits on it, and the monitor stops while it waits.
    holdNextRead = true;
    await advance(clock, MONITOR_INTERVAL);

    const read = heldRead as Nullable<PendingPageCall<unknown>>;

    assert.ok(read && ((read.at - lastSegmentAt) > freezeMs), "precondition: the tick past the bound holds its page read");

    monitor.dispose();
    read.resolve({ ...videoState(++playhead), networkState: 1 });
    await settle();

    assert.deepEqual(freezes, [], "the resumed tick reads the window and answers no freeze, the stop having disarmed the hold");
  });

  test("a monitor whose stream's entry holds another page reports no status and starts no recovery until the entry holds its page", async (t) => {

    const clock = new TestClock();
    const other = { isClosed: (): boolean => false } as unknown as Page;

    register({ ...makeRegistryEntry({ id: 9637, page: other }), identity: { ...makePendingCaptureIdentity(),
      captureSession: makeCaptureSessionDouble({ clock, segmentIndex: () => 1 }) } });

    const messages = captureLogs(t);

    using collector = collect(9637, clock);

    const fake = makeFakePage({ clock });
    const calls: string[] = [];

    let replacements = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-37", streamInfo(9637, clock), {

      ...recordingOwner(calls),
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        replacements++;

        return null;
      }
    }, makeDeps(clock));

    // A page that never answers and an index that never moves, for longer than every bound that would act on them.
    await advance(clock, (SEGMENT_STALENESS_TIMEOUT_MS * 2) + (DEFAULT_EVALUATE_TIMEOUT * 2));

    assert.equal(collector.statuses.length, 0, "the monitor reports no status for the stream");
    assert.equal(replacements, 0, "starts no replacement");
    assert.deepEqual(calls, [], "tells the owner nothing");
    assert.deepEqual(messages, [], "and writes no line");

    entry.page = fake.page;
    await advance(clock, MONITOR_INTERVAL * 2);

    assert.notEqual(collector.statuses.length, 0, "once the entry holds its page the monitor reports the stream's status");
  });
});

describe("monitorPlaybackHealth: a stream limit screen a replacement round meets", () => {

  // The line a round that meets a learned limit gives up on the source with, and the reason its ending hands the stream's termination.
  const LIMIT_LINE = "The tab replacement met the service's stream limit - giving up on this source.";
  const LIMIT_REASON = "stream limit reached";

  // The line the failed-replacement net gives up on a source with, once a round leaves the stream nothing to continue on.
  const NET_LINE = "Tab replacement failed and the original page is no longer available - giving up on this source.";

  test("a stuck round whose replacement throws a learned limit makes no retry and gives up on the source with the limit's ending", async (t) => {

    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9701 }));

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let attempts = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-limit-1", streamInfo(9701, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts++;

        throw new StreamLimitError("Stub TV");
      }
    }, makeDeps(clock));

    await driveHungTab(clock);

    assert.equal(attempts, 1, "the round makes no retry against the limit");
    assert.equal(countMessages(messages, LIMIT_LINE), 1, "it writes the limit's line");
    assert.equal(countMessages(messages, CONTINUES_LINE), 0, "and no warning that the stream continues");
    assert.deepEqual(reasons, [LIMIT_REASON], "giving up on the source once, with the limit's ending");

    await advance(clock, RECOVERY_GRACE_MS * 3);

    assert.equal(attempts, 1, "and the stopped monitor starts no further round");
  });

  test("a native fallback round whose replacement throws a learned limit gives up on the source alike, its relay stopped", async (t) => {

    const clock = new TestClock();

    let stops = 0;

    const proxy = {

      getConsecutiveErrors: (): number => 0,
      getLastSegmentTime: (): Nullable<number> => null,
      getSegmentIndex: (): number => 0,
      getStats: (): { fetchErrors: number; segmentsFetched: number; tokenRefreshes: number } => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
      getTargetDuration: (): number => 2,
      hasErrored: (): boolean => true,
      isStopped: (): boolean => false,
      stop: (): void => { stops++; }
    } as unknown as NativeProxy;

    register({ ...makeRegistryEntry({ id: 9702 }), identity: makeNativeIdentity({ captureCodec: "H264", nativeProxy: proxy }) });

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let attempts = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-limit-2", streamInfo(9702, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts++;

        throw new StreamLimitError("Stub TV");
      }
    }, makeDeps(clock));

    await advance(clock, MONITOR_INTERVAL * 2);
    await advance(clock, RECOVERY_GRACE_MS + MONITOR_INTERVAL);

    assert.equal(attempts, 1, "the fallback's round makes no retry against the limit");
    assert.equal(countMessages(messages, LIMIT_LINE), 1, "it writes the limit's line");
    assert.equal(countMessages(messages, "Capture fallback failed for %s, so the stream leaves this source."), 1, "and the fallback's line that the stream leaves");
    assert.deepEqual(reasons, [LIMIT_REASON], "giving up on the source once, with the limit's ending");
    assert.equal(stops, 1, "the relay stopped, nothing left to take it back");
  });

  test("a resolution round whose replacement throws a learned limit makes no retry and fails, and the stream plays on", async (t) => {

    // The resolution ladder's drive to its second step, as the stuck rounds' resolution row drives it: sixteen readings at full size set the peak, every later
    // reading is a fraction of it, and navigations reject, so the first step completes as a failed reload and the second runs the replacement.
    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9703 }));

    const messages = captureLogs(t);
    const reasons: string[] = [];

    let reads = 0;
    let attempts = 0;

    const fake = makeFakePage({

      clock,
      onEvaluate: (call): void => {

        const index = reads++;

        call.resolve(videoState(index + 1, (index < 16) ? { height: 720, width: 1280 } : { height: 270, width: 480 }));
      },
      onGoto: (call): void => call.reject(new Error("net::ERR_ABORTED")),
      onWaitForSelector: (call): void => call.resolve(null)
    });

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-limit-3", streamInfo(9703, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts++;

        throw new StreamLimitError("Stub TV");
      }
    }, makeDeps(clock));

    for(let tick = 0; (tick < (16 + ((2 * RESOLUTION_NO_CLIMB_PERIOD) / MONITOR_INTERVAL) + 60)) && (countMessages(messages, CONTINUES_LINE) === 0); tick++) {

      // Sequential by definition: each tick's work must settle before the next firing.
      // eslint-disable-next-line no-await-in-loop
      await advance(clock, MONITOR_INTERVAL);
    }

    assert.equal(countMessages(messages, "Video resolution is still degraded at"), 1, "precondition: the ladder reached its replacement step");
    assert.equal(attempts, 1, "the round makes no retry against the limit");
    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "and fails as an exhausted round fails, the stream continuing on its capture");
    assert.equal(countMessages(messages, LIMIT_LINE), 0, "with no limit line");
    assert.deepEqual(reasons, [], "and no ending");
  });

  test("a close-first round whose attempts each meet the closed tab's own slot gives up on the source through the failed-replacement net", async (t) => {

    // The handler answers the own-slot limit with null and keeps the round's retry, so a round whose attempts each meet it ends as any failed close-first round.
    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9704 }));

    const messages = captureLogs(t);
    const fake = makeFakePage({ clock });
    const reasons: string[] = [];

    let attempts = 0;

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-limit-4", streamInfo(9704, clock), {

      onSourceFailed: (ending): void => { reasons.push(STREAM_END_REASONS[ending]); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        attempts++;

        return null;
      },
      replacementClosesFirst: true
    }, makeDeps(clock));

    await driveHungTab(clock);

    assert.equal(attempts, 2, "the own-slot answer keeps the round's retry");
    assert.equal(countMessages(messages, NET_LINE), 1, "and the round's failure gives up on the source through the net");
    assert.equal(countMessages(messages, LIMIT_LINE), 0, "with no limit line");
    assert.deepEqual(reasons, [STREAM_END_REASONS.replacementFailed], "under the failed replacement's ending");
  });
});
