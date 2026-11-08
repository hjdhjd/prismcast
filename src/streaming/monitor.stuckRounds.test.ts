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
 *   3. The tally clears on a successful replacement and once the segment index moves past the one the round ended at, so the round after a clearing is a first.
 *      The index is the segmenter's as the round ends, so a segment the round's own attempts cut, or a dead recording's last flush, clears nothing.
 *
 *   4. The sustained-healthy stretch that clears the breaker leaves the tally standing: a staleness round longer than that stretch, on a page whose video keeps
 *      playing, is followed by a second that ends the stream.
 *
 * Every row runs the monitor on a TestClock against a Page double, the way the two-phase suite drives a hung tab, with the replacement handler the row states.
 */
import type { MonitorDeps, MonitorStreamInfo } from "./monitor.ts";
import type { MonitorHandle, TabReplacementResult } from "./recovery.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { collectStreamStatuses, flushMicrotasks, makeFakePage } from "../testing.helpers.ts";
import { makeNativeIdentity, makeRegistryEntry } from "./registry.helpers.ts";
import { makePendingCaptureIdentity, registerStream, unregisterStream } from "./registry.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { FMP4SegmenterResult } from "./fmp4Segmenter.ts";
import { LOG } from "../utils/index.ts";
import type { NativeProxy } from "../native/proxy.ts";
import type { Nullable } from "../types/index.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import type { StreamStatus } from "./statusEmitter.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createInitialStreamStatus } from "./statusEmitter.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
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

// The lines the rule writes: the warning a failed round that leaves the stream continuing writes, and the error the round that ends the stream writes.
const CONTINUES_LINE = "Tab replacement was unsuccessful. The stream continues on its existing capture.";
const STUCK_LINE = "The tab is still stuck after two failed tab replacements - terminating stream.";

// The reason the rule's end hands the stream's termination.
const STUCK_REASON = "tab stayed stuck";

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
 * Builds the deps of an unmarked browser, on which a replacement can always start, over the row's clock, with every fullscreen collaborator at rest.
 * @param clock - The clock the row drives.
 * @returns The dependency set.
 */
function makeDeps(clock: TestClock): MonitorDeps {

  return {

    clock,
    getCaptureImpairment: (): null => null,
    isLoginOnScreen: (): boolean => false,
    readFullscreenOwner: async (): Promise<"video"> => "video",
    restoreVideoFullscreen: async (): Promise<{ result: "not-needed" }> => ({ result: "not-needed" }),
    syncWindowVisibility: async (): Promise<void> => undefined,
    watchFullscreenChanges: (): (() => void) => (): void => undefined
  };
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

/**
 * Builds a segmenter double whose segment index the row sets, which is every segment fact the monitor reads.
 * @param index - Reads the index the row holds.
 * @returns The segmenter double.
 */
function makeSegmenter(index: () => number): FMP4SegmenterResult {

  return { getSegmentIndex: index, pipe: (): void => undefined, stop: (): void => undefined } as unknown as FMP4SegmenterResult;
}

/**
 * Builds a capture session double around a segmenter, the shape the monitor reads the segment index and the recording's end through.
 * @param segmenter - The segmenter double the session exposes.
 * @param ended - Reads whether the recording ended under the session, which the row sets. Defaults to a recording still running.
 * @returns The session double.
 */
function makeCapturingSession(segmenter: FMP4SegmenterResult, ended: () => boolean = (): boolean => false): CaptureSession {

  return { attachSegmenter: (): void => undefined, dispose: (): void => undefined, disposed: false, encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),
    get ended(): boolean {

      return ended();
    }, lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }), segmenter, [Symbol.dispose]: (): void => undefined
  } as unknown as CaptureSession;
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

  return { channelName: "Stuck Rounds Test", numericStreamId, serviceName: "stuck-rounds-test", settings: makeStreamSettings(), sourceAttempts: [],
    startTime: clock.now() };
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

      onCircuitBreak: (reason: string): void => { reasons.push(reason); },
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

      onCircuitBreak: (reason: string): void => { reasons.push(reason); },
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
      getLastSegmentTime: (): number => 0,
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

      onCircuitBreak: (reason: string): void => { reasons.push(reason); },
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

  test("a successful replacement clears the tally, so the next failed round is the stream's first", async (t) => {

    const clock = new TestClock();

    register(makeRegistryEntry({ id: 9604 }));

    const messages = captureLogs(t);

    using collector = collect(9604, clock);

    const fake = makeFakePage({ clock });
    const fresh = makeFakePage({ clock });
    const reasons: string[] = [];

    let answers: Nullable<TabReplacementResult>[] = [ null, null, { context: fresh.page, page: fresh.page } ];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-4", streamInfo(9604, clock), {

      onCircuitBreak: (reason: string): void => { reasons.push(reason); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => {

        const [ answer = null, ...rest ] = answers;

        answers = rest;

        return answer;
      }
    }, makeDeps(clock));

    // Every attempt of the first round fails, and the second round's first attempt answers the fresh page, whose reads go unanswered as well.
    await driveHungTab(clock);
    await advance(clock, RECOVERY_GRACE_MS);
    await driveTimeoutStrike(clock, false);

    assert.equal(countMessages(messages, "Recovered in"), 1, "precondition: the second round replaced the tab");

    const afterSuccess = collector.statuses.length;

    await advance(clock, RECOVERY_GRACE_MS);
    await driveHungTab(clock);

    assert.ok(healthSince(collector.statuses, afterSuccess).includes("healthy"), "the replaced stream reported healthy before its fresh tab hung");
    assert.equal(countMessages(messages, CONTINUES_LINE), 2, "the fresh tab's failed round leaves the stream continuing");
    assert.deepEqual(reasons, [], "as the stream's first stuck round since the success");
  });

  test("a segment index past the one a round ended at clears the tally, so the next failed round is the stream's first", async (t) => {

    const clock = new TestClock();

    let index = 1;

    register({ ...makeRegistryEntry({ id: 9605 }), identity: { ...makePendingCaptureIdentity(), captureSession: makeCapturingSession(makeSegmenter(() => index)) } });

    const messages = captureLogs(t);

    using collector = collect(9605, clock);

    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-5", streamInfo(9605, clock), {

      onCircuitBreak: (reason: string): void => { reasons.push(reason); },
      onTabReplacement: async (): Promise<Nullable<TabReplacementResult>> => null
    }, makeDeps(clock));

    await advance(clock, SEGMENT_STALENESS_TIMEOUT_MS + (MONITOR_INTERVAL * 2));

    assert.equal(countMessages(messages, CONTINUES_LINE), 1, "precondition: the frozen index fired a staleness round, which failed");

    const afterRound = collector.statuses.length;

    // A strike's worth of ticks inside the window the round armed, and then the capture delivers one more segment and freezes again, which the next segment check
    // reads past the index the round ended at.
    await advance(clock, MONITOR_INTERVAL * 2);

    index = 2;

    await advance(clock, RECOVERY_GRACE_MS + (MONITOR_INTERVAL * 2));

    assert.ok(healthSince(collector.statuses, afterRound).includes("error"), "precondition: the failed round left the stream reporting an error");
    assert.equal(healthSince(collector.statuses, afterRound).at(-1), "healthy", "and the stream reports healthy once its segments move again");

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

    register({ ...makeRegistryEntry({ id: 9607 }), identity: { ...makePendingCaptureIdentity(), captureSession: makeCapturingSession(makeSegmenter(() => index)) } });

    const messages = captureLogs(t);

    using collector = collect(9607, clock);

    const fake = makeAnsweringPage(clock);
    const reasons: string[] = [];

    handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-7", streamInfo(9607, clock), {

      onCircuitBreak: (reason: string): void => { reasons.push(reason); },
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
        captureSession: makeCapturingSession(makeSegmenter(() => index), () => ended) } });

      const messages = captureLogs(t);

      using collector = collect(9608, clock);

      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-8", streamInfo(9608, clock), {

        onCircuitBreak: (reason: string): void => { reasons.push(reason); },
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

      register({ ...makeRegistryEntry({ id: 9606 }), identity: { ...makePendingCaptureIdentity(), captureSession: makeCapturingSession(makeSegmenter(() => 1)) } });

      const messages = captureLogs(t);
      const fake = makeAnsweringPage(clock);
      const reasons: string[] = [];
      const sustainedMs = CONFIG.playback.sustainedPlaybackRequired;

      handle = monitorPlaybackHealth(fake.page, fake.page, makeProfile(), URL, "stuck-rounds-6", streamInfo(9606, clock), {

        onCircuitBreak: (reason: string): void => { reasons.push(reason); },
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
