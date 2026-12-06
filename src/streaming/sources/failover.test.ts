/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * failover.test.ts: Tests for a switch to the channel's next source mid-stream. A monitor that gives up on a playing stream's source hands the stream's owner an
 * ending, and the failover walk that ending starts tries the channel's other sources while the stream plays on: a candidate that plays takes the stream in place,
 * and an ending no other source fixes ends the stream under the owner's line. A monitor's word that its source struggles starts the walk early, where the next
 * source's background tab races the source's own replacement or is held beside the stream, and a pretune's takeover, a termination and the idle sweep each meet
 * a walk in flight. Its rows run on walk.helpers.ts, the scaffolding this suite shares with the walk suite: the walking-row hooks and the scripted setup.
 */

import { CHANNEL, DIRECTV_DOMAIN, addSecondDirecTV, beginLoginMode, beginWalkRow, clearHanded, clock, deliveryOf, endWalkRow, failedWith, fallbackLines, handed, makeDeps,
  nextWalk, rankDirecTVFirst, rankPastTheWebsite, registerPeer, unplayed } from "./walk.helpers.ts";
import type { FMP4SegmenterResult, SegmenterContinuity } from "../packaging/fmp4Segmenter.ts";
import { LOG, extractDomain } from "../../utils/index.ts";
import { SETUP_CEILING_MS, cleanupIdleStreams } from "../capacity.ts";
import type { StreamSetupOptions, StreamSetupResult } from "../setup/setup.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { capturingLog, flushMicrotasks, makeFakePage, makePlayedSetupResult } from "../../testing.helpers.ts";
import { emitStreamHealthChanged, getStreamStatus, projectSourceAttempts } from "../statusEmitter.ts";
import { findPlayedAttempt, getStream, getStreamSegmenter, isCaptureIdentity, isHardwareAccelerated, makePendingCaptureIdentity, unregisterStream } from "../registry.ts";
import { getDemotionReasons, getRecentFailurePhrase, setChannelSources, setServiceOrder } from "../../config/services/services.ts";
import { joinChannelStream, validateChannel } from "../requests/hls.ts";
import { readDemotionKeys, readStreamLimit, resetSourceDemotion } from "../../config/services/demotion.ts";
import type { Answer } from "./walk.helpers.ts";
import { BrowserUnavailableError } from "../../browser/chrome/browserSupervisor.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureImpairment } from "../../browser/chrome/browserSupervisor.ts";
import type { CreatePageWithCaptureResult } from "../setup/pageCapture.ts";
import type { InitializeStreamDeps } from "../setup/streamDeps.ts";
import type { MonitorCallbacks } from "../recovery/monitor/contract.ts";
import type { MonitorDeps } from "../recovery/monitor.ts";
import type { MonitorHandle } from "../recovery/recovery.ts";
import type { Nullable } from "../../types/index.ts";
import { STREAM_END_REASONS } from "../recovery/monitor/endings.ts";
import type { StreamEndKind } from "../recovery/monitor/endings.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import assert from "node:assert/strict";
import { captureCodecName } from "../codec.ts";
import { clearLoginState } from "../../browser/window/loginMode.ts";
import { createRecoveryMetrics } from "../recovery/recovery.ts";
import { getHealthSnapshot } from "../../config/services/health/health.ts";
import { initializeStream } from "../setup/registration.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeReqRes } from "../../routes/http/express.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { monitorPlaybackHealth } from "../recovery/monitor.ts";
import { readChannelRecord } from "../../routes/config/channels/table.ts";
import { terminateStream } from "../lifecycle.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's walk fails is tried last by every later tune in the process, which would
// move the next row's walk. A describe whose rows read the memory's window puts it on the walk's clock as well.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

/* A switch to the channel's next source mid-stream. Each row tunes the channel through the blocking path over a setup double that keeps the owner's hand-off
 * every attempt is handed, which the row calls as a monitor giving up on its source calls it, and that records each result it answers with and each result a
 * walk released. The failover walk the hand-off starts runs on the row's clock, and the row lets it run to its end before reading the entry, the record, the
 * demotion memory, the health store and the lines the switch writes. With the row's list saved, a stream that plays the website moves to Hulu, then YouTube TV.
 */
describe("a switch to the channel's next source mid-stream", () => {

  beforeEach(beginWalkRow);
  afterEach(endWalkRow);

  // The mark of a browser that cannot start captures.
  const IMPAIRED: CaptureImpairment = { reason: "The capture probe did not answer.", since: 0 };

  // The switch's warning, and the owner's line for a stream no other source can take over.
  const SWITCH_LINE = "Switching to %s for %s mid-stream: %s %s.";
  const OWNER_LINE = "No other source can take over %s - terminating stream.";

  // The owner's hand-off the walk's setups were handed, the results the double answered with, in order, and the source of each result a walk released.
  let handoff: Nullable<MonitorCallbacks["onSourceFailed"]>;

  // The stream a client polls while a row drives its monitors, its access stamped at every step, or null when no client polls.
  let polled: Nullable<StreamRegistryEntry>;
  let released: (string | undefined)[];
  let results: StreamSetupResult[];

  beforeEach(() => {

    handoff = null;
    polled = null;
    released = [];
    results = [];
  });

  /**
   * What a switch row changes in the double: the attempts whose capture ends before their setup returns, whether the browser reads impaired, and the result an
   * attempt answers with in place of the played one.
   */
  interface SwitchScript {

    readonly endsCaptureOf?: readonly number[];
    readonly impaired?: () => boolean;
    readonly result?: (options: StreamSetupOptions, played: StreamSetupResult, onSourceFailed: MonitorCallbacks["onSourceFailed"]) => StreamSetupResult;
  }

  /**
   * Builds the collaborators a switch row's tune reaches: the walk's scripted setup, keeping the hand-off and recording each result and its release.
   * @param answers - How each attempt answers, the failover walk's candidates after the tune's attempts.
   * @param script - What the row changes in the double.
   * @returns The substituted collaborators.
   */
  function makeSwitchDeps(answers: readonly Answer[], script: SwitchScript = {}): InitializeStreamDeps {

    const scripted = makeDeps(answers, clock);

    return {

      ...scripted,
      getCaptureImpairment: (): Nullable<CaptureImpairment> => ((script.impaired?.() ?? false) ? IMPAIRED : null),
      setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => {

        const index = handed.length;

        handoff = onSourceFailed;

        const played = await scripted.setupStream(options, onSourceFailed);
        const answered = script.result?.(options, played, onSourceFailed) ?? played;
        const result = { ...answered, cleanup: async (): Promise<void> => {

          released.push(options.sourceKey);
          await answered.cleanup();
        } };

        // A recording that ends before its setup returns, its session reading ended once its stream's error has reached it.
        if(script.endsCaptureOf?.includes(index)) {

          result.captureSession.fault(new Error("The recording ended."));
          await new Promise<void>((resolve) => { setImmediate(resolve); });
        }

        results.push(result);

        return result;
      }
    };
  }

  /**
   * Tunes the channel through the blocking path over a switch row's collaborators.
   * @param deps - The collaborators.
   * @param options - The tune's pretune flag and profile override, when the row sets them.
   * @param options.preTuned - Whether the stream is pretuned.
   * @param options.profileOverride - The request's profile override.
   * @returns The stream's entry.
   */
  async function tuneStream(deps: InitializeStreamDeps, options: { preTuned?: boolean; profileOverride?: string } = {}): Promise<StreamRegistryEntry> {

    const validation = validateChannel(CHANNEL, { profileOverride: options.profileOverride });

    assert.ok(validation.valid, "precondition: the channel validates");

    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, preTuned: options.preTuned,
      profileOverride: options.profileOverride, sources: validation.sources }, deps);
    const entry = getStream(streamId ?? 0);

    assert.ok(entry, "precondition: the tune played");

    return entry;
  }

  /**
   * Lets every continuation and every immediate queued so far run, a few rounds over, so a failover walk's candidates and its switch have run.
   */
  async function settleTurns(): Promise<void> {

    for(let round = 0; round < 5; round++) {

      // Sequential by definition: each round drains what the one before it released.
      // eslint-disable-next-line no-await-in-loop
      await new Promise<void>((resolve) => { setImmediate(resolve); });
    }
  }

  /**
   * Hands the stream's owner an ending, as a monitor giving up on its source does, and lets the failover walk it starts run.
   * @param ending - The ending.
   */
  async function giveUp(ending: StreamEndKind): Promise<void> {

    assert.ok(handoff, "precondition: the walk handed its setups the owner's hand-off");
    handoff(ending);

    await settleTurns();
  }

  /**
   * Seeds a stream's outgoing capture with a segmenter whose continuity carries the given index, the numbering a switch reads at its splice.
   * @param entry - The stream's entry.
   * @param index - The index the outgoing segmenter has reached.
   */
  function seedOutgoingIndex(entry: StreamRegistryEntry, index: number): void {

    const session = isCaptureIdentity(entry) ? entry.identity.captureSession : null;

    assert.ok(session, "precondition: the stream holds a capture");

    const segmenter = { getContinuitySnapshot: (): SegmenterContinuity => ({ startingSegmentIndex: index }), getSegmentIndex: (): number => index,
      stop: (): void => undefined } as unknown as FMP4SegmenterResult;

    Object.defineProperty(session, "segmenter", { get: (): FMP4SegmenterResult => segmenter });
  }

  /**
   * Reads the lines a level's mock recorded with the given format.
   * @param mock - The level's mock.
   * @param format - The line's format.
   * @returns Each such line's arguments.
   */
  function linesOf(mock: { mock: { calls: { arguments: unknown[] }[] } }, format: string): unknown[][] {

    return mock.mock.calls.filter((call) => call.arguments[0] === format).map((call) => call.arguments);
  }

  test("a fixable ending moves the stream to the next source in place, its page, capture, numbering, monitor, URL, probe identity and records, demoting the source " +
    "it left, recording its ending and the candidate's play, and writing one warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const error = t.mock.method(LOG, "error", () => undefined);
    const entry = await tuneStream(makeSwitchDeps([]));
    const [first] = results;
    const health = readChannelRecord(CHANNEL);

    assert.ok(first, "precondition: the website played");
    assert.equal(health?.source, CHANNEL, "precondition: the channel's record names the website");
    seedOutgoingIndex(entry, 42);

    await giveUp("tabStayedStuck");

    const [ , candidate ] = results;

    assert.ok(candidate, "a candidate's setup ran");
    assert.equal(handed[1]?.sourceKey, "abc-hulu", "the candidate is the channel's next source");
    assert.deepEqual([ handed[1].bitrateMode, handed[1].codecString, handed[1].settings, handed[1].surface ], [ entry.bitrateMode, entry.codecString,
      entry.settings, entry.surface ], "tuned at the entry's bitrate mode, codec, settings and surface");
    assert.equal(entry.fallbackOff, false, "the entry's fallback setting unchanged");
    assert.equal(entry.page, candidate.page, "the stream plays the candidate's page");
    assert.ok(first.page.isClosed(), "and the page it left is closed");
    assert.equal(isCaptureIdentity(entry) ? entry.identity.captureSession : null, candidate.captureSession, "on the candidate's capture");
    assert.ok(first.captureSession.disposed, "the capture it left disposed");
    assert.equal(getStreamSegmenter(entry)?.getSegmentIndex(), 42, "its numbering continuing from the segmenter it left");
    assert.equal(entry.monitor, candidate.monitor, "under the candidate's monitor");
    assert.equal(entry.url, handed[1].url, "at the candidate's URL");
    assert.equal(entry.probeIdentity, candidate.probeIdentity, "and its probe identity");
    assert.deepEqual(entry.sourceAttempts.map(({ failover, key, outcome }) => ({ failover, key, outcome })), [
      { failover: false, key: CHANNEL, outcome: { kind: "failedMidStream", phrase: "stayed stuck through its tab replacements" } },
      { failover: true, key: "abc-hulu", outcome: { kind: "played" } } ], "the record settles the website as failed mid-stream and the candidate as played");
    assert.deepEqual(getStreamStatus(entry.id)?.sourceAttempts.map(({ failedMidStream, label, phrase }) => ({ failedMidStream, label, phrase })), [
      { failedMidStream: true, label: "ABC.com", phrase: "stayed stuck through its tab replacements" }, { failedMidStream: undefined, label: "Hulu", phrase: null } ],
    "the stream's status marks the row of the source it switched from");
    assert.equal(getRecentFailurePhrase(CHANNEL), "stayed stuck through its tab replacements", "the website is tried last for a while, under the ending's phrase");
    assert.deepEqual([ getHealthSnapshot().sources[CHANNEL]?.outcome, getHealthSnapshot().sources["abc-hulu"]?.outcome ], [ "ended", "played" ],
      "the source it left counts an ended result and the candidate its play");
    assert.equal(readChannelRecord(CHANNEL)?.source, "abc-hulu", "so the channel's record names the source the stream plays");
    assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", "ABC.com", "stayed stuck through its tab replacements" ]],
      "one warning names the next source, the channel, the source left and why");
    assert.deepEqual(linesOf(error, OWNER_LINE), [], "and no owner's line, the stream moving on");
    assert.deepEqual(entry.failover?.order.map(({ key }) => key), ["abc-yttv"], "the stream may still move to YouTube TV");
    assert.equal(entry.failover.phase.kind, "idle", "and waits on no walk");
  });

  test("the switched stream's status carries the seconds the stream has run at the switch, counted on the walk's clock", async (t) => {

    // The registration reads the stream's monotonic start from the walk's clock, and the stream plays 5 seconds on it before its source gives up.
    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([]));

    assert.equal(getStreamStatus(entry.id)?.duration, 0, "precondition: the first status counts no time");

    clock.advance(5000);
    await giveUp("tabStayedStuck");

    assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the stream moved to Hulu");
    assert.equal(getStreamStatus(entry.id)?.duration, 5, "the switch's status counts the 5 seconds the stream has run on the walk's clock");
  });

  test("the switched stream's status keeps the issue and recovery figure the stream's status carried at the switch", async (t) => {

    // The status the outgoing source's monitor last sent names an issue and how long its recovery took, and the switch moves neither.
    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([]));
    const stored = getStreamStatus(entry.id);
    const issue = { lastIssueTime: clock.now(), lastIssueType: "segment staleness", lastRecoveryDurationMs: 24000 };

    assert.ok(stored, "precondition: the stream has a status");

    emitStreamHealthChanged({ ...stored, ...issue });
    await giveUp("tabStayedStuck");

    const switched = getStreamStatus(entry.id);

    assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the stream moved to Hulu");
    assert.deepEqual({ lastIssueTime: switched?.lastIssueTime, lastIssueType: switched?.lastIssueType, lastRecoveryDurationMs: switched?.lastRecoveryDurationMs },
      issue, "the switch's status keeps the issue and its figure");
  });

  test("a switch records no delivery for the source it moves to, and the source it left keeps the one its establishment recorded", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([]));

    assert.equal(deliveryOf(CHANNEL)?.mode, "capture", "precondition: the website's establishment recorded its delivery");

    await giveUp("tabStayedStuck");

    assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the stream moved to Hulu");
    assert.equal(deliveryOf("abc-hulu"), null, "the switch records no delivery for Hulu, which always captures");
    assert.equal(deliveryOf(CHANNEL)?.mode, "capture", "and the website keeps the delivery its establishment recorded");
  });

  test("an ending no other source fixes ends the stream under the owner's line and the ending's reason, tuning nothing", async (t) => {

    const log = capturingLog();
    const error = t.mock.method(LOG, "error", () => undefined);

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    const entry = await tuneStream(makeSwitchDeps([]));

    await giveUp("captureStalled");

    assert.equal(getStream(entry.id), undefined, "the stream ends");
    assert.equal(handed.length, 1, "with no candidate tuned");
    assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under the owner's line");
    assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.captureStalled + ").")), "and the ending's reason");
  });

  /* A failover reads the stream's client terms on the monotonic reading its decision is made at, on the timeline the stream's access was stamped on as its
   * setup completed, so a step of the time of day neither stops a failover whose client is there nor moves a stream whose client left. The boundary is read on
   * demand, at each ending, so its two points sit a millisecond apart: short of the idle timeout the ending moves the stream to its next source, and at it the
   * next ending stops the failover with a candidate still in the order, the stream ending.
   */
  for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

    test("a failover moves a stream short of the idle timeout from its last access and stops for no client at it when the time of day steps " + direction +
      " an hour", async (t) => {

      t.mock.method(LOG, "error", () => undefined);
      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));

      clock.stepWall(stepMs);
      clock.advance(CONFIG.hls.idleTimeout - 1);
      await giveUp("tabStayedStuck");

      assert.equal(handed.length, 2, "short of the idle timeout the ending moves the stream to its next source");
      assert.ok(getStream(entry.id), "which plays on");

      clock.advance(1);
      await giveUp("tabStayedStuck");

      assert.equal(getStream(entry.id), undefined, "and at it the failover stops, the stream ending");
      assert.equal(handed.length, 2, "with the candidate left in its order tuned for no one");
    });
  }

  test("an impaired browser, fallback turned off, a profile override and a single source each end the stream on a fixable ending under the owner's line", async (t) => {

    const error = t.mock.method(LOG, "error", () => undefined);

    // The browser cannot start a capture.
    const impaired = await tuneStream(makeSwitchDeps([], { impaired: (): boolean => true }));

    await giveUp("tabStayedStuck");

    assert.equal(getStream(impaired.id), undefined, "a stream on an impaired browser ends");
    assert.equal(handed.length, 1, "with no candidate tuned");

    // A fallback-off request took the pretune, as a takeover turns the flag on.
    clearHanded();

    const fallbackOff = await tuneStream(makeSwitchDeps([]));

    fallbackOff.fallbackOff = true;
    await giveUp("breakerTripped");

    assert.equal(getStream(fallbackOff.id), undefined, "a stream whose fallback is off ends");
    assert.equal(handed.length, 1, "with no candidate tuned");

    // A profile override tunes the head alone, and a list with no later source holds none.
    clearHanded();

    const overridden = await tuneStream(makeSwitchDeps([]), { profileOverride: "standard" });

    assert.equal(overridden.failover, null, "precondition: an override holds no later source");
    await giveUp("videoNotFound");

    assert.equal(getStream(overridden.id), undefined, "a stream tuned under an override ends");
    assert.equal(handed.length, 1, "with no candidate tuned");

    clearHanded();
    setServiceOrder([]);

    const single = await tuneStream(makeSwitchDeps([]));

    assert.equal(single.failover, null, "precondition: a single source holds no later source");
    await giveUp("replacementFailed");

    assert.equal(getStream(single.id), undefined, "and a single-source stream ends");
    assert.equal(handed.length, 1, "with no candidate tuned");
    assert.equal(linesOf(error, OWNER_LINE).length, 4, "each under the owner's line");
  });

  test("a candidate skips the struggling service and tries no source twice, and a later failover from another service tries the source it passed over", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

    assert.deepEqual(nextWalk(), [ "abc-directv", "abc-mine", "abc-hulu", "abc" ], "precondition: the second DirecTV source follows the first");

    const entry = await tuneStream(makeSwitchDeps([]));

    await giveUp("breakerTripped");

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu" ],
      "the stream moves off DirecTV to Hulu, passing the second DirecTV source");
    assert.deepEqual(entry.failover?.order.map(({ key }) => key), [ "abc-mine", CHANNEL ], "the second DirecTV source stays in the order");

    await giveUp("breakerTripped");

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc-mine" ],
      "and a failover from Hulu tries it, no source twice");
    assert.equal(linesOf(warn, SWITCH_LINE).length, 2, "one warning for each switch");
  });

  test("a failover walk whose candidates each fail ends the stream with the ending's reason, each candidate's record marked as a failover's", async (t) => {

    const log = capturingLog();
    const error = t.mock.method(LOG, "error", () => undefined);

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([ "play", unplayed(), unplayed() ]));

    await giveUp("breakerTripped");

    assert.equal(getStream(entry.id), undefined, "the stream ends");
    const settled = [ { failover: false, key: CHANNEL, kind: "played" }, { failover: true, key: "abc-hulu", kind: "next" },
      { failover: true, key: "abc-yttv", kind: "next" } ];

    assert.deepEqual(entry.sourceAttempts.map(({ failover, key, outcome }) => ({ failover, key, kind: outcome?.kind })), settled,
      "each candidate settles failed, marked as a failover's");
    assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under one owner's line");
    assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.breakerTripped + ").")), "and the ending's reason");
  });

  test("a fixable ending given up with no source left records an ended result and a recent failure against the source the stream played, each candidate " +
    "counting its own failure", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([ "play", unplayed(), unplayed() ]));

    await giveUp("breakerTripped");

    assert.equal(getStream(entry.id), undefined, "precondition: no candidate played and the stream ended");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "ended", "the source the stream played counts its ending");
    assert.equal(getRecentFailurePhrase(CHANNEL), "kept failing its recovery", "and is tried last for a while under the ending's phrase");
    assert.deepEqual([ getHealthSnapshot().sources["abc-hulu"]?.outcome, getHealthSnapshot().sources["abc-yttv"]?.outcome ], [ "failed", "failed" ],
      "each candidate counting its own failure");
  });

  test("a fixable ending on a single-source stream, which holds no failover, records an ended result and a recent failure against its source", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    setServiceOrder([]);

    const entry = await tuneStream(makeSwitchDeps([]));

    assert.equal(entry.failover, null, "precondition: a single source holds no later source");
    await giveUp("replacementFailed");

    assert.equal(getStream(entry.id), undefined, "precondition: the stream ended");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "ended", "the source counts its ending");
    assert.equal(getRecentFailurePhrase(CHANNEL), "could not replace its tab", "and is tried last for a while under the ending's phrase");
  });

  test("a fixable ending given up on a browser that can start no capture records nothing against the source, the browser having ended the stream", async (t) => {

    t.mock.method(LOG, "error", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([], { impaired: (): boolean => true }));

    await giveUp("tabStayedStuck");

    assert.equal(getStream(entry.id), undefined, "precondition: the stream ended");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "played", "the source keeps the play its tune recorded");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "and no recent failure");
  });

  test("a fixable ending given up while login mode stops the failover records nothing against the source, a login perhaps what it showed", async (t) => {

    t.mock.method(LOG, "error", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([]));

    try {

      await beginLoginMode();
      await giveUp("tabStayedStuck");

      assert.equal(getStream(entry.id), undefined, "precondition: login mode stopped the failover and the stream ended");
      assert.equal(handed.length, 1, "with no candidate tuned");
      assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "played", "the source keeps the play its tune recorded");
      assert.equal(getRecentFailurePhrase(CHANNEL), null, "and no recent failure");
    } finally {

      clearLoginState();
    }
  });

  test("a stream terminated while its failover tunes establishes nothing, the candidate that returns released", async (t) => {

    t.mock.method(LOG, "error", () => undefined);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: (): void => { terminateStream(entry.id, CHANNEL, "test ending"); } } ]));

    await giveUp("tabStayedStuck");

    assert.equal(getStream(entry.id), undefined, "the stream ended");
    assert.deepEqual(released, ["abc-hulu"], "and the candidate's setup is released");
    assert.deepEqual(linesOf(warn, SWITCH_LINE), [], "with no switch");
  });

  test("a candidate that returns after the browser is marked impaired is released and the stream ends, tuning no further candidate", async (t) => {

    const error = t.mock.method(LOG, "error", () => undefined);
    let impaired = false;
    const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: (): void => { impaired = true; } } ],
      { impaired: (): boolean => impaired }));

    await giveUp("tabStayedStuck");

    assert.equal(getStream(entry.id), undefined, "the stream ends");
    assert.deepEqual(released, ["abc-hulu"], "the candidate released");
    assert.equal(handed.length, 2, "and no further candidate tuned");
    assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under the owner's line");
  });

  test("a candidate whose capture ended before the switch settles as a tune that did not start playing, counting nothing against its source, and the walk " +
    "tries the next", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const entry = await tuneStream(makeSwitchDeps([], { endsCaptureOf: [1] }));

    await giveUp("breakerTripped");

    const outcome = entry.sourceAttempts[1]?.outcome;

    assert.deepEqual(released, ["abc-hulu"], "the candidate whose capture ended is released");
    assert.ok((outcome?.kind === "next") && (outcome.phrase === "did not start playing"), "and settles as a tune that did not start playing");
    assert.equal(getHealthSnapshot().sources["abc-hulu"], undefined, "its source holding no result, the failure being the capture's ending");
    assert.equal(getRecentFailurePhrase("abc-hulu"), null, "and no recent failure");
    assert.equal(entry.page, results[2]?.page, "the stream moves to the next candidate");
    assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "YouTube TV", "ABC", "ABC.com", "kept failing its recovery" ]], "with its one warning");
  });

  test("a candidate still tuning at the failover's ceiling settles as the limit's failure, its late return released, and the stream ends under the owner's " +
    "line with no limit line", async (t) => {

    const error = t.mock.method(LOG, "error", () => undefined);
    const held = Promise.withResolvers<undefined>();
    const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (): Promise<void> => { await held.promise; } } ]));

    await giveUp("tabStayedStuck");

    const record = entry.sourceAttempts[1];

    assert.ok(record, "precondition: the candidate's attempt is recorded");
    assert.deepEqual({ outcome: record.outcome }, { outcome: null }, "precondition: and still tuning");

    clock.advance(SETUP_CEILING_MS);
    await settleTurns();

    assert.equal(getStream(entry.id), undefined, "the stream ends at the ceiling");
    assert.notEqual(record.outcome, null, "the candidate settled");
    assert.equal(record.settledAt, clock.now(), "at the ceiling");
    assert.equal(getRecentFailurePhrase("abc-hulu"), null, "with no recent failure");
    assert.deepEqual(error.mock.calls.map((call) => call.arguments[0]), [OWNER_LINE], "under the owner's line alone, no limit line");

    held.resolve(undefined);
    await settleTurns();

    assert.deepEqual(released, ["abc-hulu"], "and its late return is released");
  });

  test("a stream its failover walk switched plays its new source on past the walk's ceiling, the source's attempt never aborted", async () => {

    const entry = await tuneStream(makeSwitchDeps([]));

    await giveUp("tabStayedStuck");

    const candidate = handed[1];

    assert.ok(candidate && getStream(entry.id) && (entry.url === candidate.url), "precondition: the walk switched the stream to its next source");

    clock.advance(SETUP_CEILING_MS);
    await settleTurns();

    assert.equal(candidate.signal.aborted, false, "the walk's ceiling, disposed at the switch, aborts nothing");
  });

  test("a failover walk a termination ends leaves no timer on the clock once its candidate answers", async () => {

    const held = Promise.withResolvers<undefined>();
    const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (): Promise<void> => { await held.promise; } } ]));
    const idle = clock.pending;

    await giveUp("tabStayedStuck");

    assert.equal(clock.pending, idle + 1, "precondition: the walk arms its ceiling");

    terminateStream(entry.id, CHANNEL, "test stop");
    held.resolve(undefined);
    await settleTurns();

    assert.equal(clock.pending, idle, "the walk the termination ended leaves no timer");
  });

  test("a close-first source whose round's last attempt met only its own slot switches with no recent failure, and one whose last attempt failed otherwise " +
    "is demoted", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);
    rankDirecTVFirst();

    // Each replacement attempt answers as the row scripts it: a limit screen, or an establishment that fails for another reason.
    const replacements: Error[] = [];
    const deps: InitializeStreamDeps = { ...makeSwitchDeps([]), tabReplacement: { clock, createPageWithCapture: async (): Promise<never> => {

      throw replacements.shift() ?? new Error("The replacement's establishment failed.");
    }, unregisterManagedPage: (): void => undefined } };

    /**
     * Runs a close-first replacement round of the stream's playing attempt, each of its attempts answering as given, as the monitor runs one.
     * @param entry - The stream's entry.
     * @param answers - The failure each attempt meets.
     */
    async function failRound(entry: StreamRegistryEntry, answers: readonly Error[]): Promise<void> {

      const factory = handed.at(-1)?.onTabReplacementFactory;

      assert.ok(factory, "precondition: the playing attempt builds its replacement handler");

      const replace = factory(entry.id, entry.streamIdStr, makeProfile());

      for(const answer of answers) {

        replacements.push(answer);

        // Sequential by definition: a round's attempts run one after the other.
        // eslint-disable-next-line no-await-in-loop
        assert.equal(await replace(), null, "each attempt fails");
      }
    }

    const ownSlot = await tuneStream(deps);

    assert.equal(handed[0]?.sourceKey, "abc-directv", "precondition: the stream plays DirecTV, which closes its tab first");
    await failRound(ownSlot, [ new Error("The tune failed."), new StreamLimitError("DirecTV") ]);
    await giveUp("replacementFailed");

    assert.equal(ownSlot.sourceAttempts[0]?.outcome?.kind, "failedMidStream", "the stream moves off DirecTV");
    assert.equal(getRecentFailurePhrase("abc-directv"), null, "with no recent failure, its round's last answer the closed tab's own slot");
    assert.equal(getHealthSnapshot().sources["abc-directv"]?.outcome, "played", "and no ended result");
    assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "and no limit mark");

    terminateStream(ownSlot.id, CHANNEL, "test ending");
    clearHanded();

    const failed = await tuneStream(deps);

    await failRound(failed, [ new StreamLimitError("DirecTV"), new Error("The tune failed.") ]);
    await giveUp("replacementFailed");

    assert.equal(getRecentFailurePhrase("abc-directv"), "could not replace its tab",
      "a round whose last answer failed otherwise demotes the source, the note overwritten");
    assert.equal(getHealthSnapshot().sources["abc-directv"]?.outcome, "ended", "and counts an ended result");
  });

  test("a fallback-off takeover of a pretune holding an ending ends the stream and its walk and starts the request's own tune", async (t) => {

    t.mock.method(LOG, "error", () => undefined);

    const held = Promise.withResolvers<undefined>();
    const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (): Promise<void> => { await held.promise; } } ]),
      { preTuned: true });

    await giveUp("tabStayedStuck");

    assert.equal(entry.failover?.phase.kind, "tuning", "precondition: the pretune holds its ending while the candidate tunes");

    const { res } = makeReqRes();

    assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), undefined, "the request starts its own tune");
    assert.equal(getStream(entry.id), undefined, "the pretune ends");
    assert.equal(handed[1]?.signal.aborted, true, "and its termination ends the walk's candidate");

    held.resolve(undefined);
    await settleTurns();

    assert.deepEqual(released, ["abc-hulu"], "whose late return is released");
  });

  test("a fallback-off request takes a switched pretune once the source it plays heads the channel's rank, reading the source it plays", async () => {

    const entry = await tuneStream(makeSwitchDeps([]), { preTuned: true });

    await giveUp("videoNeverReady");

    assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the pretune plays Hulu");
    setChannelSources({ [CHANNEL]: { first: ["abc-hulu"] } });

    const { res } = makeReqRes();

    assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), entry.id, "the request takes the stream");
    assert.equal(entry.fallbackOff, true, "turning its fallback off");
  });

  test("a fallback-off request under automatic ranking takes a pretune that plays the head of the rank, though the ranking walks another source " +
    "first", async (t) => {

    const entry = await tuneStream(makeSwitchDeps([]), { preTuned: true });

    assert.equal(findPlayedAttempt(entry)?.key, CHANNEL, "precondition: the pretune plays the website, tuned with ranking off");
    rankPastTheWebsite(t);
    assert.deepEqual(getDemotionReasons(CHANNEL), [], "precondition: no reason holds the website back, so the ranking alone moves the walk");

    const { res } = makeReqRes();

    assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), entry.id, "the request takes the stream, which plays the source the user ranked first");
    assert.equal(entry.fallbackOff, true, "turning its fallback off");
  });

  test("a fallback-off request under automatic ranking ends a pretune switched to the source the ranking walks first, and starts its own tune", async (t) => {

    const entry = await tuneStream(makeSwitchDeps([]), { preTuned: true });

    await giveUp("videoNeverReady");

    assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the pretune plays Hulu");
    rankPastTheWebsite(t);

    const { res } = makeReqRes();

    assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), undefined, "the request starts its own tune");
    assert.equal(getStream(entry.id), undefined, "the pretune ends, its source not the one the user ranked first");
  });

  test("a relay whose capture fallback gave the source up switches with its relay state released and the entry's codec on its label", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([]));

    // The identity and the playlist state a relay leaves once its capture fallback round gave the source up: the pending capture shape, holding no session.
    entry.identity = makePendingCaptureIdentity();
    entry.hls.hasAudio = true;
    entry.hls.audioPlaylist = "#EXTM3U";
    entry.hls.videoPlaylist = "#EXTM3U";

    await giveUp("replacementFailed");

    assert.equal(entry.page, results[1]?.page, "the stream moves to the candidate");
    assert.deepEqual([ entry.hls.hasAudio, entry.hls.audioPlaylist, entry.hls.videoPlaylist ], [ false, "", "" ], "with the relay's playlist state released");
    assert.equal(entry.identity.captureCodec, captureCodecName(entry.codec), "and the entry's codec on the capture's label");
    assert.equal(isHardwareAccelerated(entry), true, "beside the candidate encoder's acceleration");
  });

  test("a close-first source's failed round switches with its numbering carried on from its disposed capture", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([]));
    const [first] = results;

    assert.ok(first, "precondition: the website played");
    seedOutgoingIndex(entry, 77);

    // A close-first round released the capture and closed the tab before its tunes, keeping the session's segmenter.
    first.captureSession.dispose();
    await first.page.close();

    await giveUp("replacementFailed");

    assert.equal(getStreamSegmenter(entry)?.getSegmentIndex(), 77, "the candidate's numbering continues from the disposed capture's segmenter");
  });

  test("a dying Chrome's refusal ends the failover walk, and the stream ends under the ending's reason", async (t) => {

    const log = capturingLog();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
    t.mock.method(LOG, "error", () => undefined);

    const entry = await tuneStream(makeSwitchDeps([ "play", failedWith(new BrowserUnavailableError(5), 503) ]));

    await giveUp("replacementFailed");

    assert.equal(getStream(entry.id), undefined, "the stream ends");
    assert.equal(handed.length, 2, "the refusal stopping the walk at its first candidate");
    assert.equal(getHealthSnapshot().sources[handed[1]?.sourceKey ?? ""], undefined, "a failover candidate's refusal writes no result, excused being a tune's");
    assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.replacementFailed + ").")), "under the ending's reason");
  });

  test("a limit screen's ending moves the stream under the tune's limit phrase, recording no recent failure for the source it left", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const entry = await tuneStream(makeSwitchDeps([]));

    await giveUp("streamLimit");

    assert.equal(entry.page, results[1]?.page, "the stream moves to the next source");
    assert.deepEqual(entry.sourceAttempts[0]?.outcome, { kind: "failedMidStream", phrase: "is at its stream limit" },
      "the source it left settles failed mid-stream under the phrase a tune names a limit by");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "with no recent failure, the limit being the service's");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "played", "and no ended result, the play its tune recorded standing");
    assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", "ABC.com", "is at its stream limit" ]], "under its one warning");
  });

  test("a page navigation's limit screen ends the source only with the stream's peers held, learned with the peers alone, and learns nothing at none",
    async () => {

      const entry = await tuneStream(makeSwitchDeps([]));
      const answer = handed[0]?.onStreamLimit;
      const domain = extractDomain(entry.url);

      assert.ok(answer, "precondition: the playing attempt's setup is handed the owner's answer");
      assert.equal(answer(), false, "with no peer held there the limit ends nothing");
      assert.equal(readStreamLimit(domain), null, "learning no limit");
      assert.deepEqual(readDemotionKeys().domains, [], "and recording no mark");

      const peer = registerPeer(0, { url: entry.url });

      assert.equal(answer(), true, "with a peer held there the limit ends the source");

      // The learned limit is the one peer, the stream's own slot left out, so with the peer gone the stream alone still fills it.
      unregisterStream(peer.id);

      assert.equal(readStreamLimit(domain), "full", "the limit learned with the peer alone");
    });

  test("a limit screen's ending on a stream that may not move ends it under the owner's line and the limit's reason, recording nothing against its " +
    "source", async (t) => {

    const log = capturingLog();
    const error = t.mock.method(LOG, "error", () => undefined);

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
    setServiceOrder([]);

    const entry = await tuneStream(makeSwitchDeps([]));

    assert.equal(entry.failover, null, "precondition: a single source holds no later source");
    await giveUp("streamLimit");

    assert.equal(getStream(entry.id), undefined, "the stream ends");
    assert.equal(handed.length, 1, "with no candidate tuned");
    assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under the owner's line");
    assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.streamLimit + ").")), "and the limit's reason");
    assert.deepEqual([ getHealthSnapshot().sources[CHANNEL]?.outcome, getRecentFailurePhrase(CHANNEL) ], [ "played", null ],
      "the limit being the service's, the source keeps the play its tune recorded and no recent failure");
  });

  test("a switched stream's monitor starts its breaker and stuck tally afresh from a source one short of each end, and counts into the stream's metrics", async (t) => {

    const messages: string[] = [];

    t.mock.method(LOG, "info", (message: string) => { messages.push(message); });
    t.mock.method(LOG, "warn", (message: string) => { messages.push(message); });
    t.mock.method(LOG, "error", (message: string) => { messages.push(message); });
    t.mock.method(LOG, "debug", () => undefined);

    const threshold = CONFIG.recovery.circuitBreakerThreshold;

    CONFIG.recovery.circuitBreakerThreshold = 2;
    t.after(() => { CONFIG.recovery.circuitBreakerThreshold = threshold; });

    // Every attempt's result carries a real monitor on a page that never answers, handed the attempt's own owner hand-off and the metrics its setup was handed.
    const deps = makeSwitchDeps([], { result: (options, played, onSourceFailed): StreamSetupResult => {

      const fake = makeFakePage({ clock });
      const page = Object.assign(fake.page, { close: async (): Promise<void> => { fake.setClosed(true); } });
      const monitor = monitorPlaybackHealth(page, page, makeProfile(), options.url, options.streamId, { channelName: "ABC", metrics: options.metrics,
        numericStreamId: options.numericStreamId, serviceName: "Stub", settings: options.settings, startMonotonic: options.startMonotonic,
        startTime: options.startTime }, { onSourceFailed, onTabReplacement: async (): Promise<null> => null }, makeMonitorDeps());

      t.after(() => { monitor.dispose(); });

      return { ...played, monitor, page };
    } });
    const entry = await tuneStream(deps);
    const metrics = entry.monitor?.getMetrics();

    assert.ok(metrics, "precondition: the source's monitor keeps the stream's metrics");

    // A client polls the stream's playlist throughout, so the stream keeps its client by the terms a failover reads.
    polled = entry;

    // The source's first stuck round counts once on the breaker and once on the stuck tally, each one short of its end, and its second trips the breaker.
    await driveHungTab();
    await advanceMonitors(GRACE_MS);
    await driveStrike(false);
    await settleTurns();

    assert.equal(messages.filter((message) => message === "Recovery exhausted (%s) - giving up on this source.").length, 1, "the source's breaker gives it up");
    assert.equal(messages.filter((message) => message === SWITCH_LINE).length, 1, "and the stream moves to the next source");
    assert.equal(entry.monitor, results[1]?.monitor, "under the candidate's monitor");
    assert.equal(entry.monitor.getMetrics(), metrics, "which counts into the stream's recovery metrics");
    assert.equal(metrics.currentRecoveryMethod, null, "with no pending recovery carried");
    assert.ok(metrics.tabReplacementAttempts > 0, "and the source's recoveries counted");

    // The candidate's first stuck round trips no breaker and ends no source.
    await driveHungTab();

    assert.ok(getStream(entry.id), "the stream plays on");
    assert.equal(messages.filter((message) => message.endsWith("giving up on this source.")).length, 1, "the candidate's monitor giving nothing up");
    assert.equal(messages.filter((message) => message === OWNER_LINE).length, 0, "and the owner ending nothing");
  });

  // The monitor's tick step, its grace window after a failed round, and the evaluate wrapper's default bound and the probe a timeout streak arms.
  const TICK_MS = makeStreamSettings().monitorInterval;
  const GRACE_MS = 10000;
  const EVALUATE_BOUND_MS = 15000;
  const PROBE_MS = 2000;

  /**
   * Builds the deps of an unmarked browser for a real monitor on the row's clock.
   * @returns The dependency set.
   */
  function makeMonitorDeps(): MonitorDeps {

    return { clock, getCaptureImpairment: (): null => null, syncWindowVisibility: async (): Promise<void> => undefined };
  }

  /**
   * Advances the row's clock in tick-sized steps, letting each tick's work settle before the next.
   * @param totalMs - How much time to advance.
   */
  async function advanceMonitors(totalMs: number): Promise<void> {

    for(let remaining = totalMs; remaining > 0; remaining -= TICK_MS) {

      clock.advance(Math.min(TICK_MS, remaining));

      if(polled) {

        polled.info.lastPlaylistRequest = clock.monotonic();
      }

      // Sequential by definition: each step must let the work it caused settle before the next step fires.
      // eslint-disable-next-line no-await-in-loop
      await flushMicrotasks();
    }
  }

  /**
   * Drives one evaluate timeout strike against a page that does not answer: the first of a streak lapses at the full bound, every later one at the probe.
   * @param first - Whether the strike opens the streak.
   */
  async function driveStrike(first: boolean): Promise<void> {

    await advanceMonitors(TICK_MS);
    await advanceMonitors(first ? EVALUATE_BOUND_MS : PROBE_MS);
  }

  /**
   * Drives the strikes that take a tab past its timeout streak, which fires the unresponsive tab's replacement round.
   */
  async function driveHungTab(): Promise<void> {

    await driveStrike(true);
    await driveStrike(false);
    await driveStrike(false);
    await settleTurns();
  }

  describe("the early start, the race and the held tab", () => {

    // The phrase a switch the background tab won names the source it left by.
    const RACE_PHRASE = "stayed stuck after a tab replacement";

    // The source a stream plays, as each status names its row.
    const SOURCE_LABEL = "ABC.com";

    // The monitor's segment staleness timeout, a copy of its closure-scoped constant.
    const STALENESS_MS = 20000;

    /**
     * A monitor as the race reads it: whether its delivery window is open, which the row sets, the stall answer of each hold armed on it, how many of its
     * holds were disposed, and how many times it was disposed.
     */
    interface RacedMonitor {

      disposals: number;
      readonly handle: MonitorHandle;
      holdsDisposed: number;
      open: boolean;
      readonly stalls: (() => void)[];
    }

    // Each attempt's monitor, in the order the attempts' setups returned, as the results are.
    let monitors: RacedMonitor[];

    beforeEach(() => {

      monitors = [];
    });

    /**
     * Builds a monitor the race reads, its window closed until the row opens it.
     * @returns The monitor.
     */
    function makeRacedMonitor(): RacedMonitor {

      const metrics = createRecoveryMetrics();
      const state = { disposals: 0, holdsDisposed: 0, open: false, stalls: [] as (() => void)[] };
      const dispose = (): void => { state.disposals++; };
      const handle: MonitorHandle = {

        deliveryWindowOpen: (): boolean => state.open,
        dispose,
        getMetrics: () => metrics,
        holdReadyTab: (onStall): Disposable => {

          state.stalls.push(onStall);

          return { [Symbol.dispose]: (): void => { state.holdsDisposed++; } };
        },
        [Symbol.dispose]: dispose
      };

      return Object.assign(state, { handle });
    }

    /**
     * Releases a result as setup's own release does, disposing its monitor and capture and closing its page.
     * @param played - The result.
     * @returns The result with that release.
     */
    function withRelease(played: StreamSetupResult): StreamSetupResult {

      return { ...played, cleanup: async (): Promise<void> => {

        played.monitor.dispose();
        played.captureSession.dispose();
        await played.page.close();
      } };
    }

    /**
     * Answers each attempt's setup with a monitor the race reads and setup's own release, the source's profile capturing a static page when the row says so.
     * @param options - The script's options.
     * @param options.staticSource - Whether the channel's own website captures a static page.
     * @returns The script.
     */
    function racedScript({ staticSource = false }: { staticSource?: boolean } = {}): SwitchScript {

      return { result: (options, played): StreamSetupResult => {

        const raced = makeRacedMonitor();

        monitors.push(raced);

        return withRelease({ ...played, monitor: raced.handle, profile: (staticSource && (options.sourceKey === CHANNEL)) ?
          { ...played.profile, staticCapture: true } : played.profile });
      } };
    }

    /**
     * Builds an attempt that tunes until the row lets it return.
     * @param gate - The gate the row resolves.
     * @returns The attempt's answer.
     */
    function heldUntil(gate: PromiseWithResolvers<undefined>): Answer {

      return { answer: "play", during: async (): Promise<void> => { await gate.promise; } };
    }

    /**
     * Hands the stream's owner the word a monitor gives when the source struggles, or recovered, and lets what it starts run.
     * @param word - Which word.
     */
    async function tell(word: "onSourceRecovered" | "onSourceStruggling"): Promise<void> {

      const handOff = handed[0]?.[word];

      assert.ok(handOff, "precondition: the walk handed its setups the owner's hand-offs");
      handOff();

      await settleTurns();
    }

    /**
     * Tunes a stream whose next source's tab becomes ready while the source's window is open, so the stream holds it.
     * @param options - The tune's pretune flag.
     * @param options.preTuned - Whether the stream is pretuned.
     * @returns The stream's entry, the source's monitor, and the held tab's monitor.
     */
    async function holdNextSource(options: { preTuned?: boolean } = {}): Promise<{ entry: StreamRegistryEntry; held: RacedMonitor; source: RacedMonitor }> {

      const entry = await tuneStream(makeSwitchDeps([], racedScript()), options);
      const [source] = monitors;

      assert.ok(source, "precondition: the source's monitor is the race's");
      source.open = true;

      await tell("onSourceStruggling");

      const [ , held ] = monitors;

      assert.ok(held, "precondition: the next source's tab became ready");
      assert.equal(entry.failover?.phase.kind, "holding", "precondition: and is held beside the source");

      return { entry, held, source };
    }

    /**
     * Reads whether a held tab was released as setup's own release does: its page closed, its capture disposed, its monitor disposed.
     * @param index - The tab's result index.
     * @returns True when each was released.
     */
    function releasedTab(index: number): boolean {

      const result = results[index];

      return (result !== undefined) && result.page.isClosed() && result.captureSession.disposed && ((monitors[index]?.disposals ?? 0) > 0);
    }

    test("a tab held beside the stream stands past the failover walk's ceiling, its attempt never aborted", async () => {

      await holdNextSource();

      const candidate = handed[1];

      assert.ok(candidate, "precondition: the next source's attempt was handed");

      clock.advance(SETUP_CEILING_MS);
      await settleTurns();

      assert.equal(candidate.signal.aborted, false, "the walk's ceiling, disposed at the hold, aborts nothing");
    });

    test("a failover walk the source's recovery ended leaves no timer on the clock once its candidate answers", async () => {

      const gate = Promise.withResolvers<undefined>();
      const entry = await tuneStream(makeSwitchDeps([ "play", heldUntil(gate) ], racedScript()));
      const idle = clock.pending;

      await tell("onSourceStruggling");

      assert.equal(clock.pending, idle + 1, "precondition: the walk arms its ceiling");

      await tell("onSourceRecovered");
      gate.resolve(undefined);
      await settleTurns();

      assert.equal(entry.failover?.phase.kind, "idle", "precondition: the recovery ended the walk");
      assert.equal(clock.pending, idle, "and the walk its owner ended leaves no timer");
    });

    test("a candidate whose walk the source's recovery ended settles nothing though the ceiling lapses before its setup unwinds, its source left in " +
      "the order for the next struggle", async () => {

      const gate = Promise.withResolvers<undefined>();
      const entry = await tuneStream(makeSwitchDeps([ "play", heldUntil(gate) ], racedScript()));

      await tell("onSourceStruggling");

      assert.equal(entry.sourceAttempts[1]?.outcome, null, "precondition: the next source's attempt is recorded and still tuning");

      await tell("onSourceRecovered");

      assert.equal(entry.failover?.phase.kind, "idle", "precondition: the recovery ended the walk");

      clock.advance(SETUP_CEILING_MS);
      await settleTurns();

      assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "the candidate lists no row");
      assert.deepEqual(entry.failover.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and its source stays in the order, untried");
      assert.equal(getRecentFailurePhrase("abc-hulu"), null, "with no recent failure");

      gate.resolve(undefined);
      await settleTurns();

      assert.deepEqual(released, ["abc-hulu"], "and its late return is released");
    });

    test("a background tab that plays before the second replacement delivers takes the stream under the race's phrase, the replacement in flight " +
      "discarded", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const error = t.mock.method(LOG, "error", () => undefined);
      const candidate = Promise.withResolvers<undefined>();
      const replacementTune = Promise.withResolvers<undefined>();

      t.mock.method(LOG, "info", () => undefined);
      t.mock.method(LOG, "debug", () => undefined);

      // The replacement capture the source's second round tunes, once its tune returns.
      const replaced: { fresh: Nullable<StreamSetupResult> } = { fresh: null };

      const deps: InitializeStreamDeps = { ...makeSwitchDeps([ "play", heldUntil(candidate) ], racedScript()), tabReplacement: { clock,
        createPageWithCapture: async (): Promise<CreatePageWithCaptureResult> => {

          await replacementTune.promise;

          const options = handed[0];

          assert.ok(options, "precondition: the source's setup was handed its options");
          const fresh = makePlayedSetupResult(options, { clock }).result;

          replaced.fresh = fresh;

          return { captureSession: fresh.captureSession, context: fresh.page, directTune: false, manifestInterception: null, page: fresh.page };
        }, unregisterManagedPage: (): void => undefined } };
      const entry = await tuneStream(deps);
      const [source] = monitors;

      assert.ok(source, "precondition: the source's monitor is the race's");

      await tell("onSourceStruggling");

      assert.equal(handed[1]?.sourceKey, "abc-hulu", "the struggling source starts the next source's tune");
      assert.equal(entry.failover?.phase.kind, "tuning", "holding no ending");

      // The source's second replacement round starts its tune.
      const factory = handed[0]?.onTabReplacementFactory;

      assert.ok(factory, "precondition: the source's attempt builds its replacement handler");

      const replacing = factory(entry.id, entry.streamIdStr, makeProfile())();

      await settleTurns();
      candidate.resolve(undefined);
      await settleTurns();

      assert.equal(entry.page, results[1]?.page, "the background tab takes the stream");
      assert.equal(source.disposals, 1, "the source's monitor is disposed at the switch");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, RACE_PHRASE ]], "under the race's phrase");
      assert.deepEqual(linesOf(error, OWNER_LINE), [], "with no owner's line");
      assert.deepEqual(entry.sourceAttempts.map(({ key, outcome }) => ({ key, outcome })), [
        { key: CHANNEL, outcome: { kind: "failedMidStream", phrase: RACE_PHRASE } }, { key: "abc-hulu", outcome: { kind: "played" } } ],
      "the record settles the source as failed mid-stream and the background tab as played");
      assert.equal(getRecentFailurePhrase(CHANNEL), RACE_PHRASE, "the source is tried last for a while");

      replacementTune.resolve(undefined);

      assert.equal(await replacing, null, "the replacement's tune returning after the switch is discarded");
      assert.ok(replaced.fresh?.captureSession.disposed && replaced.fresh.page.isClosed(), "its fresh capture disposed and its page closed");
      assert.equal(entry.page, results[1]?.page, "and the stream stays on the background tab");
    });

    test("a second replacement that delivers first holds the background tab beside the stream, which closes with no row listing it once the window " +
      "holds", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { entry, held, source } = await holdNextSource();

      assert.equal(entry.page, results[0]?.page, "the stream stays on its source");
      assert.equal(source.stalls.length, 1, "whose monitor arms its hold for the held tab");
      assert.equal(held.disposals, 0, "and the held tab's monitor runs beside it");
      assert.deepEqual(projectSourceAttempts(entry.sourceAttempts).map(({ label }) => label), [SOURCE_LABEL], "the held tab lists no row");

      await tell("onSourceRecovered");

      assert.equal(entry.failover?.phase.kind, "idle", "the held window releases the background tab");
      assert.ok(releasedTab(1), "closing its page and disposing its capture and monitor");
      assert.equal(source.holdsDisposed, 1, "and disarming the hold");
      assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "its record dropped");
      assert.deepEqual(entry.failover.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and its source left untried");
      assert.equal(getRecentFailurePhrase("abc-hulu"), null, "with no recent failure");
      assert.equal(entry.page, results[0]?.page, "the stream playing on its source");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [], "with no switch");
    });

    test("a second replacement that delivers first and then fails at an ending moves the stream to the held tab at that ending, tuning nothing more", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { entry, source } = await holdNextSource();

      await giveUp("tabStayedStuck");

      assert.equal(entry.page, results[1]?.page, "the stream moves to the held tab");
      assert.equal(handed.length, 2, "with no tune of its own");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, "stayed stuck through its tab replacements" ]],
        "under the ending's phrase");
      assert.ok(source.holdsDisposed >= 1, "the hold disarmed");
      assert.equal(entry.failover?.phase.kind, "idle", "and the failover idle");
    });

    test("a second replacement that delivers first and then freezes moves the stream to the held tab at the freeze under the race's phrase, giving " +
      "nothing up", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const error = t.mock.method(LOG, "error", () => undefined);
      const { entry, source } = await holdNextSource();

      source.stalls[0]?.();
      await settleTurns();

      assert.equal(entry.page, results[1]?.page, "the hold's freeze moves the stream to the held tab");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, RACE_PHRASE ]], "under the race's phrase");
      assert.equal(error.mock.calls.length, 0, "with no error line");
      assert.equal(source.disposals, 1, "the source's monitor disposed");
      assert.equal(entry.sourceAttempts[0]?.outcome?.kind, "failedMidStream", "and its source settled as failed mid-stream");
    });

    test("a source capturing a static page switches to the background tab at once, whatever its window reads", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([], racedScript({ staticSource: true })));
      const [source] = monitors;

      assert.ok(source, "precondition: the source's monitor is the race's");
      assert.equal(entry.failover?.playing.staticCapture, true, "precondition: the source captures a static page");
      source.open = true;

      await tell("onSourceStruggling");

      assert.equal(entry.page, results[1]?.page, "the stream moves to the background tab");
      assert.equal(source.stalls.length, 0, "holding nothing beside the source");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, RACE_PHRASE ]], "under the race's phrase");
    });

    test("a held tab whose capture ended by the source's ending is released, counting nothing against its source, and the walk resumes at the next " +
      "candidate under that ending", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { entry } = await holdNextSource();

      results[1]?.captureSession.fault(new Error("The recording ended."));
      await settleTurns();
      await giveUp("breakerTripped");

      const outcome = entry.sourceAttempts[1]?.outcome;

      assert.ok(released.includes("abc-hulu"), "the held tab is released");
      assert.ok((outcome?.kind === "next") && (outcome.phrase === "did not start playing"), "and settles as a tune that did not start playing");
      assert.deepEqual([ getHealthSnapshot().sources["abc-hulu"], getRecentFailurePhrase("abc-hulu") ], [ undefined, null ],
        "its source holding no result and no recent failure, the failure being the capture's ending");
      assert.equal(handed[2]?.sourceKey, "abc-yttv", "the walk resumes at the next candidate");
      assert.equal(entry.page, results[2]?.page, "which takes the stream");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "YouTube TV", "ABC", SOURCE_LABEL, "kept failing its recovery" ]],
        "under the ending's phrase");
    });

    test("a source whose window holds while the walk still tunes aborts the walk, the outrun candidate settling nothing", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (options): Promise<void> => {

        await new Promise<never>((_resolve, reject) => {

          options.signal.addEventListener("abort", () => { reject(unplayed()); }, { once: true });
        });
      } } ], racedScript()));

      await tell("onSourceStruggling");

      assert.equal(entry.failover?.phase.kind, "tuning", "precondition: the next source tunes");

      await tell("onSourceRecovered");

      assert.equal(handed[1]?.signal.aborted, true, "the source's recovery aborts the background tune");
      assert.equal(entry.failover.phase.kind, "idle", "and returns the failover to idle");
      assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "the outrun candidate lists no record");
      assert.equal(getRecentFailurePhrase("abc-hulu"), null, "records no recent failure");
      assert.deepEqual(entry.failover.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and stays untried");
      assert.deepEqual(fallbackLines(warn), [], "with no fallback line");
      assert.ok(getStream(entry.id), "the stream playing on");
    });

    test("a source that recovers and later struggles again has its candidate tried again with no row listing the first try, a second hold arming " +
      "afresh", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      const { entry, source } = await holdNextSource();

      await tell("onSourceRecovered");

      assert.ok(releasedTab(1), "precondition: the first hold released its tab");

      await tell("onSourceStruggling");

      assert.equal(handed[2]?.sourceKey, "abc-hulu", "the second struggle tries the candidate again");
      assert.equal(entry.failover?.phase.kind, "holding", "and holds its tab");
      assert.equal(source.stalls.length, 2, "a second hold armed");
      assert.equal(source.holdsDisposed, 1, "the first disarmed");
      assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [ CHANNEL, "abc-hulu" ], "one record for the candidate");

      source.stalls[1]?.();
      await settleTurns();

      assert.deepEqual(projectSourceAttempts(entry.sourceAttempts).map(({ label, phrase }) => ({ label, phrase })), [ { label: SOURCE_LABEL, phrase: RACE_PHRASE },
        { label: "Hulu", phrase: null } ], "and the rows list the switch alone");
    });

    test("an ending while the walk tunes holds the stream for the walk, which then switches under that ending", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const error = t.mock.method(LOG, "error", () => undefined);
      const candidate = Promise.withResolvers<undefined>();
      const entry = await tuneStream(makeSwitchDeps([ "play", heldUntil(candidate) ], racedScript()));
      const [source] = monitors;

      assert.ok(source, "precondition: the source's monitor is the race's");
      source.open = true;

      await tell("onSourceStruggling");
      await giveUp("tabStayedStuck");

      assert.ok(getStream(entry.id), "the stream waits on the walk");
      assert.equal(handed.length, 2, "tuning nothing more");
      assert.deepEqual(linesOf(error, OWNER_LINE), [], "and ending nothing");

      candidate.resolve(undefined);
      await settleTurns();

      assert.equal(entry.page, results[1]?.page, "the walk's candidate takes the stream");
      assert.equal(source.stalls.length, 0, "beside a source given up, holding nothing");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, "stayed stuck through its tab replacements" ]],
        "under the ending's phrase");
    });

    test("a termination, the idle sweep and a fallback-off takeover's termination while a tab is held each release the held tab", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);
      t.mock.method(LOG, "error", () => undefined);

      const terminated = await holdNextSource();

      terminateStream(terminated.entry.id, CHANNEL, "test ending");
      await settleTurns();

      assert.ok(releasedTab(1), "a termination releases the held tab");

      clearHanded();
      monitors = [];
      results = [];

      const swept = await holdNextSource();

      swept.entry.info.lastPlaylistRequest = 0;
      cleanupIdleStreams();
      await settleTurns();

      assert.equal(getStream(swept.entry.id), undefined, "precondition: the idle sweep ended the stream");
      assert.ok(releasedTab(1), "and the sweep releases the held tab");

      clearHanded();
      monitors = [];
      results = [];

      const taken = await holdNextSource({ preTuned: true });
      const { res } = makeReqRes();

      setChannelSources({ [CHANNEL]: { first: ["abc-hulu"] } });

      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), undefined, "precondition: the request ends the pretune to start its own tune");
      await settleTurns();

      assert.equal(getStream(taken.entry.id), undefined, "the pretune ends");
      assert.ok(releasedTab(1), "and its termination releases the held tab");
    });

    test("a fallback-off takeover of a pretune ends a walk holding no ending and takes the stream, and releases a held tab", async () => {

      const candidate = Promise.withResolvers<undefined>();
      const tuning = await tuneStream(makeSwitchDeps([ "play", heldUntil(candidate) ], racedScript()), { preTuned: true });

      await tell("onSourceStruggling");

      assert.equal(tuning.failover?.phase.kind, "tuning", "precondition: the walk tunes with no ending held");
      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, makeReqRes().res), tuning.id, "the request takes the stream");
      assert.equal(tuning.fallbackOff, true, "turning its fallback off");
      assert.equal(handed[1]?.signal.aborted, true, "and ending the walk");
      assert.equal(tuning.failover.phase.kind, "idle", "its failover idle");

      candidate.resolve(undefined);
      await settleTurns();

      assert.deepEqual(released, ["abc-hulu"], "the walk's late return released");
      assert.equal(tuning.page, results[0]?.page, "the stream playing on its source");

      terminateStream(tuning.id, CHANNEL, "test ending");
      clearHanded();
      monitors = [];
      results = [];

      const holding = await holdNextSource({ preTuned: true });

      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, makeReqRes().res), holding.entry.id, "a request takes a stream holding a tab");
      assert.ok(releasedTab(1), "releasing the held tab");
      assert.equal(holding.entry.failover?.phase.kind, "idle", "its failover idle");
      assert.equal(holding.entry.page, results[0]?.page, "the stream playing on its source");
    });

    test("a walk whose candidates each fail with no ending held leaves the stream playing, each candidate's row marked as a failover's", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      const error = t.mock.method(LOG, "error", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([ "play", unplayed(), unplayed() ], racedScript()));

      await tell("onSourceStruggling");

      assert.ok(getStream(entry.id), "the stream plays on");
      assert.equal(entry.failover?.phase.kind, "idle", "its failover idle");
      assert.deepEqual(entry.failover.order, [], "with no candidate left untried");
      assert.deepEqual(linesOf(error, OWNER_LINE), [], "and no owner's line");
      assert.deepEqual(projectSourceAttempts(entry.sourceAttempts).map(({ failover, label, phrase }) => ({ failover, label, played: phrase === null })), [
        { failover: undefined, label: SOURCE_LABEL, played: true }, { failover: true, label: "Hulu", played: false },
        { failover: true, label: "YouTube TV", played: false } ], "each candidate's row is marked as a failover's");
    });

    /**
     * Advances the row's clock tick by tick, a client polling the stream throughout, and lets each tick's work settle before the next.
     * @param totalMs - How much time to advance.
     */
    async function advanceTicks(totalMs: number): Promise<void> {

      for(let remaining = totalMs; remaining > 0; remaining -= TICK_MS) {

        clock.advance(Math.min(TICK_MS, remaining));

        if(polled) {

          polled.info.lastPlaylistRequest = clock.monotonic();
        }

        // Sequential by definition: each step must let the work it caused settle before the next step fires.
        // eslint-disable-next-line no-await-in-loop
        await settleTurns();
      }
    }

    test("a source's own capture that resumes after a failed stuck round holds the background tab beside it, released once its window holds", async (t) => {

      t.mock.method(LOG, "info", () => undefined);
      t.mock.method(LOG, "warn", () => undefined);
      t.mock.method(LOG, "error", () => undefined);
      t.mock.method(LOG, "debug", () => undefined);

      const candidate = Promise.withResolvers<undefined>();

      let index = 1;
      let playhead = 0;

      const segmenter = { getContinuitySnapshot: (): SegmenterContinuity => ({ startingSegmentIndex: index }), getSegmentIndex: (): number => index,
        stop: (): void => undefined } as unknown as FMP4SegmenterResult;

      // The source's attempt carries a real monitor on a page whose video plays on every read, handed the owner's hand-offs, whose replacements each fail.
      const deps = makeSwitchDeps([ "play", heldUntil(candidate) ], { result: (options, played, onSourceFailed): StreamSetupResult => {

        if(options.sourceKey !== CHANNEL) {

          return withRelease(played);
        }

        const fake = makeFakePage({ clock, onEvaluate: (call): void => {

          call.resolve({ currentTime: ++playhead, ended: false, error: false, muted: false, networkState: 1, paused: false, readyState: 2, videoHeight: 0,
            videoWidth: 0, volume: 1 });
        } });
        const page = Object.assign(fake.page, { close: async (): Promise<void> => { fake.setClosed(true); } });
        const monitor = monitorPlaybackHealth(page, page, makeProfile(), options.url, options.streamId, { channelName: "ABC", metrics: options.metrics,
          numericStreamId: options.numericStreamId, serviceName: "Stub", settings: options.settings, startMonotonic: options.startMonotonic,
          startTime: options.startTime }, { onSourceFailed, onSourceRecovered: options.onSourceRecovered, onSourceStruggling: options.onSourceStruggling,
          onTabReplacement: async (): Promise<null> => null }, makeMonitorDeps());

        t.after(() => { monitor.dispose(); });

        return { ...played, monitor, page };
      } });
      const entry = await tuneStream(deps);
      const session = isCaptureIdentity(entry) ? entry.identity.captureSession : null;

      assert.ok(session, "precondition: the stream holds a capture");
      Object.defineProperty(session, "segmenter", { get: (): FMP4SegmenterResult => segmenter });
      polled = entry;

      // The frozen index's staleness round fails on the page still open, a stuck round short of the end.
      await advanceTicks(STALENESS_MS + (TICK_MS * 2));

      assert.equal(handed[1]?.sourceKey, "abc-hulu", "the struggling source starts the next source's tune");

      index++;
      await advanceTicks(TICK_MS);

      assert.equal(entry.monitor?.deliveryWindowOpen(), true, "precondition: the source's own resumed capture opened its window");

      candidate.resolve(undefined);
      await settleTurns();

      assert.equal(entry.failover?.phase.kind, "holding", "the background tab ready inside that window is held");
      assert.equal(entry.page, results[0]?.page, "beside the source the stream still plays");

      // The phase as each tick leaves it, read through a call, since the ticks move it.
      const phase = (): string | undefined => entry.failover?.phase.kind;

      for(let tick = 0; (tick < ((STALENESS_MS / TICK_MS) + 4)) && (phase() === "holding"); tick++) {

        index++;

        // Sequential by definition: each segment is read on its own tick.
        // eslint-disable-next-line no-await-in-loop
        await advanceTicks(TICK_MS);
      }

      assert.equal(entry.failover.phase.kind, "idle", "the resumed capture's held window releases the background tab");
      assert.ok(results[1]?.page.isClosed() && results[1].captureSession.disposed, "closing its page and disposing its capture");
      assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "its record dropped");
      assert.equal(entry.page, results[0]?.page, "and the stream plays on its source");
    });
  });
});
