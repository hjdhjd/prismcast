/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.loop.test.ts: Tests for the looping startup placeholder: the preroll a stream serves while its tune runs loops past one pass of its variant for as
 * long as the tune and the wait after it take, and the switch to live, decided when live content's first segment is ready, sets the boundary real content
 * follows. The contracts exercised:
 *
 *   1. The reveal grows past one pass without a limit, each index past the last reading its segment's duration modulo the segment count, and stops at a limit
 *      when one is given. A reveal within one pass is the one-pass reveal.
 *
 *   2. The progressive playlist lists the reveal's last four entries whichever passes they come from, its media sequence advancing past the entries that left,
 *      and a resumed stream's discontinuity sequence counts its first entry's marker once that entry leaves. A pass shorter than four segments still opens the
 *      reveal with four entries, under the target duration its cadence rounds to.
 *
 *   3. The segment route serves a later pass's index as a copy of its segment whose decode times run one pass later for each pass before it, read back through
 *      offsetMoofTimestamps, and leaves the cached bytes untouched.
 *
 *   4. The switch rounds the boundary up to the passes begun, one pass when the playlist was never seeded, ends the loop and answers the boundary, and leaves a
 *      decided boundary as it is, and a deferred seed that fires after it lists only that one pass. After it, the playlist's reveal stops at the boundary, and
 *      the capture segmenter's first segment follows the boundary with its timestamps continuing from the looped total. A capture's switch is decided as its
 *      segmenter is created, so a native attempt still running holds the loop, and on a pass of one segment the switch falls on the reveal's next segment, the
 *      live window listing only segments already revealed and the capture's first segment taking that index behind a discontinuity and its own init, its
 *      timestamps at the reveal's end, and a resumed capture numbering past its prior session's position. A relay with separate audio decides no switch: the
 *      placeholder loops until its master playlist, which ends the loop, and a stream it upgrades before the deferred seed is never seeded, as is one a relay of
 *      MPEG-TS segments upgrades, whose waiting request takes the relay's first playlist, while a stream a muxed fMP4 relay upgrades keeps its seed.
 *
 *   5. The deferred timer seeds the playlist 9 seconds after the registration and wakes the request parked on it.
 *
 *   6. A walk on the preroll path plays the placeholder its registration armed across every attempt: seeded once by the one timer, its start unchanged.
 *
 * The variant is readied once through the synthetic encoder, whose one track runs at a 90 kHz timescale, and a one-segment variant beside it at a surface a stream
 * registers at only when its channel's learned size is that surface. The switch rows drive a pretuned stream through initializeStream with a substituted setup the row
 * releases, and a request joining it through ensureChannelStream arms the loop. The walk row drives the preroll path's registration and completeStreamSetup with a
 * substituted setup whose attempts the row fails in turn. Every row puts stream delivery and its tune's walk on one test clock, which the arming, the reveal, the
 * switch and the deferred timer read and arm on, seeded at the time of day the resume store and the arming's resume read share, so a row steps that clock's time
 * of day apart from its monotonic reading, and every row unwinds what it registered.
 */

import { LOG, unregisterAbortController } from "../../utils/index.ts";
import type { StreamSetupOptions, StreamSetupResult } from "../setup/setup.ts";
import { afterEach, before, beforeEach, describe, test } from "node:test";
import { cancelPrerollTimer, createHLSState, getStream, unregisterStream } from "../registry.ts";
import { commitPrerollBoundary, computePrerollWindow, computeProgressiveReveal, computeReveal, ensurePrerollVariant, generatePrerollPlaylist, getPrerollSegmentCount,
  getPrerollTotalDurationSec, prerollKeyFor, prerollRevealLimit, setupPrerollRoutes } from "./preroll.ts";
import { deleteChannelStreamId, getChannelStreamId } from "../lifecycle.ts";
import { ensureChannelStream, handleHLSPlaylist, validateChannel } from "../requests/hls.ts";
import { flushMicrotasks, makeAfterSetupDeps, makeCaptureStreamDouble, makePlayedSetupResult } from "../../testing.helpers.ts";
import { getSegment, updatePlaylist, waitForPlaylist } from "../hlsSegments.ts";
import { getSourceDomain, setServiceOrder } from "../../config/services/services.ts";
import { initializeStream, registerPendingStream } from "../setup/registration.ts";
import { loadResumeState, saveResumeState } from "./hlsResume.ts";
import { makeExpressStub, makeReqRes } from "../../routes/http/express.helpers.ts";
import { makeSyntheticFmp4, makeSyntheticPrerollEncoder, presetVariantKey } from "./preroll.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureStreamDouble } from "../../testing.helpers.ts";
import type { Express } from "express";
import type { InitializeStreamDeps } from "../setup/streamDeps.ts";
import type { ManifestInterceptorHandle } from "../../browser/network/manifestInterceptor.ts";
import type { NativeProxy } from "../../native/proxy.ts";
import type { NativeStreamResult } from "../../native/coordinator.ts";
import type { Nullable } from "../../types/index.ts";
import type { RouteCapture } from "../../routes/http/express.helpers.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import { StreamSetupError } from "../setup/setupFailure.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { clearClients } from "../clients.ts";
import { completeStreamSetup } from "../setup/completion.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../../config/paths.ts";
import { initializeUserChannels } from "../../config/channels/store/loadedChannels.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { offsetMoofTimestamps } from "./mp4Parser.ts";
import os from "node:os";
import path from "node:path";
import { recordDeliveredSize } from "../../config/services/health/sourceHealth.ts";
import { resetSourceDemotion } from "../../config/services/demotion.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";
import { useStreamsOnClock } from "../streamClock.helpers.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

// The predefined channel every stream row tunes, and the host its requests name.
const CHANNEL_KEY = "abc";
const HOST = "example.test:5589";

// The fragment durations the readied variant answers with, one segment each and the last shorter than the rest, so a later pass reads its durations from the right
// index. PASS_SEC is their sum, one pass's length.
const FRAGMENT_DURATIONS = [ 2, 2, 2, 2, 1.5 ];
const COUNT = FRAGMENT_DURATIONS.length;
const PASS_SEC = 9.5;

// The one-segment variant's surface, which no other row readies, and its one fragment's duration, a frame past its two-second cadence as a real encode runs a
// fraction past its own.
const ONE_SEGMENT_SURFACE = { height: 576, width: 1024 };
const ONE_SEGMENT_SEC = 61 / 30;

// The synthetic encoder's one track and its timescale.
const TRACK_ID = 1;
const TIMESCALE = 90000;

// The reading the pure reveal and switch rows count from, which the reveal reads only as the start of an elapsed span.
const START_MS = Date.UTC(2026, 0, 1);

// The step of the time of day the wall-step rows take, an hour each way.
const WALL_STEP_MS = 3600000;

/**
 * Returns the decode time a segment's moof carries for the synthetic track, read through offsetMoofTimestamps with an empty offset map on a copy, so the read
 * writes nothing into the segment.
 * @param segment - The segment, its moof first.
 * @returns The track's decode time.
 */
function decodeTime(segment: Buffer): bigint {

  const time = offsetMoofTimestamps(Buffer.from(segment.subarray(0, segment.readUInt32BE(0))), new Map()).get(TRACK_ID)?.originalTfdt;

  assert.notEqual(time, undefined, "precondition: the segment's moof carries the synthetic track");

  return time ?? 0n;
}

/**
 * Returns the EXTINF durations and segment URLs a playlist lists, in order, and its media sequence.
 * @param playlist - The playlist.
 * @returns The durations, the URLs' file names and the media sequence.
 */
function readPlaylist(playlist: string): { durations: string[]; names: string[]; sequence: Nullable<string> } {

  const lines = playlist.split("\n");

  return {

    durations: lines.filter((line) => line.startsWith("#EXTINF:")).map((line) => line.slice("#EXTINF:".length)),
    names: lines.filter((line) => line.startsWith("http://")).map((line) => line.slice(line.lastIndexOf("/") + 1)),
    sequence: lines.find((line) => line.startsWith("#EXT-X-MEDIA-SEQUENCE:"))?.slice("#EXT-X-MEDIA-SEQUENCE:".length) ?? null
  };
}

describe("the looping preroll placeholder", () => {

  let clock: TestClock;
  let dir: string;
  let disposeHealth: () => Promise<void>;
  let originalCodecs: string[];
  let restoreStreams: () => void;
  let segmentRoute: RouteCapture;
  let unwinds: (() => void)[] = [];

  const key = presetVariantKey("h264");
  const oneSegmentKey = prerollKeyFor({ codec: "h264", settings: makeStreamSettings(), surface: ONE_SEGMENT_SURFACE });

  before(async () => {

    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });

    assert.equal(await ensurePrerollVariant(key, encoder), true, "precondition: the variant is ready");
    assert.equal(getPrerollSegmentCount(key), COUNT, "precondition: and holds one segment per fragment");
    assert.equal(await ensurePrerollVariant(oneSegmentKey, makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4([ONE_SEGMENT_SEC]) })), true,
      "precondition: the one-segment variant is ready");
    assert.equal(getPrerollSegmentCount(oneSegmentKey), 1, "precondition: and holds one segment");

    const stub = makeExpressStub();

    setupPrerollRoutes(stub.app as Express);

    const route = stub.routes.find((captured) => captured.path === "/preroll/:codec/:surface/:cadence/:level/:pass/:segment");

    assert.ok(route, "precondition: the segment route is registered");
    segmentRoute = route;
  });

  beforeEach(async () => {

    // The clock is seeded at the system clock's time of day, because the arming's resume read stays on the system clock, so a resume a row saves at this clock's
    // time of day reads inside its window there too.
    clock = new TestClock(Date.now());
    restoreStreams = useStreamsOnClock(clock);
    unwinds = [];
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-preroll-loop-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    disposeHealth = await useHealthStoreOnClock(new TestClock());
    originalCodecs = CONFIG.streaming.captureCodecs;
    CONFIG.streaming.captureCodecs = ["h264"];
  });

  afterEach(async () => {

    for(const unwind of unwinds) {

      unwind();
    }

    deleteChannelStreamId(CHANNEL_KEY);
    CONFIG.streaming.captureCodecs = originalCodecs;
    restoreStreams();
    await disposeHealth();
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Requests one segment of the readied variant from the segment route, by its index.
   * @param index - The segment index, any pass's.
   * @returns The bytes the route sent.
   */
  function serveSegment(index: number): Buffer {

    const request = makeReqRes({ params: { cadence: String(key.cadence), codec: key.codec, level: key.level, pass: "1", segment: "segment" + String(index) + ".m4s",
      surface: String(key.width) + "x" + String(key.height) } });

    void segmentRoute.handler(request.req, request.res);

    assert.equal(request.status.mock.calls.length, 0, "precondition: segment " + String(index) + " is served");

    return request.send.mock.calls[0]?.arguments[0] as Buffer;
  }

  /**
   * Releases what a registration armed and registered: the preroll timer, the clients it tracked, the termination controller and the registry entry.
   * @param entry - The registered entry.
   */
  function unwindEntry(entry: StreamRegistryEntry): void {

    cancelPrerollTimer(entry.hls);
    clearClients(entry.id);
    unregisterAbortController(entry.streamIdStr);
    unregisterStream(entry.id);
  }

  /**
   * Builds the collaborators a row's tune reaches: a setup that waits on the row's gate and plays on the capture stream it is given, and the collaborators after
   * setup, which no row here reaches past the native attempt: a native coordinator that finds no manifest viable, and a tab replacement whose establishment fails.
   * @param options - The setup's gate, the capture stream it hands back, and the native attempt.
   * @param options.capture - The capture stream the setup hands back.
   * @param options.gate - What the setup waits on before it returns.
   * @param options.nativeAttempt - The answer a native attempt waits on, which a row settles as not viable to send the stream on to its capture, or as the relay it
   *   upgrades to. Absent, the setup hands back no manifest interception and the stream goes straight to its capture.
   * @returns The substituted collaborators.
   */
  function makeTuneDeps({ capture, gate, nativeAttempt }: { readonly capture: CaptureStreamDouble; readonly gate: Promise<undefined>;
    readonly nativeAttempt?: Promise<Nullable<NativeStreamResult>>; }): InitializeStreamDeps {

    return {

      ...makeAfterSetupDeps(clock),
      ...(nativeAttempt ? { attemptNativeStreaming: async (): Promise<Nullable<NativeStreamResult>> => nativeAttempt } : {}),
      clock,
      setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

        await gate;

        const { result, unwind } = makePlayedSetupResult(options, { stream: capture });

        unwinds.push(unwind);

        // A manifest interception is what sends a tune to its native attempt, and the attempt reads only its promise.
        return nativeAttempt ? { ...result, manifestInterception: { promise: Promise.resolve(null) } as unknown as ManifestInterceptorHandle } : result;
      }
    };
  }

  /**
   * Starts a pretuned tune of the channel through initializeStream, its setup held until the row releases it, as a pretune is while its recording arrives.
   * @param nativeAttempt - The answer a native attempt waits on, as makeTuneDeps reads it.
   * @returns The registered entry, the capture stream the setup hands back, and the release, which lets setup return and resolves with the tune's answer.
   */
  async function startPretune(nativeAttempt?: Promise<Nullable<NativeStreamResult>>): Promise<{ capture: CaptureStreamDouble; entry: StreamRegistryEntry;
    release: () => Promise<Nullable<number>>; }> {

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid, "precondition: the channel validates");

    const gate = Promise.withResolvers<undefined>();
    const capture = makeCaptureStreamDouble();
    const deps = makeTuneDeps({ capture, gate: gate.promise, ...(nativeAttempt ? { nativeAttempt } : {}) });

    const tuned = initializeStream({ channelName: CHANNEL_KEY, clientAddress: null, preTuned: true, sources: validation.sources },
      deps);

    await flushMicrotasks();

    const streamId = getChannelStreamId(CHANNEL_KEY);
    const entry = (streamId === undefined) ? undefined : getStream(streamId);

    assert.ok(entry, "precondition: the pretuned stream is registered while its setup runs");
    unwinds.push(() => unwindEntry(entry));

    const release = async (): Promise<Nullable<number>> => {

      gate.resolve(undefined);

      return tuned;
    };

    return { capture, entry, release };
  }

  /**
   * Joins a running tune of the channel with a playlist request's stream lookup, as a recording arriving on a pretune does.
   */
  async function joinTune(): Promise<void> {

    const joined = makeReqRes({ headers: { host: HOST }, params: { name: CHANNEL_KEY } });

    await ensureChannelStream(CHANNEL_KEY, joined.req, joined.res);
  }

  /**
   * Registers the channel's stream on the one-segment variant, as a channel whose learned size is that variant's surface registers.
   */
  function learnOneSegmentSurface(): void {

    const domain = getSourceDomain(CHANNEL_KEY);

    assert.ok(domain, "precondition: the channel resolves to a domain");
    recordDeliveredSize(CHANNEL_KEY, domain, ONE_SEGMENT_SURFACE);
  }

  /**
   * Tunes the channel on the one-segment variant through a pretune a request joins, its capture's segmenter created thirteen seconds in, six segments past the
   * initial window, before the next one is due, and its first segment cut.
   * @param options - How the row moves the clock's time of day.
   * @param options.stepMs - How far the clock's time of day steps just before the switch, none when absent.
   * @returns The entry, the reveal at the switch, the playlist a client was served just before it, and the first live playlist.
   */
  async function switchOneSegmentCapture({ stepMs = 0 }: { stepMs?: number } = {}): Promise<{ entry: StreamRegistryEntry; first: string; looped: string;
    revealed: number; }> {

    learnOneSegmentSurface();

    const tune = await startPretune();

    await joinTune();

    assert.deepEqual(tune.entry.hls.prerollVariant, oneSegmentKey, "precondition: the stream plays the one-segment variant");

    clock.advance(13000);
    clock.stepWall(stepMs);

    const revealed = computeProgressiveReveal({ limit: Number.POSITIVE_INFINITY, now: START_MS + 13000, prerollStartTime: START_MS, variant: oneSegmentKey });
    const poll = makeReqRes({ headers: { host: HOST }, params: { name: CHANNEL_KEY } });

    await handleHLSPlaylist(poll.req, poll.res);

    const looped = String(poll.send.mock.calls[0]?.arguments[0]);

    assert.notEqual(await tune.release(), null, "the tune completes");
    assert.equal(tune.entry.hls.prerollSegmentCount, revealed, "its segmenter's creation switches at the reveal itself");

    tune.capture.write(makeSyntheticFmp4([ 2, 2, 2 ]));

    await immediate();
    await immediate();

    return { entry: tune.entry, first: tune.entry.hls.playlist, looped, revealed };
  }

  test("the reveal loops past one pass without a limit, each later index reading its segment's duration, and stops at a limit when one is given", () => {

    const durations = FRAGMENT_DURATIONS;

    assert.equal(computeReveal(COUNT, durations, 0, Number.POSITIVE_INFINITY), 4, "the initial window is revealed at once");
    assert.equal(computeReveal(COUNT, durations, 1.5, Number.POSITIVE_INFINITY), COUNT, "the first pass's last segment follows its 1.5 seconds");
    assert.equal(computeReveal(COUNT, durations, 3.499, Number.POSITIVE_INFINITY), COUNT, "the next pass's first segment waits its own 2 seconds");
    assert.equal(computeReveal(COUNT, durations, 3.5, Number.POSITIVE_INFINITY), COUNT + 1, "and then opens the second pass");
    assert.equal(computeReveal(COUNT, durations, 10.999, Number.POSITIVE_INFINITY), (2 * COUNT) - 1, "the second pass's short last segment waits 1.5 seconds");
    assert.equal(computeReveal(COUNT, durations, 11, Number.POSITIVE_INFINITY), 2 * COUNT, "and then closes the second pass");
    assert.equal(computeReveal(COUNT, durations, 13, Number.POSITIVE_INFINITY), (2 * COUNT) + 1, "and the third pass opens 2 seconds after it");
    assert.equal(computeReveal(COUNT, durations, 600), COUNT, "the one-pass reveal stops at the variant's segment count");
    assert.equal(computeReveal(COUNT, durations, 600, 2 * COUNT), 2 * COUNT, "and a limit stops the loop at the boundary it names");
    assert.equal(computeReveal(COUNT, durations, 1.4, Number.POSITIVE_INFINITY), computeReveal(COUNT, durations, 1.4), "a reveal within one pass is the one-pass reveal");
  });

  test("the playlist lists the reveal's last four entries whichever passes they come from, its media sequence past the entries that left", () => {

    const looping = { baseUrl: "http://" + HOST, limit: Number.POSITIVE_INFINITY, prerollStartTime: START_MS, resumePosition: null, variant: key };
    const late = readPlaylist(generatePrerollPlaylist({ ...looping, now: START_MS + 13000 }));

    assert.deepEqual(late.names, [ "segment7.m4s", "segment8.m4s", "segment9.m4s", "segment10.m4s" ],
      "the reveal's last four entries are listed, each URL naming its own index");
    assert.deepEqual(late.durations, [ "2.000,", "2.000,", "1.500,", "2.000," ], "each later index takes its segment's duration");
    assert.equal(late.sequence, "7", "the media sequence advances past the entries that left");
    assert.ok(!generatePrerollPlaylist({ ...looping, now: START_MS + 13000 }).includes("#EXT-X-DISCONTINUITY"), "a fresh stream's later passes carry no marker");

    const opening = readPlaylist(generatePrerollPlaylist({ ...looping, now: START_MS }));

    assert.deepEqual(opening.names, [ "segment0.m4s", "segment1.m4s", "segment2.m4s", "segment3.m4s" ], "the initial window lists from the first entry");
    assert.equal(opening.sequence, "0", "from a media sequence of zero");
    assert.equal(readPlaylist(generatePrerollPlaylist({ ...looping, now: START_MS + 1500 })).sequence, "1", "and one more entry moves it past the first");
  });

  test("a pass of one segment still opens the reveal with four entries and lists the reveal's last four as it loops", () => {

    const looping = { baseUrl: "http://" + HOST, limit: Number.POSITIVE_INFINITY, prerollStartTime: START_MS, resumePosition: null, variant: oneSegmentKey };

    assert.equal(computeReveal(1, [ONE_SEGMENT_SEC], 0, Number.POSITIVE_INFINITY), 4, "the initial window counts segments across passes");

    const first = generatePrerollPlaylist({ ...looping, now: START_MS });

    assert.deepEqual(readPlaylist(first).names, [ "segment0.m4s", "segment1.m4s", "segment2.m4s", "segment3.m4s" ],
      "the first playlist lists four passes of the one segment");
    assert.match(first, /^#EXT-X-TARGETDURATION:2$/m, "under its cadence as the target duration, the segment rounded to the nearest second, so four entries span three");

    const later = readPlaylist(generatePrerollPlaylist({ ...looping, now: START_MS + 5000 }));

    assert.deepEqual(later.names, [ "segment2.m4s", "segment3.m4s", "segment4.m4s", "segment5.m4s" ], "and a later one the reveal's last four");
    assert.equal(later.sequence, "2", "its media sequence past the entries that left");
  });

  test("a resumed stream's looping playlist counts its first entry's marker once that entry leaves", () => {

    const resumed = { baseUrl: "http://" + HOST, limit: Number.POSITIVE_INFINITY, prerollStartTime: START_MS,
      resumePosition: { discontinuityCount: 2, segmentIndex: 100 }, variant: key };
    const whole = generatePrerollPlaylist({ ...resumed, now: START_MS });
    const moved = generatePrerollPlaylist({ ...resumed, now: START_MS + 1500 });

    assert.equal(readPlaylist(whole).sequence, "100", "the initial window starts at the resume index");
    assert.ok(whole.includes("#EXT-X-DISCONTINUITY-SEQUENCE:2") && whole.includes("#EXT-X-DISCONTINUITY\n"), "and marks its first entry on the persisted count");
    assert.equal(readPlaylist(moved).sequence, "101", "once the first entry leaves, the media sequence moves past it");
    assert.ok(moved.includes("#EXT-X-DISCONTINUITY-SEQUENCE:3"), "the discontinuity sequence counts the marker that left");
    assert.ok(!moved.includes("#EXT-X-DISCONTINUITY\n"), "and no later entry carries a marker of its own");
  });

  test("the route serves a later pass's index as its segment's copy, one pass later for each pass before it, and leaves the cache untouched", () => {

    const spanTicks = BigInt(PASS_SEC * TIMESCALE);
    const first = Buffer.from(serveSegment(2));

    assert.equal(decodeTime(serveSegment(COUNT + 2)), decodeTime(first) + spanTicks, "the second pass's copy moves one span");
    assert.equal(decodeTime(serveSegment((3 * COUNT) + 2)), decodeTime(first) + (3n * spanTicks), "the fourth pass's copy moves three spans");
    assert.equal(decodeTime(serveSegment(COUNT)), BigInt(PASS_SEC * TIMESCALE), "a second pass opens where the first pass ends");

    const copy = serveSegment(COUNT + 2);

    assert.ok(copy.subarray(copy.readUInt32BE(0)).equals(first.subarray(first.readUInt32BE(0))), "the copy carries the segment's own media");
    assert.ok(serveSegment(2).equals(first), "and the first pass's bytes are served unchanged after the copies");
  });

  test("the switch rounds the boundary up to the passes begun, one pass when the playlist was never seeded, and ends the loop", () => {

    const committed = (elapsedMs: Nullable<number>): { count: number; looping: boolean } => {

      const hls = createHLSState();

      hls.prerollLooping = true;
      hls.prerollStartTime = (elapsedMs === null) ? null : START_MS;
      hls.prerollVariant = key;
      commitPrerollBoundary(hls, START_MS + (elapsedMs ?? 0));

      return { count: hls.prerollSegmentCount, looping: hls.prerollLooping };
    };

    assert.deepEqual(committed(null), { count: COUNT, looping: false }, "a deferred seed that never fired commits one pass");
    assert.deepEqual(committed(0), { count: COUNT, looping: false }, "the initial window is inside the first pass");
    assert.deepEqual(committed(1500), { count: COUNT, looping: false }, "a reveal of exactly one pass commits one pass");
    assert.deepEqual(committed(3500), { count: 2 * COUNT, looping: false }, "a reveal one segment into the second pass commits two");
    assert.deepEqual(committed(13000), { count: 3 * COUNT, looping: false }, "and one into the third commits three");

    const unarmed = createHLSState();

    assert.equal(commitPrerollBoundary(unarmed, START_MS), 0, "a stream that armed no preroll is left as it is, with no boundary");

    const decided = createHLSState();

    decided.prerollLooping = true;
    decided.prerollStartTime = START_MS;
    decided.prerollVariant = key;

    assert.equal(commitPrerollBoundary(decided, START_MS + 3500), 2 * COUNT, "the switch answers the boundary it sets");
    assert.equal(commitPrerollBoundary(decided, START_MS + 13000), 2 * COUNT, "and a later read of the switch leaves a decided boundary as it is");
  });

  test("on a pass of one segment the switch falls on the reveal's next segment, and the live window lists only segments already revealed", () => {

    const hls = createHLSState();

    hls.prerollLooping = true;
    hls.prerollStartTime = START_MS;
    hls.prerollVariant = oneSegmentKey;

    // Five seconds in, two segments past the initial window are revealed, and live content arrives before the next one is due.
    const now = START_MS + 5000;
    const revealed = computeProgressiveReveal({ limit: Number.POSITIVE_INFINITY, now, prerollStartTime: START_MS, variant: oneSegmentKey });

    assert.equal(revealed, 6, "precondition: six segments are revealed");

    const boundary = commitPrerollBoundary(hls, now);

    assert.equal(boundary, revealed, "the switch falls on the next segment, with nothing rounded past it");
    assert.equal(prerollRevealLimit(hls), boundary, "and the reveal stops there");

    const start = computePrerollWindow({ currentSegmentIndex: boundary + 1, maxSegments: CONFIG.hls.maxSegments, prerollSegmentCount: boundary, prerollStartIndex: 0,
      realSegmentCount: 1 });

    assert.equal(start, revealed - 3, "the live window opens on the three segments revealed last, so a client three segments from the end meets no skip");
  });

  test("a switch decided before the deferred seed falls after one segment, and the seed that fires after it lists that one segment", () => {

    learnOneSegmentSurface();

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid, "precondition: the channel validates");

    const registeredAt = clock.monotonic();
    const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, req: makeReqRes({ headers: { host: HOST } }).req, sources: validation.sources });

    unwinds.push(() => unwindEntry(entry));

    assert.deepEqual(entry.hls.prerollVariant, oneSegmentKey, "precondition: the stream plays the one-segment variant");

    clock.advance(5000);

    assert.equal(commitPrerollBoundary(entry.hls, clock.monotonic()), 1, "a switch with nothing seeded falls after one segment");

    clock.advance(4000);

    assert.equal(entry.hls.prerollStartTime, registeredAt + 9000, "precondition: the registration's deferred seed fired");
    assert.deepEqual(readPlaylist(entry.hls.playlist).names, ["segment0.m4s"], "and it lists the one segment real content follows");
  });

  test("a capture whose segmenter is created during its second pass switches there, the reveal stopping at the boundary and the segmenter following it", async () => {

    const tune = await startPretune();

    await joinTune();

    assert.equal(tune.entry.hls.prerollLooping, true, "precondition: the joining request armed the loop");

    clock.advance(3500);

    assert.notEqual(await tune.release(), null, "the tune completes");
    assert.equal(tune.entry.hls.prerollSegmentCount, 2 * COUNT, "the segmenter's creation sets the boundary at the two passes begun");
    assert.equal(tune.entry.hls.prerollLooping, false, "and ends the loop");

    // A poll long after the switch, while no real playlist has arrived, reveals up to the boundary and no further.
    clock.advance(60000);

    const poll = makeReqRes({ headers: { host: HOST }, params: { name: CHANNEL_KEY } });

    await handleHLSPlaylist(poll.req, poll.res);

    const served = readPlaylist(String(poll.send.mock.calls[0]?.arguments[0]));

    assert.equal(served.names.at(-1), "segment" + String((2 * COUNT) - 1) + ".m4s", "the reveal stops at the boundary's last index");
    assert.equal(served.names.length, 4, "listing the reveal's last four");

    // The capture's first segment is cut at the boundary's index, its decode time the looped total in the track's timescale.
    tune.capture.write(makeSyntheticFmp4([ 2, 2, 2 ]));

    await immediate();
    await immediate();

    const firstReal = getSegment(tune.entry.id, "segment" + String(2 * COUNT) + ".m4s");

    assert.ok(firstReal, "the segmenter numbers its first segment after the boundary");
    assert.equal(getPrerollTotalDurationSec(key, 2 * COUNT), 2 * PASS_SEC, "precondition: the looped total is two passes");
    assert.equal(decodeTime(firstReal), BigInt(2 * PASS_SEC * TIMESCALE), "and its timestamps continue from the looped total");
  });

  test("a native attempt still running holds the loop, and the capture it falls back to switches at the reveal its segmenter's creation meets", async () => {

    const attempt = Promise.withResolvers<null>();
    const tune = await startPretune(attempt.promise);

    await joinTune();

    // The tune completes a segment into the second pass, and its native attempt then runs on past the second pass's end.
    clock.advance(1500);

    const tuned = tune.release();

    await flushMicrotasks();

    assert.equal(tune.entry.hls.prerollLooping, true, "the completed tune decides nothing while its native attempt runs");

    clock.advance(10000);

    const poll = makeReqRes({ headers: { host: HOST }, params: { name: CHANNEL_KEY } });

    await handleHLSPlaylist(poll.req, poll.res);

    assert.equal(readPlaylist(String(poll.send.mock.calls[0]?.arguments[0])).names.at(-1), "segment9.m4s", "so the reveal runs on through the attempt");

    attempt.resolve(null);

    assert.notEqual(await tuned, null, "the tune completes on its capture");
    assert.equal(tune.entry.hls.prerollSegmentCount, 2 * COUNT, "whose segmenter's creation switches at the passes the reveal had begun then");
    assert.equal(tune.entry.hls.prerollLooping, false, "and ends the loop");
  });

  test("a capture of a pass of one segment switches on the reveal's next segment, opening its first playlist three back under an unchanged target duration",
    async () => {

      const { entry, first, looped, revealed } = await switchOneSegmentCapture();
      const lines = first.split("\n");
      const firstName = "segment" + String(revealed) + ".m4s";
      const boundary = lines.slice(lines.findLastIndex((line) => line.startsWith("http://")) + 1, lines.indexOf(firstName));
      const firstReal = getSegment(entry.id, firstName);

      assert.equal(readPlaylist(looped).names.at(-1), "segment" + String(revealed - 1) + ".m4s", "precondition: a client was shown the reveal's last segment");
      assert.match(first, new RegExp("^#EXT-X-MEDIA-SEQUENCE:" + String(revealed - 3) + "$", "m"), "the first live playlist opens three segments back");
      assert.equal(lines.find((line) => line.startsWith("segment")), firstName, "its first real entry the reveal's next");
      assert.ok(boundary.includes("#EXT-X-DISCONTINUITY"), "behind a discontinuity at the placeholder's end");
      assert.ok(boundary.some((line) => line.startsWith("#EXT-X-MAP:URI=\"init.mp4")), "and the capture's own init");
      assert.equal(/^#EXT-X-TARGETDURATION:\d+$/m.exec(first)?.[0], /^#EXT-X-TARGETDURATION:\d+$/m.exec(looped)?.[0], "under the placeholder's target duration");
      assert.ok(firstReal, "precondition: the segmenter cut its first segment");
      assert.equal(decodeTime(firstReal), BigInt(revealed) * BigInt(Math.round(ONE_SEGMENT_SEC * TIMESCALE)),
        "its timestamps opening where the reveal's last segment ends");
    });

  /* The switch to live reads the placeholder's elapsed time on the stream clock's monotonic reading, so a step of the time of day just before it moves the
   * boundary neither past the segments a client was shown nor behind them: the boundary is the reveal at the thirteen seconds the placeholder has played.
   */
  for(const [ direction, stepMs ] of [ [ "forward", WALL_STEP_MS ], [ "back", -WALL_STEP_MS ] ] as const) {

    test("a capture of a pass of one segment switches at the reveal its thirteen seconds of placeholder reach when the time of day steps " + direction +
      " an hour", async () => {

      const { entry, first, revealed } = await switchOneSegmentCapture({ stepMs });

      assert.equal(entry.hls.prerollSegmentCount, revealed, "the boundary is the reveal at the placeholder's elapsed time");
      assert.match(first, new RegExp("^#EXT-X-MEDIA-SEQUENCE:" + String(revealed - 3) + "$", "m"), "and the first live playlist opens three segments back from it");
    });
  }

  test("a resumed capture of a pass of one segment switches on the reveal's next segment, numbering past its prior session's position", async () => {

    // The prior session of the channel ended at this index inside the resume window, so the placeholder and the capture continue its media sequence.
    const position = 40;

    saveResumeState([{ channelName: CHANNEL_KEY, discontinuityCount: 0, initSegment: null, initVersion: 1, segmentIndex: position, trackTimestamps: new Map() }],
      clock.now());
    loadResumeState(clock.now());

    const { first, revealed } = await switchOneSegmentCapture();

    assert.match(first, new RegExp("^#EXT-X-MEDIA-SEQUENCE:" + String(position + revealed - 3) + "$", "m"),
      "the first live playlist opens three segments back from the resumed reveal");
    assert.equal(first.split("\n").find((line) => line.startsWith("segment")), "segment" + String(position + revealed) + ".m4s",
      "its first real entry the resumed reveal's next");
  });

  /**
   * Tunes a pretune of the channel, which arms no placeholder, after the prior session's resume entry was saved at the clock's time of day and the time of day
   * stepped as the row says, and reads whether its capture resumed that session: the resume line, and the first live playlist's first segment.
   * @param options - How the row moves the clock's time of day.
   * @param options.stepMs - How far the clock's time of day steps after the save, none when absent.
   * @param t - The row's test context, whose mock registry restores the info line's method.
   * @returns How many resume lines the tune logged, and its capture's first live segment.
   */
  async function tuneAfterResumeSave({ stepMs = 0 }: { stepMs?: number }, t: TestContext): Promise<{ firstSegment: string | undefined; resumed: number }> {

    const info = t.mock.method(LOG, "info", () => undefined);

    saveResumeState([{ channelName: CHANNEL_KEY, discontinuityCount: 0, initSegment: null, initVersion: 1, segmentIndex: 40, trackTimestamps: new Map() }],
      clock.now());
    loadResumeState(clock.now());
    clock.stepWall(stepMs);

    const tune = await startPretune();

    clock.advance(2000);

    assert.notEqual(await tune.release(), null, "precondition: the tune completes on its capture");

    tune.capture.write(makeSyntheticFmp4([ 2, 2, 2 ]));

    await immediate();
    await immediate();

    return { firstSegment: tune.entry.hls.playlist.split("\n").find((line) => line.startsWith("segment")),
      resumed: info.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Resuming stream for %s from previous session")).length };
  }

  test("a capture does not resume a prior session whose resume time of day lies past its window once the time of day steps forward an hour", async (t) => {

    assert.deepEqual(await tuneAfterResumeSave({ stepMs: WALL_STEP_MS }, t), { firstSegment: "segment0.m4s", resumed: 0 },
      "the entry an hour old by the time of day is read as expired, so the capture numbers from the start and logs no resume");
  });

  test("a capture resumes a prior session whose resume time of day lies inside its window", async (t) => {

    assert.deepEqual(await tuneAfterResumeSave({}, t), { firstSegment: "segment40.m4s", resumed: 1 },
      "the entry inside its window is resumed, the capture numbering from its position and logging the resume once");
  });

  test("a relay with separate audio keeps the placeholder looping until its master playlist, which ends the loop with no switch decided", async () => {

    const attempt = Promise.withResolvers<Nullable<NativeStreamResult>>();
    const tune = await startPretune(attempt.promise);

    await joinTune();

    // The tune completes a segment into the second pass, and its native attempt upgrades it to a relay with separate audio.
    clock.advance(1500);

    const tuned = tune.release();
    const relay = { start: (): void => { /* The relay stores nothing a row reads. */ }, stop: (): void => { /* Nothing to stop. */ } } as unknown as NativeProxy;

    await flushMicrotasks();
    attempt.resolve({ bandwidth: 0, codec: "H264", container: "ts", frameRate: null, hasAudio: true, proxy: relay, resolution: null });

    assert.notEqual(await tuned, null, "the tune completes on its relay");
    assert.equal(tune.entry.hls.prerollLooping, true, "which decides no switch");

    // Ten seconds on, before the relay's first playlist, a poll reveals the second pass's last segment, well past what the seed listed.
    clock.advance(10000);

    const poll = makeReqRes({ headers: { host: HOST }, params: { name: CHANNEL_KEY } });

    await handleHLSPlaylist(poll.req, poll.res);

    assert.equal(readPlaylist(String(poll.send.mock.calls[0]?.arguments[0])).names.at(-1), "segment9.m4s", "so the placeholder loops on behind the relay");

    updatePlaylist(tune.entry.id, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=5000000,AUDIO=\"audio\"\nvideo.m3u8\n");

    assert.equal(tune.entry.hls.prerollLooping, false, "and the relay's master playlist ends the loop");
    assert.equal(tune.entry.hls.prerollSegmentCount, 0, "with no boundary decided");
  });

  /**
   * Registers the channel's stream on the placeholder path, with its deferred seed armed, and completes its tune on a relay before the seed is due.
   * @param shape - The container of the relay's segments, and whether the relay carries its audio separately.
   * @returns The entry, the wait of the request parked on its first playlist, and the stream clock's monotonic reading at the registration.
   */
  async function upgradeBeforeSeed({ container, hasAudio }: Pick<NativeStreamResult, "container" | "hasAudio">): Promise<{ entry: StreamRegistryEntry;
    parked: Promise<boolean>; registeredAt: number; }> {

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid, "precondition: the channel validates");

    const registeredAt = clock.monotonic();
    const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, req: makeReqRes({ headers: { host: HOST } }).req, sources: validation.sources });

    unwinds.push(() => unwindEntry(entry));

    const parked = waitForPlaylist(entry.id, 30000, clock);
    const relay = { start: (): void => { /* The relay stores nothing a row reads. */ }, stop: (): void => { /* Nothing to stop. */ } } as unknown as NativeProxy;
    const upgraded = Promise.resolve({ bandwidth: 0, codec: "H264", container, frameRate: null, hasAudio, proxy: relay, resolution: null });
    const deps = makeTuneDeps({ capture: makeCaptureStreamDouble(), gate: Promise.resolve(undefined), nativeAttempt: upgraded });

    assert.notEqual(entry.hls.prerollTimer, null, "precondition: the registration armed the deferred seed");
    assert.notEqual(await completeStreamSetup({ channelName: CHANNEL_KEY, clientAddress: null, entry,
      sources: validation.sources }, deps), null, "precondition: the tune completes on its relay before the seed's delay");

    return { entry, parked, registeredAt };
  }

  test("a muxed fMP4 relay leaves a placeholder not yet seeded armed, so its seed still covers the wait for the relay's first segment", async () => {

    const { entry, parked, registeredAt } = await upgradeBeforeSeed({ container: "fmp4", hasAudio: false });

    clock.advance(9000);

    assert.equal(await parked, true, "the seed wakes the waiting request");
    assert.equal(entry.hls.prerollStartTime, registeredAt + 9000, "on its delay");
    assert.equal(readPlaylist(entry.hls.playlist).names.length, 4, "with the placeholder's initial window");
  });

  test("a relay with separate audio that upgrades its stream before the deferred seed leaves it unseeded, its waiting request taking the master playlist",
    async () => {

      const { entry, parked } = await upgradeBeforeSeed({ container: "fmp4", hasAudio: true });

      clock.advance(9000);
      await flushMicrotasks();

      assert.equal(entry.hls.prerollStartTime, null, "the stream is never seeded");
      assert.equal(entry.hls.playlist, "", "so its waiting request waits on");

      updatePlaylist(entry.id, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=5000000,AUDIO=\"audio\"\nvideo.m3u8\n");

      assert.equal(await parked, true, "until the relay's master playlist wakes it");
      assert.ok(entry.hls.playlist.includes("#EXT-X-STREAM-INF"), "which is the first playlist it takes");
    });

  test("a relay of MPEG-TS segments disarms a placeholder not yet seeded, so the request parked on the stream takes the relay's first playlist", async () => {

    const { entry, parked } = await upgradeBeforeSeed({ container: "ts", hasAudio: false });
    const relayPlaylist = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:6\n#EXT-X-MEDIA-SEQUENCE:1\n#EXTINF:6.000,\nsegment1.ts\n";

    assert.equal(entry.hls.prerollTimer, null, "the relay disarms the seed");

    // Past the seed's delay the relay has listed nothing yet, so a seed left armed would have fired.
    clock.advance(10000);
    await flushMicrotasks();

    assert.equal(entry.hls.prerollStartTime, null, "the placeholder is never seeded");
    assert.equal(entry.hls.playlist, "", "and the stream lists nothing before the relay does");

    updatePlaylist(entry.id, relayPlaylist);

    assert.equal(await parked, true, "the parked request wakes");
    assert.equal(entry.hls.playlist, relayPlaylist, "to the relay's first playlist");
  });

  test("the deferred timer seeds the playlist 9 seconds after the registration and wakes the request parked on it", async () => {

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid, "precondition: the channel validates");

    const registeredAt = clock.monotonic();
    const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, req: makeReqRes({ headers: { host: HOST } }).req, sources: validation.sources });

    unwinds.push(() => unwindEntry(entry));

    const parked = waitForPlaylist(entry.id, 30000, clock);

    clock.advance(8900);
    await flushMicrotasks();

    assert.equal(entry.hls.playlist, "", "nothing is seeded before the delay");

    clock.advance(100);

    assert.equal(await parked, true, "the parked request wakes to a playlist");
    assert.equal(entry.hls.prerollStartTime, registeredAt + 9000, "the seed fired 9 seconds after the registration");
    assert.equal(readPlaylist(entry.hls.playlist).names.length, 4, "and lists the initial window");
    assert.equal(entry.hls.prerollLooping, true, "with the loop running until live content's first segment is ready");
  });

  /* The placeholder's reveal reads the time elapsed since its seed on the stream clock's monotonic reading, so a step of the time of day after the seed neither jumps
   * the reveal ahead nor sends its media sequence back. The window is read on demand, at each poll, so its two points sit a millisecond apart: the seed's initial
   * window lists four segments whose durations sum to eight seconds, and the fifth, a second and a half long, is revealed once that much time has passed.
   */
  for(const [ direction, stepMs ] of [ [ "forward", WALL_STEP_MS ], [ "back", -WALL_STEP_MS ] ] as const) {

    test("the placeholder reveals its next segment at the summed duration, its media sequence never going back, when the time of day steps " + direction +
      " an hour", async () => {

      const validation = validateChannel(CHANNEL_KEY);

      assert.ok(validation.valid, "precondition: the channel validates");

      const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, req: makeReqRes({ headers: { host: HOST } }).req,
        sources: validation.sources });

      unwinds.push(() => unwindEntry(entry));

      // Polls the stream's playlist through the playlist route, as a client does.
      const poll = async (): Promise<ReturnType<typeof readPlaylist>> => {

        const request = makeReqRes({ headers: { host: HOST }, params: { name: CHANNEL_KEY } });

        await handleHLSPlaylist(request.req, request.res);

        return readPlaylist(String(request.send.mock.calls[0]?.arguments[0]));
      };

      // The deferred seed fires on the stream clock nine seconds after the registration.
      clock.advance(9000);

      assert.equal((await poll()).sequence, "0", "precondition: the seed lists the initial window");

      clock.stepWall(stepMs);
      clock.advance(1499);

      const short = await poll();

      assert.deepEqual([ short.sequence, short.names.at(-1) ], [ "0", "segment3.m4s" ], "a millisecond short of the next segment's duration the reveal holds");

      clock.advance(1);

      const reached = await poll();

      assert.deepEqual([ reached.sequence, reached.names.at(-1) ], [ "1", "segment4.m4s" ], "and at it the next segment is revealed, the sequence moving on by one");
    });
  }

  test("a walk on the preroll path plays the placeholder its registration armed across its attempts, seeded once and never armed again", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    // With a list saved the channel walks its website, then Hulu, then YouTube TV.
    setServiceOrder([ "hulu", "yttv" ]);
    t.after(() => { setServiceOrder([]); });

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid && (validation.sources.length > 1), "precondition: the channel walks more than one source");

    const registeredAt = clock.monotonic();
    const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, req: makeReqRes({ headers: { host: HOST } }).req, sources: validation.sources });
    const timer = entry.hls.prerollTimer;

    unwinds.push(() => unwindEntry(entry));

    // Each attempt's setup holds until the row fails it.
    const attempts: PromiseWithResolvers<StreamSetupResult>[] = [];
    const failed = (): StreamSetupError => new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new Error("navigation refused") });
    const walk = completeStreamSetup({ channelName: CHANNEL_KEY, clientAddress: null, entry, sources: validation.sources },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (): Promise<StreamSetupResult> => {

        const attempt = Promise.withResolvers<StreamSetupResult>();

        attempts.push(attempt);

        return attempt.promise;
      } }).catch((error: unknown) => error);

    assert.notEqual(timer, null, "precondition: the registration armed the deferred seed");

    // The first attempt runs past the seed's delay, so the placeholder is seeded while it runs, and then it fails.
    clock.advance(9000);
    await flushMicrotasks();

    assert.equal(entry.hls.prerollStartTime, registeredAt + 9000, "precondition: the placeholder was seeded during the first attempt");

    attempts[0]?.reject(failed());
    await flushMicrotasks();

    assert.equal(attempts.length, 2, "precondition: the walk moved to its second source");

    clock.advance(9000);
    await flushMicrotasks();

    assert.equal(entry.hls.prerollStartTime, registeredAt + 9000, "the second attempt plays the placeholder already seeded, its start unchanged");
    assert.equal(entry.hls.prerollTimer, timer, "under the one timer the registration armed");
    assert.equal(entry.hls.prerollLooping, true, "with its loop still running");

    // Each later attempt fails as it begins, so the walk ends on its last source.
    for(let index = 1; index < attempts.length; index++) {

      attempts[index]?.reject(failed());

      // eslint-disable-next-line no-await-in-loop -- each failure lets the walk begin its next attempt, which the loop then fails.
      await flushMicrotasks();
    }

    assert.ok((await walk) instanceof StreamSetupError, "and the walk ends on its last failure");
  });
});
