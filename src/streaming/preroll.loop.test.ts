/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.loop.test.ts: Tests for the looping startup placeholder: the preroll a stream serves while its tune runs loops past one pass of its variant for as
 * long as the tune takes, and the tune's commit sets the boundary real content follows. The contracts exercised:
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
 *   4. The commit rounds the boundary up to the passes begun, one pass when the playlist was never seeded, and ends the loop. After it, the playlist's reveal
 *      stops at the boundary, and the capture segmenter's first segment follows the boundary with its timestamps continuing from the looped total.
 *
 *   5. The deferred timer seeds the playlist 9 seconds after the registration and wakes the request parked on it.
 *
 *   6. A walk on the preroll path plays the placeholder its registration armed across every attempt: seeded once by the one timer, its start unchanged.
 *
 * The variant is readied once through the synthetic encoder, whose one track runs at a 90 kHz timescale, and a one-segment variant beside it at a surface no stream
 * registers. The commit rows drive a pretuned stream through initializeStream with a substituted setup the row releases, and a request joining it through
 * ensureChannelStream arms the loop. The walk row drives the preroll path's registration and completeStreamSetup with a substituted setup whose attempts the row fails in
 * turn. The runner's mock timers stand in for the system clock that the arming, the commit and the deferred timer read, and every row unwinds what it registered.
 */
import { LOG, unregisterAbortController } from "../utils/index.ts";
import type { StreamSetupOptions, StreamSetupResult } from "./setup.ts";
import { afterEach, before, beforeEach, describe, test } from "node:test";
import { cancelPrerollTimer, createHLSState, getStream, unregisterStream } from "./registry.ts";
import { commitPrerollBoundary, completeStreamSetup, ensureChannelStream, handleHLSPlaylist, initializeStream, registerPendingStream,
  validateChannel } from "./hls.ts";
import { computeReveal, ensurePrerollVariant, generatePrerollPlaylist, getPrerollSegmentCount, getPrerollTotalDurationSec, prerollKeyFor,
  setupPrerollRoutes } from "./preroll.ts";
import { deleteChannelStreamId, getChannelStreamId } from "./lifecycle.ts";
import { flushMicrotasks, makeAfterSetupDeps, makePlayedSetupResult, settleOnMockTimers } from "../testing.helpers.ts";
import { getSegment, waitForPlaylist } from "./hlsSegments.ts";
import { makeExpressStub, makeReqRes } from "../routes/express.helpers.ts";
import { makeSyntheticFmp4, makeSyntheticPrerollEncoder, presetVariantKey } from "./preroll.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CONFIG } from "../config/index.ts";
import type { Express } from "express";
import type { InitializeStreamDeps } from "./hls.ts";
import type { Nullable } from "../types/index.ts";
import { PassThrough } from "node:stream";
import type { RouteCapture } from "../routes/express.helpers.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { StreamSetupError } from "./setup.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { clearClients } from "./clients.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../config/paths.ts";
import { initializeUserChannels } from "../config/userChannels.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { offsetMoofTimestamps } from "./mp4Parser.ts";
import os from "node:os";
import path from "node:path";
import { resetSourceDemotion } from "../config/demotion.ts";
import { setServiceOrder } from "../config/services.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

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

// The instant the mocked clock starts at, an ordinary epoch time.
const START_MS = Date.UTC(2026, 0, 1);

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

  let dir: string;
  let disposeHealth: () => Promise<void>;
  let originalCodecs: string[];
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

    const route = stub.routes.find((captured) => captured.path === "/preroll/:codec/:surface/:cadence/:level/:segment");

    assert.ok(route, "precondition: the segment route is registered");
    segmentRoute = route;
  });

  beforeEach(async () => {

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

    const request = makeReqRes({ params: { cadence: String(key.cadence), codec: key.codec, level: key.level, segment: "segment" + String(index) + ".m4s",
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
   * Starts a pretuned tune of the channel through initializeStream, its setup held until the row releases it, as a pretune is while its recording arrives.
   * @returns The registered entry, the capture stream the setup hands back, and the release, which lets setup return and resolves with the tune's answer.
   */
  async function startPretune(): Promise<{ capture: PassThrough; entry: StreamRegistryEntry; release: () => Promise<Nullable<number>> }> {

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid, "precondition: the channel validates");

    const gate = Promise.withResolvers<undefined>();
    const capture = new PassThrough();

    // The collaborators after setup are ones no row here reaches: a native coordinator that finds no manifest viable, and a tab replacement whose establishment fails.
    const deps: InitializeStreamDeps = {

      ...makeAfterSetupDeps(systemClock),
      clock: systemClock,
      setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

        await gate.promise;

        const { result, unwind } = makePlayedSetupResult(options, { stream: capture });

        unwinds.push(unwind);

        return result;
      }
    };

    const tuned = initializeStream({ channelName: CHANNEL_KEY, clientAddress: null, firstSource: validation.firstSource, preTuned: true, sources: validation.sources },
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

  test("the commit rounds the boundary up to the passes begun, one pass when the playlist was never seeded, and ends the loop", () => {

    const committed = (elapsedMs: Nullable<number>): { count: number; looping: boolean } => {

      const hls = createHLSState();

      hls.prerollLooping = true;
      hls.prerollSegmentCount = COUNT;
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

    commitPrerollBoundary(unarmed, START_MS);

    assert.equal(unarmed.prerollSegmentCount, 0, "a stream that armed no preroll is left as it is");
  });

  test("a tune that commits during its second pass hands every reader that boundary, the reveal stopping there and the segmenter following it", async (t) => {

    t.mock.timers.enable({ apis: [ "Date", "setTimeout" ], now: START_MS });

    const tune = await startPretune();

    await joinTune();

    assert.equal(tune.entry.hls.prerollLooping, true, "precondition: the joining request armed the loop");

    t.mock.timers.tick(3500);

    assert.notEqual(await tune.release(), null, "the tune completes");
    assert.equal(tune.entry.hls.prerollSegmentCount, 2 * COUNT, "the commit sets the boundary at the two passes begun");
    assert.equal(tune.entry.hls.prerollLooping, false, "and ends the loop");

    // A poll long after the commit, while no real playlist has arrived, reveals up to the boundary and no further.
    t.mock.timers.tick(60000);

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

  test("the deferred timer seeds the playlist 9 seconds after the registration and wakes the request parked on it", async (t) => {

    t.mock.timers.enable({ apis: [ "Date", "setTimeout" ], now: START_MS });

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid, "precondition: the channel validates");

    const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, firstSource: validation.firstSource,
      req: makeReqRes({ headers: { host: HOST } }).req, sources: validation.sources });

    unwinds.push(() => unwindEntry(entry));

    const parked = waitForPlaylist(entry.id, 30000);

    t.mock.timers.tick(8900);
    await flushMicrotasks();

    assert.equal(entry.hls.playlist, "", "nothing is seeded before the delay");
    assert.equal(await settleOnMockTimers(parked, { timers: t.mock.timers }), true, "the parked request wakes to a playlist");
    assert.equal(entry.hls.prerollStartTime, START_MS + 9000, "the seed fired 9 seconds after the registration");
    assert.equal(readPlaylist(entry.hls.playlist).names.length, 4, "and lists the initial window");
    assert.equal(entry.hls.prerollLooping, true, "with the loop running until the tune commits");
  });

  test("a walk on the preroll path plays the placeholder its registration armed across its attempts, seeded once and never armed again", async (t) => {

    t.mock.timers.enable({ apis: [ "Date", "setTimeout" ], now: START_MS });
    t.mock.method(LOG, "warn", () => undefined);

    // With a list saved the channel walks its website, then Hulu, then YouTube TV.
    setServiceOrder([ "hulu", "yttv" ]);
    t.after(() => { setServiceOrder([]); });

    const validation = validateChannel(CHANNEL_KEY);

    assert.ok(validation.valid && (validation.sources.length > 1), "precondition: the channel walks more than one source");

    const entry = registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, firstSource: validation.firstSource,
      req: makeReqRes({ headers: { host: HOST } }).req, sources: validation.sources });
    const timer = entry.hls.prerollTimer;

    unwinds.push(() => unwindEntry(entry));

    // Each attempt's setup holds until the row fails it.
    const attempts: PromiseWithResolvers<StreamSetupResult>[] = [];
    const failed = (): StreamSetupError => new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new Error("navigation refused") });
    const walk = completeStreamSetup({ channelName: CHANNEL_KEY, clientAddress: null, entry, firstSource: validation.firstSource, sources: validation.sources },
      { ...makeAfterSetupDeps(systemClock), clock: systemClock, setupStream: async (): Promise<StreamSetupResult> => {

        const attempt = Promise.withResolvers<StreamSetupResult>();

        attempts.push(attempt);

        return attempt.promise;
      } }).catch((error: unknown) => error);

    assert.notEqual(timer, null, "precondition: the registration armed the deferred seed");

    // The first attempt runs past the seed's delay, so the placeholder is seeded while it runs, and then it fails.
    t.mock.timers.tick(9000);
    await flushMicrotasks();

    assert.equal(entry.hls.prerollStartTime, START_MS + 9000, "precondition: the placeholder was seeded during the first attempt");

    attempts[0]?.reject(failed());
    await flushMicrotasks();

    assert.equal(attempts.length, 2, "precondition: the walk moved to its second source");

    t.mock.timers.tick(9000);
    await flushMicrotasks();

    assert.equal(entry.hls.prerollStartTime, START_MS + 9000, "the second attempt plays the placeholder already seeded, its start unchanged");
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
