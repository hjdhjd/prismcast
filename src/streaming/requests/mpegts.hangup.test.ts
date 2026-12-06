/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * mpegts.hangup.test.ts: Tests for how an MPEG-TS client is counted against its stream. A client is counted, registered and subscribed only once it is still
 * there after the serve path's last wait, so one that left during setup or a wait leaves nothing behind; a client that stays is counted once on connect and once
 * out on its close, its connect and each segment delivered to it stamp the stream's access, and the last close restamps it, so the idle sweep's grace starts
 * there. A client that joins a pretuned stream claims it. A client arriving on a stream still setting up stamps its access as it arrives, so a tune's walk reads
 * a client waiting on it, and hears that the stream is starting once its wait reaches its bound.
 *
 * Every row drives handleMpegTsStream's fast path through the public route surface, with no port carved for the read: the row seeds a registered entry whose
 * init the serve path waits on, and signals that init once the row has played its client's part. The entry is a native MPEG-TS relay, whose pass-through serves
 * the client with no remuxer, so no row spawns FFmpeg whatever the serve path does.
 */

import { ESTABLISHED_PAGE, lastSweepShortOf, makeNativeIdentity, makeRegistryEntry } from "../registry.helpers.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getStream, registerStream, unregisterStream } from "../registry.ts";
import { setChannelStreamId, terminateStream } from "../lifecycle.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { cleanupIdleStreams } from "../capacity.ts";
import { getClientSummary } from "../clients.ts";
import { handleMpegTsStream } from "./mpegts.ts";
import { makeReqRes } from "../../routes/http/express.helpers.ts";
import { useStreamsOnClock } from "../streamClock.helpers.ts";

// The channel every row's entry is registered under, the name the route's request carries.
const CHANNEL = "hangup-channel";

// The step of the time of day the wall-step rows take, an hour each way.
const WALL_STEP_MS = 3600000;

// How far the stream clock runs between a client's arrival and its connect, and between its connect and a delivered segment, so each stamp reads apart from
// the one before it.
const STAMP_GAP_MS = 1000;

describe("handleMpegTsStream: an MPEG-TS client is counted only while it is there", () => {

  let clock: TestClock;
  let entry: StreamRegistryEntry;
  let restoreStreams: () => void;

  // Stream delivery runs on the row's clock, so a row reads the access stamps and the client table on the timeline the serve path writes them on.
  beforeEach(() => {

    clock = new TestClock();
    restoreStreams = useStreamsOnClock(clock);
    entry = makeRegistryEntry({ channelName: CHANNEL, identity: makeNativeIdentity({ nativeContainer: "ts" }) });

    registerStream(entry);
    setChannelStreamId(CHANNEL, entry.id);
  });

  afterEach(() => {

    terminateStream(entry.id, CHANNEL, "test cleanup");
    unregisterStream(entry.id);
    restoreStreams();
  });

  test("a client gone during the init wait leaves the count at 0, registers no client and subscribes nothing", async () => {

    // The client's socket closes while the serve path waits on the stream's init, and the close event it raised then had no listener yet to hear it.
    const { on, req, res, write } = makeReqRes({ ip: "192.168.1.60", params: { name: CHANNEL } });
    const serving = handleMpegTsStream(req, res);

    req.destroyed = true;
    entry.hls.signalInitSegmentReady();
    await serving;

    assert.equal(entry.mpegTsClientCount, 0, "the gone client is never counted");
    assert.equal(getClientSummary(entry.id, clock.monotonic()).total, 0, "nor registered");
    assert.equal(entry.hls.segmentEmitter.listenerCount("segment"), 0, "and nothing subscribed to the stream's segments for it");
    assert.equal(on.mock.callCount(), 0, "and no close listener waits on a request that already closed");
    assert.equal(write.mock.callCount(), 0, "and nothing was written to it");
  });

  test("a client that stays is counted once on connect and once out on its close", async () => {

    const { req, res, triggerReqEvent } = makeReqRes({ ip: "192.168.1.61", params: { name: CHANNEL } });
    const serving = handleMpegTsStream(req, res);

    clock.advance(STAMP_GAP_MS);
    entry.hls.signalInitSegmentReady();
    await serving;

    assert.equal(entry.mpegTsClientCount, 1, "the client is counted once");
    assert.equal(getClientSummary(entry.id, clock.monotonic()).total, 1, "and registered once");
    assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "and its connect stamps the stream's access, past the stamp its arrival took");

    triggerReqEvent("close");

    assert.equal(entry.mpegTsClientCount, 0, "its close counts it out once");
    assert.equal(getClientSummary(entry.id, clock.monotonic()).total, 0, "and unregisters it");
    assert.equal(entry.hls.segmentEmitter.listenerCount("segment"), 0, "and unsubscribes it");
  });

  test("a segment delivered to a connected client stamps the stream's access at its delivery", async () => {

    const { req, res, write } = makeReqRes({ ip: "192.168.1.66", params: { name: CHANNEL } });
    const serving = handleMpegTsStream(req, res);

    entry.hls.signalInitSegmentReady();
    await serving;
    clock.advance(STAMP_GAP_MS);
    entry.hls.segmentEmitter.emit("segment", "segment0.ts", Buffer.from("segment-zero"));

    assert.equal(write.mock.callCount(), 1, "precondition: the segment reached the client");
    assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "and its delivery stamps the stream's access, past the stamp the connect took");
  });

  test("a client that joins a pretuned stream claims it, so the pretune's safety timeout leaves the stream running", async () => {

    entry.preTuned = true;

    const { req, res } = makeReqRes({ ip: "192.168.1.62", params: { name: CHANNEL } });
    const serving = handleMpegTsStream(req, res);

    entry.hls.signalInitSegmentReady();
    await serving;

    assert.equal(entry.mpegTsClientCount, 1, "precondition: the client is counted");
    assert.equal(entry.preTuned, false, "and the stream it joined is claimed");
  });

  test("the last client's close restamps the stream's access, and an earlier close leaves the stamp", async () => {

    // A stamp no clock reading can equal, so a restamp reads apart from a stamp left as it was.
    const SENTINEL = 1;
    const first = makeReqRes({ ip: "192.168.1.62", params: { name: CHANNEL } });
    const second = makeReqRes({ ip: "192.168.1.63", params: { name: CHANNEL } });
    const serving = Promise.all([ handleMpegTsStream(first.req, first.res), handleMpegTsStream(second.req, second.res) ]);

    entry.hls.signalInitSegmentReady();
    await serving;

    assert.equal(entry.mpegTsClientCount, 2, "precondition: each client is counted");

    entry.info.lastPlaylistRequest = SENTINEL;
    first.triggerReqEvent("close");

    assert.equal(entry.mpegTsClientCount, 1, "the first close counts one client out");
    assert.equal(entry.info.lastPlaylistRequest, SENTINEL, "and leaves the stamp, because a client is still watching");

    second.triggerReqEvent("close");

    assert.equal(entry.mpegTsClientCount, 0, "the last close counts the last client out");
    assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "and restamps the access, so the idle sweep's grace starts at the last close");
  });

  /* The last close stamps the stream's access with the stream clock's monotonic reading, which the idle sweep reads its window against, so a step of the time
   * of day neither reaps the stream before the idle timeout has run from that close nor keeps it past it. The rows read the window on the sweep's cadence, at
   * the last sweep short of the idle timeout and at the first sweep at it.
   */
  for(const [ direction, stepMs ] of [ [ "forward", WALL_STEP_MS ], [ "back", -WALL_STEP_MS ] ] as const) {

    test("the idle sweep reaps the stream at the idle timeout from its last client's close and not before when the time of day steps " + direction + " an hour",
      async () => {

        // The stream holds its page, so it is established and its access stamp alone decides the sweep.
        entry.page = ESTABLISHED_PAGE;

        const { req, res, triggerReqEvent } = makeReqRes({ ip: "192.168.1.65", params: { name: CHANNEL } });
        const serving = handleMpegTsStream(req, res);

        entry.hls.signalInitSegmentReady();
        await serving;
        triggerReqEvent("close");

        assert.equal(entry.mpegTsClientCount, 0, "precondition: the last client's close counted it out");

        clock.stepWall(stepMs);
        clock.advance(lastSweepShortOf(CONFIG.hls.idleTimeout));
        cleanupIdleStreams();

        assert.notEqual(getStream(entry.id), undefined, "the last sweep short of the idle timeout keeps the stream");

        clock.advance(CONFIG.hls.idleTimeout - lastSweepShortOf(CONFIG.hls.idleTimeout));
        cleanupIdleStreams();

        assert.equal(getStream(entry.id), undefined, "and the sweep at it reaps the stream");
      });
  }

  test("a client arriving on a stream still setting up stamps its access, and at the init wait's bound hears that the stream is starting", async (t) => {

    // A stamp no clock reading can equal, so the arrival's stamp reads apart from one left as it was. The init wait's bound runs on the runner's mock timers.
    const SENTINEL = 1;

    t.mock.timers.enable({ apis: ["setTimeout"] });
    entry.info.lastPlaylistRequest = SENTINEL;

    const { req, res, send, setHeader, status } = makeReqRes({ ip: "192.168.1.64", params: { name: CHANNEL } });
    const serving = handleMpegTsStream(req, res);

    assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "the arrival stamps the stream's access while it waits, so a walk reads a client waiting on it");
    assert.equal(entry.mpegTsClientCount, 0, "though the client is not counted while it waits");

    t.mock.timers.tick(CONFIG.streaming.navigationTimeout);
    await serving;

    assert.equal(status.mock.calls[0]?.arguments[0], 503, "the wait's bound answers that the stream is still starting");
    assert.equal(send.mock.calls[0]?.arguments[0], "Stream is starting. Please retry.");
    assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "Retry-After") && (call.arguments[1] === "5")), "with this route's own retry interval");
  });
});
