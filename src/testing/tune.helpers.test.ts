/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tune.helpers.test.ts: Tests for the tune suites' doubles. makeAfterSetupDeps answers no viable manifest, rejects every replacement's establishment, releases
 * nothing and carries the clock it is handed. makePlayedSetupResult answers a played attempt's result over a real capture session: the sources list setup
 * composes, the page that closes and the monitor that answers metrics a stream's termination reads, the unwinding that releases the session and the stream's
 * registrations whenever it runs, the counter a row reads the setup's release through, the capture stream a row hands it, and the clock its capture's sound
 * arrives on.
 */

import { LOG, getAbortController, registerAbortController } from "../utils/index.ts";
import { describe, test } from "node:test";
import { getStream, makePendingCaptureIdentity, registerStream } from "../streaming/registry.ts";
import { makeAfterSetupDeps, makePlayedSetupResult } from "./tune.helpers.ts";
import type { InitializeStreamDeps } from "../streaming/setup/streamDeps.ts";
import type { StreamSetupOptions } from "../streaming/setup/setup.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { capturingLog } from "./loggers.helpers.ts";
import { createRecoveryMetrics } from "../streaming/recovery/recovery.ts";
import { makeCaptureStreamDouble } from "./capture.helpers.ts";
import { makeRegistryEntry } from "../streaming/registry.helpers.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "../streaming/lifecycle.ts";

/**
 * Builds what an attempt's setup is handed, as the walk hands it, with the fields the result reads.
 * @param overrides - The fields a row sets.
 * @returns The setup options.
 */
function optionsOf(overrides: Partial<StreamSetupOptions> = {}): StreamSetupOptions {

  return { channelName: "abc", numericStreamId: 9801, probeIdentity: null, sourceKey: "abc",
    streamId: "abc-tune-helpers", url: "https://www.abc.test/live", ...overrides } as unknown as StreamSetupOptions;
}

describe("makeAfterSetupDeps", () => {

  test("finds no manifest viable, rejects every establishment, releases nothing and carries the clock it is handed", async () => {

    const clock = new TestClock(1700000000000);
    const deps = makeAfterSetupDeps(clock);
    const replacement = deps.tabReplacement;

    // A page that records every member read of it, so a release that touched the page would show.
    const touched: PropertyKey[] = [];
    const page = new Proxy({}, { get: (_target, key): undefined => {

      touched.push(key);

      return undefined;
    } });

    assert.equal(await deps.attemptNativeStreaming({} as Parameters<InitializeStreamDeps["attemptNativeStreaming"]>[0]), null, "the coordinator answers null");
    await assert.rejects(replacement.createPageWithCapture(...([] as unknown as Parameters<typeof replacement.createPageWithCapture>)),
      { message: "The after-setup double establishes no replacement." }, "the establishment rejects");

    replacement.unregisterManagedPage(...([page] as unknown as Parameters<typeof replacement.unregisterManagedPage>));

    assert.deepEqual(touched, [], "the page release does nothing with the page it is handed");
    assert.equal(replacement.clock, clock, "and the replacement arms on the clock handed");
  });
});

describe("makePlayedSetupResult", () => {

  test("its unwinding disposes the session and unregisters the stream's controller and entry, and a repeat changes nothing", () => {

    const entry = makeRegistryEntry();

    registerStream(entry);
    registerAbortController(entry.streamIdStr, new AbortController());

    const { result, unwind } = makePlayedSetupResult(optionsOf({ numericStreamId: entry.id, streamId: entry.streamIdStr }));

    assert.equal(result.captureSession.disposed, false, "precondition: the session is live until the unwinding");

    unwind();

    assert.equal(result.captureSession.disposed, true, "the session is disposed");
    assert.equal(getAbortController(entry.streamIdStr), undefined, "the stream's controller is unregistered");
    assert.equal(getStream(entry.id), undefined, "and so is its registry entry");
    assert.doesNotThrow(unwind, "a repeat finds nothing left to release");
    assert.equal(result.captureSession.disposed, true, "and leaves the session disposed");
  });

  test("its counter counts each call of the result's cleanup, and a result handed none cleans up with nothing to count", async () => {

    const cleanups = { count: 0 };
    const counted = makePlayedSetupResult(optionsOf(), { cleanups });
    const uncounted = makePlayedSetupResult(optionsOf());

    await counted.result.cleanup();
    await counted.result.cleanup();
    await uncounted.result.cleanup();

    assert.equal(cleanups.count, 2, "each cleanup call counts once, and the uncounted result's counts nowhere");

    counted.unwind();
    uncounted.unwind();
  });

  test("its page reads closed once it is closed, and its monitor answers fresh recovery metrics beside its dispose", async () => {

    const { result, unwind } = makePlayedSetupResult(optionsOf());

    assert.equal(result.page.isClosed(), false, "the page reads open until it is closed");

    await result.page.close();

    assert.equal(result.page.isClosed(), true, "and closed once it is");
    assert.deepEqual(result.monitor.getMetrics(), createRecoveryMetrics(), "the monitor answers fresh recovery metrics");
    assert.doesNotThrow(() => {

      result.monitor.dispose();
      result.monitor[Symbol.dispose]();
    }, "and disposes with nothing to stop");

    unwind();
  });

  test("a stream it played ends through terminateStream, which closes its page and writes one summary", (t) => {

    // The entry holds what the walk fills a pending entry with once the attempt plays: the result's session, monitor and page.
    const { result, unwind } = makePlayedSetupResult(optionsOf({ numericStreamId: 9802, streamId: "abc-tune-helpers-ended" }));
    const entry = makeRegistryEntry({ id: 9802, identity: { ...makePendingCaptureIdentity(), captureSession: result.captureSession }, monitor: result.monitor,
      page: result.page, streamIdStr: "abc-tune-helpers-ended" });
    const log = capturingLog();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
    registerStream(entry);
    terminateStream(entry.id, "abc", "test");

    const summaries = log.lines().filter(({ level }) => level === "info").map(({ message }) => message);

    assert.equal(getStream(entry.id), undefined, "the stream ends");
    assert.equal(result.page.isClosed(), true, "closing the page the result answered with");
    assert.equal(summaries.length, 1, "with one termination summary");
    assert.match(summaries[0] ?? "", /^Stream ended after .+ \(test\)\.$/, "naming the reason, its monitor's metrics read");

    unwind();
  });

  test("its session wraps the capture stream it is handed", () => {

    const stream = makeCaptureStreamDouble();
    const { result, unwind } = makePlayedSetupResult(optionsOf(), { stream });

    assert.equal(result.captureSession.encoder, stream.encoder, "the session reads the encoder the handed stream carries");

    unwind();

    assert.equal(stream.destroyed, true, "and disposing the session ends the handed stream");
  });

  test("its capture's sound arrives at every read on the clock it is handed, and on the system clock when it is handed none", () => {

    const clock = new TestClock(1700000000000);
    const handed = makePlayedSetupResult(optionsOf(), { clock });

    assert.deepEqual(handed.result.captureSession.lastSampleArrivals(), { audio: clock.monotonic(), video: null },
      "the sound's last frame reads the handed clock's monotonic reading");

    clock.advance(5000);

    assert.deepEqual(handed.result.captureSession.lastSampleArrivals(), { audio: clock.monotonic(), video: null }, "at every read, with no picture frame read");

    const before = systemClock.monotonic();
    const unhanded = makePlayedSetupResult(optionsOf());
    const { audio } = unhanded.result.captureSession.lastSampleArrivals();

    assert.ok((audio !== null) && (audio >= before) && (audio <= systemClock.monotonic()), "and a result handed no clock reads the system clock");

    handed.unwind();
    unhanded.unwind();
  });
});
