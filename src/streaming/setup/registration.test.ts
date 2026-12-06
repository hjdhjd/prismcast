/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registration.test.ts: Tests for a stream's registration in registration.ts: the pending entry createPendingEntry builds, with its codec string, its starts and its
 * bitrate mode; the answer handleSetupFailure gives a failure that follows the stream's own termination and a tune the browser refused; and the registration of a pending
 * stream, where the entry decides the stream's capture surface and codec once and the preroll variant the stream serves is chosen from them afterward. The registration's
 * contracts exercised:
 *
 *   1. The entry's surface is the capture-surface decision over the stream's settings, its channel and the domain the channel resolves to: fitted to a learned
 *      size beneath the preset, the preset with nothing learned, forced at the preset under the capture-at-preset setting, and the preset for an ad-hoc stream,
 *      which has no channel. The entry's codec is the codec decision.
 *
 *   2. The preroll variant stamped on the stream's HLS state is the one at the entry's surface in the entry's codec when that variant is ready, and otherwise the
 *      nearest ready one, with no encode asked for by the registration. A request joining a pretuned stream while its tune runs arms the placeholder the stream
 *      registered without, from that request's host and seeded at once, and a request joining once its setup has returned arms nothing.
 *
 * registerPendingStream is synchronous and touches no browser, so its block's rows drive it directly with a stubbed request, on a health store established on a
 * test clock and a variant cache readied through the synthetic encoder. The variant cache lives for the process and has no reset, so every variant is readied
 * once, before that block's first row, and each of its rows reads it. Its ad-hoc row drives createPendingEntry, because no exported registration path reaches an
 * entry with no channel without a browser. Each of its rows unwinds what its registration armed and registered: the preroll timer, the stream's termination
 * controller, the registry entry and the channel's stream mapping.
 */

import { BrowserCaptureImpairedError, BrowserUnavailableError } from "../../browser/chrome/browserSupervisor.ts";
import { CHANNEL_KEY, DELIVERED, sourceDomain } from "../sources/results.helpers.ts";
import { LOG, unregisterAbortController } from "../../utils/index.ts";
import { StreamSetupError, classifyTuneFailure } from "./setupFailure.ts";
import { afterEach, before, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getChannelSources, getSourceDomain, setChannelSources } from "../../config/services/services.ts";
import { cancelPrerollTimer, createHLSState, getNextStreamId, getStream, registerStream, unregisterStream } from "../registry.ts";
import { capturingLog, flushMicrotasks } from "../../testing.helpers.ts";
import { createPendingEntry, handleSetupFailure, registerPendingStream } from "./registration.ts";
import { ensureChannelStream, handleHLSPlaylist, validateChannel } from "../requests/hls.ts";
import { ensurePrerollVariant, prerollKeyFor } from "../packaging/preroll.ts";
import { getCaptureCodecString, resolveVideoBitrateMode } from "../codec.ts";
import { getHealthSnapshot, subscribeToHealth } from "../../config/services/health/health.ts";
import { getLearnedSize, recordDeliveredSize } from "../../config/services/health/sourceHealth.ts";
import { makeGatedPrerollEncoder, makeSyntheticFmp4, makeSyntheticPrerollEncoder } from "../packaging/preroll.helpers.ts";
import { makeRegistryEntry, makeSourceAttempt } from "../registry.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureCodec } from "../codec.ts";
import { PREDEFINED_CHANNELS } from "../../config/channels/catalog.ts";
import type { Page } from "puppeteer-core";
import type { PixelSize } from "../../types/index.ts";
import type { PrerollVariantKey } from "../packaging/preroll.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { clearClients } from "../clients.ts";
import { deleteChannelStreamId } from "../lifecycle.ts";
import { getPresetViewport } from "../../config/settings/presets.ts";
import { initializeDataDir } from "../../config/paths.ts";
import { loadHealthState } from "../../config/services/health/healthFile.ts";
import { makeGpuCapabilities } from "../../browser/chrome/gpuCapabilities.helpers.ts";
import { makeReqRes } from "../../routes/http/express.helpers.ts";
import os from "node:os";
import path from "node:path";
import { resetSourceDemotion } from "../../config/services/demotion.ts";
import { setGpuCapabilities } from "../../browser/chrome/gpuCapabilities.ts";
import { snapshotStreamSettings } from "../../config/settings/streamSettings.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";
import { useStreamsOnClock } from "../streamClock.helpers.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("createPendingEntry: the codec string", () => {

  test("computes the codec string once at registration, at the level the stream's surface, frame rate and bitrate derive for its codec", () => {

    // The entry carries the string beside the codec and the surface, so every capture the stream establishes reads the one string rather than deriving its own.
    const entry = createPendingEntry({ channelName: "pending-codec-test", hls: createHLSState(), numericStreamId: getNextStreamId(), streamIdStr: "pending-codec",
      url: "https://adhoc.example/live" });

    try {

      assert.equal(entry.codecString, getCaptureCodecString(entry.codec, { bitrate: entry.settings.videoBitsPerSecond, frameRate: entry.settings.frameRate,
        height: entry.surface.height, width: entry.surface.width }), "the string is the codec's profile at the level the entry's capture derives");
    } finally {

      unregisterStream(entry.id);
      deleteChannelStreamId(entry.info.storeKey);
    }
  });
});

describe("createPendingEntry: the stream's starts", () => {

  test("reads the entry's wall-clock start and its monotonic start each from the clock it is handed", () => {

    // A clock whose wall time stepped back an hour after it started. The double holds its wall and monotonic readings decades apart and the step moves the wall
    // one alone, so they differ and a start read from the wrong one shows.
    const clock = new TestClock(1700000000000);

    clock.stepWall(-3600000);

    const entry = createPendingEntry({ channelName: "pending-starts-test", clock, hls: createHLSState(), numericStreamId: getNextStreamId(),
      streamIdStr: "pending-starts", url: "https://adhoc.example/live" });

    try {

      assert.notEqual(clock.monotonic(), clock.now(), "precondition: the clock's readings differ");
      assert.equal(entry.startTime, clock.now(), "the wall-clock start is the clock's now()");
      assert.equal(entry.startMonotonic, clock.monotonic(), "and the monotonic start its monotonic()");
      assert.equal(entry.info.lastPlaylistRequest, entry.startMonotonic, "and the access stamp the monotonic start, the reading the idle sweep counts from");
    } finally {

      unregisterStream(entry.id);
      deleteChannelStreamId(entry.info.storeKey);
    }
  });

  test("registerPendingStream stamps the entry's two starts and its access stamp from the stream clock", () => {

    // The stream clock stepped back an hour after it started, so its readings differ, and a start or a stamp read from the system clock would differ from both.
    const clock = new TestClock(1700000000000);
    const restore = useStreamsOnClock(clock);

    try {

      clock.stepWall(-3600000);

      const validation = validateChannel("abc");

      assert.ok(validation.valid, "precondition: the channel validates");

      const entry = registerPendingStream({ channelName: "abc", clientAddress: null, req: makeReqRes({ headers: { host: "registration.test" } }).req,
        sources: validation.sources });

      try {

        assert.equal(entry.startTime, clock.now(), "the wall-clock start is the stream clock's now()");
        assert.equal(entry.startMonotonic, clock.monotonic(), "the monotonic start its monotonic()");
        assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "and the access stamp the same monotonic reading");
      } finally {

        unregisterStream(entry.id);
        deleteChannelStreamId(entry.info.storeKey);
      }
    } finally {

      restore();
    }
  });
});

describe("createPendingEntry: the bitrate mode", () => {

  test("decides the bitrate mode once at registration, the resolver's answer for the stream's saved mode and codec", () => {

    // A saved constant mode is the case the decision changes on a machine that cannot hold it, so the running configuration asks for constant while the entry
    // registers, and the entry carries whatever this machine's answer is beside the codec it was decided for.
    const original = CONFIG.streaming.videoBitrateMode;

    CONFIG.streaming.videoBitrateMode = "constant";

    const entry = createPendingEntry({ channelName: "pending-mode-test", hls: createHLSState(), numericStreamId: getNextStreamId(), streamIdStr: "pending-mode",
      url: "https://adhoc.example/live" });

    try {

      assert.equal(entry.settings.videoBitrateMode, "constant", "precondition: the stream's saved mode is constant");
      assert.equal(entry.bitrateMode, resolveVideoBitrateMode("constant", entry.codec), "the entry carries the resolver's answer for its saved mode and codec");
    } finally {

      CONFIG.streaming.videoBitrateMode = original;
      unregisterStream(entry.id);
      deleteChannelStreamId(entry.info.storeKey);
    }
  });
});

describe("handleSetupFailure: a failure that follows the stream's own termination", () => {

  test("a failure on an unregistered stream records no result, terminates nothing, and is noted at debug", async (t) => {

    /* A stream terminated mid-setup is gone from the registry by the time its setup's failure arrives, the termination's abort having ended the setup's waits.
     * That failure is the termination's consequence, so it records no result against a tune that never got to finish and logs no second termination. The row
     * reads the health store's own events for a result; the store is loaded on a test clock in a scratch data directory, so even a result could write nothing.
     */
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hls-health-"));

    initializeDataDir(tempDir);
    await loadHealthState(null, new TestClock());

    const marks: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { marks.push(event.channelKey); });
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const error = t.mock.method(LOG, "error", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const log = capturingLog();
    const streamId = getNextStreamId();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    try {

      handleSetupFailure(streamId, "terminated-setup-channel",
        new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new DOMException("This operation was aborted", "AbortError") }));

      const endedLines = debug.mock.calls.filter((call) => (call.arguments[0] === "streaming:setup") &&
        String(call.arguments[1]).startsWith("Stream setup for %s ended with the stream's termination"));

      assert.equal(marks.length, 0, "no result was recorded");
      assert.equal(log.lines().filter(({ level }) => level === "info").length, 0, "no termination was logged");
      assert.equal(warn.mock.calls.length + error.mock.calls.length, 0, "and the failure was not logged as a setup failure");
      assert.equal(endedLines.length, 1, "it was noted once, at debug");
    } finally {

      unsubscribe();
      await rm(tempDir, { force: true, recursive: true });
    }
  });
});

describe("handleSetupFailure: a tune the browser refused", () => {

  /**
   * Runs one setup failure for a predefined channel on a registered pending entry whose one attempt tried the channel's Hulu source and settled as the walk
   * reads the failure, over a health store loaded on a test clock in a scratch data directory, and reads what the failure did: the status it recorded on the
   * entry, whether it terminated the entry, the channels the health store's own events named, the results the store holds, and the lines it logged at debug
   * and at warn.
   * @param t - The test context whose mock registry restores the log methods at row end.
   * @param failure - The setup failure the row hands over.
   * @returns What the failure did.
   */
  async function runFailure(t: TestContext, failure: StreamSetupError): Promise<{ debugLines: unknown[][]; marks: string[]; recorded: boolean;
    results: string[]; terminated: boolean; warnings: number; }> {

    const tempDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hls-refusal-"));

    initializeDataDir(tempDir);
    await loadHealthState(null, new TestClock());

    const marks: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { marks.push(event.channelKey); });
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const entry = makeRegistryEntry({ channelName: "refused-tune-channel",
      sourceAttempts: [makeSourceAttempt({ key: "refused-tune-channel-hulu", outcome: classifyTuneFailure(failure), settledAt: 0 })] });

    t.mock.method(LOG, "withStreamId", capturingLog().logger.withStreamId);
    registerStream(entry);

    try {

      handleSetupFailure(entry.id, "refused-tune-channel", failure);

      return {

        debugLines: debug.mock.calls.filter((call) => call.arguments[0] === "streaming:setup").map((call) => call.arguments),
        marks,
        recorded: entry.hls.setupFailure !== null,
        results: Object.keys(getHealthSnapshot().sources),
        terminated: getStream(entry.id) === undefined,
        warnings: warn.mock.callCount()
      };
    } finally {

      unregisterStream(entry.id);
      unsubscribe();
      await rm(tempDir, { force: true, recursive: true });
    }
  }

  test("a refusal by a browser marked unable to start captures records no result and is noted at debug, its status and termination standing", async (t) => {

    // The attempt's own settle wrote its result, and the mark's alarm already told the operator once, so a refusal that recurs on every client retry records
    // nothing more and warns about nothing. What the client reads, and the entry's end, stand as for every failure.
    const outcome = await runFailure(t, new StreamSetupError("Chrome temporarily unavailable.", 503, "Please retry shortly.",
      { cause: new BrowserCaptureImpairedError({ reason: "Could not start video source", since: 0 }) }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "no result was recorded");
    assert.equal(outcome.warnings, 0, "no warning was logged");
    assert.equal(outcome.debugLines.length, 1, "the refusal was noted once, at debug");
    assert.equal(outcome.debugLines[0]?.[1], "The browser refused the tune for %s: %s.", "in the refusal's own line");
  });

  test("a refusal by a browser that is unavailable reads the same", async (t) => {

    const outcome = await runFailure(t, new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly.",
      { cause: new BrowserUnavailableError(0) }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "no result was recorded");
    assert.equal(outcome.warnings, 0, "no warning was logged");
    assert.equal(outcome.debugLines.length, 1, "the refusal was noted once, at debug");
  });

  test("a service's stream limit records no result at the walk's end, its status, termination and one warning standing", async (t) => {

    // The attempt's own settle wrote its excused result, so the walk's end records nothing more, and its one line is the warning that reports the tune's failure.
    const outcome = await runFailure(t, new StreamSetupError("Tune failed: Stub TV is at its stream limit.", 503, "Stub TV is at its stream limit. Try again " +
      "once a stream on it ends.", { cause: new StreamLimitError("Stub TV") }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "no result was recorded");
    assert.equal(outcome.warnings, 1, "the failure was warned about once");
    assert.equal(outcome.debugLines.length, 0, "with no refusal line");
  });

  test("a setup failure with no refusal behind it warns and records no result of its own, its attempt having written one as it settled", async (t) => {

    const outcome = await runFailure(t, new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new Error("navigation refused") }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "the walk's end records nothing, each attempt writing its own result as it settles");
    assert.deepEqual(outcome.results, [], "so the store holds no result the attempts did not write");
    assert.equal(outcome.warnings, 1, "and the failure was warned about once");
    assert.equal(outcome.debugLines.length, 0, "with no refusal line");
  });
});

// The host the stubbed request names, and the host a request joining a pretuned stream names.
const HOST = "example.test:5589";
const JOINING_HOST = "recorder.example.test:5589";

// The fragment durations every readied variant answers with.
const FRAGMENT_DURATIONS = [ 2, 2, 1.5, 2, 2, 2 ];

/**
 * Returns the configured preset's surface, which the rows that expect the preset read as their expectation.
 * @returns The preset's width and height.
 */
function presetSurface(): PixelSize {

  return getPresetViewport(CONFIG);
}

/**
 * Registers a pending stream for the channel through the stubbed request, on the sources validation read, as the playlist handler registers it.
 * @returns The registered entry.
 */
function register(): StreamRegistryEntry {

  const validation = validateChannel(CHANNEL_KEY);

  assert.ok(validation.valid, "precondition: the channel validates");

  return registerPendingStream({ channelName: CHANNEL_KEY, clientAddress: null, req: makeReqRes({ headers: { host: HOST } }).req,
    sources: validation.sources });
}

/**
 * Registers a pretuned stream for the channel, as initializeStream registers one ahead of a recording: with no preroll armed and no page, its setup still running.
 * @returns The registered entry.
 */
function registerPretuned(): StreamRegistryEntry {

  const validation = validateChannel(CHANNEL_KEY);

  assert.ok(validation.valid, "precondition: the channel validates");

  return createPendingEntry({ channelName: CHANNEL_KEY, clientAddress: null, hls: createHLSState(),
    numericStreamId: getNextStreamId(), preTuned: true, sources: validation.sources, streamIdStr: "registration-pretune" });
}

/**
 * Returns the key of a codec's variant at a surface under the running configuration's settings, the settings a pending entry registers with, so the cadence and
 * the level are the ones the registration's own key carries.
 * @param surface - The surface the variant is encoded at.
 * @param codec - The capture codec.
 * @returns The variant's key.
 */
function keyAt(surface: PixelSize, codec: CaptureCodec): PrerollVariantKey {

  return prerollKeyFor({ codec, settings: snapshotStreamSettings(CONFIG), surface });
}

/**
 * Releases what a registration armed and registered: the preroll timer, the registry entry, and the channel's stream mapping.
 * @param entry - The registered entry.
 */
function unwind(entry: StreamRegistryEntry): void {

  cancelPrerollTimer(entry.hls);
  unregisterAbortController(entry.streamIdStr);
  unregisterStream(entry.id);
  deleteChannelStreamId(entry.info.storeKey);
}

describe("registerPendingStream: the entry decides the surface and codec, and the preroll variant is chosen from them", () => {

  let disposeHealth: () => Promise<void>;
  let originalAtPreset: boolean;
  let originalCodecs: string[];

  before(async () => {

    // HEVC encodes in hardware on this process's GPU, so the allowlist alone decides between the baseline and HEVC row by row. The capabilities take no reset, and
    // node:test runs each file in a fresh process, so no other suite sees them.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    // The variants every row reads: the baseline at the preset's surface and at the delivered size, and HEVC at the delivered size.
    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });

    for(const key of [ keyAt(presetSurface(), "h264"), keyAt(DELIVERED, "h264"), keyAt(DELIVERED, "hevc") ]) {

      // Sequential by definition: each variant is readied before the rows read the cache.
      // eslint-disable-next-line no-await-in-loop
      assert.equal(await ensurePrerollVariant(key, encoder), true, "precondition: the variant is ready");
    }
  });

  beforeEach(async () => {

    disposeHealth = await useHealthStoreOnClock(new TestClock());
    originalAtPreset = CONFIG.streaming.captureAtPreset;
    originalCodecs = CONFIG.streaming.captureCodecs;
    CONFIG.streaming.captureCodecs = ["h264"];
  });

  afterEach(async () => {

    CONFIG.streaming.captureAtPreset = originalAtPreset;
    CONFIG.streaming.captureCodecs = originalCodecs;
    await disposeHealth();
  });

  test("a channel whose first source has a learned size registers at the fitted surface and serves the variant at that surface", () => {

    recordDeliveredSize(CHANNEL_KEY, sourceDomain(), DELIVERED);

    const entry = register();

    try {

      const expected = keyAt(DELIVERED, "h264");
      const presetKey = keyAt(presetSurface(), "h264");

      assert.deepEqual(entry.surface, { ...DELIVERED, reason: "fitted" }, "the entry carries the surface fitted to the learned size");
      assert.equal(entry.codec, "h264", "and the codec the allowlist decides");
      assert.notDeepEqual(presetKey, expected, "precondition: the preset's variant is a ready key other than the entry's");
      assert.deepEqual(entry.hls.prerollVariant, expected, "the stream serves the variant at the entry's surface in the entry's codec");
      assert.equal(entry.hls.prerollBaseUrl, "http://" + HOST, "the preroll URLs are built on the request's host");
      assert.equal(entry.hls.prerollSegmentCount, 0, "no boundary is set until live content's first segment is ready");
      assert.ok(entry.hls.prerollTimer, "and the deferred preroll timer is armed");
    } finally {

      unwind(entry);
    }
  });

  test("the entry's codec is the codec decision, and the variant is chosen in it", () => {

    CONFIG.streaming.captureCodecs = [ "h264", "hevc" ];
    recordDeliveredSize(CHANNEL_KEY, sourceDomain(), DELIVERED);

    const entry = register();

    try {

      assert.equal(entry.codec, "hevc", "an allowlist holding HEVC on a GPU that encodes it decides HEVC");
      assert.deepEqual(entry.hls.prerollVariant, keyAt(DELIVERED, "hevc"), "and the stream serves the HEVC variant at its surface");
    } finally {

      unwind(entry);
    }
  });

  test("a channel whose first source is a service variant registers at the size that variant learned, and its own entry's record stands", () => {

    /* abc's Hulu variant is on hulu.com and its own entry on abc.com, and the selection names the variant first, so the registration fits the surface to the
     * variant's record. The own entry's record on abc.com is another source's and stands, where a registration that read the channel's key under the selected
     * source's domain would delete it and capture at the preset.
     */
    const originalSelections = getChannelSources();
    const ownRecord: PixelSize = { height: 540, width: 960 };

    // A selection ranks only a source its group lists, so the catalog's groups stand behind this row.
    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      setChannelSources({ abc: { first: ["abc-hulu"] } });
      recordDeliveredSize("abc-hulu", sourceDomain("abc-hulu"), DELIVERED);
      recordDeliveredSize(CHANNEL_KEY, sourceDomain(), ownRecord);

      const entry = register();

      try {

        assert.deepEqual(entry.surface, { ...DELIVERED, reason: "fitted" }, "the entry carries the surface fitted to the variant's learned size");
        assert.deepEqual(getLearnedSize(CHANNEL_KEY, sourceDomain()), ownRecord, "and the channel's own entry keeps its record");
      } finally {

        unwind(entry);
      }
    } finally {

      setChannelSources(originalSelections);
      buildServiceGroups({});
    }
  });

  test("a channel whose first source has nothing learned registers at the preset and serves the preset's variant", () => {

    const entry = register();

    try {

      assert.deepEqual(entry.surface, { ...presetSurface(), reason: "preset" }, "the entry carries the preset's surface");
      assert.deepEqual(entry.hls.prerollVariant, keyAt(presetSurface(), "h264"), "and serves the preset's variant");
    } finally {

      unwind(entry);
    }
  });

  test("the capture-at-preset setting holds a channel whose first source has a learned size at the preset, forced", () => {

    CONFIG.streaming.captureAtPreset = true;
    recordDeliveredSize(CHANNEL_KEY, sourceDomain(), DELIVERED);

    const entry = register();

    try {

      assert.deepEqual(entry.surface, { ...presetSurface(), reason: "forced" }, "the entry carries the preset's surface, forced by the setting");
      assert.deepEqual(entry.hls.prerollVariant, keyAt(presetSurface(), "h264"), "and serves the preset's variant");
    } finally {

      unwind(entry);
    }
  });

  test("a stream whose exact variant is not ready serves the nearest ready one and asks the scheduler for nothing", async () => {

    /* 960x540 fits to itself beneath the preset, and no variant at it is ready, so the stream serves the nearest ready baseline variant, the delivered size's.
     * Whether the registration asked for the exact variant is read through the gated encoder: an ask for a variant already queued or encoding joins that ask, so
     * the gated encoder runs the exact variant's encode itself only when no earlier ask for it is in flight. The row asks once the registration is unwound,
     * because the scheduler holds every encode while a capture stream younger than its settle period is registered; an ask the registration had made would
     * still be in flight then, waiting on the scheduler, so the row's own ask would join it and the gated encoder would run nothing.
     */
    const learned: PixelSize = { height: 540, width: 960 };
    const exact = keyAt(learned, "h264");
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));

    recordDeliveredSize(CHANNEL_KEY, sourceDomain(), learned);

    const entry = register();

    try {

      assert.deepEqual(entry.surface, { ...learned, reason: "fitted" }, "precondition: the entry carries the fitted 960x540 surface");
      assert.deepEqual(entry.hls.prerollVariant, keyAt(DELIVERED, "h264"), "the stream serves the nearest ready variant of its codec");
    } finally {

      unwind(entry);
    }

    try {

      const asked = ensurePrerollVariant(exact, encoder);

      await flushMicrotasks();

      assert.deepEqual(encoder.runs.map((run): PrerollVariantKey => run.key), [exact], "the exact variant's encode is this ask's own, so the registration asked none");

      encoder.releaseAll();

      assert.equal(await asked, true, "precondition: the ask completes");
    } finally {

      encoder.releaseAll();
    }
  });

  test("an ad-hoc stream, which has no channel, registers at the preset whatever a size recorded under its key says", () => {

    /* The size is recorded under the domain the capture-surface decision computes for the key, its own URL's, which answers "" for a key no channel holds. The
     * decision reads a record only on the domain it computes and deletes one on any other, so a record under this domain is the one it would fit to if the
     * registration handed it the ad-hoc key as a source, and the row fails when the registration's source guard is dropped.
     */
    const channelName = "play-registration-test";
    const domain = getSourceDomain(channelName);

    recordDeliveredSize(channelName, domain, DELIVERED);

    assert.deepEqual(getLearnedSize(channelName, domain), DELIVERED, "precondition: the size is learned under the domain the key resolves to");

    const entry = createPendingEntry({ channelName, hls: createHLSState(), numericStreamId: getNextStreamId(), streamIdStr: "registration-adhoc",
      url: "https://adhoc.example/live" });

    try {

      assert.deepEqual(entry.surface, { ...presetSurface(), reason: "preset" }, "the entry carries the preset's surface");
    } finally {

      unwind(entry);
    }
  });

  test("a request that joins a pretuned stream still tuning arms its placeholder from that request's host and is served it at once", async () => {

    const entry = registerPretuned();

    try {

      assert.equal(entry.hls.prerollVariant, null, "precondition: a pretuned stream registers with no placeholder");

      const joined = makeReqRes({ headers: { host: JOINING_HOST }, ip: "192.168.1.50", params: { name: CHANNEL_KEY } });

      assert.equal(await ensureChannelStream(CHANNEL_KEY, joined.req, joined.res), entry.id, "the request joins the pretuned stream");
      assert.deepEqual(entry.hls.prerollVariant, keyAt(presetSurface(), "h264"), "the request arms the variant at the entry's surface in its codec");
      assert.equal(entry.hls.prerollBaseUrl, "http://" + JOINING_HOST, "on the joining request's host");
      assert.equal(entry.hls.prerollSegmentCount, 0, "with no boundary set");
      assert.equal(entry.hls.prerollLooping, true, "looping while the tune runs");
      assert.equal(entry.hls.prerollTimer, null, "and seeded at once, with no deferral armed");
      assert.ok(entry.hls.playlist.includes("http://" + JOINING_HOST + "/preroll/"), "the seeded playlist lists the placeholder's segments");

      await handleHLSPlaylist(joined.req, joined.res);

      assert.equal(joined.status.mock.calls.length, 0, "the request is answered with no error status");
      assert.ok(String(joined.send.mock.calls[0]?.arguments[0]).includes("http://" + JOINING_HOST + "/preroll/"), "and served the placeholder at once");
      assert.equal(entry.preTuned, false, "which claims the stream for its client");
    } finally {

      clearClients(entry.id);
      unwind(entry);
    }
  });

  test("a request that joins a pretuned stream whose setup has returned arms nothing", async () => {

    const entry = registerPretuned();

    try {

      // The setup's return fills the entry's page, which is what tells a joining request the tune has returned.
      entry.page = {} as unknown as Page;

      const joined = makeReqRes({ headers: { host: JOINING_HOST }, params: { name: CHANNEL_KEY } });

      assert.equal(await ensureChannelStream(CHANNEL_KEY, joined.req, joined.res), entry.id, "the request joins the pretuned stream");
      assert.equal(entry.hls.prerollVariant, null, "and arms no placeholder");
      assert.equal(entry.hls.prerollLooping, false, "and starts no loop");
      assert.equal(entry.hls.playlist, "", "and seeds no playlist");
    } finally {

      unwind(entry);
    }
  });
});
