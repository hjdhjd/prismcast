/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.registration.test.ts: Tests for the registration of a pending stream in hls.ts: the entry decides the stream's capture surface and codec once, and the
 * preroll variant the stream serves is chosen from them afterward. The contracts exercised:
 *
 *   1. The entry's surface is the capture-surface decision over the stream's settings, its channel and the domain the channel resolves to: fitted to a learned
 *      size beneath the preset, the preset with nothing learned, forced at the preset under the capture-at-preset setting, and the preset for an ad-hoc stream,
 *      which has no channel. The entry's codec is the codec decision.
 *
 *   2. The preroll variant stamped on the stream's HLS state is the one at the entry's surface in the entry's codec when that variant is ready, and otherwise the
 *      nearest ready one, with no encode asked for by the registration. A request joining a pretuned stream while its tune runs arms the placeholder the stream
 *      registered without, from that request's host and seeded at once, and a request joining once its setup has returned arms nothing.
 *
 *   3. The delivered-size recorder a channel stream's monitor reports to records a learned size and raises the newest record on a raised one, each under the
 *      source and the domain it was built with, and asks for the source's fitted variants once per event, after the record is written. A record or a raise
 *      writes the learned line at info only when it moves the source's learned size, naming the learned size it moved to, a learned event that leaves it
 *      standing is noted at debug, and every line names a standard size by its label.
 *
 * registerPendingStream is synchronous and touches no browser, so the rows drive it directly with a stubbed request, on a health store established on a test
 * clock and a variant cache readied through the synthetic encoder. The variant cache lives for the process and has no reset, so every variant is readied once,
 * before the first row, and each row reads it. The ad-hoc row drives createPendingEntry, because no exported registration path reaches an entry with no channel
 * without a browser. Every row unwinds what its registration armed and registered: the preroll timer, the stream's termination controller, the registry entry
 * and the channel's stream mapping.
 * The recorder rows hand the recorder an ask that records its calls, so no encode runs, and reload the health store empty when they end, because a settings
 * save and the boot ask for every learned source's variant.
 */
import { LOG, unregisterAbortController } from "../utils/index.ts";
import type { Nullable, PixelSize } from "../types/index.ts";
import { afterEach, before, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getAuthDomainForChannel, getChannelSources, resolveChannelAuthDomain, setChannelSources } from "../config/services.ts";
import { cancelPrerollTimer, createHLSState, getNextStreamId, unregisterStream } from "./registry.ts";
import { createDeliveredSizeRecorder, createPendingEntry, ensureChannelStream, handleHLSPlaylist, registerPendingStream, validateChannel } from "./hls.ts";
import { ensurePrerollVariant, prerollKeyFor } from "./preroll.ts";
import { getLearnedSize, readSourceDelivery, recordDeliveredSize, recordSourceDelivery } from "../config/health.ts";
import { makeGatedPrerollEncoder, makeSyntheticFmp4, makeSyntheticPrerollEncoder } from "./preroll.helpers.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureCodec } from "./codec.ts";
import type { DeliveredSizeEvent } from "./recovery.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import type { Page } from "puppeteer-core";
import type { PrerollVariantKey } from "./preroll.ts";
import type { SourceRead } from "../config/health.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { clearClients } from "./clients.ts";
import { deleteChannelStreamId } from "./lifecycle.ts";
import { flushMicrotasks } from "../testing.helpers.ts";
import { getPresetViewport } from "../config/presets.ts";
import { makeGpuCapabilities } from "../browser/display.helpers.ts";
import { makeReqRes } from "../routes/express.helpers.ts";
import { resetSourceDemotion } from "../config/demotion.ts";
import { setGpuCapabilities } from "../browser/display.ts";
import { snapshotStreamSettings } from "../config/streamSettings.ts";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

// The predefined channel every channel row registers, the host its stubbed request names, and the host a request joining a pretuned stream names.
const CHANNEL_KEY = "abc";
const HOST = "example.test:5589";
const JOINING_HOST = "recorder.example.test:5589";

// The fragment durations every readied variant answers with.
const FRAGMENT_DURATIONS = [ 2, 2, 1.5, 2, 2, 2 ];

// The size the fitted rows record as delivered: beneath every preset above the smallest, and no preset's own size, so a fitted surface reads apart from a preset.
const DELIVERED: PixelSize = { height: 576, width: 1024 };

/**
 * Returns the configured preset's surface, which the rows that expect the preset read as their expectation.
 * @returns The preset's width and height.
 */
function presetSurface(): PixelSize {

  return getPresetViewport(CONFIG);
}

/**
 * Returns the auth domain a source's own URL names, the domain its learned size is held to.
 * @param sourceKey - The source's key. Defaults to the channel's own entry, the source the rows' tune reaches first while no selection moves it.
 * @returns The domain.
 */
function sourceDomain(sourceKey = CHANNEL_KEY): string {

  const domain = getAuthDomainForChannel(sourceKey);

  assert.ok(domain, "precondition: the source resolves to an auth domain");

  return domain;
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
    const domain = getAuthDomainForChannel(channelName);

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

describe("createDeliveredSizeRecorder: an observation event records under the stream's source and domain and asks for the source's variants", () => {

  // The lines the recorder writes: the learned line at info for an event that moves the source's learned size, and the repeat's line and the raise's under the
  // resolution debug category.
  const LEARNED_LINE = "Learned that this channel delivers %s.";
  const RAISED_LINE = "Raised the size %s delivers to %s.";
  const REPEAT_LINE = "The channel still delivers %s.";
  const RESOLUTION_CATEGORY = "recovery:resolution";

  // A standard size, which every line names by its label, "720p", where DELIVERED has no label and keeps its dimensions.
  const STANDARD: PixelSize = { height: 720, width: 1280 };

  // The asks the recorder made, each with the learned size the store answered for the source at the moment of the ask.
  let asks: { learned: Nullable<PixelSize>; name: string }[];
  let disposeHealth: () => Promise<void>;

  // The channel a recorder's stream tuned its source as, whose binding a capture's frame rate is recorded under.
  const TUNED: SourceRead["channel"] = { url: "https://abc.com/live" };

  /**
   * Builds the recorder under test over an ask that records its calls.
   * @param domain - The domain the recorder files the source's records under.
   * @param sourceKey - The source the recorder files under. Defaults to the channel's own entry.
   * @param frameRate - The frame rate the stream's capture reports, null for a capture that has reported none.
   * @returns The recorder.
   */
  function makeRecorder(domain: string, sourceKey = CHANNEL_KEY, frameRate: Nullable<number> = null): (event: DeliveredSizeEvent) => void {

    return createDeliveredSizeRecorder({

      ask: async (name): Promise<void> => {

        asks.push({ learned: getLearnedSize(name, domain), name });
      },
      channel: TUNED,
      domain,
      readFrameRate: () => frameRate,
      sourceKey
    });
  }

  /**
   * Answers the calls among a mocked logger method's recorded calls whose first argument is the given one, in the order they were logged: an info line's
   * message, or a debug line's category.
   * @param calls - The mock's recorded calls.
   * @param first - The first argument to collect the calls of.
   * @returns Each matching call's arguments.
   */
  function callsOpeningWith(calls: readonly { readonly arguments: readonly unknown[] }[], first: string): unknown[][] {

    return calls.filter((call) => call.arguments[0] === first).map((call) => [...call.arguments]);
  }

  beforeEach(async () => {

    asks = [];
    disposeHealth = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealth();

    // The helper loads the store from a fresh, empty directory, so establishing it once more and disposing of it at once leaves no record behind for a later row.
    await (await useHealthStoreOnClock(new TestClock()))();
  });

  test("a learned event records the size under the stream's domain and asks once, after the record is written", (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    makeRecorder(domain)({ kind: "learned", size: DELIVERED });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), DELIVERED, "the size is learned under the domain");
    assert.deepEqual(asks, [{ learned: DELIVERED, name: CHANNEL_KEY }], "one ask for the source, which found the record already written");

    /* The learned line names a size with no standard label by its dimensions, width first, the form every resolution in the codebase takes, so a size rendered
     * height first fails here.
     */
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "1024x576" ]], "the learned line names the delivered size once");
  });

  test("a learned event on a domain the source holds no record on writes the learned line once, naming a standard size by its label", (t) => {

    // The source's record is on another domain, the service its URL named before, so the stream's domain holds no learned size and the size learned there moves
    // it.
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    recordDeliveredSize(CHANNEL_KEY, "elsewhere.test", STANDARD);

    makeRecorder(domain)({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the size is learned under the stream's domain");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "720p" ]], "the learned line names 1280x720 by its label, once");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [], "and no repeat is noted at debug");
  });

  test("a learned event below the source's learned size is noted at debug rather than info, alternating or repeating, and is still recorded and asks", (t) => {

    /* The learned size is the larger record, so a stream that delivers the standard size alternates below it and the next one repeats it, and neither moves the
     * size the capture surface reads. Each is recorded all the same, because every healthy stream adds to the history, and each asks once.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();
    const largest: PixelSize = { height: 1080, width: 1920 };
    const recorder = makeRecorder(domain);
    const repeat = [ RESOLUTION_CATEGORY, REPEAT_LINE, "720p" ];

    recordDeliveredSize(CHANNEL_KEY, domain, largest);

    recorder({ kind: "learned", size: STANDARD });
    recorder({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), largest, "the learned size stands at the larger record");
    assert.deepEqual(asks, [ { learned: largest, name: CHANNEL_KEY }, { learned: largest, name: CHANNEL_KEY } ], "and each event asked once");
    assert.equal(info.mock.calls.length, 0, "nothing is written at info");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [ repeat, repeat ], "each is noted once at debug, by its label");
  });

  test("a learned event whose record drops the largest from a full history writes the learned line naming the size left, though it repeats the newest", (t) => {

    /* The history is full with the oldest record the largest, so the repeat's own record pushes that one out and leaves the repeated size the learned one, which
     * the capture surface then reads: a repeat that went unrecorded would leave the oldest standing, and a line that followed the newest record would stay at
     * debug.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    for(const size of [ { height: 1080, width: 1920 }, { height: 360, width: 640 }, STANDARD ]) {

      recordDeliveredSize(CHANNEL_KEY, domain, size);
    }

    makeRecorder(domain)({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the repeat is recorded, so the oldest, largest record fell out");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "720p" ]], "the learned line names the learned size by its label, once");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [], "and no repeat is noted at debug");
  });

  test("a learned event above the source's learned size writes the learned line naming it", (t) => {

    // The newest record is the learned size, and the standard size covers more pixels, so the learn's own record moves the learned size to it.
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    recordDeliveredSize(CHANNEL_KEY, domain, DELIVERED);

    makeRecorder(domain)({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the size is recorded as the learned size");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "720p" ]], "the learned line names the new size by its label, once");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [], "and no repeat is noted at debug");
  });

  test("a learned event opens a record of its own, so the oldest of a full history falls out", () => {

    /* A learned size is a new stream's record, appended beside the source's recent ones, so with the history full the oldest - here the largest - is dropped
     * and the source's learned size becomes the largest of what remains. A learn that lifted the newest record instead would keep the oldest standing.
     */
    const domain = sourceDomain();

    for(const size of [ { height: 1080, width: 1920 }, { height: 360, width: 640 }, { height: 480, width: 854 } ]) {

      recordDeliveredSize(CHANNEL_KEY, domain, size);
    }

    makeRecorder(domain)({ kind: "learned", size: DELIVERED });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), DELIVERED, "the oldest record fell out, leaving the learned size the largest");
    assert.equal(asks.length, 1, "and one ask followed");
  });

  test("a raised event lifts the newest record rather than opening another, asks once, and writes no learned line while the learned size stands", (t) => {

    /* A full history with the oldest record the largest: a raise lifts the newest in place and keeps every record, so the largest still stands, where a new record would
     * push the oldest out of the store's history and leave the raised size as the largest. The learned size stands, so the raise writes its debug line alone.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();
    const largest: PixelSize = { height: 1080, width: 1920 };

    for(const size of [ largest, { height: 360, width: 640 }, { height: 480, width: 854 } ]) {

      recordDeliveredSize(CHANNEL_KEY, domain, size);
    }

    makeRecorder(domain)({ kind: "raised", size: { height: 540, width: 960 } });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), largest, "the oldest, largest record still stands");
    assert.deepEqual(asks, [{ learned: largest, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.equal(info.mock.calls.length, 0, "with nothing written at info");
  });

  test("a raised event past the source's learned size writes its debug line and then the learned line, each naming a standard size by its label", (t) => {

    // The debug and info loggers write into one sequence, so the row reads the order the recorder wrote its lines in as well as their words.
    const lines: unknown[][] = [];

    t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push([ "debug", ...args ]); });
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push([ "info", ...args ]); });

    const domain = sourceDomain();

    recordDeliveredSize(CHANNEL_KEY, domain, DELIVERED);

    makeRecorder(domain)({ kind: "raised", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the raise lifted the record to the size");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(lines, [ [ "debug", RESOLUTION_CATEGORY, RAISED_LINE, CHANNEL_KEY, "720p" ], [ "info", LEARNED_LINE, "720p" ] ],
      "the raised line, then the learned line, each naming 1280x720 by its label, once");
  });

  test("a recorder files under the source and domain it was built with, whatever the selection reads when the event arrives, leaving other sources' records", () => {

    /* abc's Hulu variant is on hulu.com, so a recorder built for a stream tuning that variant files under the variant and hulu.com. The selection then moves
     * back to abc's own entry before the event arrives, and the record still lands under the variant, the source the stream was delivered from, while the
     * record abc's own entry holds on its own domain stands beside it.
     */
    const originalSelections = getChannelSources();

    // A selection ranks only a source its group lists, so the catalog's groups stand behind this row.
    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      setChannelSources({ abc: { first: ["abc-hulu"] } });

      const domain = resolveChannelAuthDomain(CHANNEL_KEY);

      assert.equal(domain, "hulu.com", "precondition: the selection resolves the channel to the Hulu variant's domain");

      recordDeliveredSize(CHANNEL_KEY, sourceDomain(), STANDARD);

      const recorder = makeRecorder(domain, "abc-hulu");

      setChannelSources(originalSelections);

      assert.notEqual(resolveChannelAuthDomain(CHANNEL_KEY), domain, "precondition: with the selection moved back, the channel resolves to another domain");

      recorder({ kind: "learned", size: DELIVERED });

      assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), DELIVERED, "the size is learned under the source and the domain the recorder was built with");
      assert.deepEqual(getLearnedSize(CHANNEL_KEY, sourceDomain()), STANDARD, "and the channel's own entry keeps the record it learned on its own domain");
      assert.deepEqual(asks.map(({ name }) => name), ["abc-hulu"], "and the ask names the source");
    } finally {

      setChannelSources(originalSelections);
      buildServiceGroups({});
    }
  });

  test("a learned event records the frame rate the capture reports into the source's capture delivery, and a raised event records none", () => {

    // The source's establishment captured, so its delivery waits on the rate its first minute measures, the moment the learned event reports.
    const domain = sourceDomain();
    const read = { channel: TUNED, domain };

    recordSourceDelivery(CHANNEL_KEY, read, { mode: "capture" });
    makeRecorder(domain, CHANNEL_KEY, 30)({ kind: "learned", size: DELIVERED });

    assert.equal(readSourceDelivery(CHANNEL_KEY, read)?.frameRate, 30, "the learned event records the rate the capture reports");

    makeRecorder(domain, CHANNEL_KEY, 60)({ kind: "raised", size: STANDARD });

    assert.equal(readSourceDelivery(CHANNEL_KEY, read)?.frameRate, 30, "and a raise later in the stream leaves it");
  });

  test("a learned event while the capture has reported no frame rate records none, and the size is learned as ever", () => {

    const domain = sourceDomain();
    const read = { channel: TUNED, domain };

    recordSourceDelivery(CHANNEL_KEY, read, { mode: "capture" });
    makeRecorder(domain)({ kind: "learned", size: DELIVERED });

    assert.equal(readSourceDelivery(CHANNEL_KEY, read)?.frameRate, null, "no rate is recorded");
    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), DELIVERED, "while the size is learned");
  });
});
