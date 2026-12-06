/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.populated.test.ts: Unit tests for preroll generation, the variant scheduler and its settle gate, the variant chooser, the learned-size asks, the
 * preroll settings handler and its registration, and the populated-variant paths in preroll.ts. generatePreroll, ensurePrerollVariant and
 * ensureLearnedPrerollVariants take their encoder as a port, so each row hands them an encoder from preroll.helpers.ts and drives the real resolve, split and
 * store path with no FFmpeg binary. The synthetic encoder answers each encode at once: the boot's no-binary skip, the failed and incomplete encodes that degrade
 * to no variant, and a complete encode whose variant every populated reader, the progressive playlist and the routes then answer from. The gated encoder holds
 * each encode until the row releases it, which is what lets a row read the scheduler's sharing of one encode, its concurrency cap, its priority order, its settle
 * gate, and the asks the settings handler makes. The settle-gate rows put stream delivery on a test clock and register capture streams whose monotonic starts
 * and statuses they set, so the settle period and the settle timer run on that clock's advance and a step of its time of day moves neither.
 *
 * The variant cache and the scheduler's state live for the process and have no reset, so the rows run in order: every degradation of the boot's variant first,
 * while the cache is still empty, then the complete boot encode, then the rows that generate other variants. Each of those readies surfaces no other row
 * readies and releases every encode it holds before it ends, so no row's leftovers starve a later one, and a variant one row readies is never encoded again by
 * a later one. A row that only reads the cache may lean on variants earlier rows left, and asserts them ready as its precondition. A row may also lean on a
 * later row not having run. The 4K preset's baseline variant stays unready until the row that saves the 4K preset readies it, so the row whose save touches
 * none of the settings, which shows the handler asking for nothing through that variant, runs ahead of it; and the rows that save a 4K candidate beside a
 * learned size fail their 4K encode on purpose, so the rows after them still find that variant unready. Each of those rows asserts the variant unready as its
 * precondition. The no-variant branches stay in preroll.test.ts, which needs the cache empty for the whole file, and the boot's side-by-side encode of the
 * preset's baseline and HEVC variants stays in preroll.boot.test.ts, whose own process starts with neither variant ready.
 */

import type { Config, PixelSize } from "../../types/index.ts";
import type { GatedPrerollEncoder, GatedPrerollRun } from "./preroll.helpers.ts";
import { LOG, formatResolution, setGracefulShutdown } from "../../utils/index.ts";
import { SYNTHETIC_FFMPEG_PATH, makeGatedPrerollEncoder, makeSyntheticFmp4, makeSyntheticPrerollEncoder, presetVariantKey,
  syntheticInitSegment } from "./preroll.helpers.ts";
import { buildPrerollEntries, buildPrerollInitUri, choosePrerollVariant, computeProgressiveReveal, createPrerollSettingsHandler, drainPrerollEncodes,
  ensureLearnedPrerollVariants, ensurePrerollVariant, generatePreroll, generatePrerollPlaylist, getPrerollMaxDuration, getPrerollSegmentCount,
  getPrerollSegmentDuration, getPrerollTotalDurationSec, hasAnyPrerollVariant, isPrerollReady, prerollKeyFor, prerollKeysForSurface, prerollVariantId,
  setupPrerollRoutes } from "./preroll.ts";
import { createInitialStreamStatus, emitStreamAdded, emitStreamHealthChanged, emitStreamRemoved, getStreamStatus } from "../statusEmitter.ts";
import { describe, test } from "node:test";
import { listDeliveredSizeSources, recordDeliveredSize } from "../../config/services/health/sourceHealth.ts";
import { makeExpressStub, makeReqRes } from "../../routes/http/express.helpers.ts";
import { makeNativeIdentity, makeRegistryEntry } from "../registry.helpers.ts";
import { registerStream, unregisterStream } from "../registry.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureCodec } from "../codec.ts";
import type { ConfigChange } from "../../config/settings/reactivity.ts";
import type { Express } from "express";
import type { PrerollVariantKey } from "./preroll.ts";
import type { StreamHealthStatus } from "../statusEmitter.shared.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { flushMicrotasks } from "../../testing.helpers.ts";
import { getEffectiveCaptureCodec } from "../codec.ts";
import { getPresetViewport } from "../../config/settings/presets.ts";
import { getSourceDomain } from "../../config/services/services.ts";
import { hasConfigChangeHandler } from "../../config/settings/reactivity.ts";
import { makeGpuCapabilities } from "../../browser/chrome/gpuCapabilities.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { setGpuCapabilities } from "../../browser/chrome/gpuCapabilities.ts";
import { snapshotStreamSettings } from "../../config/settings/streamSettings.ts";
import { terminateStream } from "../lifecycle.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";
import { useStreamsOnClock } from "../streamClock.helpers.ts";

// The reference instant the playlist rows count from, so the reveal reads as an offset from the preroll's start.
const BASE_TIME_MS = 1700000000000;

// The external URL the playlist rows build their absolute URIs on.
const BASE_URL = "http://example.test:5589";

// The fragment durations the complete encode answers with: one short fragment among full ones, so a row can tell a stored duration apart from the fallback.
const FRAGMENT_DURATIONS = [ 2, 2, 1.5, 2, 2, 2 ];

// The scheduler's encode cap, mirrored from preroll.ts so the scheduler rows fill exactly the slots the module allows.
const PREROLL_ENCODE_CONCURRENCY = 2;

// The scheduler's settle period, mirrored from preroll.ts so the settle-gate rows advance their clock to exactly the instant a capture stream settles.
const PREROLL_SETTLE_MS = 120000;

// The step of the time of day the wall-step rows take, an hour each way.
const WALL_STEP_MS = 3600000;

/**
 * Returns the configured preset's surface spelled "WxH" through formatResolution, so a row reads the variant's id and URLs against the surface the boot encodes at
 * without spelling them through the module's own prerollVariantId.
 * @returns The preset's surface.
 */
function presetSurface(): string {

  const viewport = getPresetViewport(CONFIG);

  return formatResolution(viewport.width, viewport.height);
}

/**
 * Returns the key of a codec's variant at a surface under a stream's settings, by default the running configuration's, the settings the boot, the learned-size
 * asks and a registration read when a row hands them none, so the cadence and the level are the ones those asks carry.
 * @param codec - The capture codec.
 * @param surface - The surface the variant is encoded at.
 * @param settings - The settings whose segment duration, frame rate and video bitrate decide the cadence and the level.
 * @returns The variant's key.
 */
function keyAt(codec: CaptureCodec, surface: PixelSize, settings: StreamSettings = snapshotStreamSettings(CONFIG)): PrerollVariantKey {

  return prerollKeyFor({ codec, settings, surface });
}

// The cadence and level the rows' keys past the level table carry, at surfaces no capture is ever encoded at. Every such key carries the same pair, so the
// scheduler and chooser rows that ask for them directly compare their surfaces and codecs alone.
const BEYOND_TABLE = { cadence: 2, level: "5.2" } as const;

/**
 * Returns the bytes of one fragment of the synthetic output, the media segment a route should serve for that index.
 * @param output - The synthetic fragmented MP4.
 * @param index - The fragment's index.
 * @returns The fragment's moof and mdat pair.
 */
function fragmentBytes(output: Buffer, index: number): Buffer {

  const initLength = syntheticInitSegment().length;
  const fragmentLength = (output.length - initLength) / FRAGMENT_DURATIONS.length;

  return output.subarray(initLength + (index * fragmentLength), initLength + ((index + 1) * fragmentLength));
}

/**
 * Returns the keys of the encodes a gated encoder has started, in the order they started.
 * @param encoder - The gated encoder.
 * @returns The started encodes' keys.
 */
function startedKeys(encoder: GatedPrerollEncoder): PrerollVariantKey[] {

  return encoder.runs.map((run: GatedPrerollRun): PrerollVariantKey => run.key);
}

/**
 * Returns the baseline key a settle-gate row asks for, at a surface no other row uses: a width of 360 and the row's own height.
 * @param height - The height that keeps this row's key apart from every other row's.
 * @returns The key.
 */
function gateKey(height: number): PrerollVariantKey {

  return keyAt("h264", { height, width: 360 });
}

/**
 * Registers a capture stream for a settle-gate row: a registry entry carrying the pending capture identity a stream is born with and the given monotonic start,
 * and, when a health is given, the status the monitor would have emitted for it. The row has put stream delivery on its clock, so the entry's time of day is
 * that clock's.
 * @param options - When the stream started, and the health its status reads.
 * @param options.health - The health the stream's status reads, or none for a stream whose setup has not completed and so has no status.
 * @param options.startMonotonic - The stream's monotonic start on the row's clock, which the settle gate reads.
 * @returns The registered entry.
 */
function registerCapture({ health, startMonotonic }: { health?: StreamHealthStatus; startMonotonic: number }): StreamRegistryEntry {

  const entry = makeRegistryEntry({ startMonotonic });

  registerStream(entry);

  if(health) {

    setHealth({ entry, health });
  }

  return entry;
}

/**
 * Sets the health a stream's status reads, adding the status the setup's completion adds when the stream has none yet.
 * @param options - The stream and the health its status reads.
 * @param options.entry - The stream's registry entry.
 * @param options.health - The health the status reads.
 */
function setHealth({ entry, health }: { entry: StreamRegistryEntry; health: StreamHealthStatus }): void {

  if(!getStreamStatus(entry.id)) {

    emitStreamAdded(createInitialStreamStatus({ channelName: null, numericStreamId: entry.id, serviceName: "Settle Test", startTime: entry.startTime,
      url: entry.url }));
  }

  const status = getStreamStatus(entry.id);

  assert.ok(status, "precondition: the stream has a status to change");
  emitStreamHealthChanged({ ...status, health });
}

/**
 * Removes a stream a row registered from the registry and the status map, as termination does, without the drain termination runs.
 * @param entry - The stream's registry entry.
 */
function removeStream(entry: StreamRegistryEntry): void {

  unregisterStream(entry.id);
  emitStreamRemoved(entry.id);
}

/**
 * Establishes the health store on a test clock for a row that records learned sizes, and answers the disposal that also clears them. The store's records live for
 * the process, and the settings handler asks for every learned source's fitted variant, so a record a row left behind would add an ask to every later handler
 * row. The disposal reloads the store from a fresh, empty data directory before tearing it down, which clears the records.
 * @returns The disposal.
 */
async function useLearnedSizeStore(): Promise<() => Promise<void>> {

  const dispose = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));

  return async (): Promise<void> => {

    await dispose();

    const disposeEmpty = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));

    await disposeEmpty();
  };
}

/**
 * Returns a candidate configuration for a settings-handler row: the running configuration with the given streaming members in place of its own.
 * @param streaming - The streaming members the save changes.
 * @returns The candidate.
 */
function candidateWith(streaming: Partial<Config["streaming"]>): Config {

  return { ...CONFIG, streaming: { ...CONFIG.streaming, ...streaming } };
}

/**
 * Returns one baseline key per encode slot at a row's own surfaces. A scheduler row asks for these first, so every key it asks for after them waits in the queue.
 * @param height - The height that keeps this row's keys apart from every other row's.
 * @returns The keys.
 */
function slotFillers(height: number): PrerollVariantKey[] {

  return Array.from({ length: PREROLL_ENCODE_CONCURRENCY }, (_unused, index): PrerollVariantKey => keyAt("h264", { height,
    width: 100 + index }));
}

describe("generatePreroll and the populated variant", () => {

  test("skips generation with one warning and encodes nothing when no FFmpeg resolves", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const encoder = makeSyntheticPrerollEncoder({ binary: null, output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });

    await generatePreroll(snapshotStreamSettings(CONFIG), encoder);

    assert.equal(encoder.runs.length, 0, "no encode ran without a binary");
    assert.equal(warn.mock.callCount(), 1, "one warning reports the skip");
    assert.match(String(warn.mock.calls[0]?.arguments[0]), /^No FFmpeg is available for preroll generation/, "and it is the no-binary warning");
    assert.equal(isPrerollReady(presetVariantKey("h264")), false, "and no variant was stored");
  });

  test("degrades to no variant with a warning naming the variant when the encode fails", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const encoder = makeSyntheticPrerollEncoder({ output: new Error("The encoder crashed.") });

    await generatePreroll(snapshotStreamSettings(CONFIG), encoder);

    assert.equal(encoder.runs.length, 1, "the baseline variant's encode ran once");
    assert.equal(warn.mock.callCount(), 1, "one warning reports the failure");
    assert.deepEqual(warn.mock.calls[0]?.arguments, [ "Preroll %s generation failed: %s.", prerollVariantId(presetVariantKey("h264")), "The encoder crashed." ],
      "naming the variant and the cause");
    assert.equal(isPrerollReady(presetVariantKey("h264")), false, "and no variant was stored");
  });

  test("degrades to no variant with a warning naming the variant when the encode yields no media segments", async (t) => {

    // The init segment alone is the output an encode killed before its first fragment leaves behind.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await generatePreroll(snapshotStreamSettings(CONFIG), makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4([]) }));

    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Preroll %s generation produced incomplete output.",
      prerollVariantId(presetVariantKey("h264")) ]],
    "one warning reports the incomplete output for the variant");
    assert.equal(isPrerollReady(presetVariantKey("h264")), false, "and no variant was stored");
  });

  test("a complete encode is split and stored, and every populated reader answers from it", async () => {

    const output = makeSyntheticFmp4(FRAGMENT_DURATIONS);
    const encoder = makeSyntheticPrerollEncoder({ output });
    const key = presetVariantKey("h264");

    await generatePreroll(snapshotStreamSettings(CONFIG), encoder);

    // One encode, because the effective codec is the baseline where no browser has reported hardware encoding, run with the resolved binary at the preset's size.
    const [run] = encoder.runs;

    assert.equal(encoder.runs.length, 1, "the baseline variant's encode ran once");
    assert.ok(run, "and was recorded");
    assert.equal(run.ffmpegBin, SYNTHETIC_FFMPEG_PATH, "with the binary the resolver answered");
    assert.ok(run.args.includes("libx264"), "with the baseline codec's encoder");
    assert.ok(run.args.some((arg) => arg.includes("size=" + presetSurface())), "at the configured preset's size");

    assert.equal(isPrerollReady(key), true, "the variant is ready");
    assert.deepEqual(choosePrerollVariant(key), key, "and it is the variant new streams take");
    assert.equal(getPrerollSegmentCount(key), FRAGMENT_DURATIONS.length, "one media segment per fragment");
    assert.deepEqual(FRAGMENT_DURATIONS.map((_duration, index) => getPrerollSegmentDuration(key, index)), FRAGMENT_DURATIONS,
      "each segment carries its own fragment's duration, the short one included");
    assert.equal(getPrerollTotalDurationSec(key), 11.5, "the total through one pass is the pass span, the one track's summed durations");
    assert.equal(getPrerollMaxDuration(key), 2, "the maximum is the longest stored duration, rounded to the nearest second");
    assert.equal(computeProgressiveReveal({ now: BASE_TIME_MS, prerollStartTime: BASE_TIME_MS, variant: key }), 4, "the initial window is revealed at once");
    assert.equal(computeProgressiveReveal({ now: BASE_TIME_MS + 3500, prerollStartTime: BASE_TIME_MS, variant: key }), 5,
      "and the next segment once the elapsed time covers it");

    // The boot asks for the variants it waits on, so asking again once they are ready encodes nothing.
    await generatePreroll(snapshotStreamSettings(CONFIG), encoder);

    assert.equal(encoder.runs.length, 1, "a second boot finds the variant ready and encodes nothing");
  });

  test("with one variant ready, hasAnyPrerollVariant admits a registration and the chooser finds a variant for every codec and surface", () => {

    /* The registration path is admitted on any ready variant and chooses its own afterward, so the chooser has to answer for whatever surface and codec the
     * entry carries. The complete-encode row left the baseline's preset-sized variant as the only one ready, the narrowest set a registration can be admitted
     * on, and every preferred key read here - each codec, at surfaces below, at and above the preset - finds that variant rather than null.
     */
    const ready = presetVariantKey("h264");
    const preferred: PrerollVariantKey[] = [ keyAt("h264", { height: 480, width: 854 }), keyAt("h264", { height: 2160, width: 3840 }), { ...ready, codec: "hevc" },
      keyAt("hevc", { height: 576, width: 1024 }), keyAt("hevc", { height: 1440, width: 2560 }) ];

    assert.equal(hasAnyPrerollVariant(), true, "a ready variant admits a registration");
    assert.ok(preferred.every((key) => !isPrerollReady(key)), "precondition: none of the preferred keys is itself ready");
    assert.deepEqual(preferred.map((key) => choosePrerollVariant(key)), preferred.map(() => ready), "every preferred key finds the one ready variant");
  });

  test("the progressive playlist and the routes serve the stored variant", () => {

    const key = presetVariantKey("h264");
    const playlist = generatePrerollPlaylist({ baseUrl: BASE_URL, now: BASE_TIME_MS, prerollStartTime: BASE_TIME_MS, resumePosition: null, variant: key });
    const lines = playlist.split("\n");
    const segmentUrls = lines.filter((line) => line.startsWith(BASE_URL + "/preroll/"));

    const path = "/preroll/h264/" + presetSurface() + "/" + String(key.cadence) + "/" + key.level + "/1";

    assert.ok(lines.includes("#EXT-X-MAP:URI=\"" + BASE_URL + path + "/init.mp4\""), "the playlist maps the variant's init segment");
    assert.ok(segmentUrls.every((url) => url.startsWith(BASE_URL + path + "/segment")), "and lists the variant's own segments");
    assert.deepEqual(lines.filter((line) => line.startsWith("#EXTINF:")), [ "#EXTINF:2.000,", "#EXTINF:2.000,", "#EXTINF:1.500,", "#EXTINF:2.000," ],
      "the initial window lists the stored durations in order");
    assert.ok(lines.includes("#EXT-X-MEDIA-SEQUENCE:0"), "a fresh stream's playlist starts its media sequence at zero");
    assert.ok(!lines.includes("#EXT-X-DISCONTINUITY"), "and opens no discontinuity");

    const stub = makeExpressStub();

    setupPrerollRoutes(stub.app as Express);

    const initRoute = stub.routes.find((route) => route.path === "/preroll/:codec/:surface/:cadence/:level/:pass/init.mp4");
    const segmentRoute = stub.routes.find((route) => route.path === "/preroll/:codec/:surface/:cadence/:level/:pass/:segment");

    assert.ok(initRoute && segmentRoute, "the init and segment routes are registered");

    const init = makeReqRes({ params: { cadence: String(key.cadence), codec: "h264", level: key.level, pass: "1", surface: presetSurface() } });

    void initRoute.handler(init.req, init.res);

    assert.ok((init.send.mock.calls[0]?.arguments[0] as Buffer).equals(syntheticInitSegment()), "the init route serves the init segment the split kept");

    // The last URL the playlist names, requested by its file name, is a segment the route serves: the playlist and the route agree on the extension.
    const lastUrl = segmentUrls.at(-1) ?? "";
    const named = makeReqRes({ params: { cadence: String(key.cadence), codec: "h264", level: key.level, pass: "1",
      segment: lastUrl.slice(lastUrl.lastIndexOf("/") + 1), surface: presetSurface() } });

    void segmentRoute.handler(named.req, named.res);

    assert.ok((named.send.mock.calls[0]?.arguments[0] as Buffer).equals(fragmentBytes(makeSyntheticFmp4(FRAGMENT_DURATIONS), segmentUrls.length - 1)),
      "the segment route serves the fragment the playlist's last URL names");

    const beyond = makeReqRes({ params: { cadence: String(key.cadence), codec: "h264", level: key.level, pass: "1",
      segment: "segment" + String(FRAGMENT_DURATIONS.length) + ".m4s", surface: presetSurface() } });

    void segmentRoute.handler(beyond.req, beyond.res);

    const firstFragment = fragmentBytes(makeSyntheticFmp4(FRAGMENT_DURATIONS), 0);
    const looped = beyond.send.mock.calls[0]?.arguments[0] as Buffer;

    assert.equal(beyond.status.mock.calls.length, 0, "an index past the stored segments is served, as the loop's next pass");
    assert.ok((looped.length === firstFragment.length) && !looped.equals(firstFragment), "as the first fragment's copy with its timestamps moved");

    const unsafe = makeReqRes({ params: { cadence: String(key.cadence), codec: "h264", level: key.level, pass: "1",
      segment: "segment" + String(Number.MAX_SAFE_INTEGER) + "0.m4s", surface: presetSurface() } });

    void segmentRoute.handler(unsafe.req, unsafe.res);

    assert.equal(unsafe.status.mock.calls[0]?.arguments[0], 404, "an index past the safe integers answers 404");
    assert.equal(unsafe.send.mock.calls[0]?.arguments[0], "Preroll segment not found.", "with the index-range body");
  });
});

describe("the variant scheduler and the chooser", () => {

  test("the chooser takes the exact variant, then the nearest of its codec, then another codec's at its surface, then that codec's nearest", async () => {

    /* The complete-encode row left the baseline's preset-sized variant ready. This row readies the baseline at 2560x1440 beside it, so the baseline holds a
     * surface below and a surface above the targets read here, and readies no HEVC variant until its last step, so the cross-codec answers are read while HEVC
     * has nothing.
     */
    const preset = presetVariantKey("h264");
    const quadHd: PrerollVariantKey = keyAt("h264", { height: 1440, width: 2560 });
    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });

    assert.ok((preset.width * preset.height) < (2560 * 1440), "precondition: the preset's surface is smaller than 2560x1440");
    assert.equal(await ensurePrerollVariant(quadHd, encoder), true, "precondition: the 2560x1440 baseline variant is ready");

    assert.deepEqual(choosePrerollVariant(quadHd), quadHd, "a ready variant answers itself");
    assert.deepEqual(choosePrerollVariant(keyAt("h264", { height: 2160, width: 3840 })), quadHd, "a surface above takes its codec's nearest ready variant");
    assert.deepEqual(choosePrerollVariant(keyAt("h264", { height: 480, width: 854 })), preset, "and so does a surface below");
    assert.deepEqual(choosePrerollVariant(keyAt("hevc", { height: 1440, width: 2560 })), quadHd,
      "a codec with nothing ready takes another codec's variant at its own surface");
    assert.deepEqual(choosePrerollVariant(keyAt("hevc", { height: 2160, width: 3840 })), quadHd, "and, with none at its surface, that codec's nearest");

    const hevcSmall: PrerollVariantKey = keyAt("hevc", { height: 360, width: 640 });

    assert.equal(await ensurePrerollVariant(hevcSmall, encoder), true, "precondition: a 640x360 HEVC variant is ready");
    assert.deepEqual(choosePrerollVariant(keyAt("hevc", { height: 1440, width: 2560 })), hevcSmall,
      "once its codec has a ready variant, the nearest of its own codec wins over another codec's at its exact surface");
    assert.equal(encoder.runs.length, 2, "the chooser itself started no encode");
  });

  test("asks for a variant while it is encoding or queued share its one encode", async () => {

    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const [ first, ...otherFillers ] = slotFillers(101);
    const queued: PrerollVariantKey = keyAt("h264", { height: 288, width: 512 });

    assert.ok(first, "precondition: there is an encode slot");

    try {

      const running = [ ensurePrerollVariant(first, encoder), ...otherFillers.map(async (key) => ensurePrerollVariant(key, encoder)) ];

      await flushMicrotasks();

      assert.equal(encoder.inFlight, PREROLL_ENCODE_CONCURRENCY, "precondition: every encode slot is held");

      const joined = ensurePrerollVariant(first, encoder);
      const asks = [ ensurePrerollVariant(queued, encoder), ensurePrerollVariant(queued, encoder), ensurePrerollVariant(queued, encoder) ];

      await flushMicrotasks();

      assert.equal(encoder.runs.length, PREROLL_ENCODE_CONCURRENCY, "neither a second ask for an encoding variant nor three for a queued one started an encode");

      encoder.runs[0]?.release();
      await flushMicrotasks();

      assert.deepEqual(encoder.runs.at(-1)?.key, queued, "the queued variant started once a slot freed");
      assert.equal(encoder.runs.length, PREROLL_ENCODE_CONCURRENCY + 1, "and started once");

      encoder.releaseAll();

      assert.deepEqual(await Promise.all([ ...running, joined, ...asks ]), Array.from({ length: PREROLL_ENCODE_CONCURRENCY + 4 }, () => true),
        "every ask resolved ready, the joined ones included");
      assert.equal(encoder.runs.length, PREROLL_ENCODE_CONCURRENCY + 1, "one encode per distinct variant");
    } finally {

      encoder.releaseAll();
    }
  });

  test("at most the cap's encodes run at once across every ask, and each freed slot starts the next", async () => {

    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const batch = async (heights: number[]): Promise<boolean[]> => Promise.all(heights.map(async (height) => ensurePrerollVariant(keyAt("h264", { height,
      width: 100 }), encoder)));

    try {

      const first = batch([ 10, 20, 30 ]);
      const second = batch([ 40, 50, 60 ]);

      await flushMicrotasks();

      assert.equal(encoder.inFlight, PREROLL_ENCODE_CONCURRENCY, "the batches of asks start only the cap's encodes");
      assert.equal(encoder.runs.length, PREROLL_ENCODE_CONCURRENCY, "and no others");

      // Release the encodes one at a time in the order they started, reading the encodes started after each release settles.
      for(let released = 0; released < 6; released++) {

        encoder.runs[released]?.release();

        // Sequential by definition: each release has to settle and start the next encode before the encodes are counted.
        // eslint-disable-next-line no-await-in-loop
        await flushMicrotasks();

        assert.equal(encoder.runs.length, Math.min(6, PREROLL_ENCODE_CONCURRENCY + released + 1), "each freed slot starts one queued encode");
      }

      assert.deepEqual([ ...(await first), ...(await second) ], [ true, true, true, true, true, true ], "every ask of every batch resolved ready");
      assert.equal(encoder.peakInFlight, PREROLL_ENCODE_CONCURRENCY, "the encodes held at once never exceeded the cap across the batches");
    } finally {

      encoder.releaseAll();
    }
  });

  test("queued variants start with the preset's surface, then 1280x720, then 1920x1080, then by ascending area, the baseline first at a surface", async () => {

    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const originalPreset = CONFIG.streaming.qualityPreset;

    try {

      // A 480p preset puts the preset's surface where only its own tier ranks it first: below 1280x720 in area, and outside the priority surfaces.
      CONFIG.streaming.qualityPreset = "480p";

      const preset = presetVariantKey("h264");

      assert.deepEqual(preset, keyAt("h264", { height: 480, width: 854 }), "precondition: the preset's surface is 854x480");

      const fillers = slotFillers(102);
      const held = fillers.map(async (key) => ensurePrerollVariant(key, encoder));

      await flushMicrotasks();

      /* The batch is asked at once in an order the ranking has to rearrange: each tier's keys arrive before the tier above them, the larger surfaces of the last
       * tier before the smaller, the HEVC variant ahead of its baseline twin, and the preset's key last. The last tier holds a surface below 1280x720 and one
       * between 1280x720 and 1920x1080, so plain ascending area, which would start them among the priority surfaces, reads differently from the ruled order.
       */
      const batch: PrerollVariantKey[] = [

        { ...BEYOND_TABLE, codec: "hevc", height: 2880, width: 5120 },
        { ...BEYOND_TABLE, codec: "h264", height: 2880, width: 5120 },
        keyAt("hevc", { height: 900, width: 1600 }),
        keyAt("h264", { height: 576, width: 1024 }),
        keyAt("h264", { height: 1080, width: 1920 }),
        keyAt("hevc", { height: 720, width: 1280 }),
        preset
      ];
      const asks = batch.map(async (key) => ensurePrerollVariant(key, encoder));

      // Release one encode at a time in the order they started, which is the order equal-length encodes complete in, so each freed slot goes to the best-ranked
      // waiting key and the start order reads the ranking directly.
      for(let released = 0; released < (fillers.length + batch.length); released++) {

        encoder.runs[released]?.release();

        // Sequential by definition: each release has to settle and start the next encode before the following one is released.
        // eslint-disable-next-line no-await-in-loop
        await flushMicrotasks();
      }

      assert.deepEqual(encoder.runs.slice(fillers.length).map((run) => run.key), [ preset, keyAt("hevc", { height: 720, width: 1280 }),
        keyAt("h264", { height: 1080, width: 1920 }), keyAt("h264", { height: 576, width: 1024 }), keyAt("hevc", { height: 900, width: 1600 }),
        { ...BEYOND_TABLE, codec: "h264", height: 2880, width: 5120 }, { ...BEYOND_TABLE, codec: "hevc", height: 2880, width: 5120 } ],
      "the preset's key, asked last, starts first, and the rest start in the ruled order");
      assert.deepEqual(await Promise.all([ ...held, ...asks ]), Array.from({ length: fillers.length + batch.length }, () => true), "and every ask resolved ready");
    } finally {

      CONFIG.streaming.qualityPreset = originalPreset;
      encoder.releaseAll();
    }
  });

  test("a drain ranks a queued ask at the running preset ahead of one at another surface after the preset changes", async () => {

    /* The asks queue under the default preset, where ascending area would start the 160x90 one first. The preset then moves to 4K, and the drain a freed slot
     * runs reads the preset in force at that instant, so the ask at 3840x2160 starts first. A drain that kept the preset in force when the asks were queued would
     * start the smaller one.
     */
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const originalPreset = CONFIG.streaming.qualityPreset;
    const atNewPreset: PrerollVariantKey = keyAt("hevc", { height: 2160, width: 3840 });
    const small: PrerollVariantKey = keyAt("h264", { height: 90, width: 160 });

    try {

      const fillers = slotFillers(103);
      const held = fillers.map(async (key) => ensurePrerollVariant(key, encoder));

      await flushMicrotasks();

      const asks = [ ensurePrerollVariant(small, encoder), ensurePrerollVariant(atNewPreset, encoder) ];

      await flushMicrotasks();

      assert.equal(encoder.runs.length, fillers.length, "precondition: the asks are queued behind the held slots");

      CONFIG.streaming.qualityPreset = "4k";
      encoder.runs[0]?.release();
      await flushMicrotasks();

      assert.deepEqual(encoder.runs.at(-1)?.key, atNewPreset, "the freed slot goes to the ask at the preset in force when it freed");

      encoder.releaseAll();

      assert.deepEqual(await Promise.all([ ...held, ...asks ]), Array.from({ length: fillers.length + asks.length }, () => true), "and every ask resolved ready");
    } finally {

      CONFIG.streaming.qualityPreset = originalPreset;
      encoder.releaseAll();
    }
  });

  test("a preset save asks for a learned source's fitted variant beside the candidate preset's, the fit capped by the candidate's preset", async (t) => {

    /* nbc has learned 1500x844, which the running configuration's 720p-class preset caps to the preset itself, so only the candidate's 4K preset makes it a fitted
     * surface. The candidate preset's baseline variant is one no earlier row readied, so each ask runs an encode the gated encoder records. The row fails the 4K
     * encode rather than completing it, so the variant stays unready for the rows after it that read the 4K preset's variant as not yet encoded.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const disposeHealth = await useLearnedSizeStore();
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const handler = createPrerollSettingsHandler(encoder);
    const next = candidateWith({ captureAtPreset: false, captureCodecs: ["h264"], qualityPreset: "4k" });
    const fitted = keyAt("h264", { height: 844, width: 1500 });
    const preset = keyAt("h264", { height: 2160, width: 3840 });

    try {

      recordDeliveredSize("nbc", getSourceDomain("nbc"), { height: 844, width: 1500 });

      assert.ok((getPresetViewport(CONFIG).width < 1500) && (getPresetViewport(CONFIG).height < 844), "precondition: the running preset caps 1500x844 to itself");
      assert.equal(isPrerollReady(preset), false, "precondition: the candidate preset's baseline variant is not ready");

      const rejections = await handler([{ current: "4k", path: "streaming.qualityPreset", previous: CONFIG.streaming.qualityPreset }], next);

      await flushMicrotasks();

      assert.deepEqual(rejections, [], "the handler refuses nothing");
      assert.deepEqual(startedKeys(encoder).toSorted((a, b) => a.width - b.width), [ fitted, preset ],
        "the save asked for the learned source's variant at its fit beneath the candidate's preset, beside that preset's own");

      encoder.runs.find((run) => run.key.width === preset.width)?.release(new Error("The row fails this encode."));
      encoder.releaseAll();
      await flushMicrotasks();

      assert.equal(isPrerollReady(fitted), true, "the fitted variant completed");
      assert.equal(isPrerollReady(preset), false, "and the failed 4K encode stored nothing");
      assert.deepEqual(warn.mock.calls.map((call) => call.arguments[1]), [prerollVariantId(preset)], "the one warning is the failed 4K encode's");
    } finally {

      encoder.releaseAll();
      await disposeHealth();
    }
  });

  test("a preset save beside a settled capture starts the candidate preset's variant first, and a learned source's fitted variant waits behind it", async (t) => {

    /* A settled capture stream holds the scheduler to one encode at a time, so the order the save's asks reach the scheduler decides which encode takes the slot.
     * cbs has learned 1700x956, which only the candidate's 4K preset leaves fitted. The 4K baseline variant is one no earlier row readied, and the row fails that
     * encode, as the row before it does, so the rows after it still find the 4K variant unready.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const disposeHealth = await useLearnedSizeStore();
      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const handler = createPrerollSettingsHandler(encoder);
      const next = candidateWith({ captureAtPreset: false, captureCodecs: ["h264"], qualityPreset: "4k" });
      const fitted = keyAt("h264", { height: 956, width: 1700 });
      const preset = keyAt("h264", { height: 2160, width: 3840 });
      const entry = registerCapture({ health: "healthy", startMonotonic: clock.monotonic() - PREROLL_SETTLE_MS });

      try {

        recordDeliveredSize("cbs", getSourceDomain("cbs"), { height: 956, width: 1700 });

        assert.equal(isPrerollReady(preset), false, "precondition: the candidate preset's baseline variant is not ready");
        assert.equal(isPrerollReady(fitted), false, "precondition: and neither is the learned source's fitted variant");

        await handler([{ current: "4k", path: "streaming.qualityPreset", previous: CONFIG.streaming.qualityPreset }], next);
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [preset], "the candidate preset's variant takes the one slot, and the fitted variant waits behind it");

        encoder.runs[0]?.release(new Error("The row fails this encode."));
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [ preset, fitted ], "the freed slot goes to the fitted variant");

        encoder.releaseAll();
        await flushMicrotasks();

        assert.equal(isPrerollReady(fitted), true, "the fitted variant completed");
        assert.equal(isPrerollReady(preset), false, "and the failed 4K encode stored nothing");
        assert.deepEqual(warn.mock.calls.map((call) => call.arguments[1]), [prerollVariantId(preset)], "the one warning is the failed 4K encode's");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
        await disposeHealth();
      }
    } finally {

      restore();
    }
  });

  test("the settings handler asks for nothing when a save touches none of the settings a new stream's variant is keyed by", async () => {

    /* The candidate names the 4K preset, whose baseline variant no earlier row readied, so a handler that asked for the candidate's variants on any save would run
     * an encode the gated encoder records. The row runs ahead of the row that saves the preset, which readies that variant.
     */
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const handler = createPrerollSettingsHandler(encoder);
    const next = { ...CONFIG, streaming: { ...CONFIG.streaming, audioBitsPerSecond: 96000, qualityPreset: "4k" } };

    try {

      assert.equal(isPrerollReady(keyAt("h264", { height: 2160, width: 3840 })), false, "precondition: the candidate preset's baseline variant is not ready");

      const rejections = await handler([{ current: 96000, path: "streaming.audioBitsPerSecond", previous: CONFIG.streaming.audioBitsPerSecond }], next);

      await flushMicrotasks();

      assert.deepEqual(rejections, [], "the handler refuses nothing");
      assert.equal(encoder.runs.length, 0, "and asks the scheduler for nothing, whatever the candidate's preset says");
    } finally {

      encoder.releaseAll();
    }
  });

  test("the settings handler asks the scheduler for the saved preset's variants and nothing else", async () => {

    /* A save that changes the preset hands the handler its candidate configuration, and the handler asks for that preset's variants in the candidate's allowlist,
     * read through the gated encoder's asked keys. The 4K baseline variant is one no earlier row readied, so the ask runs an encode the encoder records. The
     * handler refuses nothing and does not wait on the encode.
     */
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const handler = createPrerollSettingsHandler(encoder);
    const next = { ...CONFIG, streaming: { ...CONFIG.streaming, captureCodecs: ["h264"], qualityPreset: "4k" } };
    const expected = keyAt("h264", { height: 2160, width: 3840 });

    try {

      assert.equal(isPrerollReady(expected), false, "precondition: the saved preset's baseline variant is not ready");

      const rejections = await handler([{ current: "4k", path: "streaming.qualityPreset", previous: CONFIG.streaming.qualityPreset }], next);

      await flushMicrotasks();

      assert.deepEqual(rejections, [], "the handler refuses nothing");
      assert.deepEqual(encoder.runs.map((run) => run.key), [expected], "the handler asked for the saved preset's variant in the saved allowlist alone");
      assert.equal(encoder.inFlight, 1, "and answered without waiting on its encode");
    } finally {

      encoder.releaseAll();
    }
  });

  test("the settings handler asks for the saved allowlist's codec at the candidate's preset when a save changes the allowlist alone", async () => {

    /* The running configuration holds the 1080p preset and the baseline codec alone, and the save adds HEVC, which encodes in hardware for this row, so the
     * candidate's effective codec is HEVC. The ranking row readied the 1080p baseline variant and no row before this one readies the 1080p HEVC one, so the one
     * encode the gated encoder records is the ask for the allowlist's codec. The capabilities are set back to a GPU with no hardware encoding afterward, which
     * answers every codec question as capabilities not yet detected do.
     */
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const handler = createPrerollSettingsHandler(encoder);
    const originalCodecs = CONFIG.streaming.captureCodecs;
    const originalPreset = CONFIG.streaming.qualityPreset;
    const baseline = keyAt("h264", { height: 1080, width: 1920 });
    const expected = keyAt("hevc", { height: 1080, width: 1920 });

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    try {

      CONFIG.streaming.captureCodecs = ["h264"];
      CONFIG.streaming.qualityPreset = "1080p";

      const next = { ...CONFIG, streaming: { ...CONFIG.streaming, captureCodecs: [ "h264", "hevc" ] } };

      assert.equal(getEffectiveCaptureCodec(next.streaming.captureCodecs), "hevc", "precondition: the saved allowlist's effective codec is HEVC");
      assert.equal(isPrerollReady(baseline), true, "precondition: the candidate preset's baseline variant is ready");
      assert.equal(isPrerollReady(expected), false, "precondition: and its HEVC variant is not");

      const rejections = await handler([{ current: next.streaming.captureCodecs, path: "streaming.captureCodecs", previous: CONFIG.streaming.captureCodecs }],
        next);

      await flushMicrotasks();

      assert.deepEqual(rejections, [], "the handler refuses nothing");
      assert.deepEqual(encoder.runs.map((run) => run.key), [expected], "the handler asked for the allowlist's codec at the candidate's preset");
    } finally {

      CONFIG.streaming.captureCodecs = originalCodecs;
      CONFIG.streaming.qualityPreset = originalPreset;
      setGpuCapabilities(makeGpuCapabilities());
      encoder.releaseAll();
    }
  });

  test("the module registers the settings handler under the streaming. prefix and the segment duration's own leaf when it loads", () => {

    // No other module registers either, and a second registration would throw at load, so a handler under each is this module's own.
    assert.equal(hasConfigChangeHandler("streaming."), true);
    assert.equal(hasConfigChangeHandler("hls.segmentDuration"), true, "the leaf routes the one hls setting without taking every hls save");
  });

  test("the settings handler asks for the preset's variant at the candidate's cadence or level when a save changes the segment duration, frame rate or bitrate",
    async () => {

      /* Each save moves the key a new stream at the running preset wants - the segment duration its cadence, the frame rate and the video bitrate its level - so
       * the handler asks for the candidate's variant, which no earlier row readied.
       */
      const preset = getPresetViewport(CONFIG);
      const saves: { change: ConfigChange; next: Config }[] = [
        { change: { current: 4, path: "hls.segmentDuration", previous: CONFIG.hls.segmentDuration }, next: { ...CONFIG, hls: { ...CONFIG.hls, segmentDuration: 4 } } },
        { change: { current: 30, path: "streaming.frameRate", previous: CONFIG.streaming.frameRate },
          next: { ...CONFIG, streaming: { ...CONFIG.streaming, frameRate: 30 } } },
        { change: { current: 30000000, path: "streaming.videoBitsPerSecond", previous: CONFIG.streaming.videoBitsPerSecond },
          next: { ...CONFIG, streaming: { ...CONFIG.streaming, videoBitsPerSecond: 30000000 } } }
      ];

      for(const { change, next } of saves) {

        const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
        const expected = keyAt("h264", preset, snapshotStreamSettings(next));

        try {

          assert.notDeepEqual(expected, presetVariantKey("h264"), "precondition: the save of " + change.path + " moves the preset's key");
          assert.equal(isPrerollReady(expected), false, "precondition: the moved key's variant is not ready");

          // Sequential by definition: each save's asks are read off its own encoder before the next save runs.
          // eslint-disable-next-line no-await-in-loop
          assert.deepEqual(await createPrerollSettingsHandler(encoder)([change], next), [], "the handler refuses nothing");

          // eslint-disable-next-line no-await-in-loop
          await flushMicrotasks();

          assert.deepEqual(startedKeys(encoder), [expected], "a save of " + change.path + " asks for the preset's variant at the candidate's key");
        } finally {

          encoder.releaseAll();
        }
      }
    });

  test("a variant's encode declares the capture's profile and the key's level, no B-frames, and keyframes at the key's cadence alone", async () => {

    // The source runs at a constant 30 frames a second, so a group as long as the cadence is thirty frames a second of it.
    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });
    const h264 = keyAt("h264", { height: 620, width: 1100 }, makeStreamSettings({ segmentDuration: 3 }));
    const hevc = keyAt("hevc", { height: 620, width: 1100 }, makeStreamSettings({ segmentDuration: 5 }));
    const after = (args: readonly string[], flag: string): readonly string[] => args.slice(args.indexOf(flag), args.indexOf(flag) + 2);

    assert.equal(await ensurePrerollVariant(h264, encoder), true, "precondition: the H.264 variant is ready");
    assert.equal(await ensurePrerollVariant(hevc, encoder), true, "precondition: the HEVC variant is ready");

    const [ h264Args = [], hevcArgs = [] ] = encoder.runs.map((run) => run.args);

    assert.deepEqual([ after(h264Args, "-profile:v"), after(h264Args, "-level") ], [ [ "-profile:v", "high" ], [ "-level", h264.level ] ],
      "H.264 declares High at the key's level");
    assert.deepEqual([ after(hevcArgs, "-profile:v"), after(hevcArgs, "-x265-params") ],
      [ [ "-profile:v", "main" ], [ "-x265-params", "level-idc=" + hevc.level + ":high-tier=0:scenecut=0" ] ],
      "HEVC declares Main at the key's level in the Main tier, and cuts no keyframe of its own at a scene change");
    assert.deepEqual([ after(h264Args, "-g"), after(hevcArgs, "-g") ], [ [ "-g", "90" ], [ "-g", "150" ] ], "each group is its key's cadence in frames");
    assert.deepEqual([ after(h264Args, "-bf"), after(hevcArgs, "-bf") ], [ [ "-bf", "0" ], [ "-bf", "0" ] ], "and neither codec encodes B-frames");
  });

  test("two cadences of one codec and surface are two variants, and each route serves its own", async () => {

    // The two outputs carry the same fragment count at other durations, so their segments differ byte for byte and a route that served the other's would show.
    const twoSecond = makeSyntheticFmp4(FRAGMENT_DURATIONS);
    const sixSecond = makeSyntheticFmp4(FRAGMENT_DURATIONS.map(() => 6));
    const short = keyAt("h264", { height: 630, width: 1120 }, makeStreamSettings({ segmentDuration: 2 }));
    const long = keyAt("h264", { height: 630, width: 1120 }, makeStreamSettings({ segmentDuration: 6 }));

    assert.equal(await ensurePrerollVariant(short, makeSyntheticPrerollEncoder({ output: twoSecond })), true, "precondition: the two-second variant is ready");
    assert.equal(await ensurePrerollVariant(long, makeSyntheticPrerollEncoder({ output: sixSecond })), true, "precondition: the six-second variant is ready");
    assert.notEqual(prerollVariantId(short), prerollVariantId(long), "the two keys spell two ids");
    assert.deepEqual([ getPrerollSegmentDuration(short, 0), getPrerollSegmentDuration(long, 0) ], [ 2, 6 ], "and each holds its own segments");

    const stub = makeExpressStub();

    setupPrerollRoutes(stub.app as Express);

    const segmentRoute = stub.routes.find((route) => route.path === "/preroll/:codec/:surface/:cadence/:level/:pass/:segment");

    assert.ok(segmentRoute, "the segment route is registered");

    for(const [ key, output ] of [ [ short, twoSecond ], [ long, sixSecond ] ] as const) {

      const exchange = makeReqRes({ params: { cadence: String(key.cadence), codec: key.codec, level: key.level, pass: "1",
        segment: "segment0.m4s", surface: "1120x630" } });

      void segmentRoute.handler(exchange.req, exchange.res);

      assert.ok((exchange.send.mock.calls[0]?.arguments[0] as Buffer).equals(fragmentBytes(output, 0)), "the " + String(key.cadence) + "-second route serves its own");
    }
  });

  test("the chooser prefers a ready variant of the stream's own cadence and level over a nearer one, and falls back to the nearest without one", async () => {

    /* The surfaces and the cadences are ones no other row uses. The own variant sits far from the target and the other one beside it, so a chooser that ranked by
     * area alone would answer the near one for both preferred keys, and one that never fell back would answer null for the key with no own variant.
     */
    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });
    const own: PrerollVariantKey = { cadence: 7, codec: "h264", height: 100, level: "3.1", width: 200 };
    const near: PrerollVariantKey = { cadence: 8, codec: "h264", height: 610, level: "3.1", width: 1100 };

    assert.equal(await ensurePrerollVariant(own, encoder), true, "precondition: the own variant is ready");
    assert.equal(await ensurePrerollVariant(near, encoder), true, "precondition: the near variant is ready");

    assert.deepEqual(choosePrerollVariant({ ...own, height: 600, width: 1100 }), own, "the stream's own cadence and level win over a nearer surface");
    assert.deepEqual(choosePrerollVariant({ ...own, cadence: 9, height: 600, width: 1100 }), near, "and without one the nearest ready variant answers");
  });

  test("the chooser breaks an equal-distance tie toward the larger surface, whichever was stored first", async () => {

    /* 6912x3936 is 27205632 pixels, equidistant from 7680x4320 at 33177600 and 6144x3456 at 21233664, surfaces no other row uses. The chooser answers the
     * nearest ready variant of the preferred codec, so a variant an earlier row left nearer the target than these would itself be the answer, and the assertions
     * below would fail rather than pass without the tie deciding. The baseline's variants are readied larger first and the HEVC variants smaller first, so a
     * nearness check that kept the first of equally near variants answers the smaller HEVC one, and one that let a later variant replace an equally near one
     * answers the smaller baseline one.
     */
    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4(FRAGMENT_DURATIONS) });
    const larger = (codec: PrerollVariantKey["codec"]): PrerollVariantKey => ({ ...BEYOND_TABLE, codec, height: 4320, width: 7680 });
    const smaller = (codec: PrerollVariantKey["codec"]): PrerollVariantKey => ({ ...BEYOND_TABLE, codec, height: 3456, width: 6144 });
    const target = (codec: PrerollVariantKey["codec"]): PrerollVariantKey => ({ ...BEYOND_TABLE, codec, height: 3936, width: 6912 });

    assert.equal((7680 * 4320) - (6912 * 3936), (6912 * 3936) - (6144 * 3456), "precondition: 6912x3936 is equidistant from each in area");

    await ensurePrerollVariant(larger("h264"), encoder);
    await ensurePrerollVariant(smaller("h264"), encoder);
    await ensurePrerollVariant(smaller("hevc"), encoder);
    await ensurePrerollVariant(larger("hevc"), encoder);

    assert.ok([ larger("h264"), smaller("h264"), smaller("hevc"), larger("hevc") ].every((key) => isPrerollReady(key)),
      "precondition: the baseline's variants were readied larger first and the HEVC variants smaller first");
    assert.deepEqual(choosePrerollVariant(target("h264")), larger("h264"), "the baseline's tie, its larger variant stored first, goes to the larger surface");
    assert.deepEqual(choosePrerollVariant(target("hevc")), larger("hevc"), "and so does the HEVC tie, its smaller variant stored first");
  });

  test("a failed encode answers false and stores nothing, and a later ask for the variant encodes again", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const key: PrerollVariantKey = keyAt("h264", { height: 540, width: 960 });

    try {

      const failed = ensurePrerollVariant(key, encoder);

      await flushMicrotasks();
      encoder.runs[0]?.release(new Error("The encoder crashed."));

      assert.equal(await failed, false, "the failed ask answers false");
      assert.equal(isPrerollReady(key), false, "and no variant was stored");
      assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Preroll %s generation failed: %s.", prerollVariantId(key), "The encoder crashed." ]],
        "one warning names the variant and the cause");

      const retried = ensurePrerollVariant(key, encoder);

      await flushMicrotasks();

      assert.equal(encoder.runs.length, 2, "a later ask encodes again rather than finding the failed encode");

      encoder.runs[1]?.release();

      assert.equal(await retried, true, "and answers true once that encode completes");
      assert.equal(isPrerollReady(key), true, "with the variant stored");
    } finally {

      encoder.releaseAll();
    }
  });

  test("the routes serve a generated variant at the exact URLs it names, and answer 404 for a surface, cadence, level or pass the cache never held or cannot read",
    async () => {

      const output = makeSyntheticFmp4(FRAGMENT_DURATIONS);
      const key: PrerollVariantKey = keyAt("h264", { height: 1152, width: 2048 });

      assert.equal(await ensurePrerollVariant(key, makeSyntheticPrerollEncoder({ output })), true, "precondition: the 2048x1152 variant is ready");

      const stub = makeExpressStub();

      setupPrerollRoutes(stub.app as Express);

      // Requests a path the way Express routes it: the first registered pattern whose segments match, each parameter bound to the segment in its place.
      const request = (path: string): ReturnType<typeof makeReqRes> => {

        const segments = path.split("/");

        for(const route of stub.routes) {

          const params: Record<string, string> = {};
          const pattern = route.path.split("/");
          const matches = (pattern.length === segments.length) && pattern.every((part, index) => {

            if(part.startsWith(":")) {

              params[part.slice(1)] = segments[index] ?? "";

              return true;
            }

            return part === segments[index];
          });

          if(matches) {

            const exchange = makeReqRes({ params });

            void route.handler(exchange.req, exchange.res);

            return exchange;
          }
        }

        throw new Error("No preroll route matches " + path + ".");
      };

      const init = request(buildPrerollInitUri("", key));

      assert.equal(init.status.mock.callCount(), 0, "the init URI the variant names answers 200");
      assert.ok((init.send.mock.calls[0]?.arguments[0] as Buffer).equals(syntheticInitSegment()), "with the variant's init segment");

      const lastEntry = buildPrerollEntries({ baseUrl: "", prerollSegmentCount: FRAGMENT_DURATIONS.length, startIndex: 0, variant: key }).at(-1);
      const segment = request(lastEntry?.url ?? "");

      assert.equal(segment.status.mock.callCount(), 0, "the last segment URL the variant names answers 200");
      assert.ok((segment.send.mock.calls[0]?.arguments[0] as Buffer).equals(fragmentBytes(output, FRAGMENT_DURATIONS.length - 1)), "with that segment's bytes");

      const timing = String(key.cadence) + "/" + key.level + "/1";

      // A path naming a pass of thirty segments, a length no encode here holds, finds no variant, so a URL cached from a pass of another length is never served.
      for(const path of [ buildPrerollInitUri("", keyAt("h264", { height: 1080, width: 2048 })), "/preroll/h264/2048x1152p/" + timing + "/init.mp4",
        "/preroll/av1/2048x1152/" + timing + "/init.mp4", "/preroll/hevc/2048x1152/" + timing + "/segment0.m4s", "/preroll/h264/2048x1152/x/" + key.level + "/1/init.mp4",
        "/preroll/h264/2048x1152/" + String(key.cadence) + "/50/1/init.mp4", "/preroll/h264/2048x1152/" + String(key.cadence + 1) + "/" + key.level + "/1/init.mp4",
        "/preroll/h264/2048x1152/" + String(key.cadence) + "/" + key.level + "/30/init.mp4",
        "/preroll/h264/2048x1152/" + String(key.cadence) + "/" + key.level + "/30/segment0.m4s" ]) {

        const missing = request(path);

        assert.equal(missing.status.mock.calls[0]?.arguments[0], 404, path + " answers 404");
        assert.equal(missing.send.mock.calls[0]?.arguments[0], "Preroll not available.", "with the no-variant body");
      }
    });
});

describe("the settle gate", () => {

  test("an ask waits while a capture stream is younger than the settle period, and starts the instant it settles once its status reads healthy", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = registerCapture({ startMonotonic: clock.monotonic() });

      try {

        const asked = ensurePrerollVariant(gateKey(201), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "the ask waits behind a capture stream that has just registered");

        clock.advance(PREROLL_SETTLE_MS / 2);
        setHealth({ entry, health: "healthy" });
        clock.advance((PREROLL_SETTLE_MS / 2) - 1);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "and still waits a millisecond short of the settle period, with its status healthy");

        clock.advance(1);
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(201)], "the settle timer starts it the instant the stream settles");

        encoder.releaseAll();

        assert.equal(await asked, true, "and the ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  /* The settle period is a difference of the stream clock's monotonic readings, so a step of the time of day between a capture stream's registration and an ask
   * beside it moves neither the ask's wait nor its start: a step forward settles no stream early, and a step back holds none an hour past its period. The ask comes
   * after the step, so its drain reads the gate across it.
   */
  for(const [ direction, stepMs, height ] of [ [ "forward", WALL_STEP_MS, 216 ], [ "back", -WALL_STEP_MS, 217 ] ] as const) {

    test("an ask beside a capture stream younger than the settle period waits for the period and starts at it when the time of day steps " + direction +
      " an hour", async () => {

      const clock = new TestClock(BASE_TIME_MS);
      const restore = useStreamsOnClock(clock);

      try {

        const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
        const entry = registerCapture({ health: "healthy", startMonotonic: clock.monotonic() });

        try {

          clock.stepWall(stepMs);

          const asked = ensurePrerollVariant(gateKey(height), encoder);

          clock.advance(PREROLL_SETTLE_MS - 1);
          await flushMicrotasks();

          assert.equal(encoder.runs.length, 0, "the ask waits a millisecond short of the settle period");

          clock.advance(1);
          await flushMicrotasks();

          assert.deepEqual(startedKeys(encoder), [gateKey(height)], "and starts the instant the stream settles");

          encoder.releaseAll();

          assert.equal(await asked, true, "and the ask resolves ready");
        } finally {

          encoder.releaseAll();
          removeStream(entry);
        }
      } finally {

        restore();
      }
    });
  }

  test("a capture stream past the settle period with no status holds an ask, and the settle timer looks again one settle period on", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = registerCapture({ startMonotonic: clock.monotonic() - PREROLL_SETTLE_MS });

      try {

        const asked = ensurePrerollVariant(gateKey(202), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "a stream with no status has not settled, whatever its age");

        setHealth({ entry, health: "healthy" });
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "a status arriving is no event the scheduler hears, so the ask waits for the timer");

        clock.advance(PREROLL_SETTLE_MS - 1);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "and the timer does not look again before one settle period has passed");

        clock.advance(1);
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(202)], "the timer one settle period after the deferral finds the stream settled and starts the ask");

        encoder.releaseAll();

        assert.equal(await asked, true, "and the ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  test("a capture stream past the settle period whose status is not healthy holds an ask, and the timer looks again each settle period until it is", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = registerCapture({ health: "recovering", startMonotonic: clock.monotonic() - PREROLL_SETTLE_MS });

      try {

        const asked = ensurePrerollVariant(gateKey(203), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "a recovering stream has not settled");

        clock.advance(PREROLL_SETTLE_MS);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "the timer finds it still recovering, so the ask still waits");

        setHealth({ entry, health: "healthy" });
        clock.advance(PREROLL_SETTLE_MS - 1);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "the re-armed timer does not look again before one settle period has passed");

        clock.advance(1);
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(203)], "the re-armed timer finds it healthy and starts the ask");

        encoder.releaseAll();

        assert.equal(await asked, true, "and the ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  test("a native stream never holds the scheduler back, so asks start at once and at the full cap beside one that has just registered", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = makeRegistryEntry({ identity: makeNativeIdentity() });

      registerStream(entry);

      try {

        const asks = [ ensurePrerollVariant(gateKey(204), encoder), ensurePrerollVariant(gateKey(205), encoder) ];

        await flushMicrotasks();

        assert.equal(encoder.inFlight, PREROLL_ENCODE_CONCURRENCY, "every ask started at once, the native stream young and with no status");

        encoder.releaseAll();

        assert.deepEqual(await Promise.all(asks), [ true, true ], "and every ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  test("capture streams settling at different instants hold an ask until the last one settles, the timer re-armed after each earlier one", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const first = registerCapture({ health: "healthy", startMonotonic: clock.monotonic() });
      const stagger = PREROLL_SETTLE_MS / 4;

      clock.advance(stagger);

      const second = registerCapture({ health: "healthy", startMonotonic: clock.monotonic() });

      try {

        const asked = ensurePrerollVariant(gateKey(206), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "the ask waits behind the young streams");

        clock.advance(PREROLL_SETTLE_MS - stagger);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "the first stream's settle instant finds the second still young, so the ask waits");

        clock.advance(stagger - 1);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "and still waits a millisecond short of the second stream's settle instant");

        clock.advance(1);
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(206)], "the timer re-armed for the second stream's settle instant starts the ask");

        encoder.releaseAll();

        assert.equal(await asked, true, "and the ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(first);
        removeStream(second);
      }
    } finally {

      restore();
    }
  });

  test("asks run one at a time beside a settled capture stream, and at the full cap with no stream registered", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const beside = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const alone = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = registerCapture({ health: "healthy", startMonotonic: clock.monotonic() - PREROLL_SETTLE_MS });

      try {

        const besideAsks = [ ensurePrerollVariant(gateKey(207), beside), ensurePrerollVariant(gateKey(208), beside) ];

        await flushMicrotasks();

        assert.equal(beside.inFlight, 1, "one encode runs beside the settled stream");

        beside.runs[0]?.release();
        await flushMicrotasks();

        assert.equal(beside.runs.length, 2, "the freed slot starts the queued ask");

        beside.releaseAll();

        assert.deepEqual(await Promise.all(besideAsks), [ true, true ], "every ask resolves ready");
        assert.equal(beside.peakInFlight, 1, "and never two at once beside the stream");

        removeStream(entry);

        const aloneAsks = [ ensurePrerollVariant(gateKey(209), alone), ensurePrerollVariant(gateKey(210), alone) ];

        await flushMicrotasks();

        assert.equal(alone.inFlight, PREROLL_ENCODE_CONCURRENCY, "with no stream registered, the asks start at once");

        alone.releaseAll();

        assert.deepEqual(await Promise.all(aloneAsks), [ true, true ], "and every ask resolves ready");
      } finally {

        beside.releaseAll();
        alone.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  test("a capture stream registering mid-encode cancels nothing: the running encode's variant is stored while an ask queued after it stays held", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      let entry: StreamRegistryEntry | undefined;

      try {

        const running = ensurePrerollVariant(gateKey(214), encoder);

        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(214)], "precondition: with no stream registered the encode starts at once");

        entry = registerCapture({ startMonotonic: clock.monotonic() });

        const held = ensurePrerollVariant(gateKey(215), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 1, "the ask made beside the young stream is held");

        encoder.runs[0]?.release();

        assert.equal(await running, true, "the running encode completes");
        assert.equal(isPrerollReady(gateKey(214)), true, "and its variant is stored and ready");

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 1, "while the queued ask stays held behind the young stream");

        removeStream(entry);
        drainPrerollEncodes();
        encoder.releaseAll();

        assert.equal(await held, true, "and the held ask resolves ready once the stream has gone");
      } finally {

        encoder.releaseAll();

        if(entry) {

          removeStream(entry);
        }
      }
    } finally {

      restore();
    }
  });

  test("drainPrerollEncodes starts an ask the gate held once the capture stream holding it has left the registry", async () => {

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = registerCapture({ startMonotonic: clock.monotonic() });

      try {

        const asked = ensurePrerollVariant(gateKey(211), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "precondition: the ask waits behind the young stream");

        removeStream(entry);
        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "the stream's removal alone reaches no drain, so the ask still waits");

        drainPrerollEncodes();
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(211)], "the drain finds no capture stream and starts the ask");

        encoder.releaseAll();

        assert.equal(await asked, true, "and the ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  test("terminating the young capture stream that held an ask starts it, so the termination path reaches the drain", async (t) => {

    t.mock.method(LOG, "info", () => { /* The termination summary is not what this row reads. */ });

    const clock = new TestClock(BASE_TIME_MS);
    const restore = useStreamsOnClock(clock);

    try {

      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const entry = registerCapture({ health: "healthy", startMonotonic: clock.monotonic() });

      try {

        const asked = ensurePrerollVariant(gateKey(213), encoder);

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "precondition: the ask waits behind the young stream");

        terminateStream(entry.id, entry.info.storeKey, "settle gate test");
        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [gateKey(213)], "the termination left no capture stream and started the ask at once");

        encoder.releaseAll();

        assert.equal(await asked, true, "and the ask resolves ready");
      } finally {

        encoder.releaseAll();
        removeStream(entry);
      }
    } finally {

      restore();
    }
  });

  test("once graceful shutdown has begun the drain starts nothing, and the ask starts when the drain runs after shutdown is cleared", async () => {

    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    let asked: Promise<boolean> | undefined;

    setGracefulShutdown(true);

    try {

      asked = ensurePrerollVariant(gateKey(212), encoder);
      await flushMicrotasks();

      assert.equal(encoder.runs.length, 0, "an ask made after shutdown began starts nothing, with no stream registered");

      drainPrerollEncodes();
      await flushMicrotasks();

      assert.equal(encoder.runs.length, 0, "and neither does a drain");
    } finally {

      setGracefulShutdown(false);
    }

    try {

      drainPrerollEncodes();
      await flushMicrotasks();

      assert.deepEqual(startedKeys(encoder), [gateKey(212)], "the drain after shutdown is cleared starts the queued ask, so the shutdown is what held it");

      encoder.releaseAll();

      assert.equal(await asked, true, "and the ask resolves ready");
    } finally {

      encoder.releaseAll();
    }
  });
});

describe("the learned-size asks", () => {

  // The fitted surface the learned sources share in the row "ensureLearnedPrerollVariants asks once for a fitted surface sources share", beneath the 720p preset
  // and above the smallest preset. No other row readies a variant at this size, so that row reads the fitted variant unready at its start.
  const SHARED_FIT = { height: 562, width: 1000 };

  test("prerollKeysForSurface names the baseline's key, and the effective codec's after it when the settings' allowlist makes it another", () => {

    const surface = { height: 562, width: 1000 };

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    try {

      assert.deepEqual(prerollKeysForSurface({ settings: makeStreamSettings({ captureCodecs: [ "h264", "hevc" ] }), surface }),
        [ keyAt("h264", surface), keyAt("hevc", surface) ], "an allowlist whose effective codec is HEVC names the baseline's key and then HEVC's");
      assert.deepEqual(prerollKeysForSurface({ settings: makeStreamSettings({ captureCodecs: ["h264"] }), surface }), [keyAt("h264", surface)],
        "an allowlist of the baseline alone names the baseline's key alone");
    } finally {

      setGpuCapabilities(makeGpuCapabilities());
    }
  });

  test("ensureLearnedPrerollVariants asks once for a fitted surface sources share, and for nothing where a source's surface is the preset's or forced",
    async () => {

      /* The exclusions are read under the 480p preset with HEVC effective, whose HEVC variant no row before this one readies: every learned size fills that
       * preset, the smallest, so each surface is the preset's, and under the capture-at-preset setting each is forced, and an ask made for any such surface would
       * run that variant's encode, which the gated encoder records. The fitted ask is read under the 720p preset with the baseline alone.
       */
      const disposeHealth = await useLearnedSizeStore();
      const excluded = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const smallest = makeStreamSettings({ captureCodecs: [ "h264", "hevc" ], qualityPreset: "480p" });

      try {

        recordDeliveredSize("nbc", getSourceDomain("nbc"), SHARED_FIT);
        recordDeliveredSize("cbs", getSourceDomain("cbs"), SHARED_FIT);
        recordDeliveredSize("abc", getSourceDomain("abc"), { height: 720, width: 1280 });

        assert.deepEqual(listDeliveredSizeSources().toSorted(), [ "abc", "cbs", "nbc" ], "precondition: the recorded sources hold records");

        setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

        try {

          assert.equal(isPrerollReady(keyAt("hevc", { height: 480, width: 854 })), false, "precondition: the 480p preset's HEVC variant is not ready");

          // Each call is read before it is awaited, so an ask it wrongly made fails the assertion rather than holding the row on the gated encoder.
          const presetAsks = ensureLearnedPrerollVariants({ encoder: excluded, settings: smallest });

          await flushMicrotasks();

          assert.equal(excluded.runs.length, 0, "every learned size fills the smallest preset, so no surface is fitted and nothing is asked");

          const forcedAsks = ensureLearnedPrerollVariants({ encoder: excluded, settings: makeStreamSettings({ ...smallest, captureAtPreset: true }) });

          await flushMicrotasks();

          assert.equal(excluded.runs.length, 0, "under the capture-at-preset setting every learned source is forced, so nothing is asked");

          await Promise.all([ presetAsks, forcedAsks ]);
        } finally {

          setGpuCapabilities(makeGpuCapabilities());
        }

        assert.equal(isPrerollReady(keyAt("h264", SHARED_FIT)), false, "precondition: the shared fit's variant is not ready");

        const asked = ensureLearnedPrerollVariants({ encoder, settings: makeStreamSettings({ captureCodecs: ["h264"], qualityPreset: "720p" }) });

        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [keyAt("h264", SHARED_FIT)],
          "the fit the sources share is asked for once, and the source whose learned size fills the preset asks for nothing");

        encoder.releaseAll();
        await asked;

        assert.equal(isPrerollReady(keyAt("h264", SHARED_FIT)), true, "and the call resolves once the fitted variant is ready");
      } finally {

        excluded.releaseAll();
        encoder.releaseAll();
        await disposeHealth();
      }
    });

  test("ensureLearnedPrerollVariants asks once for a floored surface beneath a larger preset, and for nothing where the floor is the preset's own",
    async () => {

      /* The row reads its asks under HEVC effective because an earlier scheduler row readies the 480p preset's baseline variant, which is the floor's, and the
       * variant cache has no reset, so an ask for the floor's baseline variant starts no encode and the gated encoder would read nothing whether or not the ask
       * was made. No row before this one readies the floor's HEVC variant, so an ask for the floored surface runs that variant's encode, which the gated
       * encoder records.
       */
      const disposeHealth = await useLearnedSizeStore();
      const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const floor = { height: 480, width: 854 };

      setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

      try {

        recordDeliveredSize("nbc", getSourceDomain("nbc"), { height: 360, width: 640 });

        assert.ok(isPrerollReady(keyAt("h264", floor)), "precondition: the floor's baseline variant is ready, so an ask for it runs no encode");
        assert.equal(isPrerollReady(keyAt("hevc", floor)), false, "precondition: the floor's HEVC variant is not ready");

        // Each call is read before it is awaited, so an ask it wrongly made fails the assertion rather than holding the row on the gated encoder.
        const smallestAsks = ensureLearnedPrerollVariants({ encoder, settings: makeStreamSettings({ captureCodecs: [ "h264", "hevc" ], qualityPreset: "480p" }) });

        await flushMicrotasks();

        assert.equal(encoder.runs.length, 0, "under the smallest preset the floored surface is the preset's own, so nothing is asked");

        await smallestAsks;

        const asked = ensureLearnedPrerollVariants({ encoder, settings: makeStreamSettings({ captureCodecs: [ "h264", "hevc" ], qualityPreset: "720p" }) });

        await flushMicrotasks();

        assert.deepEqual(startedKeys(encoder), [keyAt("hevc", floor)], "beneath the 720p preset the floored surface is asked for once");

        encoder.releaseAll();
        await asked;

        assert.equal(isPrerollReady(keyAt("hevc", floor)), true, "and the call resolves once the floor's variant is ready");
      } finally {

        setGpuCapabilities(makeGpuCapabilities());
        encoder.releaseAll();
        await disposeHealth();
      }
    });

  test("ensureLearnedPrerollVariants asks for a surface equal to the preset in one dimension alone", async () => {

    // Each surface equals the 1080p preset in one dimension only, so an ask that compared only the width or only the height would skip one of them.
    const disposeHealth = await useLearnedSizeStore();
    const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
    const fullHeight = { height: 1080, width: 1200 };
    const fullWidth = { height: 800, width: 1920 };

    try {

      recordDeliveredSize("nbc", getSourceDomain("nbc"), fullWidth);
      recordDeliveredSize("cbs", getSourceDomain("cbs"), fullHeight);

      assert.equal(isPrerollReady(keyAt("h264", fullWidth)), false, "precondition: the variant of the surface as wide as the preset is not ready");
      assert.equal(isPrerollReady(keyAt("h264", fullHeight)), false, "precondition: the variant of the surface as tall as the preset is not ready");

      const asked = ensureLearnedPrerollVariants({ encoder, settings: makeStreamSettings({ captureCodecs: ["h264"], qualityPreset: "1080p" }) });

      await flushMicrotasks();

      assert.deepEqual(startedKeys(encoder), [ keyAt("h264", fullWidth), keyAt("h264", fullHeight) ],
        "the surface as wide as the preset and the surface as tall as it are each asked for");

      encoder.releaseAll();
      await asked;
    } finally {

      encoder.releaseAll();
      await disposeHealth();
    }
  });

  test("a save of the capture-at-preset setting alone asks for each learned source's fitted variant when it turns the setting off, and none when it turns it on",
    async () => {

      const disposeHealth = await useLearnedSizeStore();
      const onEncoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const offEncoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
      const fit = { height: 620, width: 1100 };

      try {

        recordDeliveredSize("nbc", getSourceDomain("nbc"), fit);

        assert.ok(isPrerollReady(presetVariantKey("h264")), "precondition: the running preset's baseline variant is ready, so the preset ask runs no encode");
        assert.equal(isPrerollReady(keyAt("h264", fit)), false, "precondition: the learned fit's variant is not ready");

        const on = candidateWith({ captureAtPreset: true, captureCodecs: ["h264"] });

        await createPrerollSettingsHandler(onEncoder)([{ current: true, path: "streaming.captureAtPreset", previous: false }], on);
        await flushMicrotasks();

        assert.equal(onEncoder.runs.length, 0, "turning the setting on forces every learned source, so no fitted variant is asked for");

        const off = candidateWith({ captureAtPreset: false, captureCodecs: ["h264"] });

        await createPrerollSettingsHandler(offEncoder)([{ current: false, path: "streaming.captureAtPreset", previous: true }], off);
        await flushMicrotasks();

        assert.deepEqual(startedKeys(offEncoder), [keyAt("h264", fit)], "turning it off asks for the learned source's fitted variant");

        offEncoder.releaseAll();
        await flushMicrotasks();

        assert.equal(isPrerollReady(keyAt("h264", fit)), true, "which completes");
      } finally {

        onEncoder.releaseAll();
        offEncoder.releaseAll();
        await disposeHealth();
      }
    });
});
