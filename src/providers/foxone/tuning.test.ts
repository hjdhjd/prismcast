/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the Fox provider's channel discovery and its manifest verifier. The guide is non-virtualized, so each evaluate of the channel reader
 * reads every row rendered so far, which is what makes the provider drivable from the general page double answering each read with a canned list of guide rows, and
 * a read holds for the settle's quiet window, so the rows run on mocked timers.
 *
 * Discovery reads the guide on every call and replaces the cached lineup whole when the read finds channels on a page still open, so the rows read the guide
 * again and tell the reads apart by what each carries, and a row that stops a walk holds the double's guide wait or its read open and closes the page before
 * answering it. The tune path is the one caller that wants the held lineup instead: its category resolution checks the cache itself and walks the guide only
 * when the cache is cold, which a row asserts by counting the reads a warm resolution makes, and it answers the first category member in DOM order. The verifier
 * rows read the category branch, which reads the cached lineup. Every station code and call sign here is invented for these rows.
 *
 * The guide's waits and the tune's wait for the player to decode hold their windows on the shared page wait, which the rows drive on mocked timers, apart from
 * the walk whose guide is still loading, which runs on a test clock the row hands its entry, because the page wait measures its stall on the monotonic
 * reading, which the mocked timers never move.
 */

import type { ChannelSelectionProfile, DiscoveredChannel, Nullable } from "../../types/index.ts";
import type { FakePage, FakePageOptions, PendingPageCall } from "../../testing.helpers.ts";
import { LOG, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../utils/index.ts";
import { afterEach, describe, test } from "node:test";
import { makeFakePage, mockPagePauses, rowClock, settleOnMockTimers } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { DISCOVERY_WALK_TIMEOUT } from "../../browser/tuning/shared.ts";
import assert from "node:assert/strict";
import { foxProvider } from "./tuning.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";

// One guide row as the channel reader returns it: the logo button's station code, the internal code from the first program's impression id, and the lock.
interface FoxRow {

  readonly internalCode: string;
  readonly locked: boolean;
  readonly stationCode: string;
}

// A guide read carrying the category title every Fox-owned affiliate shares, resolved per market to its call sign, beside national channels.
const FULL_GUIDE: readonly FoxRow[] = [
  { internalCode: "WQQC", locked: false, stationCode: "FOXD2C" },
  { internalCode: "FNC", locked: false, stationCode: "FNC" },
  { internalCode: "FS1", locked: true, stationCode: "FS1" }
];

// A later guide read over the same account: a channel the full guide lacks joins it, and the affiliate and FS1 leave.
const LATE_GUIDE: readonly FoxRow[] = [
  { internalCode: "FNC", locked: false, stationCode: "FNC" },
  { internalCode: "BTN", locked: false, stationCode: "BTN" }
];

// A guide carrying the category more than once, its first member in DOM order sorting after the later one by call sign, so only DOM order makes it the first.
const REPEATED_CATEGORY_GUIDE: readonly FoxRow[] = [
  { internalCode: "WQQC", locked: false, stationCode: "FOXD2C" },
  { internalCode: "FNC", locked: false, stationCode: "FNC" },
  { internalCode: "WAAC", locked: false, stationCode: "FOXD2C" }
];

// Master manifest URLs in the shape the verifier decodes, the second-to-last path segment carrying the call sign: one for the market's affiliate, and one for
// a national channel outside the category.
const AFFILIATE_MANIFEST_URL = "https://cdn.example.test/abc123/prod/wqqc-ue2/index.m3u8";
const NATIONAL_MANIFEST_URL = "https://cdn.example.test/abc123/prod/fnc-ue2/index.m3u8";

/**
 * Builds a page double whose grid wait settles at once and whose channel read answers with the rows given.
 * @param rows - The guide rows the read answers with.
 * @param handlers - The handlers a row answers the grid wait or the read with itself, in place of the double's own.
 * @returns The page double.
 */
function makeGuidePage(rows: readonly FoxRow[], handlers: Pick<FakePageOptions, "onEvaluate" | "onWaitForSelector"> = {}): FakePage {

  return makeFakePage({

    documentReadyState: "complete",
    onEvaluate: (call) => { call.resolve(rows); },
    onWaitForSelector: (call) => { call.resolve({}); },
    ...handlers
  });
}

/**
 * Builds a read handler that hands the first read to the row held open and answers every later one, since a settling read reads the guide again.
 * @param onHeld - Receives the held read.
 * @param rows - What every later read answers.
 * @returns The handler.
 */
function holdFirstRead(onHeld: (call: PendingPageCall<unknown>) => void, rows: readonly FoxRow[]): NonNullable<FakePageOptions["onEvaluate"]> {

  return (call, index) => {

    if(index === 0) {

      onHeld(call);

      return;
    }

    call.resolve(rows);
  };
}

/**
 * Builds a guide read of the count given, each row a plain channel of its own.
 * @param count - How many rows the guide holds.
 * @returns The rows.
 */
function guideOf(count: number): FoxRow[] {

  return Array.from({ length: count }, (_, row) => ({ internalCode: "C" + String(row), locked: false, stationCode: "C" + String(row) }));
}

/**
 * Builds a page double whose read at each index answers the guide of that many rows, the last count repeating, as a guide that fills in after its first row does.
 * @param counts - How many rows each successive read finds.
 * @returns The page double.
 */
function makeFillingPage(counts: readonly number[]): FakePage {

  return makeGuidePage([], { onEvaluate: (call, index) => { call.resolve(guideOf(counts[Math.min(index, counts.length - 1)] ?? 0)); } });
}

/**
 * Builds a page double whose guide grows by a row at every read, so its count never holds.
 * @returns The page double.
 */
function makeGrowingPage(): FakePage {

  return makeGuidePage([], { onEvaluate: (call, index) => { call.resolve(guideOf(index + 1)); } });
}

/**
 * Projects a discovery result down to the selectors it reports.
 * @param channels - The discovery result.
 * @returns The selectors, in the order the result holds them.
 */
function selectorsOf(channels: Nullable<DiscoveredChannel[]>): string[] {

  return (channels ?? []).map((channel) => channel.channelSelector);
}

afterEach(() => {

  // The cached lineup is module state, so every row starts from the cleared state a browser restart produces.
  foxProvider.strategy.clearCache?.();
});

describe("Fox channel discovery", () => {

  test("reads the guide on every call with a complete lineup cached, and the new read replaces it", async (t) => {

    const settle = mockPagePauses(t);

    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));

    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "precondition: the first read left its lineup cached");

    const trimmed = makeGuidePage(FULL_GUIDE.slice(1, 2));
    const { channels: second } = await settle(foxProvider.discoverChannels(trimmed.page));

    assert.ok(trimmed.evaluations.length >= 1, "the second call read the guide");
    assert.deepEqual(selectorsOf(second), ["FNC"], "and answered what that read found");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), ["FNC"], "the read replaced the cached lineup");
  });

  test("an empty read answers an empty list and keeps the held lineup", async (t) => {

    const settle = mockPagePauses(t);

    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));

    const { channels: second } = await settle(foxProvider.discoverChannels(makeGuidePage([]).page));

    assert.deepEqual(second, [], "the empty read answers its own empty result");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "and the lineup the cache held stands");
  });

  test("the tune path's category resolution reads the cached lineup without walking the guide, and walks it only when the cache is cold", async (t) => {

    const settle = mockPagePauses(t);

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");

    const cold = makeGuidePage(FULL_GUIDE);

    assert.deepEqual(await settle(resolve("FOXD2C", cold.page)), { callSign: "WQQC" }, "a cold resolution walks the guide and answers the market's affiliate");
    assert.ok(cold.evaluations.length >= 1, "by reading the guide");

    const warm = makeGuidePage([]);

    assert.deepEqual(await settle(resolve("FOXD2C", warm.page)), { callSign: "WQQC" }, "a warm resolution answers from the cached lineup");
    assert.equal(warm.evaluations.length, 0, "without reading the guide at all");
  });

  test("a category carried more than once resolves to its first member in DOM order, cold and warm, and the cache lists its members in DOM order", async (t) => {

    const settle = mockPagePauses(t);

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");
    assert.deepEqual(await settle(resolve("FOXD2C", makeGuidePage(REPEATED_CATEGORY_GUIDE).page)), { callSign: "WQQC" },
      "a cold resolution answers the first member in DOM order");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "WAAC" ], "the cache lists the members, which share a name, in DOM order");
    assert.deepEqual(await settle(resolve("FOXD2C", makeGuidePage([]).page)), { callSign: "WQQC" }, "and a warm resolution answers the same member");
  });

  test("a cold resolution whose page closes during its walk still answers, and the cache stays cold", async () => {

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");

    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(FULL_GUIDE, { onEvaluate: holdFirstRead(read.resolve, FULL_GUIDE) });
    const resolution = resolve("FOXD2C", fake.page);
    const heldRead = await read.promise;

    fake.setClosed(true);
    heldRead.resolve(FULL_GUIDE);

    assert.deepEqual(await resolution, { callSign: "WQQC" }, "the resolution answers from the walk's own read");
    assert.equal(foxProvider.getCachedChannels(), null, "and that read never reached the cache");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    const settle = mockPagePauses(t);

    // The page closes while the read is out, so the walk finishes that read and fills its draft before it returns: the only rule standing between the draft and
    // the live cache is the closed page.
    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));

    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_GUIDE, { onEvaluate: holdFirstRead(read.resolve, LATE_GUIDE) });
    const walk = foxProvider.discoverChannels(fake.page);
    const heldRead = await settle(read.promise);

    fake.setClosed(true);
    heldRead.resolve(LATE_GUIDE);

    assert.deepEqual(selectorsOf((await settle(walk)).channels), [ "BTN", "FNC" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when its read lands after the close", async (t) => {

    const settle = mockPagePauses(t);

    // The page closes while the grid wait is out, so the read runs on a closed page and lands in the draft after the close.
    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));

    const wait = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_GUIDE, { onWaitForSelector: wait.resolve });
    const walk = foxProvider.discoverChannels(fake.page);
    const heldWait = await settle(wait.promise);

    fake.setClosed(true);
    heldWait.resolve({});

    assert.deepEqual(selectorsOf((await settle(walk)).channels), [ "BTN", "FNC" ], "the walk answers the read it made after the close");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "and the held lineup stands");
  });
});

describe("Fox's settling read", () => {

  test("a grid that fills in after its first row is read once its count has held, and marks the whole lineup", async (t) => {

    const settle = mockPagePauses(t);
    const { channels, complete } = await settle(foxProvider.discoverChannels(makeFillingPage([ 1, 4, 8, 13, 15 ]).page));

    assert.equal(channels.length, 15, "the read is the grid's last count");
    assert.equal(complete, true, "and it held, so it claims the whole lineup");
    assert.equal(foxProvider.getCachedChannels()?.length, 15, "which the cache serves");
  });

  test("a count that repeats for less than the quiet window starts over when it changes", async (t) => {

    const settle = mockPagePauses(t);
    const { channels } = await settle(foxProvider.discoverChannels(makeFillingPage([ 4, 4, 4, 8, 8, 8, 8, 15 ]).page));

    assert.equal(channels.length, 15, "a pause shorter than the quiet window never reads as settled");
  });

  test("a count of nothing holds like any other, and answers an empty read inside its second", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const { channels, complete } = await settleOnMockTimers(foxProvider.discoverChannels(makeFillingPage([0]).page), { stepMs: 50, timers: t.mock.timers });

    assert.deepEqual(channels, [], "the read found nothing");
    assert.equal(complete, false, "and claims nothing");
    assert.equal(Date.now(), 1000, "and took the quiet window");
  });

  test("a grid still changing under a stream answers at the video timeout, unmarked, so a cold cache answers null", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const fake = makeGrowingPage();
    const { complete } = await settleOnMockTimers(runWithStreamContext({ streamId: "fox-lapse" }, async () => foxProvider.discoverChannels(fake.page)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "the wait gave up at the tune's window");
    assert.equal(complete, false, "the read claims nothing");
    assert.equal(foxProvider.getCachedChannels(), null, "so a cold cache answers nothing and the next request reads again");
  });

  test("a grid still changing under a stream leaves a held complete lineup standing", async (t) => {

    const settle = mockPagePauses(t);

    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const fake = makeGrowingPage();

    await settleOnMockTimers(runWithStreamContext({ streamId: "fox-lapse-held" }, async () => foxProvider.discoverChannels(fake.page)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "the read short of the whole lineup replaced nothing");
  });
});

describe("Fox manifest verification", () => {

  test("a category selector fails open while the cache is cold, whatever call sign the URL carries", () => {

    // With no lineup cached the verifier cannot tell a member from a stranger, so a national channel's URL passes under the category selector.
    assert.equal(foxProvider.verifyManifestForChannel?.(NATIONAL_MANIFEST_URL, "FOXD2C"), null, "a cold cache accepts the URL");
  });

  test("a category selector accepts a member's call sign once the lineup is cached", async (t) => {

    const settle = mockPagePauses(t);

    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));

    assert.equal(foxProvider.verifyManifestForChannel?.(AFFILIATE_MANIFEST_URL, "FOXD2C"), null, "the market's affiliate is a member of the category");
  });

  test("a category selector refuses a call sign outside the category once the lineup is cached, naming it", async (t) => {

    const settle = mockPagePauses(t);

    await settle(foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page));

    assert.equal(foxProvider.verifyManifestForChannel?.(NATIONAL_MANIFEST_URL, "FOXD2C"),
      "Manifest URL is for channel \"fnc\", which is not a known member of the \"FOXD2C\" category in this market.", "the national channel is refused with its reason");
  });
});

describe("Fox's guide waits", () => {

  test("a walk whose guide is still loading holds its grid wait past the video timeout, to the walk's budget", async () => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    const { clock, settle } = rowClock();
    const fake = makeFakePage({ clock, documentReadyState: "interactive" });
    const startedAt = clock.monotonic();
    const { channels } = await settle(foxProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(clock.monotonic() - startedAt, DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its wait, past the video timeout");
  });

  test("a cold tune's walk holds its grid wait to the tune's window, giving a guide still loading up at the video timeout", async (t) => {

    // A cold cache sends the tune's category resolution through the walk, which runs under the tune's stream, so its grid wait takes the tune's window.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");

    const fake = makeFakePage({ documentReadyState: "interactive" });

    await settleOnMockTimers(runWithStreamContext({ streamId: "fox-cold-tune" }, async () => resolve("FOXD2C", fake.page)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "the resolution answered once the grid wait gave up at the video timeout");
  });

  test("a tune's target wait holds the video timeout through the shared guide wait, then answers the station code as missing", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeGuidePage([], { onWaitForSelector: (call) => { call.resolve({}); } });
    const profile = makeProfile({ channelSelection: { strategy: "foxGrid" }, channelSelector: "FOXD2C" }) as ChannelSelectionProfile;
    const result = await settleOnMockTimers(runWithStreamContext({ streamId: "fox-tune" }, async () => foxProvider.strategy.execute(fake.page, profile)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });
    const options = fake.functionWaits[0]?.args[1] as { signal?: unknown; timeout?: number };

    assert.equal(fake.selectorWaits.length, 1, "precondition: the grid rendered at once");
    assert.deepEqual(result, { reason: "Station code FOXD2C not found in Fox.com guide grid.", success: false }, "the missing target keeps its answer");
    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "at the video timeout");
    assert.equal(options.timeout, 0, "its own timer off");
    assert.ok(options.signal instanceof AbortSignal, "the shared guide wait ending it through its signal");
  });

  test("a tune whose guide grid never renders answers the guide as unavailable at the video timeout, before any wait for the target", async (t) => {

    // A grid that never rendered is the guide failing to load, which the coordinator answers with its reload and retry, as it does for every guide.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ documentReadyState: "complete" });
    const profile = makeProfile({ channelSelection: { strategy: "foxGrid" }, channelSelector: "FOXD2C" }) as ChannelSelectionProfile;
    const result = await settleOnMockTimers(runWithStreamContext({ streamId: "fox-no-grid" }, async () => foxProvider.strategy.execute(fake.page, profile)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.deepEqual(result, { guideUnavailable: true, reason: "Fox.com guide grid did not load.", success: false }, "the guide is answered as unavailable");
    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "once the grid wait gave up at the video timeout");
    assert.deepEqual(fake.selectorWaits.map((call) => call.args[0]), ["[data-testid=\"GuideChannelContainer\"]"], "the wait was for the grid's channel row");
    assert.equal(fake.functionWaits.length, 0, "and the target was never waited for");
  });

  test("a tune's wait for the player to decode holds the video timeout on the shared page wait, then clicks the channel anyway", async (t) => {

    // The grid renders and the target is found at once and the player never decodes, so the wait gives up at the video timeout and the strategy clicks the
    // channel regardless.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call) => { call.resolve(true); },
      onWaitForFunction: (call, index) => { if(index === 0) { call.resolve(true); } }, onWaitForSelector: (call) => { call.resolve({}); } });
    const profile = makeProfile({ channelSelection: { strategy: "foxGrid" }, channelSelector: "FOXD2C" }) as ChannelSelectionProfile;
    const result = await settleOnMockTimers(runWithStreamContext({ streamId: "fox-decode" }, async () => foxProvider.strategy.execute(fake.page, profile)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });
    const options = fake.functionWaits[1]?.args[1] as { signal?: unknown; timeout?: number };

    assert.deepEqual(result, { success: true }, "the channel is clicked");
    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "once the player's wait gave up at the video timeout");
    assert.equal(debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Bitmovin player did not reach a decoding state")).length, 1,
      "writing its line once");
    assert.equal(options.timeout, 0, "the player's wait with its own timer off");
    assert.ok(options.signal instanceof AbortSignal, "the shared page wait ending it through its signal");
  });

  test("a tune's wait for the player to decode ends at once when the tune's stream ends", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "debug", () => undefined);

    const stream = new AbortController();

    registerAbortController("fox-decode-stream", stream);
    t.after(() => { unregisterAbortController("fox-decode-stream"); });

    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call) => { call.resolve(true); },
      onWaitForFunction: (call, index) => { if(index === 0) { call.resolve(true); } }, onWaitForSelector: (call) => { call.resolve({}); } });
    const profile = makeProfile({ channelSelection: { strategy: "foxGrid" }, channelSelector: "FOXD2C" }) as ChannelSelectionProfile;

    setTimeout(() => { stream.abort(new Error("The stream ended.")); }, 1000);

    await settleOnMockTimers(runWithStreamContext({ streamId: "fox-decode-stream" }, async () => foxProvider.strategy.execute(fake.page, profile))
      .catch((error: unknown) => error), { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.equal(fake.functionWaits.length, 2, "precondition: the player's wait was issued");
    assert.equal(Date.now(), 1000, "the strategy answered as the stream ended, well ahead of the video timeout");
  });
});
