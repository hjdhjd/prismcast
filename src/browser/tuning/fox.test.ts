/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fox.test.ts: Unit tests for the Fox provider's channel discovery and its manifest verifier. The guide is non-virtualized, so the whole lineup arrives in one
 * evaluate of the channel reader, which is what makes the provider drivable from the general page double answering that one read with a canned list of guide rows.
 *
 * Discovery reads the guide on every call and replaces the cached lineup whole when the read finds channels on a page still open, so the rows read the guide
 * again and tell the reads apart by what each carries, and a row that stops a walk holds the double's guide wait or its read open and closes the page before
 * answering it. The tune path is the one caller that wants the held lineup instead: its category resolution checks the cache itself and walks the guide only
 * when the cache is cold, which a row asserts by counting the reads a warm resolution makes, and it answers the first category member in DOM order. The verifier
 * rows read the category branch, which reads the cached lineup. Every station code and call sign here is invented for these rows.
 */
import type { DiscoveredChannel, Nullable } from "../../types/index.ts";
import type { FakePage, FakePageOptions, PendingPageCall } from "../../testing.helpers.ts";
import { afterEach, describe, test } from "node:test";
import assert from "node:assert/strict";
import { foxProvider } from "./fox.ts";
import { makeFakePage } from "../../testing.helpers.ts";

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

    onEvaluate: (call) => { call.resolve(rows); },
    onWaitForSelector: (call) => { call.resolve({}); },
    ...handlers
  });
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

  test("reads the guide on every call with a complete lineup cached, and the new read replaces it", async () => {

    await foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page);

    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "precondition: the first read left its lineup cached");

    const trimmed = makeGuidePage(FULL_GUIDE.slice(1, 2));
    const second = await foxProvider.discoverChannels(trimmed.page);

    assert.equal(trimmed.evaluations.length, 1, "the second call read the guide");
    assert.deepEqual(selectorsOf(second), ["FNC"], "and answered what that read found");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), ["FNC"], "the read replaced the cached lineup");
  });

  test("an empty read answers an empty list and keeps the held lineup", async () => {

    await foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page);

    const second = await foxProvider.discoverChannels(makeGuidePage([]).page);

    assert.deepEqual(second, [], "the empty read answers its own empty result");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "and the lineup the cache held stands");
  });

  test("the tune path's category resolution reads the cached lineup without walking the guide, and walks it only when the cache is cold", async () => {

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");

    const cold = makeGuidePage(FULL_GUIDE);

    assert.deepEqual(await resolve("FOXD2C", cold.page), { callSign: "WQQC" }, "a cold resolution walks the guide and answers the market's affiliate");
    assert.equal(cold.evaluations.length, 1, "by reading the guide once");

    const warm = makeGuidePage([]);

    assert.deepEqual(await resolve("FOXD2C", warm.page), { callSign: "WQQC" }, "a warm resolution answers from the cached lineup");
    assert.equal(warm.evaluations.length, 0, "without reading the guide at all");
  });

  test("a category carried more than once resolves to its first member in DOM order, cold and warm, and the cache lists its members in DOM order", async () => {

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");
    assert.deepEqual(await resolve("FOXD2C", makeGuidePage(REPEATED_CATEGORY_GUIDE).page), { callSign: "WQQC" },
      "a cold resolution answers the first member in DOM order");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "WAAC" ], "the cache lists the members, which share a name, in DOM order");
    assert.deepEqual(await resolve("FOXD2C", makeGuidePage([]).page), { callSign: "WQQC" }, "and a warm resolution answers the same member");
  });

  test("a cold resolution whose page closes during its walk still answers, and the cache stays cold", async () => {

    const resolve = foxProvider.categoryResolution?.resolve;

    assert.ok(resolve, "the Fox provider declares its category resolution");

    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(FULL_GUIDE, { onEvaluate: read.resolve });
    const resolution = resolve("FOXD2C", fake.page);
    const heldRead = await read.promise;

    fake.setClosed(true);
    heldRead.resolve(FULL_GUIDE);

    assert.deepEqual(await resolution, { callSign: "WQQC" }, "the resolution answers from the walk's own read");
    assert.equal(foxProvider.getCachedChannels(), null, "and that read never reached the cache");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async () => {

    // The page closes while the read is out, so the walk finishes that read and fills its draft before it returns: the only rule standing between the draft and
    // the live cache is the closed page.
    await foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page);

    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_GUIDE, { onEvaluate: read.resolve });
    const walk = foxProvider.discoverChannels(fake.page);
    const heldRead = await read.promise;

    fake.setClosed(true);
    heldRead.resolve(LATE_GUIDE);

    assert.deepEqual(selectorsOf(await walk), [ "BTN", "FNC" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when its read lands after the close", async () => {

    // The page closes while the grid wait is out, so the read runs on a closed page and lands in the draft after the close.
    await foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page);

    const wait = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_GUIDE, { onWaitForSelector: wait.resolve });
    const walk = foxProvider.discoverChannels(fake.page);
    const heldWait = await wait.promise;

    fake.setClosed(true);
    heldWait.resolve({});

    assert.deepEqual(selectorsOf(await walk), [ "BTN", "FNC" ], "the walk answers the read it made after the close");
    assert.deepEqual(selectorsOf(foxProvider.getCachedChannels()), [ "FNC", "WQQC", "FS1" ], "and the held lineup stands");
  });
});

describe("Fox manifest verification", () => {

  test("a category selector fails open while the cache is cold, whatever call sign the URL carries", () => {

    // With no lineup cached the verifier cannot tell a member from a stranger, so a national channel's URL passes under the category selector.
    assert.equal(foxProvider.verifyManifestForChannel?.(NATIONAL_MANIFEST_URL, "FOXD2C"), null, "a cold cache accepts the URL");
  });

  test("a category selector accepts a member's call sign once the lineup is cached", async () => {

    await foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page);

    assert.equal(foxProvider.verifyManifestForChannel?.(AFFILIATE_MANIFEST_URL, "FOXD2C"), null, "the market's affiliate is a member of the category");
  });

  test("a category selector refuses a call sign outside the category once the lineup is cached, naming it", async () => {

    await foxProvider.discoverChannels(makeGuidePage(FULL_GUIDE).page);

    assert.equal(foxProvider.verifyManifestForChannel?.(NATIONAL_MANIFEST_URL, "FOXD2C"),
      "Manifest URL is for channel \"fnc\", which is not a known member of the \"FOXD2C\" category in this market.", "the national channel is refused with its reason");
  });
});
