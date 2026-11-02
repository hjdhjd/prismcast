/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fox.test.ts: Unit tests for the Fox provider's channel discovery. The guide is non-virtualized, so the whole lineup arrives in one evaluate of the channel
 * reader, which is what makes the provider drivable from the general page double answering that one read with a canned list of guide rows.
 *
 * Discovery reads the guide on every call and replaces the cached lineup whole when the read finds channels, so the rows read the guide again and tell the
 * reads apart by what each carries. The tune path is the one caller that wants the held lineup instead: its category resolution checks the cache itself and
 * walks the guide only when the cache is cold, which the last row asserts by counting the reads a warm resolution makes. Every station code and call sign here is
 * invented for these rows.
 */
import type { DiscoveredChannel, Nullable } from "../../types/index.ts";
import { afterEach, describe, test } from "node:test";
import type { FakePage } from "../../testing.helpers.ts";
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

/**
 * Builds a page double whose grid wait settles at once and whose channel read answers with the rows given.
 * @param rows - The guide rows the read answers with.
 * @returns The page double.
 */
function makeGuidePage(rows: readonly FoxRow[]): FakePage {

  return makeFakePage({

    onEvaluate: (call) => { call.resolve(rows); },
    onWaitForSelector: (call) => { call.resolve({}); }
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
});
