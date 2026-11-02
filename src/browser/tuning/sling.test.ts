/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sling.test.ts: Unit tests for the Sling TV provider's channel discovery. The guide's lineup arrives in paginated grid API responses during the guide's load,
 * so every row drives the provider from the general page double: the double settles the guide load, the channel-row wait and the scroll read at once, holds
 * the network-idle wait open until the row settles it, and the row delivers each grid response through the page's own response event, which is how Puppeteer
 * hands it to the provider.
 *
 * The rows hold a lineup and then run a walk, because what discovery has to get right is what happens to a held lineup: a walk that reads the guide replaces
 * it whole, a walk that fails, is stopped, or throws leaves it in place, and a partial walk never replaces a complete lineup. A complete lineup takes the
 * provider's completeness threshold of channels, so the lineups here are generated. A tune leaves the live cache unmarked, so the rows that hold a tune's
 * entries read them back through the provider's tune validator, which reads the live cache entry by entry. Every channel name and identifier here is invented.
 */
import type { DiscoveredChannel, Nullable } from "../../types/index.ts";
import { afterEach, describe, test } from "node:test";
import { makeFakePage, nthOf } from "../../testing.helpers.ts";
import type { FakePage } from "../../testing.helpers.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { slingProvider } from "./sling.ts";

// The provider's completeness threshold: a walk reaching this many channels marks its lineup complete.
const COMPLETE_LINEUP_SIZE = 200;

/**
 * Builds a lineup of generated channel names, numbered from the start given.
 * @param start - The first channel's number.
 * @param count - How many channels the lineup holds.
 * @returns The channel names, in name order.
 */
function lineup(start: number, count = COMPLETE_LINEUP_SIZE): string[] {

  return Array.from({ length: count }, (_, index) => "Channel " + String(start + index).padStart(3, "0"));
}

// The lineup a first walk reads, and the lineup a later read finds: the first channel dropped, one added at the end.
const FIRST_LINEUP = lineup(1);
const SECOND_LINEUP = lineup(2);

/**
 * Builds a grid guide API response as Puppeteer hands it to a response listener. Every channel is a live, paid channel.
 * @param names - The channel names the response lists.
 * @returns The response double.
 */
function gridResponse(names: readonly string[]): unknown {

  const ribbons = names.map((name) => ({

    "stitch_id": "guid-" + name.toLowerCase().replaceAll(" ", "-"),
    tiles: [{ actions: { DETAIL_VIEW: { adobe: { ChannelName: name, PackageName: "Paid Package" } },
      PLAY_CONTENT: { "playback_info": { url: "https://cdn.sling.test/cms/api/channels/" + name + "/schedule/now/playback_info.qvt" } } } }]
  }));

  return {

    json: async (): Promise<unknown> => ({ ribbons }),
    status: (): number => 200,
    url: (): string => "https://cdn.sling.test/pres/grid_guide_a_z?page=1"
  };
}

/**
 * Builds a page double for a walk: the guide load, the channel-row wait and the scroll read settle at once, the scroll read finding no scroll host. The page's
 * first network-idle wait stays open for the row to deliver the guide's responses and settle it, and every later one, which only a walk short of the
 * completeness threshold makes, settles at once.
 * @param options - Whether the channel-row wait rejects, which is the walk's fast exit, and whether every guide load stays open for the row to settle.
 * @returns The page double.
 */
function makeSlingPage(options: { holdGoto?: boolean; rowWaitRejects?: boolean } = {}): FakePage {

  return makeFakePage({

    onEvaluate: (call) => { call.resolve(null); },
    onGoto: options.holdGoto ? undefined : (call): void => { call.resolve(null); },
    onWaitForNetworkIdle: (call, index) => {

      if(index > 0) {

        call.resolve(undefined);
      }
    },
    onWaitForSelector: (call) => {

      if(options.rowWaitRejects) {

        call.reject(new Error("Waiting for the channel rows timed out."));

        return;
      }

      call.resolve({});
    }
  });
}

/**
 * Waits, one turn of the event loop at a time, until the page double has received a network-idle wait, so a row can deliver responses and settle it.
 * @param fake - The page double.
 * @param index - The wait's position among the page's network-idle waits.
 * @returns The wait, still pending.
 */
async function networkIdleWait(fake: FakePage, index = 0): Promise<FakePage["networkIdleWaits"][number]> {

  for(let turn = 0; (turn < 50) && !fake.networkIdleWaits[index]; turn++) {

    // Sequential by definition: each turn lets the walk run up to its next wait before the double is read again.
    // eslint-disable-next-line no-await-in-loop
    await immediate();
  }

  return nthOf(fake.networkIdleWaits, index, "network-idle wait");
}

/**
 * Runs a discovery walk that receives the lineup during its first network-idle wait.
 * @param names - The channel names the grid responses list.
 * @param fake - The page the walk runs on; a fresh one when omitted.
 * @param waitIndex - The network-idle wait this walk's first one is, counted across the walks the page has run.
 * @returns The walk's result.
 */
async function walkWithLineup(names: readonly string[], fake: FakePage = makeSlingPage(), waitIndex = 0): Promise<DiscoveredChannel[]> {

  const walk = slingProvider.discoverChannels(fake.page);
  const idle = await networkIdleWait(fake, waitIndex);

  fake.emit("response", gridResponse(names));

  await immediate();

  idle.resolve(undefined);

  return walk;
}

/**
 * Fills the live cache the way a tune does: the tune's resolve registers its own listener on a cold cache, and the guide's responses reach it.
 * @param names - The channel names the tune's guide load delivers.
 */
async function tuneDelivers(names: readonly string[]): Promise<void> {

  const fake = makeSlingPage();

  assert.equal(await slingProvider.strategy.resolveDirectUrl?.(names[0] ?? "", fake.page), null, "a cold tune resolves no direct URL");

  fake.emit("response", gridResponse(names));

  await immediate();
}

/**
 * Projects a lineup down to the names it reports.
 * @param channels - The lineup.
 * @returns The names, in the order the lineup holds them.
 */
function namesOf(channels: Nullable<DiscoveredChannel[]>): string[] {

  return (channels ?? []).map((channel) => channel.name);
}

/**
 * Reads whether the live cache holds a channel, through the tune validator, which reads the live cache's entry for the channel and vouches for a paid one.
 * @param name - The channel name.
 * @returns True when the live cache holds the channel.
 */
function liveHolds(name: string): boolean {

  return slingProvider.validateTune?.(name) ?? false;
}

afterEach(() => {

  // The channel cache is module state, so every row starts from the cleared state a browser restart produces.
  slingProvider.strategy.clearCache?.();
});

describe("Sling channel discovery", () => {

  test("a walk that reads the guide replaces the held lineup whole, which serves readers until the read lands", async () => {

    await walkWithLineup(FIRST_LINEUP);

    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "precondition: the first walk left a complete lineup cached");

    const fake = makeSlingPage();
    const walk = slingProvider.discoverChannels(fake.page);
    const idle = await networkIdleWait(fake);

    fake.emit("response", gridResponse(SECOND_LINEUP));

    await immediate();

    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "the held lineup answers while the walk reads the guide");

    idle.resolve(undefined);

    assert.deepEqual(namesOf(await walk), SECOND_LINEUP, "the walk answers its own read");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), SECOND_LINEUP, "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose guide rows never render keeps the held lineup", async () => {

    await walkWithLineup(FIRST_LINEUP);

    assert.deepEqual(await slingProvider.discoverChannels(makeSlingPage({ rowWaitRejects: true }).page), [], "the failed walk answers an empty list");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a walk whose guide rows never render keeps the entries a tune filled, even with the grid response it read", async () => {

    // The tune's entries leave the live cache unmarked, which any committed read would replace, and the walk's response lands during the guide load, before
    // the row wait fails. The walk returns nothing, so its draft never commits, whatever its listener filed in it.
    await tuneDelivers(["Tuned Channel"]);

    const fake = makeSlingPage({ holdGoto: true, rowWaitRejects: true });
    const walk = slingProvider.discoverChannels(fake.page);

    fake.emit("response", gridResponse(FIRST_LINEUP));

    await immediate();

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    assert.deepEqual(await walk, [], "the failed walk answers an empty list");
    assert.equal(liveHolds("Tuned Channel"), true, "the tune's entry stands");
    assert.equal(liveHolds("Channel 001"), false, "and none of the walk's read reached the live cache");
  });

  test("a walk its caller stops keeps the held lineup, even with the complete read it made", async () => {

    // The draft reaches the completeness threshold before the page closes and is marked as the walk ends, so the only rule standing between it and the live
    // cache is the closed page.
    await walkWithLineup(FIRST_LINEUP);

    const fake = makeSlingPage();
    const walk = slingProvider.discoverChannels(fake.page);
    const idle = await networkIdleWait(fake);

    fake.emit("response", gridResponse(SECOND_LINEUP));

    await immediate();

    fake.setClosed(true);
    idle.resolve(undefined);

    assert.deepEqual(namesOf(await walk), SECOND_LINEUP, "the stopped walk still answers the read it made");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when the guide's responses land after the close", async () => {

    await walkWithLineup(FIRST_LINEUP);

    const fake = makeSlingPage();
    const walk = slingProvider.discoverChannels(fake.page);
    const idle = await networkIdleWait(fake);

    fake.setClosed(true);
    fake.emit("response", gridResponse(SECOND_LINEUP));

    await immediate();

    // A closed page rejects the wait it was holding, which the walk treats as a wait that ran out.
    idle.reject(new Error("Target closed."));

    assert.deepEqual(namesOf(await walk), SECOND_LINEUP, "the walk answers the read that landed in its draft");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a walk that throws keeps the entries a tune filled, even with the read it made", async () => {

    // The tune's entries leave the live cache unmarked, which any read would replace, and the walk's responses arrive during the guide load, which then rejects.
    await tuneDelivers(["Tuned Channel"]);

    const fake = makeSlingPage({ holdGoto: true });
    const walk = slingProvider.discoverChannels(fake.page);

    fake.emit("response", gridResponse(FIRST_LINEUP));

    await immediate();

    nthOf(fake.navigations, 0, "guide load").reject(new Error("Navigation failed."));

    await assert.rejects(walk, /Navigation failed/, "the walk rejects");
    assert.equal(liveHolds("Tuned Channel"), true, "the tune's entry stands");
    assert.equal(liveHolds("Channel 001"), false, "and none of the walk's read reached the live cache");
  });

  test("a partial walk never replaces a complete lineup, and answers what it read", async () => {

    await walkWithLineup(FIRST_LINEUP);

    assert.deepEqual(namesOf(await walkWithLineup(lineup(500, 10))), lineup(500, 10), "the partial walk answers its own read");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and the complete lineup stands");
  });

  test("a partial walk replaces the entries a tune filled", async () => {

    await tuneDelivers(["Tuned Channel"]);
    await walkWithLineup(lineup(500, 10));

    assert.equal(liveHolds("Tuned Channel"), false, "the tune's entries were replaced");
    assert.equal(liveHolds("Channel 500"), true, "by the partial walk's read");
    assert.equal(slingProvider.getCachedChannels(), null, "which stays unmarked, so no reader is served it as the whole lineup");
  });

  test("a retry on the same page reads into a draft of its own, which commits", async () => {

    // The empty-walk retry reruns discovery on the page the first walk used. The first walk's listener is gone with that walk, so the retry's responses have
    // to reach the retry's own draft. The page answers every network-idle wait after its first at once, as makeSlingPage's does, so a retry whose draft stays
    // short of the completeness threshold ends its walk rather than waiting on the page.
    let rowWaits = 0;

    const fake = makeFakePage({

      onEvaluate: (call) => { call.resolve(null); },
      onGoto: (call) => { call.resolve(null); },
      onWaitForNetworkIdle: (call, index) => {

        if(index > 0) {

          call.resolve(undefined);
        }
      },
      onWaitForSelector: (call) => {

        if(rowWaits++ === 0) {

          call.reject(new Error("Waiting for the channel rows timed out."));

          return;
        }

        call.resolve({});
      }
    });

    assert.deepEqual(await slingProvider.discoverChannels(fake.page), [], "the first walk on the page found nothing");
    assert.deepEqual(namesOf(await walkWithLineup(FIRST_LINEUP, fake)), FIRST_LINEUP, "the retry answers its own read");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and its draft committed");
    assert.equal(fake.listeners.length, 0, "neither walk left a listener on the page");
  });

  test("a tune's grid responses land in the live cache", async () => {

    await tuneDelivers(["Tuned Channel"]);

    assert.equal(liveHolds("Tuned Channel"), true, "the tune's own listener filed the channel in the live cache");
  });
});
