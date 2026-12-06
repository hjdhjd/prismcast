/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the Sling TV provider's channel discovery, its channel lookup and its guide tune. The guide's lineup arrives in paginated grid
 * API responses during the guide's load, so the discovery, lookup and profile screen rows drive the provider from the general page double: the double settles
 * the guide load, the channel-row wait and the scroll read at once, holds the network-idle wait open until the row settles it, and the row delivers each grid
 * response through the page's own response event, which is how Puppeteer hands it to the provider. The guide tune's rows drive the strategy from a guide
 * double of this file's own, after the Hulu suite's, which answers each read the strategy makes by a marker in its source.
 *
 * The discovery rows hold a lineup and then run a walk, because what discovery has to get right is what happens to a held lineup: a walk that reads the guide
 * replaces it whole, a walk that fails, is stopped, or throws leaves it in place, and a partial walk never replaces a complete lineup. A complete lineup takes
 * the provider's completeness threshold of channels, so the lineups here are generated. A tune leaves the live cache unmarked, so the rows that hold a tune's
 * entries read them back through the provider's tune validator, which reads the live cache entry by entry. The lookup row resolves one name on a tune's page
 * before and after the guide captures the exact name, reading which channel each resolution chose from the playback info request it makes, whose path carries
 * the channel's GUID; the lookup's bound rows hold that request open, ending it at its own bound or with the tune's stream. Every channel name and identifier
 * here is invented.
 *
 * A walk and a tune that meet the profile screen pause - each press's settle, the pass's polls - on the clock their entry is handed, the system clock unless a
 * row hands one, so a row that meets the screen and hands none puts its pauses on the runner's mock timers through mockPagePauses and awaits the provider
 * through the settle it returns, which steps the mocked clock until the provider answers. The walk whose guide load never finishes and the walk whose guide is
 * still loading each run on a test clock the row hands its entry, because the page wait measures their windows on the monotonic reading, which the runner's
 * mock timers never move.
 */

import type { ChannelSelectionProfile, DiscoveredChannel, GuideLineup, Nullable } from "../../types/index.ts";
import { DISCOVERY_WALK_TIMEOUT, normalizeChannelName } from "../../browser/tuning/shared.ts";
import type { FakePage, PauseSettle } from "../../testing.helpers.ts";
import type { HTTPRequest, Page } from "puppeteer-core";
import { LOG, TimeLimitError, formatProseDuration, initDebugFilter, registerAbortController, runWithStreamContext, subscribeToLogs,
  unregisterAbortController } from "../../utils/index.ts";
import { TestClock, waitUntil } from "homebridge-plugin-utils/testing";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { setTimeout as delay, setImmediate as immediate } from "node:timers/promises";
import { isDocumentReadinessRead, loadedUrlsOf, makeFakePage, makePageRequest, mockPagePauses, nthOf, rowClock, settleOnMockTimers, stubRect,
  withDocument } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../../browser/page/navigation.ts";
import { ProfilePickerError } from "../../browser/page/profilePicker.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { getProfilePicker } from "../../config/services/services.ts";
import { isPageWaitError } from "../../browser/page/pageWait.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { slingProvider } from "./tuning.ts";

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

// The grid guide API page every grid request and response double here names.
const GRID_API_URL = "https://cdn.sling.test/pres/grid_guide_a_z?page=1";

/**
 * Builds a grid guide API request as Puppeteer hands it to a request, request failure or request finished listener. Its response() answers what the row gives
 * it, as Puppeteer's answers the request's response once one has arrived, and null for a request with none.
 * @param response - Answers the request's response, read each time it is asked. Answers null by default.
 * @returns The request double.
 */
function gridRequest(response: () => unknown = (): null => null): HTTPRequest {

  return Object.assign(makePageRequest({ url: GRID_API_URL }), { response });
}

// What a grid response double can be told: what its body's parse waits on before it answers, nothing by default, and the request it answers, a fresh one by
// default.
interface GridResponseOptions {

  readonly parsed?: Promise<unknown>;
  readonly request?: HTTPRequest;
}

/**
 * Builds a grid guide API response as Puppeteer hands it to a response listener. Every channel is a live, paid channel.
 * @param names - The channel names the response lists.
 * @param options - What the body's parse waits on and the request the response answers. See GridResponseOptions.
 * @returns The response double.
 */
function gridResponse(names: readonly string[], { parsed, request = gridRequest() }: GridResponseOptions = {}): unknown {

  const ribbons = names.map((name) => ({

    "stitch_id": "guid-" + name.toLowerCase().replaceAll(" ", "-"),
    tiles: [{ actions: { DETAIL_VIEW: { adobe: { ChannelName: name, PackageName: "Paid Package" } },
      PLAY_CONTENT: { "playback_info": { url: "https://cdn.sling.test/cms/api/channels/" + name + "/schedule/now/playback_info.qvt" } } } }]
  }));

  return {

    json: async (): Promise<unknown> => {

      await parsed;

      return { ribbons };
    },
    request: (): HTTPRequest => request,
    status: (): number => 200,
    url: (): string => GRID_API_URL
  };
}

/**
 * Builds a grid response holding one ribbon with the tiles given, each tile naming the channel by its place and a package of its own, so a row reads which tile the
 * channel and its tier came from.
 * @param name - The channel name the tiles open with.
 * @param tiles - Each tile, in order: the label it carries, none by default, the package it names and whether it carries a play action.
 * @returns The response double.
 */
function ribbonResponse(name: string, tiles: readonly { readonly label?: string; readonly packageName: string; readonly plays: boolean }[]): unknown {

  const built = tiles.map(({ label, packageName, plays }, index) => {

    const labeled = (label === undefined) ? {} : { Channel: label };

    return { actions: { DETAIL_VIEW: { adobe: { ...labeled, ChannelName: name + " " + String(index), PackageName: packageName } },
      ...(plays ? { PLAY_CONTENT: { "playback_info": { url: "https://cdn.sling.test/cms/api/channels/" + name + "/schedule/now/playback_info.qvt" } } } : {}) } };
  });

  return { ...(gridResponse([]) as object), json: async (): Promise<unknown> => ({ ribbons: [{ "stitch_id": "guid-" + name, tiles: built }] }) };
}

/**
 * Builds a grid response with no body the listener could file, as Puppeteer hands it to a response listener.
 * @param status - The status, the grid API's refusal past its request limit by default.
 * @param url - The address the response answers, the grid API's by default.
 * @returns The response double.
 */
function statusResponse(status = 429, url = GRID_API_URL): unknown {

  return {

    json: async (): Promise<never> => { throw new Error("This response has no body to parse."); },
    request: (): HTTPRequest => gridRequest(),
    status: (): number => status,
    url: (): string => url
  };
}

/**
 * Builds a grid response whose body carries page links, as the guide's own pages do. A gridResponse body carries none, so a row built on one reads a page chain with
 * nothing in it.
 * @param names - The channel names the response lists.
 * @param links - The body's own address and its neighbors'.
 * @returns The response double.
 */
function linkedResponse(names: readonly string[], links: { readonly href?: string; readonly "vertical_next"?: string; readonly "vertical_prev"?: string }): unknown {

  const response = gridResponse(names) as { json: () => Promise<object> };

  return { ...response, json: async (): Promise<unknown> => ({ ...(await response.json()), ...links }) };
}

/**
 * Builds a page double for a walk: the guide load, the channel-row wait and the scroll read settle at once, the scroll read finding no scroll host. The page's
 * first network-idle wait stays open for the row to deliver the guide's responses and settle it, and every later one, which only a walk short of the
 * completeness threshold makes, settles at once.
 * @param options - The clock the double's stamps read, the system clock unless the row hands one, whether the channel-row wait rejects, which is the walk's
 *   fast exit, and whether every guide load stays open for the row to settle.
 * @returns The page double.
 */
function makeSlingPage(options: { clock?: Clock; holdGoto?: boolean; rowWaitRejects?: boolean } = {}): FakePage {

  return makeFakePage({

    clock: options.clock,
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
 * Waits, one short sleep at a time, until the page double has received a network-idle wait, so a row can deliver responses and settle it.
 * @param fake - The page double.
 * @param index - The wait's position among the page's network-idle waits.
 * @returns The wait, still pending.
 */
async function networkIdleWait(fake: FakePage, index = 0): Promise<FakePage["networkIdleWaits"][number]> {

  for(let turn = 0; (turn < 500) && !fake.networkIdleWaits[index]; turn++) {

    // Sequential by definition: each turn lets the walk run up to its next wait before the double is read again. The turns sleep on real timers, which the
    // runner's mock timers never reach, so a row whose walk pauses on the mocked clock reaches its wait through its double instead.
    // eslint-disable-next-line no-await-in-loop
    await delay(10);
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
async function walkWithLineup(names: readonly string[], fake: FakePage = makeSlingPage(), waitIndex = 0): Promise<GuideLineup> {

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

    assert.deepEqual(namesOf((await walk).channels), SECOND_LINEUP, "the walk answers its own read");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), SECOND_LINEUP, "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose guide rows never render keeps the held lineup", async () => {

    await walkWithLineup(FIRST_LINEUP);

    assert.deepEqual((await slingProvider.discoverChannels(makeSlingPage({ rowWaitRejects: true }).page)).channels, [], "the failed walk answers an empty list");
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

    assert.deepEqual((await walk).channels, [], "the failed walk answers an empty list");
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

    assert.deepEqual(namesOf((await walk).channels), SECOND_LINEUP, "the stopped walk still answers the read it made");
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

    assert.deepEqual(namesOf((await walk).channels), SECOND_LINEUP, "the walk answers the read that landed in its draft");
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

    assert.equal((await walkWithLineup(FIRST_LINEUP)).complete, true, "a walk at the floor claims the whole lineup");

    const partial = await walkWithLineup(lineup(500, COMPLETE_LINEUP_SIZE - 1));

    assert.deepEqual(namesOf(partial.channels), lineup(500, COMPLETE_LINEUP_SIZE - 1), "the partial walk answers its own read");
    assert.equal(partial.complete, false, "marked short of the whole lineup, one channel under the floor");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and the complete lineup stands");
  });

  test("a partial walk replaces the entries a tune filled", async () => {

    await tuneDelivers(["Tuned Channel"]);
    await walkWithLineup(lineup(500, 10));

    assert.equal(liveHolds("Tuned Channel"), false, "the tune's entries were replaced");
    assert.equal(liveHolds("Channel 500"), true, "by the partial walk's read");
    assert.equal(slingProvider.getCachedChannels(), null, "which stays unmarked, so no reader is served it as the whole lineup");
  });

  test("the provider declares that a short read waits for the deferred re-attempt, because its guide limits requests", () => {

    assert.equal(slingProvider.deferShortReadRetry, true, "a second walk straight after a short read would be refused");
  });

  /**
   * Runs a walk that receives one response during its first network-idle wait.
   * @param response - The response.
   * @returns The walk's result.
   */
  async function walkDelivering(response: unknown): Promise<GuideLineup> {

    const fake = makeSlingPage();
    const walk = slingProvider.discoverChannels(fake.page);
    const idle = await networkIdleWait(fake);

    fake.emit("response", response);

    await immediate();

    idle.resolve(undefined);

    return walk;
  }

  test("a ribbon whose first tile lost its play action files its channel from the first tile that has one", async () => {

    const tiles = [ { packageName: "Paid Package", plays: false }, { packageName: "Freestream:1", plays: true }, { packageName: "Paid Package", plays: true } ];

    assert.deepEqual((await walkDelivering(ribbonResponse("Lantern", tiles))).channels.map((channel) => [ channel.name, channel.tier ]),
      [[ "Lantern 1", "free" ]], "the on-now tile names the channel and its tier");
  });

  test("a ribbon with no play action on any tile stays out of the lineup", async () => {

    const tiles = [ { packageName: "Freestream:1", plays: false }, { packageName: "Freestream:1", plays: false } ];

    assert.deepEqual((await walkDelivering(ribbonResponse("Preview", tiles))).channels, [], "a preview or on-demand ribbon is no channel");
  });

  /**
   * Runs a walk over one ribbon and reads the lineup it answers.
   * @param tiles - The ribbon's tiles, opening with the name Lantern.
   * @returns Each channel's name and tier.
   */
  async function walkedRibbon(tiles: Parameters<typeof ribbonResponse>[1]): Promise<unknown[][]> {

    return (await walkDelivering(ribbonResponse("Lantern", tiles))).channels.map((channel) => [ channel.name, channel.tier ]);
  }

  test("a row holding only a placeholder labeled Linear files its name and tier with no play action", async () => {

    assert.deepEqual(await walkedRibbon([{ label: "Lantern|Linear|LANT", packageName: "Freestream:1", plays: false }]), [[ "Lantern 0", "free" ]],
      "the placeholder's label says it is a channel, and the placeholder names it");
  });

  test("a row labeled VOD with no play action stays out of the lineup", async () => {

    assert.deepEqual(await walkedRibbon([{ label: "Lantern Preview|VOD|LANT-AVOD", packageName: "Freestream:1", plays: false }]), [],
      "an on-demand catalog has no stream");
  });

  test("a label's kind reads second from the end, because a name can hold the separator", async () => {

    assert.deepEqual(await walkedRibbon([{ label: "Fort | Lantern|Linear|FL", packageName: "Paid Package", plays: false }]), [[ "Lantern 0", "paid" ]],
      "a separator in the name leaves a live channel's kind readable");
    assert.deepEqual(await walkedRibbon([{ label: "Linear | Lantern|VOD|FL", packageName: "Paid Package", plays: false }]), [],
      "and a name holding the word leaves an on-demand catalog out");
  });

  test("a tile with a play action and no label still files", async () => {

    assert.deepEqual(await walkedRibbon([{ packageName: "Paid Package", plays: true }]), [[ "Lantern 0", "paid" ]], "the play action alone makes it a channel");
  });

  test("a play tile labeled VOD files, because the play action stays ahead of the label", async () => {

    assert.deepEqual(await walkedRibbon([{ label: "Lantern|VOD|LANT", packageName: "Paid Package", plays: true }]), [[ "Lantern 0", "paid" ]],
      "the label never takes a channel out of a row with a play action");
  });

  test("a placeholder ahead of a play tile files the play tile", async () => {

    const tiles = [ { label: "Lantern|Linear|LANT", packageName: "Paid Package", plays: false },
      { label: "Lantern|Linear|LANT", packageName: "Freestream:1", plays: true } ];

    assert.deepEqual(await walkedRibbon(tiles), [[ "Lantern 1", "free" ]], "the on-now tile names the channel and its tier, ahead of the placeholder");
  });

  test("a tune's listener files a row holding only a placeholder labeled Linear", async () => {

    const fake = makeSlingPage();

    assert.equal(await slingProvider.strategy.resolveDirectUrl?.("Lantern 0", fake.page), null, "a cold tune resolves no direct URL");

    fake.emit("response", ribbonResponse("Lantern", [{ label: "Lantern|Linear|LANT", packageName: "Paid Package", plays: false }]));

    await immediate();

    assert.equal(liveHolds("Lantern 0"), true, "the live cache holds the channel");
  });

  test("a tune's listener files a ribbon whose first tile lost its play action, with the tier and the playback base its play tile gives", async (t) => {

    const requested: string[] = [];

    t.mock.method(globalThis, "fetch", async (input: string | URL): Promise<Response> => {

      requested.push(String(input));

      return Response.json({ "playback_info": { asset: { guid: "asset-lantern" } } });
    });

    const fake = makeSlingPage();

    assert.equal(await slingProvider.strategy.resolveDirectUrl?.("Lantern 1", fake.page), null, "a cold tune resolves no direct URL");

    fake.emit("response", ribbonResponse("Lantern", [ { packageName: "Freestream:1", plays: false }, { packageName: "Paid Package", plays: true } ]));

    await immediate();

    assert.equal(liveHolds("Lantern 1"), true, "the live cache holds the channel at the tier its play tile names");
    assert.ok(await slingProvider.strategy.resolveDirectUrl?.("Lantern 1", fake.page), "and the next tune resolves it");
    assert.deepEqual(requested, ["https://cdn.sling.test/cms/api/channels/guid-Lantern/schedule/now/playback_info.qvt"], "under the base its play tile's address gives");
  });

  /**
   * Runs a walk that receives a lineup and a refused grid page during its first network-idle wait.
   * @param names - The channel names the grid responses list.
   * @param refusal - The refused response.
   * @param fake - The page the walk runs on.
   * @returns The walk's result.
   */
  async function walkRefused(names: readonly string[], refusal = statusResponse(), fake = makeSlingPage()): Promise<GuideLineup> {

    const walk = slingProvider.discoverChannels(fake.page);
    const idle = await networkIdleWait(fake);

    fake.emit("response", gridResponse(names));
    fake.emit("response", refusal);

    await immediate();

    idle.resolve(undefined);

    return walk;
  }

  test("a refused grid page keeps a walk at the floor from claiming the whole lineup, and the held lineup stands", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The line is read from the mock's calls. */ });

    await walkWithLineup(FIRST_LINEUP);

    const refused = await walkRefused(SECOND_LINEUP);

    assert.deepEqual(namesOf(refused.channels), SECOND_LINEUP, "the walk answers what it read");
    assert.equal(refused.complete, false, "and claims nothing");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "so the complete lineup stands");
    assert.equal(warn.mock.callCount(), 1, "and the refusal is told once");
  });

  test("a 429 grid page under the floor spends no further network-idle wait, and a 500 spends them", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The line is read by the row above. */ });

    const limited = makeSlingPage();
    const errored = makeSlingPage();

    await walkRefused(lineup(500, 10), statusResponse(), limited);
    await walkRefused(lineup(500, 10), statusResponse(500), errored);

    assert.equal(limited.networkIdleWaits.length, 1, "past the rate limit the cure is the deferred re-attempt, so the walk waits for what is in flight and no more");
    assert.equal(errored.networkIdleWaits.length, 4, "a server error leaves the floor's waits to run");
  });

  /**
   * Runs a walk over a guide of ten screens, the response given arriving as its second scroll lands.
   * @param settle - The row's settle on its mock timers.
   * @param response - The response.
   * @returns The offsets the walk scrolled to.
   */
  async function scrollsWith(settle: PauseSettle, response: unknown): Promise<unknown[]> {

    const scrolls: unknown[] = [];
    const fake: FakePage = makeFakePage({

      onEvaluate: (call) => {

        if(String(call.args[0]).includes("clientHeight")) {

          call.resolve({ clientHeight: 100, scrollHeight: 1000 });

          return;
        }

        if(String(call.args[0]).includes("scrollTop = pos") && (scrolls.push(call.args[1]) === 2)) {

          fake.emit("response", response);
        }

        call.resolve(undefined);
      },
      onGoto: (call) => { call.resolve(null); },
      onWaitForNetworkIdle: (call) => { call.resolve(undefined); },
      onWaitForSelector: (call) => { call.resolve({}); }
    });

    await settle(slingProvider.discoverChannels(fake.page));

    return scrolls;
  }

  test("a 429 grid page stops the scroll and a 500 does not", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The line is read by the row above. */ });

    const settle = mockPagePauses(t);

    assert.deepEqual(await scrollsWith(settle, statusResponse()), [ 0, 100 ], "no page past the rate limit is asked for");
    assert.equal((await scrollsWith(settle, statusResponse(500))).length, 10, "a server error on one page leaves the rest of the guide worth asking for");
  });

  test("a 500 grid page withholds the claim, as a 400 does", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The line is read by the row above. */ });

    assert.equal((await walkRefused(FIRST_LINEUP, statusResponse(500))).complete, false, "a server error delivers no channels");
    assert.equal((await walkRefused(FIRST_LINEUP, statusResponse(400))).complete, false, "and the rule starts at 400");
  });

  test("a preflight's 204 leaves the walk's claim alone", async () => {

    assert.equal((await walkRefused(FIRST_LINEUP, statusResponse(204))).complete, true, "a rested pass answers each preflight so");
  });

  test("a refusal of another address leaves the walk's claim alone", async () => {

    assert.equal((await walkRefused(FIRST_LINEUP, statusResponse(429, "https://cdn.sling.test/other"))).complete, true, "only a grid page counts");
  });

  test("a walk after a refused one claims the whole lineup, because a refusal ends with its read", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The line is read by the row above. */ });

    assert.equal((await walkRefused(FIRST_LINEUP)).complete, false, "the refused walk claims nothing");
    assert.equal((await walkWithLineup(SECOND_LINEUP)).complete, true, "and the next walk reads clean");
  });

  test("a retry on the same page reads into a draft of its own, which commits", async () => {

    // The incomplete-walk retry reruns discovery on the page the first walk used. The first walk's listener is gone with that walk, so the retry's responses have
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

    assert.deepEqual((await slingProvider.discoverChannels(fake.page)).channels, [], "the first walk on the page found nothing");
    assert.deepEqual(namesOf((await walkWithLineup(FIRST_LINEUP, fake)).channels), FIRST_LINEUP, "the retry answers its own read");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "and its draft committed");
    assert.equal(fake.listeners.length, 0, "neither walk left a listener on the page");
  });

  test("a tune's grid responses land in the live cache", async () => {

    await tuneDelivers(["Tuned Channel"]);

    assert.equal(liveHolds("Tuned Channel"), true, "the tune's own listener filed the channel in the live cache");
  });
});

/* The page chain describe delivers bodies carrying the links the guide's own pages carry, each a page of the walk, so a row reads the mark a walk at the floor leaves
 * from the links alone: the first page's lineup reaches the floor by itself, and the others hold no channel unless the row names one.
 */
describe("Sling's page chain", () => {

  // A grid page's address, by what its query reads. The first page is asked for with no number, and page 1 names it page 0.
  const pageAddress = (query: string): string => "https://cdn.sling.test/pres/grid_guide_a_z?" + query;
  const FIRST_PAGE = pageAddress("zone=1");
  const PAGE_ONE = pageAddress("vertical_page=1&zone=1");
  const PAGE_TWO = pageAddress("vertical_page=2&zone=1");

  // The lines a read short of the whole lineup logs.
  const LEFT_UNREAD = "The Sling TV guide left a page of its channels unread, so this read stays short of the whole lineup.";
  const REFUSED = "The Sling TV guide refused a page of its channels, so this read stays short of the whole lineup.";

  // A first page at the floor that names page 1, the page the row then delivers or loses.
  const namingPageOne = (names = FIRST_LINEUP): unknown => linkedResponse(names, { href: FIRST_PAGE, "vertical_next": PAGE_ONE });

  /**
   * Runs a walk that receives the responses given during its first network-idle wait.
   * @param responses - The responses, in order.
   * @param fake - The page the walk runs on.
   * @returns The walk's result.
   */
  async function walkPages(responses: readonly unknown[], fake = makeSlingPage()): Promise<GuideLineup> {

    const walk = slingProvider.discoverChannels(fake.page);
    const idle = await networkIdleWait(fake);

    for(const response of responses) {

      fake.emit("response", response);
    }

    await immediate();

    idle.resolve(undefined);

    return walk;
  }

  /**
   * Mocks the warning log, so a row reads every warning a walk writes.
   * @param t - The row's test context.
   * @returns Reads the warnings written so far.
   */
  function warningsOf(t: TestContext): () => unknown[] {

    const warn = t.mock.method(LOG, "warn", () => { /* The lines are read from the mock's calls. */ });

    return () => warn.mock.calls.map((call) => call.arguments[0]);
  }

  test("bodies whose links close mark a walk at the floor complete, with no wait past the first", async (t) => {

    const warnings = warningsOf(t);
    const fake = makeSlingPage();
    const pages = [ namingPageOne(), linkedResponse([], { href: PAGE_ONE, "vertical_next": PAGE_TWO, "vertical_prev": FIRST_PAGE }),
      linkedResponse([], { href: PAGE_TWO, "vertical_prev": PAGE_ONE }) ];

    assert.equal((await walkPages(pages, fake)).complete, true, "the walk claims the whole lineup");
    assert.deepEqual(warnings(), [], "with nothing to say");
    assert.equal(fake.networkIdleWaits.length, 1, "and a healthy read waits as it would with no links at all");
  });

  test("a body naming a next page that never arrives leaves the mark unset, keeps the held lineup and warns once", async (t) => {

    const warnings = warningsOf(t);

    await walkWithLineup(FIRST_LINEUP);

    const lost = await walkPages([namingPageOne(SECOND_LINEUP)]);

    assert.deepEqual(namesOf(lost.channels), SECOND_LINEUP, "the walk answers what it read");
    assert.equal(lost.complete, false, "and claims nothing, at the floor");
    assert.deepEqual(namesOf(slingProvider.getCachedChannels()), FIRST_LINEUP, "so the complete lineup stands");
    assert.deepEqual(warnings(), [LEFT_UNREAD], "and the lost page is told once");
  });

  test("a body naming a previous page that never arrives leaves the mark unset", async (t) => {

    const warnings = warningsOf(t);

    assert.equal((await walkPages([linkedResponse(FIRST_LINEUP, { href: PAGE_TWO, "vertical_prev": PAGE_ONE })])).complete, false,
      "a vertical_prev names a page the read owes, as a vertical_next does");
    assert.deepEqual(warnings(), [LEFT_UNREAD], "and the lost page is told once");
  });

  test("a page 1 naming page 0 by vertical_prev closes beside a first page asked for with no number", async () => {

    const pages = [ namingPageOne(), linkedResponse([], { href: PAGE_ONE, "vertical_prev": pageAddress("vertical_page=0&zone=1") }) ];

    assert.equal((await walkPages(pages)).complete, true, "the address with no number is page 0");
  });

  test("the same page named with its query in another order closes", async () => {

    const pages = [ namingPageOne(), linkedResponse([], { href: pageAddress("zone=1&vertical_page=1") }) ];

    assert.equal((await walkPages(pages)).complete, true, "pages compare by number rather than by whole address");
  });

  test("a page_size=large first page naming page_size=large&vertical_page=1, a plain first page and page 1 mark complete", async () => {

    const pages = [ linkedResponse(FIRST_LINEUP, { href: pageAddress("page_size=large"), "vertical_next": pageAddress("page_size=large&vertical_page=1") }),
      namingPageOne([]), linkedResponse([], { href: PAGE_ONE, "vertical_prev": FIRST_PAGE }) ];

    assert.equal((await walkPages(pages)).complete, true, "the guide's own second copy of its first page names the same page 1, so the numbers form one series");
  });

  test("a next page whose body fails to parse leaves the mark unset", async (t) => {

    const warnings = warningsOf(t);

    assert.equal((await walkPages([ namingPageOne(), statusResponse(200) ])).complete, false, "the page answered 200 and its channels never reached the draft");
    assert.deepEqual(warnings(), [LEFT_UNREAD], "and the lost page is told once");
  });

  test("a next page whose body states no address of its own files nothing", async (t) => {

    const warnings = warningsOf(t);

    assert.equal((await walkPages([ namingPageOne(), linkedResponse([], { "vertical_prev": FIRST_PAGE }) ])).complete, false, "nothing says which page it was");
    assert.deepEqual(warnings(), [LEFT_UNREAD], "so the named page reads as lost");
  });

  test("a chain short of whole makes one idle wait alone, so a body later than that wait reads as a lost page", async (t) => {

    const warnings = warningsOf(t);
    const fake = makeSlingPage();

    assert.equal((await walkPages([namingPageOne()], fake)).complete, false, "the read stays unmarked, for the deferred re-attempt to answer");
    assert.deepEqual(warnings(), [LEFT_UNREAD], "and the lost page is told once");
    assert.equal(fake.networkIdleWaits.length, 1, "a chain short of whole earns no further wait, which leaves a late body to the deferred re-attempt");
  });

  test("a refused page warns the refusal's line alone", async (t) => {

    const warnings = warningsOf(t);

    assert.equal((await walkPages([ namingPageOne(), statusResponse() ])).complete, false, "a rate limit's refusal withholds the claim");
    assert.equal((await walkPages([ namingPageOne(), statusResponse(500) ])).complete, false, "and so does a server error's");
    assert.deepEqual(warnings(), [ REFUSED, REFUSED ], "each told by the refusal's line alone, though each also lost a page its bodies named");
  });

  test("with no links anywhere the floor alone decides", async (t) => {

    const warnings = warningsOf(t);
    const fake = makeSlingPage();

    assert.equal((await walkPages([gridResponse(FIRST_LINEUP)], fake)).complete, true, "a read at the floor claims the whole lineup");
    assert.equal(fake.networkIdleWaits.length, 1, "with no extra wait");
    assert.equal((await walkPages([gridResponse(lineup(500, COMPLETE_LINEUP_SIZE - 1))])).complete, false, "and one channel under it claims nothing");
    assert.deepEqual(warnings(), [], "with nothing to say, since nothing was named");
  });

  test("a walk after one that lost a page claims the whole lineup, because a chain ends with its read", async (t) => {

    const warnings = warningsOf(t);

    assert.equal((await walkPages([namingPageOne()])).complete, false, "the short walk claims nothing");
    assert.equal((await walkPages([gridResponse(SECOND_LINEUP)])).complete, true, "and the next walk reads clean");
    assert.deepEqual(warnings(), [LEFT_UNREAD], "with the lost page told once, by the walk that lost it");
  });
});

/* The profile screen describe drives Sling's "Who's watching?" screen through the provider's row waits, on a double that plays the live site's sequence: the
 * guide load routes to the screen, whose tiles and "Don't Ask Again" control render; the control's press opens a confirmation on /modal; the confirmation's
 * press returns the screen; and the first profile's press lands on the dashboard home, or on /modal for a locked profile. A load back lands where it was asked
 * to, with the setting on, and the channel rows render wherever the screen is not showing.
 */

// The guide a tune and a walk load, the screen Sling routes it to, and where a press lands.
const SLING_GUIDE_URL = "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z";
const SLING_PICKER_URL = "https://watch.sling.com/switch_user_profile";
const SLING_MODAL_URL = "https://watch.sling.com/modal";
const SLING_HOME_URL = "https://watch.sling.com/dashboard/home";

// The lines the pass logs on Sling's screen.
const SLING_DONT_ASK = "Automatically chose \"Don't Ask Again\" on Sling TV's profile selection screen, so Sling TV stops asking which profile is watching.";
const SLING_CHOSE = "Automatically chose the first profile on Sling TV's profile selection screen.";
const SLING_STAYED_OPEN = "Sling TV's profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
  "profile the first one in your Sling TV account, or click any Sling TV channel's login icon in the channel table and choose another profile.";

// A Sling screen double, the selectors the pass pressed on it, and the walk's first network-idle wait, handed to the row unanswered once the walk issues it.
interface SlingScreenPage {

  readonly clicks: string[];
  readonly fake: FakePage;
  readonly idle: Promise<FakePage["networkIdleWaits"][number]>;
}

/**
 * Reads Sling's declared screen, asserting it is a route with its own "Don't Ask Again".
 * @returns The screen and its setting.
 */
function slingScreen(): { confirm: string; control: string; path: string; tile: string } {

  const route = getProfilePicker(SLING_GUIDE_URL)?.picker;

  assert.ok((route?.kind === "route") && route.dontAsk, "Sling declares a routed screen with its own setting");

  return { confirm: route.dontAsk.confirm, control: route.dontAsk.control, path: route.path, tile: route.tile };
}

/**
 * Builds a page double that plays Sling's profile screen. The page starts on the screen, as a tune's guide load leaves it, or on the guide for a walk to load,
 * whose first guide load routes to the screen.
 * @param options - Where the page starts, whether the first profile is locked, which sends its press to /modal, and whether the load back is held loading.
 * @returns The double, its record of presses and the walk's first network-idle wait.
 */
function makeSlingScreenPage(options: { holdLoadBack?: boolean; profileLocked?: boolean; startOnScreen: boolean }): SlingScreenPage {

  const { confirm, control, path, tile } = slingScreen();
  const clicks: string[] = [];
  const idle = Promise.withResolvers<FakePage["networkIdleWaits"][number]>();

  let asked = !options.startOnScreen;
  let confirmOpen = false;
  let located = "";

  const fake = makeFakePage({

    onEvaluate: (call) => {

      const onScreen = new URL(fake.page.url()).pathname.startsWith(path);

      switch((call.args[0] as { name?: string }).name) {

        case "readProfilePickerTile": {

          const tiles = new Map([ [ tile, onScreen ? "Alex" : null ], [ control, onScreen ? "Don't Ask Again" : null ],
            [ confirm, confirmOpen ? "OKAY" : null ] ]);

          call.resolve(tiles.get(String(call.args[1])) ?? null);

          break;
        }

        case "locateSelectorCoordinate": {

          located = String(call.args[1]);
          call.resolve({ x: 10, y: 10 });

          break;
        }

        case "isSelectorAtPoint": {

          call.resolve(true);

          break;
        }

        default: {

          call.resolve(null);

          break;
        }
      }
    },
    onGoto: (call) => {

      // A held load back commits its navigation and never finishes, so the page reads as loading for as long as the load waits.
      if(options.holdLoadBack && !asked) {

        fake.commitNavigation(String(call.args[0]));

        return;
      }

      // The first guide load of a walk is routed to the screen; every other load lands where it was asked to.
      fake.setUrl(asked ? SLING_PICKER_URL : String(call.args[0]));
      asked = false;
      call.resolve(null);
    },
    onMouseClick: (call) => {

      clicks.push(located);

      switch(located) {

        case control: {

          confirmOpen = true;
          fake.setUrl(SLING_MODAL_URL);

          break;
        }

        case confirm: {

          confirmOpen = false;
          fake.setUrl(SLING_PICKER_URL);

          break;
        }

        default: {

          fake.setUrl((options.profileLocked === true) ? SLING_MODAL_URL : SLING_HOME_URL);

          break;
        }
      }

      call.resolve(undefined);
    },
    onWaitForNetworkIdle: (call, index) => {

      if(index > 0) {

        call.resolve(undefined);

        return;
      }

      idle.resolve(call);
    },
    onWaitForSelector: (call) => {

      // The rows render wherever the screen is not showing, and a wait made over the screen is left to the pass, which abandons it.
      if(!new URL(fake.page.url()).pathname.startsWith(path)) {

        call.resolve({});
      }
    },
    url: options.startOnScreen ? SLING_PICKER_URL : SLING_GUIDE_URL
  });

  return { clicks, fake, idle: idle.promise };
}

/**
 * Builds the profile a Sling tune selects a channel with.
 * @param channelSelector - The channel.
 * @returns The profile.
 */
function slingProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "slingGrid" }, channelSelector }) as ChannelSelectionProfile;
}

/**
 * Builds the profile a Sling tune selects with, for a channel the rows' live cache does not hold.
 * @returns The profile.
 */
function alphaProfile(): ChannelSelectionProfile {

  return slingProfile("Alpha");
}

describe("Sling's profile screen", () => {

  let lines: string[] = [];
  let unsubscribe: Nullable<() => void> = null;

  beforeEach(() => {

    lines = [];
    unsubscribe = subscribeToLogs((entry) => { lines.push(entry.message); });
  });

  afterEach(() => {

    unsubscribe?.();
    unsubscribe = null;
  });

  test("a walk presses \"Don't Ask Again\", chooses the first profile, loads the guide back and reads it", async (t) => {

    // The walk issues its network-idle wait only after the screen's presses settle on the mocked clock, so the row steps that clock until the double hands the
    // wait over.
    const settle = mockPagePauses(t);
    const { confirm, control, tile } = slingScreen();
    const screen = makeSlingScreenPage({ startOnScreen: false });
    const walk = slingProvider.discoverChannels(screen.fake.page);
    const idle = await settle(screen.idle);

    screen.fake.emit("response", gridResponse(FIRST_LINEUP));

    await immediate();

    idle.resolve(undefined);

    assert.deepEqual(namesOf((await settle(walk)).channels), FIRST_LINEUP, "the walk reads the guide past the screen");
    assert.deepEqual(screen.clicks, [ control, confirm, tile ], "the setting, its confirmation, then the first profile");
    assert.deepEqual(loadedUrlsOf(screen.fake), [ SLING_GUIDE_URL, SLING_GUIDE_URL ], "the guide load, then the load back");
    assert.ok(lines.includes(SLING_DONT_ASK) && lines.includes(SLING_CHOSE), "both choices are logged");
  });

  test("a tune presses \"Don't Ask Again\", chooses the first profile, loads the guide back and selects from it", async (t) => {

    // A tune's live cache whose alphabetically last channel sorts after the requested one ends the strategy's lineup poll at its first read, so the row reaches
    // the guide read the strategy makes after its row wait without waiting out the poll's ceiling.
    const settle = mockPagePauses(t);

    await tuneDelivers(["Zulu Channel"]);

    const { confirm, control, tile } = slingScreen();
    const screen = makeSlingScreenPage({ startOnScreen: true });
    const result = await settle(slingProvider.strategy.execute(screen.fake.page, alphaProfile()));

    assert.deepEqual(result, { reason: "Could not locate Sling TV guide grid scroll container.", success: false },
      "the strategy got past its row wait to the guide read this double leaves empty");
    assert.deepEqual(screen.clicks, [ control, confirm, tile ], "the setting, its confirmation, then the first profile");
    assert.deepEqual(loadedUrlsOf(screen.fake), [SLING_GUIDE_URL], "the guide was loaded back from the dashboard home");
    assert.ok(lines.includes(SLING_DONT_ASK) && lines.includes(SLING_CHOSE), "both choices are logged");
  });

  test("a tune whose first profile is locked ends on the pass's own error rather than a guide that did not load", async (t) => {

    const settle = mockPagePauses(t);
    const screen = makeSlingScreenPage({ profileLocked: true, startOnScreen: true });

    await assert.rejects(settle(slingProvider.strategy.execute(screen.fake.page, alphaProfile())), { constructor: ProfilePickerError, message: SLING_STAYED_OPEN },
      "the pass's own error leaves the strategy");
    assert.ok(lines.includes(SLING_STAYED_OPEN), "the pass's warning is logged");
    assert.deepEqual(screen.fake.navigations, [], "and nothing was loaded back");
  });

  test("a tune's load back that never finishes loading is bounded at the navigation timeout, and the rows wait runs again after it", async (t) => {

    /* The load back runs while a tune waits, so it holds the navigation timeout, its bound before the shared load. Its document keeps loading, so only that
     * ceiling ends it, and the pass answers the give-up as it answers any failed load back: the rows wait runs again. The tune runs past the default settle's
     * cap, so the row settles it on a longer one.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    await tuneDelivers(["Zulu Channel"]);

    const screen = makeSlingScreenPage({ holdLoadBack: true, startOnScreen: true });
    const result = await settleOnMockTimers(slingProvider.strategy.execute(screen.fake.page, alphaProfile()), { maxSteps: 400, timers: t.mock.timers });
    const loadBack = nthOf(screen.fake.navigations, 0, "load back");
    const rowsAgain = screen.fake.selectorWaits.at(-1);

    assert.deepEqual(result, { reason: "Could not locate Sling TV guide grid scroll container.", success: false }, "the strategy went on past its rows wait");
    assert.equal(loadBack.args[0], SLING_GUIDE_URL, "after loading the guide back");
    assert.equal((rowsAgain?.at ?? 0) - loadBack.at, CONFIG.streaming.navigationTimeout, "whose give-up came at the navigation timeout");
    assert.equal(rowsAgain?.args[0], "[data-testid^=\"channel-\"]", "the rows wait reads the channel rows");
    assert.equal((rowsAgain.args[1] as { visible?: boolean } | undefined)?.visible, true, "and asks for them visible, rendered rather than merely present");
  });
});

describe("Sling's direct loads", () => {

  test("the fast path loads the player under the navigation timeout to its DOMContentLoaded, answering a give-up with its prefix", async (t) => {

    // The fast path's player load runs while a tune waits, so its ceiling is the navigation timeout, and it ends at the player's own DOMContentLoaded. A player
    // that never loads and shows no progress gives up at that ceiling, before the stall window, and the answer carries that give-up as its cause.
    t.mock.method(globalThis, "fetch", async (): Promise<Response> => Response.json({ "playback_info": { asset: { guid: "asset-alpha" } } }));
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    await tuneDelivers(["Alpha"]);

    const fake = makeSlingPage({ holdGoto: true });
    const result = slingProvider.strategy.execute(fake.page, alphaProfile());

    for(let turn = 0; (turn < 50) && !fake.navigations[0]; turn++) {

      // eslint-disable-next-line no-await-in-loop
      await immediate();
    }

    assert.ok(fake.listeners.some((registration) => registration.event === "domcontentloaded"), "the player load waits for its DOMContentLoaded");

    // The load's ceiling shows in its goto's own timer, read before the clock moves, so a load under any other ceiling fails here by name.
    assert.equal((nthOf(fake.navigations, 0, "player load").args[1] as { timeout: number }).timeout,
      CONFIG.streaming.navigationTimeout + NAVIGATION_RELEASE_MARGIN_MS, "under a ceiling of the navigation timeout, the goto's timer just past it");

    t.mock.timers.tick(CONFIG.streaming.navigationTimeout);

    const answer = await result;

    assert.match(answer.reason ?? "", new RegExp("^Sling TV API fast path navigation failed: The wait for the page at \\S+ to load reached its " +
      formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity\\.$"),
    "the give-up came at the navigation timeout, after the prefix");
    assert.ok(isPageWaitError(answer.cause) && (answer.cause.kind === "ceiling"), "and the answer carries the load's give-up as its cause");
  });

  test("a walk's guide load that never finishes holds past the navigation timeout and gives up at the stall window, failing the walk", async () => {

    // A walk's guide load runs under the shared load's default ceiling, so a guide that never loads and shows no progress outlasts the navigation timeout and
    // gives up only once it has shown none for the stall window. The walk does not catch its load, so the give-up fails the walk. The walk runs on the clock
    // its entry is handed, the row's own.
    const clock = new TestClock();
    const fake = makeSlingPage({ clock, holdGoto: true });
    const walk = slingProvider.discoverChannels(fake.page, { clock });

    void walk.catch(() => { /* Read below. */ });
    await immediate();
    clock.advance(CONFIG.streaming.navigationTimeout);
    await immediate();

    assert.deepEqual(loadedUrlsOf(fake), [SLING_GUIDE_URL], "the walk loaded the guide once");

    clock.advance(CONFIG.streaming.videoTimeout - CONFIG.streaming.navigationTimeout);

    await assert.rejects(walk, { message: "The page made no progress for " + formatProseDuration(CONFIG.streaming.videoTimeout) + " while waiting for the page at " +
      SLING_GUIDE_URL + " to load; the page showed no activity.", name: "PageWaitError" }, "the walk fails with the load's give-up at the stall window");
  });
});

describe("Sling's player page", () => {

  test("the provider's player page matches each observed player address, and none of the pages that hold no channel's stream", () => {

    const pattern = slingProvider.playerPathPattern ?? assert.fail("the provider declares its player page");

    for(const path of [ "/1/program/abc/watch", "/1/asset/abc/watch" ]) {

      assert.ok(pattern.test(path), path + " is a player page");
    }

    for(const path of [ "/dashboard/home", "/1/asset/abc/watchlist", "/1/channel/abc", "/1/channel/abc/browse", "/dashboard/grid_guide/grid_guide_a_z" ]) {

      assert.ok(!pattern.test(path), path + " is no player page");
    }
  });
});

describe("Sling channel lookup", () => {

  // The playback info request a resolution makes for a channel, under the base the grid responses' playback URLs give, its path carrying the channel's GUID.
  const playbackInfoUrl = (guid: string): string => "https://cdn.sling.test/cms/api/channels/" + guid + "/schedule/now/playback_info.qvt";

  test("registers a page's guide listeners once, however many times a tune resolves on it", async () => {

    // A recovery re-tune resolves a direct URL on the page again, and a second set of listeners would file every guide response twice.
    const fake = makeSlingPage();

    await slingProvider.strategy.resolveDirectUrl?.("Zulu", fake.page);
    await slingProvider.strategy.resolveDirectUrl?.("Zulu", fake.page);

    assert.deepEqual(fake.listeners.map((registration) => registration.event), [ "request", "requestfailed", "requestfinished", "response" ],
      "one listener for each event the record and the cache read");
  });

  test("a prefix match gives way to a later capture of the exact name, which the next lookup resolves", async (t) => {

    /* The lookup falls back from a name to its local affiliate, "abc" finding "abc (wxxd)", and files that entry under the bare name. The tune's page resolves
     * cold first, which registers the tune's own listener, so the guide's later capture of the bare name reaches the live cache through that listener and
     * takes the bare name's key, and the next lookup resolves the channel the name names exactly.
     */
    const requested: string[] = [];

    t.mock.method(globalThis, "fetch", async (input: string | URL): Promise<Response> => {

      requested.push(String(input));

      return Response.json({ "playback_info": { asset: { guid: "asset-" + String(requested.length) } } });
    });

    const fake = makeSlingPage();

    assert.equal(await slingProvider.strategy.resolveDirectUrl?.("ABC", fake.page), null, "precondition: the first resolution is cold");

    fake.emit("response", gridResponse(["ABC (WXXD)"]));

    await immediate();

    assert.ok(await slingProvider.strategy.resolveDirectUrl?.("ABC", fake.page), "the bare name resolves through its affiliate");
    assert.deepEqual(requested, [playbackInfoUrl("guid-abc-(wxxd)")], "the affiliate's channel is the one the prefix match chose");

    fake.emit("response", gridResponse(["ABC"]));

    await immediate();

    assert.ok(await slingProvider.strategy.resolveDirectUrl?.("ABC", fake.page), "the bare name resolves after the exact capture");
    assert.equal(nthOf(requested, 1, "playback info request"), playbackInfoUrl("guid-abc"), "the exact capture took the bare name's key from the affiliate");
  });

  /**
   * Answers every playback info request with a response that never arrives, rejecting it with its signal's reason the moment that signal aborts, as a fetch
   * does, and records each request's signal.
   * @param t - The row's test context.
   * @returns The signals the requests carried, in request order.
   */
  const holdLookups = (t: TestContext): AbortSignal[] => {

    const signals: AbortSignal[] = [];

    t.mock.method(globalThis, "fetch", async (_input: string | URL, init?: RequestInit): Promise<Response> => {

      const { promise, reject } = Promise.withResolvers<Response>();
      const signal = init?.signal ?? new AbortController().signal;

      signals.push(signal);
      signal.addEventListener("abort", () => { reject(signal.reason); }, { once: true });

      return promise;
    });

    return signals;
  };

  test("ends a playback lookup that never answers at five seconds, and resolves no direct URL so the tune takes its guide", async (t) => {

    // The lookup's bound covers its response and its body alike, so an endpoint that never answers costs the tune five seconds rather than holding it.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const signals = holdLookups(t);

    await tuneDelivers(["Alpha"]);

    let resolved: unknown = "pending";

    void slingProvider.strategy.resolveDirectUrl?.("Alpha", makeSlingPage().page).then((url) => { resolved = url; });
    await immediate();
    t.mock.timers.tick(4999);
    await immediate();

    assert.equal(resolved, "pending", "the lookup holds up to its bound");

    t.mock.timers.tick(1);
    await immediate();
    await immediate();

    assert.equal(resolved, null, "and at five seconds resolves no direct URL");
    assert.ok(nthOf(signals, 0, "lookup signal").reason instanceof TimeLimitError, "the lookup ended on its own bound's lapse");
  });

  /**
   * Runs one resolution under a stream of its own on to its playback lookup, then ends that stream as termination does, aborting its controller and then
   * unregistering it, and reads that the lookup's request ended on the stream's reason and the resolution left on it. A stopped stream has nobody waiting on its
   * tune, so a resolution never sends it on to the guide.
   * @param t - The row's test context.
   * @param resolve - The resolution, handed the page it runs on.
   */
  const endLookupAsTerminationDoes = async (t: TestContext, resolve: (page: Page) => Promise<unknown>): Promise<void> => {

    const signals = holdLookups(t);
    const stream = new AbortController();
    const streamId = "sling-lookup-stream";

    await tuneDelivers(["Alpha"]);

    registerAbortController(streamId, stream);
    t.after(() => { unregisterAbortController(streamId); });

    const outcome = runWithStreamContext({ streamId }, async () => resolve(makeSlingPage().page));

    await waitUntil(() => signals.length > 0, { description: "the resolution to start its lookup" });
    stream.abort();
    unregisterAbortController(streamId);

    assert.equal(nthOf(signals, 0, "lookup signal").reason, stream.signal.reason, "the stream's end ended the lookup's request at once");

    await assert.rejects(outcome, (error: unknown) => error === stream.signal.reason, "the resolution left on the stream's reason");
  };

  test("leaves a direct resolution's playback lookup the tune's stream ended on the stream's reason", async (t) => {

    await endLookupAsTerminationDoes(t, async (page) => slingProvider.strategy.resolveDirectUrl?.("Alpha", page));
  });

  test("leaves the fast path's playback lookup the tune's stream ended on the stream's reason, with no fall to the guide", async (t) => {

    await endLookupAsTerminationDoes(t, async (page) => slingProvider.strategy.execute(page, alphaProfile()));
  });
});

describe("Sling's guide rows wait", () => {

  test("a walk whose guide is still loading holds its rows wait past the video timeout, to the walk's budget", async () => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    const { clock, settle } = rowClock();
    const fake = makeFakePage({ clock, documentReadyState: "interactive", onGoto: (call) => { call.resolve(null); } });
    const startedAt = clock.monotonic();
    const { channels } = await settle(slingProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(clock.monotonic() - startedAt, DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its rows wait, past the video timeout");
  });

  test("a tune's rows wait holds the video timeout, the window every first-row wait holds, before the guide answers as unrendered", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ documentReadyState: "interactive" });
    const result = await settleOnMockTimers(runWithStreamContext({ streamId: "sling-tune" }, async () => slingProvider.strategy.execute(fake.page, alphaProfile())),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.deepEqual(result, { guideUnavailable: true, reason: "Sling TV guide grid did not load.", success: false }, "the unrendered guide answers as unavailable");
    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "at the video timeout");
  });
});

/* The guide tune describes drive slingGridStrategy on a guide double after the Hulu suite's makeGuidePage: every evaluate the strategy makes is answered by a
 * marker its page function's source carries, and one the double does not know throws, so a read it does not serve fails naming itself rather than reading as
 * an answer further down the strategy. The rows wait answers at once, and the page's own events reach every listener the strategy and its waits register, the
 * tune's grid response listener among them, which a row fills the live cache through.
 */

// What a guide double can be told: the grid it measures, or null for a page with no scroll host to measure; the channels every read renders, each with the
// row its row container names, a target among them located at ON_NOW_POINT, or, when the window's target has no on-now cell, named as the match with no click
// point; whether the on-now click's route lands within the document, which answers every navigation wait armed before the click as Puppeteer answers a
// same-document navigation, or never lands; and what a row does as each click and each scrolled read lands, handed the count of them so far.
interface SlingGuidePageOptions {

  readonly grid?: Nullable<{ readonly rowHeight: number; readonly rowOffset: number; readonly totalRows: number }>;
  readonly onClick?: (count: number) => void;
  readonly onNow?: boolean;
  readonly onRead?: (count: number) => void;
  readonly route?: "lands" | "never";
  readonly window?: readonly { readonly name: string; readonly rowIndex: number }[];
}

// The scroll a read was handed: the offset it sets on the guide's scroll host, the row it waits for, and its wait's bound.
interface GuideScroll {

  readonly boundMs: number;
  readonly row: number;
  readonly top: number;
}

// What the rendered-channel read answers: the channels it read, the target's click point and the name that matched it, or null for a guide with no channels.
type GuideReadAnswer = Nullable<{ channels: { name: string; rowIndex: number }[]; clickTarget: Nullable<{ x: number; y: number }>; matchedName: Nullable<string> }>;

// The rendered-channel read's page function, as a row runs it against a synthetic guide.
type GuideRead = (target: Nullable<string>, scroll: Nullable<GuideScroll>) => Promise<GuideReadAnswer>;

// The guide double and the handles a row drives and reads it with.
interface SlingGuidePage {

  // Every point the mouse clicked, in order.
  readonly clicks: { x: number; y: number }[];

  // Calls every listener registered for the event, as Puppeteer delivers a page event: a request, its response or its failure among them.
  readonly emit: (event: string, ...args: unknown[]) => void;

  // The URL every load navigated the page to, in order.
  readonly loads: string[];

  // The options every navigation wait was armed with, in order.
  readonly navigationWaits: { signal?: AbortSignal; timeout?: number; waitUntil?: string }[];

  // The page function every scrolled read handed the page, in order, which a row runs against a synthetic guide.
  readonly scrollFunctions: unknown[];

  // The scroll every scrolled read was handed, in order.
  readonly scrolls: GuideScroll[];

  // The Page-shaped stub to hand the provider.
  readonly stub: Page;
}

// Where a rendered target's on-now cell sits in the guide double's viewport, the point its click lands on.
const ON_NOW_POINT = { x: 640, y: 360 };

/**
 * Builds the guide double a Sling tune runs on.
 * @param options - The grid the double measures. See SlingGuidePageOptions.
 * @returns The double.
 */
function makeSlingGuidePage(options: SlingGuidePageOptions = {}): SlingGuidePage {

  const clicks: { x: number; y: number }[] = [];
  const listeners: { event: string; listener: (...args: unknown[]) => void }[] = [];
  const loads: string[] = [];
  const navigationWaits: { signal?: AbortSignal; timeout?: number; waitUntil?: string }[] = [];
  const pendingRoutes: (() => void)[] = [];
  const scrollFunctions: unknown[] = [];
  const scrolls: GuideScroll[] = [];

  const evaluate = async (pageFunction: unknown, ...args: unknown[]): Promise<unknown> => {

    const source = String(pageFunction);

    await Promise.resolve();

    // The page wait's read of the document's readiness, which every guide wait makes as it starts, finds a parsed document.
    if(isDocumentReadinessRead(pageFunction)) {

      return "complete";
    }

    // The grid metadata read, recognized by the first row's offset it measures the time header with.
    if(source.includes("offsetTop")) {

      return options.grid ?? null;
    }

    // The rendered-channel read, recognized by the on-now cell it locates for the target, which it answers wherever the window renders the target: at the
    // cell's point, or naming the match alone for a target with no on-now cell. A read handed a scroll is recorded, and the double's rows are rendered
    // already, so it answers at once.
    if(source.includes("grid-program-cell-container")) {

      const [ target, scroll ] = args as [ Nullable<string>, Nullable<GuideScroll> ];

      if(scroll) {

        scrollFunctions.push(pageFunction);
        scrolls.push(scroll);
        options.onRead?.(scrolls.length);
      }

      const located = (options.window ?? []).some((channel) => channel.name === target);

      return { channels: options.window ?? [], clickTarget: (located && (options.onNow ?? true)) ? ON_NOW_POINT : null, matchedName: located ? target : null };
    }

    throw new Error("Unserved evaluate shape: " + source.slice(0, 160));
  };

  const stub = {

    evaluate,

    // A load answers the moment it is issued, as one reaching the readiness it waits for does, so the player load that follows a tune's lookup lands.
    goto: async (url: string): Promise<null> => {

      loads.push(url);

      await Promise.resolve();

      return null;
    },
    isClosed: (): boolean => false,
    mouse: {

      // The click lands the route the moment it is dispatched, for every navigation wait armed before it, so a wait armed after the click never sees the route.
      click: async (x: number, y: number): Promise<undefined> => {

        clicks.push({ x, y });
        options.onClick?.(clicks.length);

        if((options.route ?? "lands") === "lands") {

          for(const land of pendingRoutes.splice(0)) {

            land();
          }
        }

        await Promise.resolve();

        return undefined;
      }
    },
    off: (event: string, listener: (...args: unknown[]) => void): unknown => {

      const index = listeners.findIndex((registration) => (registration.event === event) && (registration.listener === listener));

      if(index >= 0) {

        listeners.splice(index, 1);
      }

      return stub;
    },
    on: (event: string, listener: (...args: unknown[]) => void): unknown => {

      listeners.push({ event, listener });

      return stub;
    },
    url: (): string => SLING_GUIDE_URL,

    // A navigation wait answers null when the route lands within the document, as Puppeteer's does, and ends on its signal.
    waitForNavigation: async (waitOptions: { signal?: AbortSignal; timeout?: number; waitUntil?: string }): Promise<null> => {

      const routed = Promise.withResolvers<null>();
      const land = (): void => { routed.resolve(null); };

      navigationWaits.push(waitOptions);
      pendingRoutes.push(land);
      waitOptions.signal?.addEventListener("abort", () => {

        const index = pendingRoutes.indexOf(land);

        if(index >= 0) {

          pendingRoutes.splice(index, 1);
        }

        routed.reject(waitOptions.signal?.reason);
      }, { once: true });

      return routed.promise;
    },
    waitForSelector: async (): Promise<unknown> => {

      await Promise.resolve();

      return {};
    }
  } as unknown as Page;

  return {

    clicks,
    emit: (event: string, ...args: unknown[]): void => {

      for(const registration of listeners.filter((candidate) => candidate.event === event)) {

        registration.listener(...args);
      }
    },
    loads,
    navigationWaits,
    scrollFunctions,
    scrolls,
    stub
  };
}

/**
 * Puts a guide double's tune listener on its page, as a cold tune's resolution does, and files a lineup through it.
 * @param guide - The guide double.
 * @param names - The channels the guide's load delivers.
 */
async function guideDelivers(guide: SlingGuidePage, names: readonly string[]): Promise<void> {

  assert.equal(await slingProvider.strategy.resolveDirectUrl?.("Zulu", guide.stub), null, "a cold tune resolves no direct URL");

  guide.emit("response", gridResponse(names));

  await immediate();
}

// What a scrolled read's phase reads: whether the read answered before the phase's change, after the change but before its bound, and by its bound, and the
// offset it left the guide at.
interface ScrollReading {

  readonly atBound: boolean;
  readonly beforeBound: boolean;
  readonly beforeChange: boolean;
  readonly scrollTop: number;
}

// A search's scrolled read, captured from a tune: the scroll it was handed, and a run of it against a synthetic guide's markup that makes the phase's change
// once the read has started and answers what the read answered and when.
interface ScrolledRead {

  readonly over: (markup: string, change: () => void, target?: string) => Promise<{ answer: GuideReadAnswer; reading: ScrollReading }>;
  readonly scroll: GuideScroll;
}

/**
 * Builds a synthetic guide whose one row container names the given row and holds the given channel, with no on-now cell.
 * @param renderedRow - The row the container names.
 * @param channel - The channel's normalized name.
 * @returns The guide's markup.
 */
function syntheticGuide(renderedRow: number, channel = "alpha"): string {

  return "<div class=\"guide-cell\"><div class=\"guide-row-container gridGuideRow-" + String(renderedRow) + "\"><div data-testid=\"channel-" + channel +
    "\"></div></div></div>";
}

/**
 * Captures the read a tune's first search probe hands the page, so a row runs it against synthetic guides. The tune runs on a guide double whose window sorts
 * before its target, Zulu, so its search scrolls, and the row's page pauses go on the runner's mock timers, which the read's bound then runs on. A run installs
 * the synthetic guide's observer as a global for the body, as a page's window carries it.
 * @param t - The row's test context.
 * @returns The read's scroll and its run.
 */
async function captureScrolledRead(t: TestContext): Promise<ScrolledRead> {

  mockPagePauses(t);

  const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [ { name: "alpha", rowIndex: 9 },
    { name: "bravo", rowIndex: 10 } ] });

  await guideDelivers(guide, ["Alpha"]);
  await settleOnMockTimers(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")), { maxSteps: 5000, stepMs: 1, timers: t.mock.timers });

  const read = (guide.scrollFunctions[0] ?? assert.fail("the search scrolled")) as GuideRead;
  const scroll = guide.scrolls[0] ?? assert.fail("the search scrolled");

  const over: ScrolledRead["over"] = async (markup, change, target = "zulu") => withDocument(markup, async (window) => {

    const globals = globalThis as { MutationObserver?: unknown };

    // The page's observer, and the shared normalizer the strategy's page preparation installs in every document of a Sling page.
    globals.MutationObserver = window.MutationObserver;
    Object.assign(window, { __prismcastNormalizeChannelName: normalizeChannelName });

    try {

      let answered = false;
      const reading = read(target, scroll).then((answer) => {

        answered = true;

        return answer;
      });

      await immediate();
      await immediate();

      const beforeChange = answered;

      change();
      await immediate();
      await immediate();

      const beforeBound = answered;

      t.mock.timers.tick(scroll.boundMs);
      await immediate();

      const atBound = answered;

      // A bound that held past its window is released here, so the phase reads its answer rather than holding the row open.
      t.mock.timers.tick(scroll.boundMs * 10);

      const answer = await reading;

      return { answer, reading: { atBound, beforeBound, beforeChange, scrollTop: document.querySelector(".guide-cell")?.scrollTop ?? -1 } };
    } finally {

      delete globals.MutationObserver;
    }
  });

  return { over, scroll };
}

describe("Sling's guide cache wait", () => {

  // Every line a row logs, with the mocked clock's reading when it was logged.
  let lines: { at: number; message: string }[] = [];
  let unsubscribe: Nullable<() => void> = null;

  before(() => {

    // The fallback to the guide is announced at debug level, so the category has to be on for its time to be read.
    initDebugFilter("tuning:sling");
  });

  after(() => {

    initDebugFilter("");
  });

  beforeEach(() => {

    lines = [];
    unsubscribe = subscribeToLogs((entry) => { lines.push({ at: Date.now(), message: entry.message }); });
  });

  afterEach(() => {

    unsubscribe?.();
    unsubscribe = null;
  });

  // The line the strategy logs as it falls back to the guide, which closes the cache wait.
  const fallbackLine = (): Nullable<{ at: number; message: string }> => lines.find((line) => line.message.includes("Sling binary search fallback")) ?? null;

  test("ends one cadence in once the cache stops growing, and searches the guide", async (t) => {

    // The guide's load filed its opening viewport and nothing more arrives, so the second read, one cadence after the first, finds the cache no larger and the
    // wait hands the tune to the guide search rather than holding it to the ceiling.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();

    await guideDelivers(guide, ["Alpha"]);

    const startedAt = Date.now();
    const result = await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.deepEqual(result, { reason: "Could not locate Sling TV guide grid scroll container.", success: false }, "the tune went on to the guide search");
    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 300, "one cadence after the wait began");
    assert.match(fallbackLine()?.message ?? "", /channel cache: 1,/, "over the cache the guide's load filed");
  });

  test("polls on while the cache grows, ending one cadence after it stops", async (t) => {

    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();

    await guideDelivers(guide, ["Alpha"]);

    setTimeout(() => { guide.emit("response", gridResponse(["Bravo"])); }, 200);
    setTimeout(() => { guide.emit("response", gridResponse(["Charlie"])); }, 500);

    const startedAt = Date.now();

    await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 900, "the reads at 300 and 600 milliseconds found it larger, and the read at 900 found it settled");
    assert.match(fallbackLine()?.message ?? "", /channel cache: 3,/, "after every page arrived");
  });

  test("polls on past a cache no larger while a grid request is in flight, and tunes the channel its response files through the fast path", async (t) => {

    // The guide asked for a page before the wait began, and its response, carrying the target, lands at 400 milliseconds: the read at 300 finds the cache no
    // larger but the request still open, and the read at 600 finds the target.
    t.mock.method(globalThis, "fetch", async (): Promise<Response> => Response.json({ "playback_info": { asset: { guid: "asset-zulu" } } }));

    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [ { name: "alpha", rowIndex: 9 },
      { name: "bravo", rowIndex: 10 } ] });
    const request = gridRequest();

    await guideDelivers(guide, ["Alpha"]);

    guide.emit("request", request);
    setTimeout(() => { guide.emit("response", gridResponse(["Zulu"], { request })); }, 400);

    const startedAt = Date.now();
    const result = await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));
    const fastPath = lines.find((line) => /^Sling API fast path for Zulu \(\d+ms\): https:\/\/watch\.sling\.com\/1\/asset\/asset-zulu\/watch\.$/.test(line.message));

    assert.equal((fastPath?.at ?? 0) - startedAt, 600, "the read at 600 milliseconds found the channel its response filed and took the fast path");
    assert.equal(fallbackLine(), null, "with no fall back to the guide");
    assert.deepEqual(guide.scrolls, [], "and no guide scroll");
    assert.deepEqual(result, { success: true }, "the tune succeeded");
    assert.deepEqual(guide.loads, ["https://watch.sling.com/1/asset/asset-zulu/watch"], "on its load of the channel's player");
  });

  test("counts the cache stopped only once every grid request has settled, by its response or its failure", async (t) => {

    // The wait begins with grid requests open: one answered at 200 milliseconds with a page that grows the cache, and one that fails at 250. The read at 300
    // finds the cache larger, and the read at 600 finds it no larger with nothing in flight.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();
    const answered = gridRequest();
    const failing = gridRequest();

    await guideDelivers(guide, ["Alpha"]);

    guide.emit("request", answered);
    guide.emit("request", failing);
    setTimeout(() => { guide.emit("response", gridResponse(["Bravo"], { request: answered })); }, 200);
    setTimeout(() => { guide.emit("requestfailed", failing); }, 250);

    const startedAt = Date.now();

    await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 600, "the read at 600 milliseconds found the cache settled with nothing in flight");
    assert.match(fallbackLine()?.message ?? "", /channel cache: 2,/, "after the answered page arrived");
  });

  test("holds the stop for a grid request still open after another ends by its response and then by its failure", async (t) => {

    /* Puppeteer releases a response's body as it reports its request's failure, so the first request open as the wait begins has its response and then its
     * failure at 100 milliseconds, and the parse of its body, released with the failure, rejects at 120. The other request stays open until its page lands at
     * 700, so the read at 600 finds the cache no larger with a request still in flight, and the read at 1200 is the first to find it settled with nothing in
     * flight.
     */
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();
    const parsed = Promise.withResolvers<undefined>();
    const ended = gridRequest(() => response);
    const response = gridResponse(["Bravo"], { parsed: parsed.promise, request: ended });
    const open = gridRequest();

    await guideDelivers(guide, ["Alpha"]);

    guide.emit("request", ended);
    guide.emit("request", open);
    setTimeout(() => {

      guide.emit("response", response);
      guide.emit("requestfailed", ended);
    }, 100);
    setTimeout(() => { parsed.reject(new Error("The body is unavailable.")); }, 120);
    setTimeout(() => { guide.emit("response", gridResponse(["Charlie"], { request: open })); }, 700);

    const startedAt = Date.now();

    await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 1200, "the read at 1200 milliseconds found the cache settled with nothing in flight");
    assert.match(fallbackLine()?.message ?? "", /channel cache: 2,/, "after the open request's page arrived, the ended request's page never filed");
  });

  test("holds the stop for a grid request still open when a response answers a request sent before the tune's listener", async (t) => {

    // A request the guide sent before the tune's listener was registered never joined the record, so its response at 100 milliseconds files its page and
    // removes nothing. The request sent after stays open until its page lands at 700, so the read at 1200 is the first to find the cache settled with nothing
    // in flight.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();
    const early = gridRequest();
    const open = gridRequest();

    guide.emit("request", early);

    await guideDelivers(guide, ["Alpha"]);

    guide.emit("request", open);
    setTimeout(() => { guide.emit("response", gridResponse(["Bravo"], { request: early })); }, 100);
    setTimeout(() => { guide.emit("response", gridResponse(["Charlie"], { request: open })); }, 700);

    const startedAt = Date.now();

    await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 1200, "the read at 1200 milliseconds found the cache settled with nothing in flight");
    assert.match(fallbackLine()?.message ?? "", /channel cache: 3,/, "after every page arrived");
  });

  test("counts the cache stopped at its cadence once a grid request finishes with no response", async (t) => {

    // Puppeteer can finish a request it never received a response for, and that finish is the request's one end. The request open as the wait begins finishes
    // so at 100 milliseconds, so the read at 300 finds the cache no larger with nothing in flight.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();
    const request = gridRequest();

    await guideDelivers(guide, ["Alpha"]);

    guide.emit("request", request);
    setTimeout(() => { guide.emit("requestfinished", request); }, 100);

    const startedAt = Date.now();

    await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 300, "the read at 300 milliseconds found the cache settled with nothing in flight");
  });

  for(const end of [ "requestfinished", "requestfailed" ] as const) {

    test("holds the stop for a grid request ended by " + end + " after its response until its page is filed, and tunes the channel it files", async (t) => {

      /* Puppeteer reports a request finished once its body has loaded, and failed when its body fails after its response arrived, releasing the body either
       * way, which can come before the listener has parsed and filed that body. The request open as the wait begins has its response and its end at 100
       * milliseconds, and its page, carrying the target, is filed at 700, so the reads at 300 and 600 find the cache no larger with the request still in
       * flight, and the read at 900 finds the target.
       */
      t.mock.method(globalThis, "fetch", async (): Promise<Response> => Response.json({ "playback_info": { asset: { guid: "asset-zulu" } } }));

      const settle = mockPagePauses(t);
      const guide = makeSlingGuidePage();
      const parsed = Promise.withResolvers<undefined>();
      const request = gridRequest(() => response);
      const response = gridResponse(["Zulu"], { parsed: parsed.promise, request });

      await guideDelivers(guide, ["Alpha"]);

      guide.emit("request", request);
      setTimeout(() => {

        guide.emit("response", response);
        guide.emit(end, request);
      }, 100);
      setTimeout(() => { parsed.resolve(undefined); }, 700);

      const startedAt = Date.now();

      await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

      const fastPath = lines.find((line) => /^Sling API fast path for Zulu \(\d+ms\): https:\/\/watch\.sling\.com\/1\/asset\/asset-zulu\/watch\.$/.test(line.message));

      assert.equal((fastPath?.at ?? 0) - startedAt, 900, "the read at 900 milliseconds found the channel the page filed and took the fast path");
      assert.equal(fallbackLine(), null, "with no fall back to the guide");
    });
  }

  test("ends at its first read once the cache runs past the target without holding it, saying so", async (t) => {

    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();

    await guideDelivers(guide, ["Zulu Channel"]);

    const startedAt = Date.now();

    await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Alpha")));

    assert.ok(lines.some((line) => line.message === "Cache frontier \"zulu channel\" passed target \"alpha\" without holding it."), "the frontier is reported");
    assert.equal((fallbackLine()?.at ?? 0) - startedAt, 0, "and the tune went on to the guide search at the first read");
  });

  test("hands each search scroll the row it scrolls to and its bound, and reads the rows with no pause of its own", async (t) => {

    /* Each probe's read scrolls and waits in the page for the row it scrolled to, so the strategy pays no settle of its own between a scroll and its read: the
     * search's probes, each a read handed a scroll with its offset, its row and the 200 millisecond bound, take less time on the clock than one such settle past
     * the cache wait's one cadence. The clock steps a millisecond at a time, so the strategy's own continuations add only a step or so each. The rows every
     * probe reads sort before the target, so the search walks to the guide's end and reports the channel missing.
     */
    mockPagePauses(t);

    const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [ { name: "alpha", rowIndex: 9 },
      { name: "bravo", rowIndex: 10 } ] });

    await guideDelivers(guide, ["Alpha"]);

    const startedAt = Date.now();
    const result = await settleOnMockTimers(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")), { maxSteps: 5000, stepMs: 1, timers: t.mock.timers });
    const elapsed = Date.now() - startedAt;

    assert.deepEqual(result, { reason: "Could not find channel Zulu in Sling TV guide grid.", success: false }, "the search ran to the guide's end");
    assert.deepEqual(guide.scrolls[0], { boundMs: 200, row: 9, top: 30 + (9 * 120) }, "the first probe's read was handed its offset, the midpoint row and the bound");
    assert.deepEqual(guide.scrolls.map((scroll) => scroll.row), [ 9, 14, 17, 18, 19 ], "each probe's read waited for the row it scrolled to");
    assert.ok(guide.scrolls.every((scroll) => (scroll.top === (30 + (scroll.row * 120))) && (scroll.boundMs === 200)), "at that row's offset and the same bound");
    assert.ok((elapsed >= 300) && (elapsed < 500), "with less than one settle spent past the cache wait's one cadence, " + String(elapsed) + "ms");
  });

  test("runs each search scroll in the page, setting the offset and answering for its row at once, on the change that renders it, or at its bound", async (t) => {

    /* The read waits in the page, so the row takes the page function the search handed the page and runs it against a synthetic guide. The guide renders the
     * scrolled-to row's channel from the start, on a container the virtualizer recycles by rewriting its row class, or never, and the target's channel nowhere,
     * so the row alone decides the wait. Each phase reads whether the read answered before its change as well as after it.
     */
    const { over, scroll } = await captureScrolledRead(t);
    const { row, top } = scroll;

    // The change each phase makes to the guide once the read starts: none, or the virtualizer recycling the guide's one container to the scrolled-to row by
    // rewriting its row class.
    const unchanged = (): void => { /* The guide stays as it is. */ };
    const recycle = (): void => {

      document.querySelector(".guide-row-container")?.setAttribute("class", "guide-row-container gridGuideRow-" + String(row));
    };

    assert.deepEqual((await over(syntheticGuide(row), unchanged)).reading, { atBound: true, beforeBound: true, beforeChange: true, scrollTop: top },
      "a row rendered already answers at once, at its offset");
    assert.deepEqual((await over(syntheticGuide(row - 6), recycle)).reading, { atBound: true, beforeBound: true, beforeChange: false, scrollTop: top },
      "a container recycled to the row answers then");
    assert.deepEqual((await over(syntheticGuide(row - 6), unchanged)).reading, { atBound: true, beforeBound: false, beforeChange: false, scrollTop: top },
      "a row that never renders answers at the bound");
  });

  test("waits on the target's own row for its on-now cell, and reads its click point once the cell appears", async (t) => {

    // The target's channel stands at the scrolled-to row before its on-now cell does, and the read answers only once the cell is appended. happy-dom lays
    // nothing out, so the cell's rect is stubbed for the read to measure.
    const { over, scroll } = await captureScrolledRead(t);
    const appendCell = (): void => {

      const cell = document.createElement("div");

      cell.className = "grid-program-cell-container active";
      stubRect(cell, { height: 100, width: 200, x: 100, y: 300 });
      document.querySelector(".guide-row-container")?.append(cell);
    };

    const { answer, reading } = await over(syntheticGuide(scroll.row, "zulu"), appendCell);

    assert.deepEqual(reading, { atBound: true, beforeBound: true, beforeChange: false, scrollTop: scroll.top }, "the read answered once the cell appeared, not before");
    assert.deepEqual(answer?.clickTarget, { x: 200, y: 350 }, "at the cell's center");
    assert.equal(answer.matchedName, "zulu", "naming the match");
  });

  test("matches a channel the guide writes with a curly apostrophe to a target typed with a straight one", async (t) => {

    const { over, scroll } = await captureScrolledRead(t);
    const { answer } = await over(syntheticGuide(scroll.row, "Zulu\u2019s Place"), () => { /* The row stands already. */ }, "zulu's place");

    assert.equal(answer?.matchedName, "zulu's place", "the read names the curly-apostrophe row as the straight-apostrophe target");
  });

  test("answers a target's own row whose on-now cell never appears at the bound, naming the match with no click point", async (t) => {

    const { over, scroll } = await captureScrolledRead(t);
    const { answer, reading } = await over(syntheticGuide(scroll.row, "zulu"), () => { /* The cell never appears. */ });

    assert.deepEqual(reading, { atBound: true, beforeBound: false, beforeChange: false, scrollTop: scroll.top }, "the read answered at its bound, not before");
    assert.equal(answer?.matchedName, "zulu", "naming the match");
    assert.equal(answer.clickTarget, null, "with no click point");
  });

  test("leaves on the stream's reason when the tune's stream ends during the wait", async (t) => {

    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage();
    const stream = new AbortController();

    registerAbortController("sling-cache-wait", stream);
    t.after(() => { unregisterAbortController("sling-cache-wait"); });

    await guideDelivers(guide, ["Alpha"]);

    setTimeout(() => { guide.emit("response", gridResponse(["Bravo"])); }, 200);

    // The stream ends as termination ends it, its controller aborted and then unregistered.
    setTimeout(() => {

      stream.abort();
      unregisterAbortController("sling-cache-wait");
    }, 400);

    await assert.rejects(settle(runWithStreamContext({ streamId: "sling-cache-wait" }, async () => slingProvider.strategy.execute(guide.stub,
      slingProfile("Zulu")))), (error: unknown) => error === stream.signal.reason, "the tune left on the stream's reason");
    assert.equal(fallbackLine(), null, "without falling back to the guide");
  });

  test("tunes a channel its search missed through the fast path, when the search's scrolls filed it", async (t) => {

    // The first scrolled read brings in the grid page holding the target, which the tune's listener files, while the window the search reads never renders the
    // target, so the search ends not found and the cache answers the lookup that follows.
    t.mock.method(globalThis, "fetch", async (): Promise<Response> => Response.json({ "playback_info": { asset: { guid: "asset-zulu" } } }));

    const settle = mockPagePauses(t);
    const guide: SlingGuidePage = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, onRead: (count) => {

      if(count === 1) {

        guide.emit("response", gridResponse(["Zulu"]));
      }
    }, window: [ { name: "alpha", rowIndex: 9 }, { name: "bravo", rowIndex: 10 } ] });

    await guideDelivers(guide, ["Alpha"]);

    const result = await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.ok(lines.some((line) => line.message === "Sling API fast path for Zulu after the guide search missed it: https://watch.sling.com/1/asset/asset-zulu/watch."),
      "the lookup after the missed search found the channel its scrolls filed");
    assert.deepEqual(result, { success: true }, "the tune succeeded");
    assert.deepEqual(guide.loads, ["https://watch.sling.com/1/asset/asset-zulu/watch"], "on its load of the channel's player");
  });

  test("looks a channel the cache held at the fast path up once, answering not found when that lookup fails and the search misses it", async (t) => {

    // The guide's load files the target before the wait begins, so the fast path looks it up, and the playback endpoint fails that lookup. The window the search
    // reads never renders the target, so the search ends not found, and the cache holds nothing the search filed, so the endpoint is not asked again.
    const lookup = t.mock.method(globalThis, "fetch", async (): Promise<Response> => new Response(null, { status: 503 }));
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [ { name: "alpha", rowIndex: 9 },
      { name: "bravo", rowIndex: 10 } ] });

    await guideDelivers(guide, [ "Alpha", "Zulu" ]);

    const result = await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.deepEqual(result, { reason: "Could not find channel Zulu in Sling TV guide grid.", success: false }, "the search ended not found");
    assert.equal(lookup.mock.callCount(), 1, "after the fast path's one lookup");
    assert.deepEqual(guide.loads, [], "with no player load");
  });
});

describe("Sling's guide click", () => {

  // A guide whose first probe renders the target, so the search finds it at once and the strategy goes on to its on-now click.
  const TARGET_GUIDE: SlingGuidePageOptions = { grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [{ name: "zulu", rowIndex: 9 }] };

  test("a route within the document opens the player on the click's first attempt", async (t) => {

    // Sling's on-now click routes inside the document rather than loading the player page, and the navigation wait, armed before the click, answers that route.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage(TARGET_GUIDE);

    await guideDelivers(guide, ["Alpha"]);

    const result = await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));
    const wait = nthOf(guide.navigationWaits, 0, "navigation wait");

    assert.deepEqual(result, { success: true }, "the route opened the player");
    assert.deepEqual(guide.clicks, [ON_NOW_POINT], "on one click of the on-now cell");
    assert.equal(guide.navigationWaits.length, 1, "after one navigation wait");
    assert.equal(wait.waitUntil, "domcontentloaded", "which a full load would answer at its DOMContentLoaded");
    assert.equal(wait.timeout, 0, "with its own timer off");
    assert.ok(wait.signal instanceof AbortSignal, "so the page wait around it ends it through its signal");
  });

  test("a matched channel with no on-now cell ends the search not found on the probe that read it, with no click", async (t) => {

    // The first probe's window holds the target with nothing to click, so the target sorts inside that window, and Sling sets no policy for such a miss.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage({ ...TARGET_GUIDE, onNow: false });

    await guideDelivers(guide, ["Alpha"]);

    const result = await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));

    assert.deepEqual(result, { reason: "Could not find channel Zulu in Sling TV guide grid.", success: false }, "the search ended not found");
    assert.equal(guide.scrolls.length, 1, "on its one scrolled read");
    assert.deepEqual(guide.clicks, [], "with no click");
  });

  test("a second tune of a channel the guide has shown reads it scrolled to the row the first tune filed, through the row shortcut", async (t) => {

    // The first tune's search finds the target at its first probe, the midpoint row 9, in a window that renders the target at row 15, and files that row. The
    // second tune reads row 15 through the row shortcut, a row the search's first probe never scrolls to, so a second tune that searched would read row 9 again.
    const settle = mockPagePauses(t);
    const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [{ name: "zulu", rowIndex: 15 }] });

    await guideDelivers(guide, ["Alpha"]);

    assert.deepEqual(await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu"))), { success: true }, "the first tune opened the player");
    assert.deepEqual(await settle(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu"))), { success: true }, "and so did the second");
    assert.deepEqual(guide.scrolls.map((scroll) => scroll.row), [ 9, 15 ], "the search's read scrolled to its first midpoint, and the shortcut's to the filed row");
  });

  test("a click whose route never lands gives up at each attempt's window, naming the player page once", async (t) => {

    // Each attempt holds its window from the attempt ladder, the first two the retry timeout and the last the navigation timeout, and the failure the last one
    // answers states its page wait's give-up after the click's own sentence.
    mockPagePauses(t);

    const guide = makeSlingGuidePage({ ...TARGET_GUIDE, route: "never" });

    await guideDelivers(guide, ["Alpha"]);

    const result = await settleOnMockTimers(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")), { maxSteps: 400, timers: t.mock.timers });

    assert.equal(guide.clicks.length, 3, "every attempt clicked");
    assert.equal(result.success, false, "and the tune failed");
    assert.equal(result.reason, "Sling TV's guide click did not open the player: The wait for Sling TV's player page reached its " +
      formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity.", "naming the page once");
    assert.ok(isPageWaitError(result.cause) && (result.cause.kind === "ceiling"), "and carrying the page wait's give-up as its cause");
  });

  for(const attempt of [ 1, 3 ]) {

    test("a stream that ends during attempt " + String(attempt) + "'s wait ends the tune on its reason, with no further attempt", async (t) => {

      // An attempt's wait ends with the tune's stream, and the attempt leaves on the stream's reason rather than answering a failure the ladder would retry.
      // Each earlier attempt gives up at its retry window first, and the stream ends a second into the attempt the row names, as termination ends it, its
      // controller aborted and then unregistered.
      mockPagePauses(t);

      const stream = new AbortController();
      const guide = makeSlingGuidePage({ ...TARGET_GUIDE, onClick: (count) => {

        if(count === attempt) {

          setTimeout(() => {

            stream.abort();
            unregisterAbortController("sling-click-stream");
          }, 1000);
        }
      }, route: "never" });

      registerAbortController("sling-click-stream", stream);
      t.after(() => { unregisterAbortController("sling-click-stream"); });

      await guideDelivers(guide, ["Alpha"]);

      const tune = runWithStreamContext({ streamId: "sling-click-stream" }, async () => slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")));
      const ended = await settleOnMockTimers(tune.then(() => null, (error: unknown) => error), { maxSteps: 400, timers: t.mock.timers });

      assert.ok(stream.signal.aborted, "precondition: the stream ended during the attempt");
      assert.equal(ended, stream.signal.reason, "the tune left on the stream's reason");
      assert.equal(guide.clicks.length, attempt, "with no attempt after the one the stream ended");
    });
  }
});
