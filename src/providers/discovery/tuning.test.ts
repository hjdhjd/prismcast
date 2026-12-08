/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the Discovery Networks provider module. The strategy reads one page, the /schedule hub, whose rails each hold one tile, so what
 * these rows guard is the read of that page: it waits for a tile and then for the page's loading indicator to go before it reads the rails, visits each rail and
 * reads its one tile, keeps a watch tile as a channel to cache, names a tile linking to the plan's offer as a channel the plan leaves out and keeps a signed-out
 * tile nowhere, follows rails that arrive while it reads, ends at the first rail that shows no tile, and marks itself whole only when the indicator went, every
 * rail gave a tile and the rail count held with none unvisited. The tune answers a channel the plan leaves out with the typed refusal ahead of its cache lookup,
 * and the navigator and the reasons name the service.
 *
 * The page double answers each page function by its name: the rail list as the row's schedule stands at that instant on the row's clock, the scroll that brings a
 * rail into view, and the tile read of one rail. Every row runs on a test clock it hands the provider's entry and the page double, so a wait the read makes is
 * measured on the same timeline the row reads. The channel names, watch paths and rail ids are invented.
 */

import type { ChannelSelectionProfile, Nullable } from "../../types/index.ts";
import type { FakePage, FakePageOptions, RowClock } from "../../testing.helpers.ts";
import { LOG, initDebugFilter, subscribeToLogs } from "../../utils/index.ts";
import { afterEach, describe, test } from "node:test";
import { loadedUrlsOf, makeFakePage, rowClock } from "../../testing.helpers.ts";
import assert from "node:assert/strict";
import { discoveryProvider } from "./tuning.ts";
import { getDomainConfig } from "../../config/profiles/profiles.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";

// The schedule hub and the site's home page, which the navigator enters at the hub in place of.
const HUB_URL = "https://play.discovery.com/schedule";
const HOME_URL = "https://play.discovery.com/";

// The schedule's rail sections, and the selector of a tile inside one, which the read's first wait waits for.
const SCHEDULE_RAIL = "section[data-testid^=\"schedule-page-multilevel-\"]";
const FIRST_TILE = SCHEDULE_RAIL + " a";

// The window a rail's tile is waited for once the rail is in view.
const RAIL_TILE_WINDOW_MS = 5000;

// What the reason for a schedule that never rendered says.
const MISSING_SCHEDULE_REASON = "Discovery Networks schedule not found on /schedule. Discovery Networks may have restructured the page, or the subscription may " +
  "not be active.";

/**
 * A rail of the row's schedule: the tile it shows, or null for a rail that never renders one, and the instant on the row's clock it arrives at, from the row's
 * start, at once unless the row says otherwise.
 */
interface Rail {

  readonly arrivesAtMs?: number;
  readonly tile: Nullable<{ href: string; name: string }>;
}

/**
 * Builds a watch tile, which links to its channel's watch page.
 * @param name - The channel's name.
 * @param id - The invented id the watch path carries.
 * @returns The rail.
 */
function watchRail(name: string, id: string): Rail {

  return { tile: { href: "/channel/watch/" + id + "/live", name } };
}

/**
 * Builds a tile for a channel the account's plan leaves out, which links to the plan's offer.
 * @param name - The channel's name.
 * @returns The rail.
 */
function planRail(name: string): Rail {

  return { tile: { href: "https://play.discovery.com/auth/product?channel=case", name } };
}

/**
 * Builds a signed-out tile, which links to the TV provider picker.
 * @param name - The channel's name.
 * @returns The rail.
 */
function signedOutRail(name: string): Rail {

  return { tile: { href: "/auth/providers?channel=case", name } };
}

/**
 * Builds a page double on the schedule. The first tile's wait and every document load settle at once unless the row answers them itself, and each page function
 * the read calls answers by its name: the rail list holds the rails that have arrived by the row's clock, the scroll answers nothing, and a rail's tile read
 * answers that rail's tile.
 * @param clock - The row's clock and its start.
 * @param rails - The row's schedule.
 * @param onWaitForSelector - Answers the first tile's wait, settling it at once unless the row hands its own.
 * @param loadingUntilMs - The instant on the row's clock, from the row's start, until which the schedule shows its loading indicator: never, unless the row says.
 * @returns The page double, with the scrolls it was asked for by rail position.
 */
function makeSchedulePage({ clock }: RowClock, rails: readonly Rail[], onWaitForSelector: FakePageOptions["onWaitForSelector"] = (call): void => {

  call.resolve({});
}, loadingUntilMs = 0): FakePage & { scrolls: number[] } {

  const startedAt = clock.monotonic();
  const scrolls: number[] = [];
  const arrived = (): Rail[] => rails.filter((rail) => (rail.arrivesAtMs ?? 0) <= (clock.monotonic() - startedAt));

  const fake = makeFakePage({

    clock,
    documentReadyState: "complete",
    onEvaluate: (call) => {

      switch((call.args[0] as { name?: string }).name) {

        case "isScheduleLoading": {

          call.resolve((clock.monotonic() - startedAt) < loadingUntilMs);

          return;
        }

        case "readScheduleRails": {

          call.resolve(arrived().map((_, index) => "schedule-page-multilevel-rail-" + String(index)));

          return;
        }

        case "scrollScheduleRail": {

          scrolls.push(call.args[2] as number);
          call.resolve(undefined);

          return;
        }

        case "readScheduleTile": {

          call.resolve(arrived()[call.args[2] as number]?.tile ?? null);

          return;
        }

        default: {

          call.reject(new Error("The schedule double answers no other page function."));
        }
      }
    },
    onGoto: (call) => { call.resolve(null); },
    onWaitForSelector
  });

  return Object.assign(fake, { scrolls });
}

/**
 * Narrows a neutral profile to what the strategy requires: the Discovery Networks selection strategy and a non-null channel selector.
 * @param channelSelector - The channel name the strategy looks for on the schedule.
 * @returns The narrowed profile.
 */
function makeDiscoveryProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "discoveryHub" }, channelSelector }) as ChannelSelectionProfile;
}

afterEach(() => {

  // The channel cache is module state, so every test starts from the empty cache a browser restart produces.
  discoveryProvider.strategy.clearCache?.();
});

describe("Discovery Networks schedule read", () => {

  test("waits first for a tile inside a rail, never for a rail alone", async () => {

    const row = rowClock();
    const fake = makeSchedulePage(row, [watchRail("Case Cooking", "aaa")]);

    await row.settle(discoveryProvider.discoverChannels(fake.page, { clock: row.clock }));

    assert.equal(fake.selectorWaits[0]?.args[0], FIRST_TILE, "the read's first wait is on a tile inside a rail");
  });

  test("caches a watch tile alone, answers a channel the plan leaves out with outsidePlan, and a signed-out channel as not found", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The missing channel names the schedule's channels in a line of its own. */ });

    const row = rowClock();
    const fake = makeSchedulePage(row, [ watchRail("Case Cooking", "aaa"), planRail("Case Homes"), signedOutRail("Case Science") ]);
    const tune = async (selector: string): Promise<unknown> => row.settle(discoveryProvider.strategy.execute(fake.page, makeDiscoveryProfile(selector),
      { clock: row.clock }));

    assert.deepEqual(await tune("Case Homes"), { outsidePlan: true, reason: "Channel Case Homes is outside the TV provider plan Discovery Networks is linked " +
      "through.", success: false }, "the plan's channel answers the typed refusal");
    assert.deepEqual(discoveryProvider.getCachedChannels()?.map((channel) => channel.name), ["Case Cooking"], "the whole read cached the watch tile alone");
    assert.deepEqual(fake.scrolls, [ 0, 1, 2 ], "after visiting every rail in document order");
    assert.deepEqual(await tune("Case Science"), { reason: "Channel Case Science not found in Discovery Networks schedule.", success: false },
      "the signed-out channel is not the plan's refusal");
    assert.deepEqual(await tune("Case Cooking"), { success: true }, "the watch tile tunes");
    assert.equal(loadedUrlsOf(fake).at(-1), "https://play.discovery.com/channel/watch/aaa/live", "at the watch page the hub's origin and the tile's path make");
    assert.equal(((await tune("CASE HOMES")) as { outsidePlan?: boolean }).outsidePlan, true, "and the plan's channel is refused whatever case names it");
  });

  test("answers outsidePlan for a channel the plan leaves out even while a cache left standing still holds its watch URL", async () => {

    // The second read lists the channel only outside the plan, so its draft holds nothing and never commits, and the cache keeps the first read's address.
    const row = rowClock();
    const first = makeSchedulePage(row, [ watchRail("Case Cooking", "aaa"), watchRail("Case Homes", "bbb") ]);

    await row.settle(discoveryProvider.discoverChannels(first.page, { clock: row.clock }));

    const second = makeSchedulePage(row, [planRail("Case Homes")]);
    const answer = await row.settle(discoveryProvider.strategy.execute(second.page, makeDiscoveryProfile("Case Homes"), { clock: row.clock }));

    assert.equal(await discoveryProvider.strategy.resolveDirectUrl?.("Case Homes", second.page), "https://play.discovery.com/channel/watch/bbb/live",
      "the cache left standing still holds the earlier watch URL");
    assert.deepEqual(answer, { outsidePlan: true, reason: "Channel Case Homes is outside the TV provider plan Discovery Networks is linked through.",
      success: false }, "and the tune answers the plan's refusal ahead of the lookup");
    assert.deepEqual(loadedUrlsOf(second), [], "loading nothing");
  });

  test("visits the rails that arrive after the first settle, and marks the read whole once a settle finds none unvisited", async () => {

    // The opening rails stand at the first tile, the next arrives while the first settle of the rail count runs, and the last once that settle has held.
    const row = rowClock();
    const fake = makeSchedulePage(row, [ watchRail("Case Cooking", "aaa"), watchRail("Case Homes", "bbb"), { ...watchRail("Case Science", "ccc"), arrivesAtMs: 500 },
      { ...watchRail("Case Travel", "ddd"), arrivesAtMs: 2000 } ]);
    const { channels, complete } = await row.settle(discoveryProvider.discoverChannels(fake.page, { clock: row.clock }));

    assert.deepEqual(channels.map((channel) => channel.name), [ "Case Cooking", "Case Homes", "Case Science", "Case Travel" ], "every rail's channel was read");
    assert.deepEqual(fake.scrolls, [ 0, 1, 2, 3 ], "each rail visited once, in document order");
    assert.equal(complete, true, "and the read is whole");
    assert.deepEqual(discoveryProvider.exportDurableLineup?.(), [

      { channelSelector: "Case Cooking", name: "Case Cooking", watchUrl: "https://play.discovery.com/channel/watch/aaa/live" },
      { channelSelector: "Case Homes", name: "Case Homes", watchUrl: "https://play.discovery.com/channel/watch/bbb/live" },
      { channelSelector: "Case Science", name: "Case Science", watchUrl: "https://play.discovery.com/channel/watch/ccc/live" },
      { channelSelector: "Case Travel", name: "Case Travel", watchUrl: "https://play.discovery.com/channel/watch/ddd/live" }
    ], "a whole read exports its rows for the saved lineup");
  });

  test("waits out the schedule's loading indicator, so a part that arrives once a rail count has held is still read", async () => {

    // The last rail arrives long after a settle of the opening rails would have held, while the page still shows its loading indicator.
    const row = rowClock();
    const rails = [ watchRail("Case Cooking", "aaa"), watchRail("Case Homes", "bbb"), { ...watchRail("Case Science", "ccc"), arrivesAtMs: 3000 } ];
    const { channels, complete } = await row.settle(discoveryProvider.discoverChannels(makeSchedulePage(row, rails, undefined, 3200).page, { clock: row.clock }));

    assert.deepEqual(channels.map((channel) => channel.name), [ "Case Cooking", "Case Homes", "Case Science" ], "the late part's channel was read");
    assert.equal(complete, true, "and the read is whole");
  });

  test("leaves a read unmarked when the loading indicator still stands at its window's end", async () => {

    // The indicator never goes, so nothing says the rail list holds every part, and the read answers what it read without marking itself whole.
    const row = rowClock();
    const rails = [ watchRail("Case Cooking", "aaa"), watchRail("Case Homes", "bbb") ];
    const { channels, complete } = await row.settle(discoveryProvider.discoverChannels(makeSchedulePage(row, rails, undefined, Infinity).page,
      { clock: row.clock }));

    assert.deepEqual(channels.map((channel) => channel.name), [ "Case Cooking", "Case Homes" ], "the read answers the rails it visited");
    assert.equal(complete, false, "unmarked");
    assert.equal(discoveryProvider.getCachedChannels(), null, "so a cold cache answers nothing");
  });

  test("leaves a read whose rail count never holds unmarked, so a cold cache answers nothing", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The settle's give-up line is read by the settling read's own rows. */ });

    // A rail arrives every half second, so no settle of the rail count ever holds.
    const row = rowClock();
    const rails = Array.from({ length: 200 }, (_, index) => ({ ...watchRail("Case Channel " + String(index), "r" + String(index)), arrivesAtMs: index * 500 }));
    const { channels, complete } = await row.settle(discoveryProvider.discoverChannels(makeSchedulePage(row, rails).page, { clock: row.clock }));

    assert.ok(channels.length > 0, "the read answers the rails it visited");
    assert.equal(complete, false, "unmarked");
    assert.equal(discoveryProvider.getCachedChannels(), null, "so a cold cache answers nothing");
  });

  test("ends at the first rail that shows no tile, after that rail's window alone, as a schedule that did not render", async () => {

    // The second and third rails never render a tile, so the read ends on the second, one window after it came into view, and never waits on the third.
    const row = rowClock();
    const rails = [ watchRail("Case Cooking", "aaa"), { tile: null }, { tile: null }, watchRail("Case Travel", "ddd") ];
    const walk = makeSchedulePage(row, rails);
    const startedAt = row.clock.monotonic();

    assert.deepEqual((await row.settle(discoveryProvider.discoverChannels(walk.page, { clock: row.clock }))).channels, [], "the walk answers nothing");
    assert.equal(row.clock.monotonic() - startedAt, RAIL_TILE_WINDOW_MS, "after one rail's window and no more");
    assert.deepEqual(walk.scrolls, [ 0, 1 ], "having visited no rail past the one that showed no tile");

    const tune = makeSchedulePage(row, rails);

    assert.deepEqual(await row.settle(discoveryProvider.strategy.execute(tune.page, makeDiscoveryProfile("Case Cooking"), { clock: row.clock })),
      { guideUnavailable: true, reason: MISSING_SCHEDULE_REASON, success: false }, "and a tune answers it as a schedule that did not render");
  });

  test("answers a schedule whose first tile never shows as a schedule that did not render, naming Discovery Networks", async () => {

    const row = rowClock();
    const fake = makeSchedulePage(row, [watchRail("Case Cooking", "aaa")], (call) => { call.reject(new Error("No tile.")); });

    assert.deepEqual(await row.settle(discoveryProvider.strategy.execute(fake.page, makeDiscoveryProfile("Case Cooking"), { clock: row.clock })),
      { guideUnavailable: true, reason: MISSING_SCHEDULE_REASON, success: false }, "the guide-unavailable answer the tune's one reload keys on");
  });
});

describe("Discovery Networks navigator", () => {

  test("enters the schedule hub in place of the home page, announcing it under the provider's own category, and loads every other address as given", async (t) => {

    const lines: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.level === "debug") {

        lines.push(entry.message);
      }
    });

    initDebugFilter("tuning:discovery");
    t.after(() => {

      unsubscribe();
      initDebugFilter("");
    });

    const navigate = discoveryProvider.strategy.navigate;

    assert.ok(navigate, "the strategy declares a navigator");

    const home = makeFakePage({ onGoto: (call) => { call.resolve(null); } });
    const watch = makeFakePage({ onGoto: (call) => { call.resolve(null); } });

    await navigate(home.page, HOME_URL, {});
    await navigate(watch.page, "https://play.discovery.com/channel/watch/aaa/live", {});

    assert.deepEqual(loadedUrlsOf(home), [HUB_URL], "the home page entered at the schedule hub");
    assert.deepEqual(loadedUrlsOf(watch), ["https://play.discovery.com/channel/watch/aaa/live"], "a watch page loaded as given");
    assert.deepEqual(lines, ["Entering the Discovery Networks channel hub in place of the home page."], "the hub entry announced once, naming the service");
  });
});

describe("Discovery Networks site row", () => {

  test("dismisses the Legal Terms prompt and tags the hub's sources with the provider's id", () => {

    const row = getDomainConfig(HUB_URL);

    assert.ok(row, "a site row holds the hub");
    assert.equal(row.dismissSelector, "div[role=\"alertdialog\"][data-testid=\"consent-modal-dialog\"] button[data-testid=\"consent-modal-button-0\"]",
      "the overlay poll clicks the prompt's Agree button inside its dialog");
    assert.equal(row.serviceTag, "discovery", "and the hub's sources carry the provider's id as their service tag");
  });

  test("is joined in dismissing that prompt by the Food Network site row, the platform's channel website, which stays tagged with no provider", () => {

    const row = getDomainConfig("https://play.foodnetwork.com/channel/watch/case-channel/case-program");

    assert.ok(row, "a site row holds a Food Network watch address");
    assert.equal(typeof row.dismissSelector, "string", "the row declares a dismissal");
    assert.equal(row.dismissSelector, getDomainConfig(HUB_URL)?.dismissSelector, "the overlay poll clicks the same Agree button on a Food Network page");
    assert.equal(row.serviceTag, undefined, "and a Food Network address stays a channel website's, its sources carrying no provider's id");
  });
});
