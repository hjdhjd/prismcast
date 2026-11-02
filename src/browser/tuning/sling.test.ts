/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sling.test.ts: Unit tests for the Sling TV provider's channel discovery and its channel lookup. The guide's lineup arrives in paginated grid API responses
 * during the guide's load, so every row drives the provider from the general page double: the double settles the guide load, the channel-row wait and the
 * scroll read at once, holds the network-idle wait open until the row settles it, and the row delivers each grid response through the page's own response
 * event, which is how Puppeteer hands it to the provider.
 *
 * The discovery rows hold a lineup and then run a walk, because what discovery has to get right is what happens to a held lineup: a walk that reads the guide
 * replaces it whole, a walk that fails, is stopped, or throws leaves it in place, and a partial walk never replaces a complete lineup. A complete lineup takes
 * the provider's completeness threshold of channels, so the lineups here are generated. A tune leaves the live cache unmarked, so the rows that hold a tune's
 * entries read them back through the provider's tune validator, which reads the live cache entry by entry. The lookup row resolves one name on a tune's page
 * before and after the guide captures the exact name, reading which channel each resolution chose from the playback info request it makes, whose path carries
 * the channel's GUID; the lookup's bound rows hold that request open, ending it at its own bound or with the tune's stream. Every channel name and identifier
 * here is invented.
 *
 * A walk and a tune that meet the profile screen pause on the system clock - each press's settle, the pass's polls - and the provider takes no clock, so a row
 * that meets the screen puts its pauses on the runner's mock timers through mockPagePauses and awaits the provider through the settle it returns, which steps
 * the mocked clock until the provider answers.
 */
import type { ChannelSelectionProfile, DiscoveredChannel, Nullable } from "../../types/index.ts";
import { TimeLimitError, formatProseDuration, registerAbortController, runWithStreamContext, subscribeToLogs, unregisterAbortController } from "../../utils/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { setTimeout as delay, setImmediate as immediate } from "node:timers/promises";
import { loadedUrlsOf, makeFakePage, mockPagePauses, nthOf, settleOnMockTimers } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/index.ts";
import { DISCOVERY_WALK_TIMEOUT } from "./shared.ts";
import type { FakePage } from "../../testing.helpers.ts";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../navigation.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../profilePicker.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { getProfilePicker } from "../../config/services.ts";
import { isPageWaitError } from "../pageWait.ts";
import { makeProfile } from "../../config/profiles.helpers.ts";
import { slingProvider } from "./sling.ts";
import { waitUntil } from "homebridge-plugin-utils/testing";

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
 * Builds the profile a Sling tune selects with, for a channel the rows' live cache does not hold.
 * @returns The profile.
 */
function alphaProfile(): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "slingGrid" }, channelSelector: "Alpha" }) as ChannelSelectionProfile;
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

    assert.deepEqual(namesOf(await settle(walk)), FIRST_LINEUP, "the walk reads the guide past the screen");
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

  test("a walk's guide load that never finishes holds past the navigation timeout and gives up at the stall window, failing the walk", async (t) => {

    // A walk's guide load runs under the shared load's default ceiling, so a guide that never loads and shows no progress outlasts the navigation timeout and
    // gives up only once it has shown none for the stall window. The walk does not catch its load, so the give-up fails the walk.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeSlingPage({ holdGoto: true });
    const walk = slingProvider.discoverChannels(fake.page);

    void walk.catch(() => { /* Read below. */ });
    await immediate();
    t.mock.timers.tick(CONFIG.streaming.navigationTimeout);
    await immediate();

    assert.deepEqual(loadedUrlsOf(fake), [SLING_GUIDE_URL], "the walk loaded the guide once");

    t.mock.timers.tick(CONFIG.streaming.videoTimeout - CONFIG.streaming.navigationTimeout);

    await assert.rejects(walk, { message: "The page made no progress for " + formatProseDuration(CONFIG.streaming.videoTimeout) + " while waiting for the page at " +
      SLING_GUIDE_URL + " to load; the page showed no activity.", name: "PageWaitError" }, "the walk fails with the load's give-up at the stall window");
  });
});

describe("Sling channel lookup", () => {

  // The playback info request a resolution makes for a channel, under the base the grid responses' playback URLs give, its path carrying the channel's GUID.
  const playbackInfoUrl = (guid: string): string => "https://cdn.sling.test/cms/api/channels/" + guid + "/schedule/now/playback_info.qvt";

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

  test("leaves a playback lookup the tune's stream ended on the stream's reason, in the direct resolution and in the fast path alike", async (t) => {

    // A stopped stream has nobody waiting on its tune, so neither resolution sends it on to the guide: each rethrows the stream's reason the moment the stream
    // ends its lookup.
    const signals = holdLookups(t);

    await tuneDelivers(["Alpha"]);

    for(const resolve of [ async (page: Page): Promise<unknown> => slingProvider.strategy.resolveDirectUrl?.("Alpha", page),
      async (page: Page): Promise<unknown> => slingProvider.strategy.execute(page, alphaProfile()) ]) {

      const stream = new AbortController();
      const streamId = "sling-lookup-stream-" + String(signals.length);

      registerAbortController(streamId, stream);
      t.after(() => { unregisterAbortController(streamId); });

      const before = signals.length;
      const outcome = runWithStreamContext({ streamId }, async () => resolve(makeSlingPage().page));

      // eslint-disable-next-line no-await-in-loop -- Each resolution runs on to its lookup before its stream ends.
      await waitUntil(() => signals.length > before, { description: "the resolution to start its lookup" });
      stream.abort();

      assert.equal(nthOf(signals, before, "lookup signal").reason, stream.signal.reason, "the stream's end ended the lookup's request at once");

      // eslint-disable-next-line no-await-in-loop -- Each resolution's outcome is read before the next one starts.
      await assert.rejects(outcome, (error: unknown) => error === stream.signal.reason, "the resolution left on the stream's reason");
    }
  });
});

describe("Sling's guide rows wait", () => {

  test("a walk whose guide is still loading holds its rows wait past the video timeout, to the walk's budget", async (t) => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ documentReadyState: "interactive", onGoto: (call) => { call.resolve(null); } });

    const channels = await settleOnMockTimers(slingProvider.discoverChannels(fake.page), { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(Date.now(), DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its rows wait, past the video timeout");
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
