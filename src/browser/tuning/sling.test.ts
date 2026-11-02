/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sling.test.ts: Unit tests for the Sling TV provider's channel discovery, its channel lookup and its guide tune. The guide's lineup arrives in paginated grid
 * API responses during the guide's load, so the discovery, lookup and profile screen rows drive the provider from the general page double: the double settles
 * the guide load, the channel-row wait and the scroll read at once, holds the network-idle wait open until the row settles it, and the row delivers each grid
 * response through the page's own response event, which is how Puppeteer hands it to the provider. The guide tune's rows drive the strategy from a guide
 * double of this file's own, after hulu.test.ts's, which answers each read the strategy makes by a marker in its source.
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
import { TimeLimitError, formatProseDuration, initDebugFilter, registerAbortController, runWithStreamContext, subscribeToLogs,
  unregisterAbortController } from "../../utils/index.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { setTimeout as delay, setImmediate as immediate } from "node:timers/promises";
import { isDocumentReadinessRead, loadedUrlsOf, makeFakePage, mockPagePauses, nthOf, settleOnMockTimers, withDocument } from "../../testing.helpers.ts";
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

/* The guide tune describes drive slingGridStrategy on a guide double after hulu.test.ts's makeGuidePage: every evaluate the strategy makes is answered by a
 * marker its page function's source carries, and one the double does not know throws, so a read it does not serve fails naming itself rather than reading as
 * an answer further down the strategy. The rows wait answers at once, and the page's own events reach every listener the strategy and its waits register, the
 * tune's grid response listener among them, which a row fills the live cache through.
 */

// What a guide double can be told: the grid it measures, or null for a page with no scroll host to measure; the channels every scroll renders, each with the
// row its row container names, a target among them located at ON_NOW_POINT; whether the on-now click's route lands within the document, which answers every
// navigation wait armed before the click as Puppeteer answers a same-document navigation, or never lands; and what a row does as each click lands, handed
// the count of clicks so far.
interface SlingGuidePageOptions {

  readonly grid?: Nullable<{ readonly rowHeight: number; readonly rowOffset: number; readonly totalRows: number }>;
  readonly onClick?: (count: number) => void;
  readonly route?: "lands" | "never";
  readonly window?: readonly { readonly name: string; readonly rowIndex: number }[];
}

// The guide double and the handles a row drives and reads it with.
interface SlingGuidePage {

  // Every point the mouse clicked, in order.
  readonly clicks: { x: number; y: number }[];

  // Calls every listener registered for the event, as Puppeteer delivers a page event.
  readonly emit: (event: string, ...args: unknown[]) => void;

  // The options every navigation wait was armed with, in order.
  readonly navigationWaits: { signal?: AbortSignal; timeout?: number; waitUntil?: string }[];

  // The page function every scroll handed the page, in order, which a row runs against a synthetic guide.
  readonly scrollFunctions: unknown[];

  // The arguments every scroll's wait was handed, in order: the scroll offset, the row it waits for and its bound.
  readonly scrolls: (readonly unknown[])[];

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
  const navigationWaits: { signal?: AbortSignal; timeout?: number; waitUntil?: string }[] = [];
  const pendingRoutes: (() => void)[] = [];
  const scrollFunctions: unknown[] = [];
  const scrolls: (readonly unknown[])[] = [];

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

    // A scroll and its wait for the row it scrolled to, recognized by the observer it waits on. The double's rows are rendered already, so it answers at once.
    if(source.includes("MutationObserver")) {

      scrollFunctions.push(pageFunction);
      scrolls.push(args);

      return undefined;
    }

    // The rendered-channel read, recognized by the on-now cell it locates for the target, which it answers wherever the window renders the target.
    if(source.includes("grid-program-cell-container")) {

      const located = (options.window ?? []).some((channel) => channel.name === args[0]);

      return { channels: options.window ?? [], clickTarget: located ? ON_NOW_POINT : null, matchedName: located ? args[0] : null };
    }

    throw new Error("Unserved evaluate shape: " + source.slice(0, 160));
  };

  const stub = {

    evaluate,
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

// What a search scroll's phase reads: whether the scroll answered before its bound and by it, and the offset it left the guide at.
interface ScrollReading {

  readonly atBound: boolean;
  readonly beforeBound: boolean;
  readonly scrollTop: number;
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

    /* The scroll waits in the page for the row it scrolled to, so the strategy pays no settle of its own between a scroll and its read: the search's probes, each
     * a scroll handed its offset, its row and the 200 millisecond bound, take less time on the clock than one such settle past the cache wait's one cadence. The
     * clock steps a millisecond at a time, so the strategy's own continuations add only a step or so each. The rows every probe reads sort before the target,
     * so the search walks to the guide's end and reports the channel missing.
     */
    mockPagePauses(t);

    const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [ { name: "alpha", rowIndex: 9 },
      { name: "bravo", rowIndex: 10 } ] });

    await guideDelivers(guide, ["Alpha"]);

    const startedAt = Date.now();
    const result = await settleOnMockTimers(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")), { maxSteps: 5000, stepMs: 1, timers: t.mock.timers });
    const elapsed = Date.now() - startedAt;

    assert.deepEqual(result, { reason: "Could not find channel Zulu in Sling TV guide grid.", success: false }, "the search ran to the guide's end");
    assert.deepEqual(guide.scrolls[0], [ 30 + (9 * 120), 9, 200 ], "the first probe's scroll was handed its offset, the midpoint row and the bound");
    assert.deepEqual(guide.scrolls.map((args) => args[1]), [ 9, 14, 17, 18, 19 ], "each probe's scroll waited for the row it scrolled to");
    assert.ok(guide.scrolls.every((args) => (args[0] === (30 + (Number(args[1]) * 120))) && (args[2] === 200)), "at that row's offset and the same bound");
    assert.ok((elapsed >= 300) && (elapsed < 500), "with less than one settle spent past the cache wait's one cadence, " + String(elapsed) + "ms");
  });

  test("runs each search scroll in the page, setting the offset and answering for its row at once, on the change that renders it, or at its bound", async (t) => {

    /* The scroll waits in the page, so the row takes the page function the search handed the page and runs it against a synthetic guide whose window carries
     * the observer the wait watches the guide with, installed as a global for the body as a page's window carries it. The guide renders the scrolled-to row's
     * channel from the start, on a container the virtualizer recycles by rewriting its row class, or never, and the bound runs on the runner's mock timers.
     */
    mockPagePauses(t);

    const guide = makeSlingGuidePage({ grid: { rowHeight: 120, rowOffset: 30, totalRows: 20 }, window: [ { name: "alpha", rowIndex: 9 },
      { name: "bravo", rowIndex: 10 } ] });

    await guideDelivers(guide, ["Alpha"]);
    await settleOnMockTimers(slingProvider.strategy.execute(guide.stub, slingProfile("Zulu")), { maxSteps: 5000, stepMs: 1, timers: t.mock.timers });

    const scroll = (guide.scrollFunctions[0] ?? assert.fail("the search scrolled")) as (scrollTo: number, row: number, boundMs: number) => Promise<void>;
    const [ offset, row, boundMs ] = (guide.scrolls[0] ?? []) as [number, number, number];

    // A guide whose one row container names the given row and holds a channel.
    const guideAt = (renderedRow: number): string => "<div class=\"guide-cell\"><div class=\"guide-row-container gridGuideRow-" + String(renderedRow) +
      "\"><div data-testid=\"channel-alpha\"></div></div></div>";

    // The change each phase makes to the guide once the scroll starts: none, or the virtualizer recycling the guide's one container to the scrolled-to row by
    // rewriting its row class.
    const unchanged = (): void => { /* The guide stays as it is. */ };
    const recycle = (): void => {

      document.querySelector(".guide-row-container")?.setAttribute("class", "guide-row-container gridGuideRow-" + String(row));
    };

    // Runs the scroll over a guide rendering the given row, makes the phase's change, and reads whether the scroll answered before its bound and by it, and the
    // offset the guide was left at.
    const scrollOver = async (renderedRow: number, change: () => void): Promise<ScrollReading> => withDocument(guideAt(renderedRow), async (window) => {

      const globals = globalThis as { MutationObserver?: unknown };

      globals.MutationObserver = window.MutationObserver;

      try {

        let answered = false;
        const scrolled = scroll(offset, row, boundMs).then(() => { answered = true; });

        change();
        await immediate();
        await immediate();

        const beforeBound = answered;

        t.mock.timers.tick(boundMs);
        await immediate();

        const atBound = answered;

        // A bound that held past its window is released here, so the phase reads its answer rather than holding the row open.
        t.mock.timers.tick(boundMs * 10);
        await scrolled;

        return { atBound, beforeBound, scrollTop: document.querySelector(".guide-cell")?.scrollTop ?? -1 };
      } finally {

        delete globals.MutationObserver;
      }
    });

    assert.deepEqual(await scrollOver(row, unchanged), { atBound: true, beforeBound: true, scrollTop: offset }, "a row rendered already answers at once, at its offset");
    assert.deepEqual(await scrollOver(row - 6, recycle), { atBound: true, beforeBound: true, scrollTop: offset }, "a container recycled to the row answers then");
    assert.deepEqual(await scrollOver(row - 6, unchanged), { atBound: true, beforeBound: false, scrollTop: offset }, "a row that never renders answers at the bound");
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
