/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the DirecTV Stream provider. The provider's in-page interceptor reports everything it learns through console signals - the
 * lineup as [DIRECTV-CHANNELS], a direct tune's outcome as [DIRECTV-TUNE-OK] or [DIRECTV-TUNE-FAIL] - so every row drives the provider from the general page
 * double: the double answers the interceptor's new-document installs, holds the guide load open until the row settles it, and the row delivers each signal
 * through the page's own console event, which is how Puppeteer hands it to the provider.
 *
 * The discovery rows hold a lineup from a first walk and then run a second one, because what discovery has to get right is what happens to a held lineup: a
 * walk that reads the guide replaces it whole, and a walk that fails, is stopped, or throws leaves it in place. The walk polls its draft's completeness mark on
 * the system clock at its own cadence, so a row that tells a draft-reading poll from a live-reading one delivers the lineup after the poll's first read. The tune rows
 * drive each outcome the direct tune reports through the strategy's own resolve and execute hooks. Every channel name and identifier here is invented.
 *
 * The provider runs on the clock its entry is handed, the system clock unless a row hands one. A row whose walk reaches the poll's sleep and hands no clock
 * puts its pauses on the runner's mock timers through mockPagePauses and awaits the walk through the settle it returns, which steps the mocked clock until the
 * walk answers. Each row enables the mock itself, never the file for every row, so a tune row's bound stays on the real timer it arms in production. The
 * discovery rows whose walk reaches that sleep enable it through mockPagePauses; the rows that move a tune's or a guide load's own bounds, the fallback guide
 * load that never finishes and the tune whose stream ends during its signal wait, enable it directly; the silent interceptor's tune timeout, the walk's lineup
 * wait and the discovery guide load that never finishes run on a test clock the row hands the tune or the walk, because the page wait measures their windows on
 * the monotonic reading, which the runner's mock timers never move; every other row runs on the real timers.
 */

import type { ChannelSelectionProfile, DiscoveredChannel, Nullable } from "../../types/index.ts";
import type { FakePage, PauseSettle } from "../../testing.helpers.ts";
import { LOG, extractDomain, formatProseDuration, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../utils/index.ts";
import { afterEach, describe, test } from "node:test";
import { loadedUrlsOf, makeFakePage, mockPagePauses, nthOf, rowClock } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../../browser/page/navigation.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { directvProvider } from "./tuning.ts";
import { getProviderForDomain } from "../../browser/tuning/channelSelection.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";

// The guide URL discovery loads and the logo click fallback opens.
const DIRECTV_GUIDE_URL = "https://stream.directv.com/guide";

// The lineup a first walk reads, and the lineup a later read finds: one channel kept, one dropped, one added.
const FIRST_LINEUP: readonly string[] = [ "Alpha Network", "Bravo Network" ];
const SECOND_LINEUP: readonly string[] = [ "Alpha Network", "Charlie Network" ];

// The debug line a walk whose page its caller closed records in place of the install failure's warning.
const CLOSED_INSTALL_LINE = "Discovery stopped before its interceptor installed because its page closed.";

/**
 * Builds the console message the interceptor emits for a lineup, each channel carrying the identifiers a tune dispatches with.
 * @param names - The channel names the lineup lists.
 * @returns The console message double.
 */
function lineupMessage(names: readonly string[]): unknown {

  const channels = names.map((name, index) => ({ callSign: "C" + String(index), channelId: "ccid-" + String(index), channelName: name,
    resourceId: "resource-" + name.toLowerCase().replaceAll(" ", "-") }));

  return consoleMessage("[DIRECTV-CHANNELS] " + JSON.stringify(channels));
}

/**
 * Builds a console message as Puppeteer hands it to a console listener.
 * @param text - The message's text.
 * @returns The console message double.
 */
function consoleMessage(text: string): unknown {

  return { text: (): string => text };
}

/**
 * Builds a page double that answers every new-document install the interceptor makes and holds every guide load open for the row to settle.
 * @param options - The clock the double's stamps read, the system clock unless the row hands one, whether the first install rejects, which is the discovery
 *   walk's fast exit, and whether every guide load rejects.
 * @returns The page double.
 */
function makeDirectvPage(options: { clock?: Clock; gotoRejects?: boolean; installRejects?: boolean } = {}): FakePage {

  return makeFakePage({

    clock: options.clock,
    onEvaluateOnNewDocument: (call, index) => {

      if(options.installRejects && (index === 0)) {

        call.reject(new Error("The new-document script could not be installed."));

        return;
      }

      call.resolve({ identifier: "script-" + String(index) });
    },
    onGoto: options.gotoRejects ? (call): void => { call.reject(new Error("Navigation failed.")); } : undefined
  });
}

/**
 * Lets the walk run until it waits on its next timer, which for a walk past its guide load is the poll's cadence sleep after its first read.
 */
async function untilPollSleeps(): Promise<void> {

  await immediate();
}

/**
 * Waits, one turn of the event loop at a time, until the page double has received a guide load, so a row can settle it.
 * @param fake - The page double.
 * @param index - The load's position among the page's loads.
 * @returns Resolves once the load has been issued.
 */
async function guideLoad(fake: FakePage, index = 0): Promise<void> {

  for(let turn = 0; (turn < 50) && !fake.navigations[index]; turn++) {

    // Sequential by definition: each turn lets the walk run up to its next wait before the double is read again.
    // eslint-disable-next-line no-await-in-loop
    await immediate();
  }

  nthOf(fake.navigations, index, "guide load").resolve(null);
}

/**
 * Runs a discovery walk on a page that loads the guide and delivers the lineup while the walk's poll sleeps after its first read, then settles the walk on the
 * row's mock timers.
 * @param names - The channel names the lineup lists.
 * @param settle - The row's settle on its mock timers.
 * @param fake - The page the walk runs on; a fresh one when omitted.
 * @param loadIndex - The guide load this walk makes, counted across the walks the page has run.
 * @returns The walk's result.
 */
async function walkWithLineup(names: readonly string[], settle: PauseSettle, fake: FakePage = makeDirectvPage(), loadIndex = 0): Promise<DiscoveredChannel[]> {

  const walk = directvProvider.discoverChannels(fake.page);

  await guideLoad(fake, loadIndex);
  await untilPollSleeps();

  fake.emit("console", lineupMessage(names));

  return (await settle(walk)).channels;
}

/**
 * Projects a lineup down to the names it reports.
 * @param channels - The lineup.
 * @returns The names, in the order the lineup holds them.
 */
function namesOf(channels: Nullable<DiscoveredChannel[]>): string[] {

  return (channels ?? []).map((channel) => channel.name);
}

// Narrows a neutral profile to what the strategy requires: the DirecTV selection strategy and a non-null channel selector.
function directvProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "directvGrid" }, channelSelector }) as ChannelSelectionProfile;
}

afterEach(() => {

  // The channel cache is module state, so every row starts from the cleared state a browser restart produces.
  directvProvider.strategy.clearCache?.();
});

describe("DirecTV channel discovery", () => {

  test("a walk that reads the guide replaces the held lineup whole, which serves readers until the read lands", async (t) => {

    const settle = mockPagePauses(t);

    await walkWithLineup(FIRST_LINEUP, settle);

    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "precondition: the first walk left its lineup cached");

    const fake = makeDirectvPage();
    const walk = directvProvider.discoverChannels(fake.page);

    await guideLoad(fake);
    await untilPollSleeps();

    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "the held lineup answers while the walk waits for its read");

    fake.emit("console", lineupMessage(SECOND_LINEUP));

    assert.deepEqual(namesOf((await settle(walk)).channels), SECOND_LINEUP, "the walk answers its own read");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), SECOND_LINEUP, "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose interceptor fails to install keeps the held lineup", async (t) => {

    const settle = mockPagePauses(t);

    t.mock.method(LOG, "warn", () => { /* The install failure's warning is not under test here. */ });

    await walkWithLineup(FIRST_LINEUP, settle);

    assert.deepEqual((await settle(directvProvider.discoverChannels(makeDirectvPage({ installRejects: true }).page))).channels, [],
      "the failed walk answers an empty list");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a walk whose interceptor fails to install on a page still open warns", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });

    assert.deepEqual((await directvProvider.discoverChannels(makeDirectvPage({ installRejects: true }).page)).channels, [], "the failed walk answers an empty list");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]), ["Failed to install DirecTV discovery interceptor: %s."], "the failure warns once");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === CLOSED_INSTALL_LINE).length, 0, "and records no closed page");
  });

  test("a walk whose page closed before its interceptor installed records the end at debug level and warns nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });

    // The caller closed the page to end the walk, and the install it was waiting on fails for that close.
    const fake: FakePage = makeFakePage({ onEvaluateOnNewDocument: (call) => {

      fake.setClosed(true);
      call.reject(new Error("The new-document script could not be installed because the target closed."));
    } });

    assert.deepEqual((await directvProvider.discoverChannels(fake.page)).channels, [], "the stopped walk answers an empty list");
    assert.equal(warn.mock.calls.length, 0, "the close's failed install warns nothing");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === CLOSED_INSTALL_LINE).map((call) => call.arguments[0]), ["tuning:directv"],
      "and is recorded once at debug level, in the walk's category");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    // The draft is full and marked complete before the page closes, so the only rule standing between it and the live cache is the closed page.
    const settle = mockPagePauses(t);

    await walkWithLineup(FIRST_LINEUP, settle);

    const fake = makeDirectvPage();
    const walk = directvProvider.discoverChannels(fake.page);

    await guideLoad(fake);
    await untilPollSleeps();

    fake.emit("console", lineupMessage(SECOND_LINEUP));
    fake.setClosed(true);

    assert.deepEqual(namesOf((await settle(walk)).channels), SECOND_LINEUP, "the stopped walk still answers the read it completed");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when the lineup lands after the close", async (t) => {

    const settle = mockPagePauses(t);

    await walkWithLineup(FIRST_LINEUP, settle);

    const fake = makeDirectvPage();
    const walk = directvProvider.discoverChannels(fake.page);

    await guideLoad(fake);
    await untilPollSleeps();

    fake.setClosed(true);
    fake.emit("console", lineupMessage(SECOND_LINEUP));

    assert.deepEqual(namesOf((await settle(walk)).channels), SECOND_LINEUP, "the walk answers the read that landed in its draft");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a walk that throws keeps the held lineup, even with the read it completed", async (t) => {

    // The lineup arrives during the guide load, so the draft is full and marked when the load rejects, which the walk does not catch.
    const settle = mockPagePauses(t);

    await walkWithLineup(FIRST_LINEUP, settle);

    const fake = makeDirectvPage();
    const walk = directvProvider.discoverChannels(fake.page);

    for(let turn = 0; (turn < 50) && !fake.navigations[0]; turn++) {

      // eslint-disable-next-line no-await-in-loop
      await immediate();
    }

    fake.emit("console", lineupMessage(SECOND_LINEUP));
    nthOf(fake.navigations, 0, "guide load").reject(new Error("Navigation failed."));

    await assert.rejects(settle(walk), /Navigation failed/, "the walk rejects");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "and the held lineup stands");
  });

  test("a retry on the same page reads into a draft of its own, which commits", async (t) => {

    const settle = mockPagePauses(t);

    t.mock.method(LOG, "warn", () => { /* The first walk's install failure is not under test here. */ });

    // The incomplete-walk retry reruns discovery on the page the first walk used. The first walk's listener is gone with that walk, so the retry's lineup has to
    // reach the retry's own draft.
    const fake = makeDirectvPage({ installRejects: true });

    assert.deepEqual((await settle(directvProvider.discoverChannels(fake.page))).channels, [], "the first walk on the page found nothing");
    assert.deepEqual(namesOf(await walkWithLineup(FIRST_LINEUP, settle, fake)), FIRST_LINEUP, "the retry answers its own read");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "and its draft committed");
    assert.equal(fake.listeners.length, 0, "neither walk left a listener on the page");
  });

  test("a tune's lineup lands in the live cache", async () => {

    const fake = makeDirectvPage();

    assert.equal(await directvProvider.strategy.resolveDirectUrl?.("Alpha Network", fake.page), null, "the tune resolves no direct URL");

    fake.emit("console", lineupMessage(FIRST_LINEUP));

    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "the tune's own listener filed the lineup in the live cache");
  });
});

describe("DirecTV direct tune outcomes", () => {

  /**
   * Resolves a direct URL for a channel on a fresh page that already holds the lineup, then starts the strategy's execute on that page, which waits for the
   * interceptor's tune signal.
   * @param options - The clock the tune and the page double's stamps run on, the system clock unless the row hands one, and whether the page's guide loads
   *   reject, for the logo click fallback's fast exit.
   * @returns The page double and the strategy's pending result.
   */
  async function startTune(options: { clock?: Clock; gotoRejects?: boolean } = {}): Promise<{ fake: FakePage;
    result: ReturnType<typeof directvProvider.strategy.execute>; }> {

    const fake = makeDirectvPage(options);

    assert.equal(await directvProvider.strategy.resolveDirectUrl?.("Alpha Network", fake.page), null, "the tune resolves no direct URL");

    fake.emit("console", lineupMessage(FIRST_LINEUP));

    return { fake, result: directvProvider.strategy.execute(fake.page, directvProfile("Alpha Network"), { clock: options.clock }) };
  }

  test("a tune the interceptor reports done succeeds as a direct tune and keeps the channel's entry", async () => {

    const { fake, result } = await startTune();

    fake.emit("console", consoleMessage("[DIRECTV-TUNE-OK]"));

    assert.deepEqual(await result, { directTune: true, success: true }, "the reported success is the tune's result");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), FIRST_LINEUP, "and the channel's entry stays cached");
    assert.equal(fake.navigations.length, 0, "no fallback load followed");
  });

  test("a tune the interceptor reports failed drops the channel's entry and falls back to the logo click, which opens the guide", async () => {

    const { fake, result } = await startTune({ gotoRejects: true });

    fake.emit("console", consoleMessage("[DIRECTV-TUNE-FAIL] Channel \"Alpha Network\" not found in lineup."));

    assert.deepEqual(await result, { guideUnavailable: true, reason: "DirecTV guide failed to load for the logo click fallback.", success: false },
      "the fallback's guide load is what failed the tune");
    assert.deepEqual(loadedUrlsOf(fake), [DIRECTV_GUIDE_URL], "the fallback opened the guide");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), ["Bravo Network"], "and the failed channel's entry was dropped");
  });

  test("a tune whose interceptor never signals waits out the tune timeout before it falls back to the logo click", async (t) => {

    /* The tune wait holds the tune timeout, the interceptor's own poll budget and its margin, as its ceiling and its stall window, past the video timeout a
     * guide wait takes by default, so the interceptor always has its whole budget to answer. The module keeps the timeout private, so the row states its value:
     * the interceptor's 10 second budget and 2 seconds over.
     */
    const tuneTimeoutMs = 12000;
    const clock = new TestClock();
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const { fake, result } = await startTune({ clock, gotoRejects: true });

    await immediate();
    clock.advance(tuneTimeoutMs - 1);
    await immediate();

    assert.equal(fake.navigations.length, 0, "no fallback load starts while the tune timeout runs");

    clock.advance(1);

    assert.deepEqual(await result, { guideUnavailable: true, reason: "DirecTV guide failed to load for the logo click fallback.", success: false },
      "the fallback ran once the wait gave up, and its failed guide load answered the tune");
    assert.deepEqual(debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Timed out waiting for interceptor signal"))
      .map((call) => call.arguments.slice(2)), [[ "Alpha Network", tuneTimeoutMs ]], "after the lapse's debug line, naming the tune timeout");
  });

  test("a fallback guide load that never finishes gives up at the navigation timeout, logs the give-up and answers the guide unavailable", async (t) => {

    // The fallback's guide load is a tune-path load, so its ceiling is the navigation timeout. A guide that never loads and shows no progress gives up there,
    // before the stall window, and the fallback answers as it does any failed guide load, its debug line carrying the give-up.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const { fake, result } = await startTune();

    fake.emit("console", consoleMessage("[DIRECTV-TUNE-FAIL] Channel \"Alpha Network\" not found in lineup."));

    await immediate();

    // The load's ceiling shows in its goto's own timer, read before the clock moves, so a load under any other ceiling fails here by name.
    assert.equal((fake.navigations[0]?.args[1] as { timeout?: number } | undefined)?.timeout, CONFIG.streaming.navigationTimeout + NAVIGATION_RELEASE_MARGIN_MS,
      "the fallback's guide load runs under a ceiling of the navigation timeout, the goto's timer just past it");

    t.mock.timers.tick(CONFIG.streaming.navigationTimeout);

    assert.deepEqual(await result, { guideUnavailable: true, reason: "DirecTV guide failed to load for the logo click fallback.", success: false },
      "the fallback's give-up answers the guide unavailable");
    assert.deepEqual(loadedUrlsOf(fake), [DIRECTV_GUIDE_URL], "after one guide load");
    assert.deepEqual(debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Guide load for the logo click fallback failed"))
      .map((call) => call.arguments.slice(2)), [[ "Alpha Network", "The wait for the page at " + DIRECTV_GUIDE_URL + " to load reached its " +
      formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity" ]],
    "logged at debug with the give-up at the navigation timeout");
  });
});

describe("DirecTV discovery's guide load", () => {

  test("a guide load that never finishes holds past the navigation timeout and gives up at the stall window, failing the walk", async () => {

    // A walk's guide load runs under the shared load's default ceiling, so a guide that never loads and shows no progress outlasts the navigation timeout and
    // gives up only once it has shown none for the stall window. The walk does not catch its load, so the give-up fails the walk. The walk runs on the clock
    // its entry is handed, the row's own.
    const clock = new TestClock();
    const fake = makeDirectvPage({ clock });
    const walk = directvProvider.discoverChannels(fake.page, { clock });

    void walk.catch(() => { /* Read below. */ });
    await immediate();
    clock.advance(CONFIG.streaming.navigationTimeout);
    await immediate();

    assert.deepEqual(loadedUrlsOf(fake), [DIRECTV_GUIDE_URL], "the walk loaded the guide once");

    clock.advance(CONFIG.streaming.videoTimeout - CONFIG.streaming.navigationTimeout);

    await assert.rejects(walk, { message: "The page made no progress for " + formatProseDuration(CONFIG.streaming.videoTimeout) + " while waiting for the page at " +
      DIRECTV_GUIDE_URL + " to load; the page showed no activity.", name: "PageWaitError" }, "the walk fails with the load's give-up at the stall window");
  });
});

describe("DirecTV's guide waits", () => {

  // The walk's lineup budget, the interceptor's own in-page budget plus its margin, declared here because the module keeps it private.
  const DISCOVERY_TIMEOUT = 15000;

  test("a tune whose stream ends while it waits for the interceptor's signal stops waiting at once, and its fallback ends with the stream", async (t) => {

    /* The signal wait runs through the shared guide wait, so the stream's end ends it at once: the channel's entry is dropped and the fallback opens the guide
     * with no tune timeout spent. The fallback's logo wait, on the same shared wait, ends with the stream before it begins.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const controller = new AbortController();

    registerAbortController("directv-tune", controller);
    t.after(() => { unregisterAbortController("directv-tune"); });

    const fake = makeDirectvPage();

    assert.equal(await directvProvider.strategy.resolveDirectUrl?.("Alpha Network", fake.page), null, "the tune resolves no direct URL");

    fake.emit("console", lineupMessage(FIRST_LINEUP));

    const result = runWithStreamContext({ streamId: "directv-tune" }, async () => directvProvider.strategy.execute(fake.page, directvProfile("Alpha Network")));

    await immediate();

    assert.ok(fake.listeners.some((registration) => registration.event === "close"), "precondition: the signal wait is under way");

    controller.abort(new Error("The stream ended."));
    await guideLoad(fake);

    assert.deepEqual(await result, { guideUnavailable: true, reason: "DirecTV guide grid did not load (no channel logos found).", success: false },
      "the fallback answers its guide unrendered");
    assert.equal(nthOf(fake.navigations, 0, "fallback guide load").at, 0, "having opened the guide at once, with no tune timeout spent");
    assert.deepEqual(namesOf(directvProvider.getCachedChannels()), ["Bravo Network"], "and dropped the channel's entry");
    assert.equal(fake.selectorWaits.length, 0, "and its logo wait ended with the stream before it began");
  });

  test("a walk's lineup wait holds the discovery budget as its ceiling and its stall window, the interceptor's own budget bounding the read", async () => {

    const { clock, settle } = rowClock();
    const fake = makeDirectvPage({ clock });
    const startedAt = clock.monotonic();
    const walk = directvProvider.discoverChannels(fake.page, { clock });

    await guideLoad(fake);

    const { channels } = await settle(walk);

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(clock.monotonic() - startedAt, DISCOVERY_TIMEOUT, "once its lineup wait ended at the discovery budget");
  });
});

describe("DirecTV's stream limit", () => {

  test("declares one stream and a sentence its limit screen renders, which the provider lookup a tune makes on its guide's domain answers", () => {

    assert.deepEqual(directvProvider.streamLimit, { known: 1, screenText: "You can only stream video in one browser tab at a time" }, "the declaration");
    assert.equal(getProviderForDomain(extractDomain(directvProvider.guideUrl)), directvProvider, "the tune's lookup answers the declaring provider");
  });
});
