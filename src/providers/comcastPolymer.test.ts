/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * comcastPolymer.test.ts: Unit tests for the Comcast Polymer provider factory behind Xfinity Stream and Cox Contour TV. The guide's lineup arrives in one
 * channelmap API response during the guide's load, so every row drives the provider from the general page double: the double holds the guide load open until
 * the row settles it, and the row delivers the channelmap response through the page's own response event, which is how Puppeteer hands it to the provider. A
 * walk's guide load settles the network once the document has parsed, and a walk row's guide goes quiet at once unless the row is about a busy network.
 *
 * Each row builds its own provider from the factory, so every row starts from the empty caches a fresh provider holds and no row needs a reset. The discovery
 * rows hold a lineup from a first walk and then run a second one, because what discovery has to get right is what happens to a held lineup: a walk that reads
 * the guide replaces it whole, and a walk that fails, is stopped, or rejects leaves it in place. The walk polls its draft on the system clock at its own cadence, so a
 * row that tells a draft-reading poll from a live-reading one delivers its response after the poll's first read, while the poll sleeps. Every call sign and
 * channel number here is invented for these rows.
 *
 * The provider runs on the clock its entry is handed, the system clock unless a row hands one, so a row whose walk reaches the poll's sleep and hands none puts
 * its pauses on the runner's mock timers through mockPagePauses and awaits the walk through the settle it returns, which steps the mocked clock until the walk
 * answers. The walk whose guide is still loading once its network went idle runs on a test clock the row hands its entry, because the page wait measures its
 * stall on the monotonic reading, which the mocked timers never move.
 *
 * A tune opens the channelmap replay on its page, a CDP session that pauses channelmap requests, so the tune rows hand the page double a session double through
 * its cdpSession option and pause requests on that session as the browser would. The session records every command the replay sends, which is what the replay
 * rows read: the pattern it pauses, and for each paused request whether it was fulfilled from the replay cells, with what bytes and headers, or continued.
 */

import type { ChannelSelectionProfile, ChannelSelectorResult, DiscoveredChannel, Nullable, ProviderModule } from "../types/index.ts";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "../browser/page/navigation.ts";
import { EvaluateTimeoutError, LOG, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import { FakeCdpSession, assertNoUnhandledRejections, makeFakePage, makePageRequest, mockPagePauses, nthOf } from "../testing.helpers.ts";
import type { FakePage, FakePageOptions, PauseSettle } from "../testing.helpers.ts";
import { TestClock, advanceThroughSchedule } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import { CONFIG } from "../config/settings/configuration.ts";
import type { ComcastPolymerProviderConfig } from "./comcastPolymer.ts";
import type { Page } from "puppeteer-core";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createComcastPolymerProvider } from "./comcastPolymer.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { makeProfile } from "../config/profiles/profiles.helpers.ts";
import { makeSignIn } from "./registry.helpers.ts";

// The guide URL the test provider loads, and the channelmap URL its response arrives on. The URL carries the API's host and path the provider matches on.
const GUIDE_URL = "https://comcast-polymer.test/stream/listings";
const CHANNELMAP_URL = "https://xtvapi.cloudtv.comcast.net/channelmap/test?lineup=1";

// The test provider's configuration. It names Xfinity's debug category and strategy because those are registered values, and nothing else about it is Xfinity's.
// Its sign-in record is derived from its own guide URL and takes its name and id through the overrides, and the factory reads them as the provider's label and
// slug, so every reason and log line naming the provider reads the record's name.
const PROVIDER_FIELDS: Omit<ComcastPolymerProviderConfig, "signIn"> = {

  debugCategory: "tuning:xfinity",
  guideUrl: GUIDE_URL,
  presetSuffix: "-test",
  profileDescription: "A test provider built from the Comcast Polymer factory.",
  profileName: "comcastPolymerTest",
  profileSummary: "Comcast Polymer test provider",
  strategyName: "xfinityDirect"
};
const PROVIDER_CONFIG: ComcastPolymerProviderConfig = {

  ...PROVIDER_FIELDS,
  signIn: makeSignIn(PROVIDER_FIELDS, { id: "comcast-polymer-test", name: "Comcast Polymer Test" })
};

// One cable channel as the channelmap API lists it: an entitled, non-TVE HD channel, named by its branch.
interface ApiChannelFixture {

  readonly "branchOf/company/callSign": string;
  readonly callSign: string;
  readonly entitled: boolean;
  readonly isHD: boolean;
  readonly isTve: boolean;
  readonly number: number;
}

/**
 * Builds one cable channel as the channelmap API lists it.
 * @param name - The channel's branch name, which is its display name.
 * @param number - The channel number, from which the call sign is derived.
 * @returns The channel.
 */
function cableChannel(name: string, number: number): ApiChannelFixture {

  return { "branchOf/company/callSign": name, callSign: "C" + String(number) + "HD", entitled: true, isHD: true, isTve: false, number };
}

// The lineup a first walk reads, and the lineup a later read finds: one channel kept, one dropped, one added.
const FIRST_LINEUP: readonly ApiChannelFixture[] = [ cableChannel("Alpha Network", 101), cableChannel("Bravo Network", 102) ];
const SECOND_LINEUP: readonly ApiChannelFixture[] = [ cableChannel("Alpha Network", 101), cableChannel("Charlie Network", 103) ];

/**
 * Builds a channelmap response as Puppeteer hands it to a response listener.
 * @param channels - The channels the response lists.
 * @returns The response double.
 */
function channelmapResponse(channels: readonly object[]): unknown {

  return {

    headers: (): Record<string, string> => ({ "content-encoding": "gzip", "content-length": "64", "content-type": "application/json" }),
    status: (): number => 200,
    text: async (): Promise<string> => JSON.stringify({ _embedded: { channels } }),
    url: (): string => CHANNELMAP_URL
  };
}

/**
 * Builds a fresh provider from the factory.
 * @returns The provider.
 */
function makeProvider(): ProviderModule {

  return createComcastPolymerProvider(PROVIDER_CONFIG);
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
 * Builds a page that answers every member the page double answers, with the members given standing in for the double's own.
 * @param page - The page double.
 * @param overrides - The members that replace the double's.
 * @returns The page.
 */
function withMembers(page: Page, overrides: Record<string, unknown>): Page {

  return Object.assign(Object.create(page) as object, overrides) as unknown as Page;
}

/**
 * Makes a page double for a walk's guide whose network goes quiet once its document has parsed, so the walk's network-idle load settles at once and the walk
 * moves straight on to its lineup wait.
 * @param options - The double's options, any of which stand in for the settle's answer.
 * @returns The page double.
 */
function makeGuidePage(options: FakePageOptions = {}): FakePage {

  return makeFakePage({ onWaitForNetworkIdle: (call) => { call.resolve(undefined); }, ...options });
}

// The debug lines a walk whose page its caller closed records in place of its warnings, one for each place the close can end the walk.
const CLOSED_LOAD_LINE = "The %s guide load stopped because its page closed.";
const CLOSED_READ_LINE = "The %s channel lineup read stopped because its page closed.";

/**
 * Counts the calls a mocked debug logger recorded with the given message, in the test provider's category and naming the test provider.
 * @param calls - The calls the mock recorded.
 * @param message - The message.
 * @returns How many times it was logged so.
 */
function linesOf(calls: readonly { readonly arguments: readonly unknown[] }[], message: string): number {

  return calls.filter((call) => (call.arguments[0] === "tuning:xfinity") && (call.arguments[1] === message) && (call.arguments[2] === "Comcast Polymer Test")).length;
}

/**
 * Lets the walk run until it waits on its next timer, which for a walk past its guide load is the poll's cadence sleep after its first read.
 */
async function untilPollSleeps(): Promise<void> {

  await immediate();
}

/**
 * Runs a discovery walk on a page that loads the guide and delivers the channelmap response while the walk's poll sleeps after its first read, then settles the
 * walk on the row's mock timers.
 * @param provider - The provider to walk.
 * @param channels - The channels the response lists.
 * @param settle - The row's settle on its mock timers.
 * @param fake - The page the walk runs on; a fresh one when omitted.
 * @returns The walk's result.
 */
async function walkWithResponse(provider: ProviderModule, channels: readonly ApiChannelFixture[], settle: PauseSettle,
  fake: FakePage = makeGuidePage()): Promise<DiscoveredChannel[]> {

  const walk = provider.discoverChannels(fake.page);

  fake.navigations.at(-1)?.resolve(null);

  await untilPollSleeps();

  fake.emit("response", channelmapResponse(channels));

  return (await settle(walk)).channels;
}

// A tune opened on a page double: the double, and every channel switch the strategy issued on it, each as the page received the call.
interface OpenedTune {

  readonly fake: FakePage;
  readonly switches: (readonly unknown[])[];
}

/**
 * Opens a tune on a fresh page double whose waits all answer at once, resolving the direct URL as the tune path does, and records each channel switch.
 * @param provider - The provider to tune.
 * @param selector - The channel selector the tune resolves.
 * @param session - The session the page hands the replay; a fresh one when omitted.
 * @returns The page double and its channel switches.
 */
async function openTune(provider: ProviderModule, selector: string, session: FakeCdpSession = new FakeCdpSession(null)): Promise<OpenedTune> {

  const switches: (readonly unknown[])[] = [];
  const fake = makeFakePage({ cdpSession: session, onEvaluate: (call) => {

    // The switch is the one evaluate handed arguments past its page function; every other read is the page wait's document read or the modal poll's.
    if(call.args.length > 1) {

      switches.push(call.args);
      call.resolve(true);

      return;
    }

    call.resolve("complete");
  }, onWaitForFunction: (call) => { call.resolve(true); }, onWaitForSelector: (call) => { call.resolve({}); } });

  await provider.strategy.resolveDirectUrl?.(selector, fake.page);

  return { fake, switches };
}

/**
 * Runs the strategy for a selector on a tune's page.
 * @param provider - The provider to tune.
 * @param fake - The page double the tune opened on.
 * @param selector - The channel selector to tune.
 * @returns The strategy's answer.
 */
async function tuneSelector(provider: ProviderModule, fake: FakePage, selector: string): Promise<ChannelSelectorResult> {

  return provider.strategy.execute(fake.page, makeProfile({ channelSelection: { strategy: PROVIDER_CONFIG.strategyName }, channelSelector: selector }) as
    ChannelSelectionProfile);
}

/**
 * Reads the commands a session was sent for one paused request, in the order they were sent.
 * @param session - The session.
 * @param requestId - The paused request's id.
 * @returns The methods sent for that request.
 */
function commandsFor(session: FakeCdpSession, requestId: string): string[] {

  return session.sent.filter((command) => (command.params as Nullable<{ requestId?: string }>)?.requestId === requestId).map((command) => command.method);
}

describe("Comcast Polymer channel discovery", () => {

  test("a walk that reads the guide replaces the held lineup whole, which serves readers until the read lands", async (t) => {

    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "precondition: the first walk left its lineup cached");

    const fake = makeGuidePage();
    const walk = provider.discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();

    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "the held lineup answers while the walk waits for its read");

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    assert.deepEqual(namesOf((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the walk answers its own read");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Charlie Network" ],
      "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose guide fails to load keeps the held lineup", async (t) => {

    const settle = mockPagePauses(t);

    t.mock.method(LOG, "warn", () => { /* The load failure's warning is not under test here. */ });

    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeGuidePage({ onGoto: (call) => { call.reject(new Error("Navigation failed.")); } });

    assert.deepEqual((await settle(provider.discoverChannels(fake.page))).channels, [], "the failed walk answers an empty list");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk whose guide fails to load after its channelmap response landed answers that read and commits it", async (t) => {

    const settle = mockPagePauses(t);

    t.mock.method(LOG, "warn", () => { /* The load failure's warning is not under test here. */ });

    // The response lands while the guide load is still out, and its listener files the entries and the completeness mark together, so the draft holds the
    // whole read when the load fails. That read is the walk's answer, and it replaces the held lineup as any completed read does.
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "precondition: the first walk left its lineup cached");

    const fake = makeGuidePage();
    const walk = provider.discoverChannels(fake.page);

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    await immediate();

    nthOf(fake.navigations, 0, "guide load").reject(new Error("Navigation failed."));

    assert.deepEqual(namesOf((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the walk answers the read that landed before the load failed");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Charlie Network" ], "and that read replaced the held lineup");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    // The draft is full and marked complete before the page closes, so the only rule standing between it and the live cache is the closed page.
    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeGuidePage();
    const walk = provider.discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    await immediate();

    fake.setClosed(true);

    assert.deepEqual(namesOf((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when the guide's response lands after the close", async (t) => {

    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeGuidePage();
    const walk = provider.discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();

    fake.setClosed(true);
    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    assert.deepEqual(namesOf((await settle(walk)).channels), [ "Alpha Network", "Charlie Network" ], "the walk answers the read that landed in its draft");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk whose commit's closed-page check rejects keeps the held lineup, even with the read it completed", async (t) => {

    /* The response lands during the guide load, so the draft is full and marked before the walk ends, and the poll's first read finds it full without asking
     * whether the page has closed. The walk catches its only fallible page call, the guide load, and returns its read, so the rejection comes from the commit's
     * own closed-page check, on a page whose check throws, and the commit never runs.
     */
    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeGuidePage();
    const page = withMembers(fake.page, { isClosed: (): boolean => { throw new Error("The page's session is gone."); } });
    const walk = provider.discoverChannels(page);

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    await immediate();

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await assert.rejects(settle(walk), /The page's session is gone/, "the walk rejects");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a retry on the same page reads into a draft of its own, which commits", async (t) => {

    const settle = mockPagePauses(t);

    t.mock.method(LOG, "warn", () => { /* The first walk's load failure is not under test here. */ });

    // The incomplete-walk retry reruns discovery on the page the first walk used. The first walk's listener is gone with that walk, so the retry's response has to
    // reach the retry's own draft.
    const provider = makeProvider();
    const fake = makeGuidePage({ onGoto: (call, index) => { if(index === 0) { call.reject(new Error("Navigation failed.")); } } });

    assert.deepEqual((await settle(provider.discoverChannels(fake.page))).channels, [], "the first walk on the page found nothing");

    assert.deepEqual(namesOf(await walkWithResponse(provider, FIRST_LINEUP, settle, fake)), [ "Alpha Network", "Bravo Network" ], "the retry answers its own read");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and its draft committed");
    assert.equal(fake.listeners.length, 0, "neither walk left a listener on the page");
  });

  test("a walk whose guide load fails on a page still open warns", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const fake = makeGuidePage({ onGoto: (call) => { call.reject(new Error("Navigation failed.")); } });

    assert.deepEqual((await makeProvider().discoverChannels(fake.page)).channels, [], "the failed walk answers an empty list");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments.slice(0, 2)), [[ "Failed to load %s guide page: %s.", "Comcast Polymer Test" ]],
      "the failure warns once");
    assert.equal(linesOf(debug.mock.calls, CLOSED_LOAD_LINE), 0, "and records no closed page");
  });

  test("a walk whose page closed before its guide load failed records the end at debug level and warns nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const fake = makeGuidePage();
    const walk = makeProvider().discoverChannels(fake.page);

    // The caller closed the page to end the walk, and the load it was waiting on fails for that close.
    fake.setClosed(true);
    nthOf(fake.navigations, 0, "guide load").reject(new Error("Navigation failed because the target closed."));

    assert.deepEqual((await walk).channels, [], "the stopped walk answers an empty list");
    assert.equal(warn.mock.calls.length, 0, "the close's failed load warns nothing");
    assert.equal(linesOf(debug.mock.calls, CLOSED_LOAD_LINE), 1, "and is recorded once at debug level, in the provider's category");
  });

  test("a walk whose lineup read finds nothing on a page still open warns", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const videoTimeout = CONFIG.streaming.videoTimeout;

    // A zero stall window gives the read up at once on a guide that shows no progress, rather than waiting out the video timeout on the system clock.
    CONFIG.streaming.videoTimeout = 0;
    t.after(() => { CONFIG.streaming.videoTimeout = videoTimeout; });

    const fake = makeGuidePage({ onGoto: (call) => { call.resolve(null); } });

    assert.deepEqual((await makeProvider().discoverChannels(fake.page)).channels, [], "the empty walk answers an empty list");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments.slice(0, 2)), [[ "%s channel lineup did not return any channels: %s.", "Comcast Polymer Test" ]],
      "the empty read warns once");
    assert.ok(String(warn.mock.calls[0]?.arguments[2]).startsWith("The page made no progress for 0ms while waiting for the Comcast Polymer Test channel lineup"),
      "carrying the page wait's give-up");
    assert.equal(linesOf(debug.mock.calls, CLOSED_READ_LINE), 0, "and records no closed page");
  });

  test("a walk whose page closed before its lineup read landed records the end at debug level and warns nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const fake = makeGuidePage();
    const walk = makeProvider().discoverChannels(fake.page);

    // The caller closed the page to end the walk, and the page's close ends the lineup wait after the load with the draft empty.
    nthOf(fake.navigations, 0, "guide load").resolve(null);
    await immediate();
    fake.setClosed(true);
    fake.emit("close");

    assert.deepEqual((await walk).channels, [], "the stopped walk answers an empty list");
    assert.equal(warn.mock.calls.length, 0, "the close's empty read warns nothing");
    assert.equal(linesOf(debug.mock.calls, CLOSED_READ_LINE), 1, "and is recorded once at debug level, in the provider's category");
  });

  test("a tune's channelmap response lands in the live cache", async () => {

    const provider = makeProvider();
    const fake = makeFakePage({ cdpSession: new FakeCdpSession(null) });

    assert.equal(await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page), null, "the tune resolves no direct URL");

    fake.emit("response", channelmapResponse(FIRST_LINEUP));

    await immediate();

    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "the tune's own listener filed the lineup in the live cache");
  });
});

describe("Comcast Polymer guide waits", () => {

  // The tune's profile, naming a channel the rows' lineups carry.
  const TUNE_PROFILE = makeProfile({ channelSelection: { strategy: "xfinityDirect" }, channelSelector: "Alpha Network" }) as ChannelSelectionProfile;

  // The line the provider logs when it clears the replay cells.
  const INVALIDATED_LINE = "Channelmap API: invalidated cached response - next tune will fetch from network.";

  // The stream every tune row runs under, as every tune does, so the strategy's guide waits take a tune's windows.
  const TUNE_STREAM = "comcast-guide-wait";

  /**
   * Runs the tune's strategy under the tune's stream context.
   * @param provider - The provider whose strategy runs.
   * @param page - The page the strategy tunes on.
   * @returns The strategy's answer.
   */
  async function executeTune(provider: ProviderModule, page: Page): Promise<ChannelSelectorResult> {

    return runWithStreamContext({ streamId: TUNE_STREAM }, async () => provider.strategy.execute(page, TUNE_PROFILE));
  }

  /**
   * Tracks a promise's outcome, so a row can move the clock and read whether it has settled without awaiting it.
   * @param promise - The promise.
   * @returns A reader answering "pending" while it runs, and its value once it resolves.
   */
  function track(promise: Promise<unknown>): () => unknown {

    let outcome: unknown = "pending";

    void promise.then((value) => { outcome = value; });

    return (): unknown => outcome;
  }

  /**
   * Moves the row's mocked clock and lets every continuation the move released run.
   * @param t - The row's test context.
   * @param ms - How far to move it.
   */
  async function tick(t: TestContext, ms: number): Promise<void> {

    t.mock.timers.tick(ms);

    await immediate();
    await immediate();
  }

  test("a guide still loading once its network went idle holds the walk's read past the video timeout until its lineup lands", async () => {

    // The guide fires its load long after the network goes idle, and its channelmap lands after the load: the read holds through that whole stretch.
    const clock = new TestClock();
    const provider = makeProvider();
    const fake = makeGuidePage({ clock, onEvaluate: (call) => { call.resolve("interactive"); }, onGoto: (call) => { call.resolve(null); } });
    const walk = track(provider.discoverChannels(fake.page, { clock }).then(({ channels }) => channels));

    await advanceThroughSchedule(clock, [ 0, CONFIG.streaming.videoTimeout + 1000 ]);

    assert.equal(walk(), "pending", "the guide still loading its document holds the read past the video timeout");

    fake.emit("load");
    await advanceThroughSchedule(clock, [3500]);
    fake.emit("response", channelmapResponse(FIRST_LINEUP));
    await advanceThroughSchedule(clock, [400]);

    assert.deepEqual(namesOf(walk() as DiscoveredChannel[]), [ "Alpha Network", "Bravo Network" ], "and the read answers the lineup once it lands");
  });

  test("a guide whose network never goes quiet settles its load to the bound, warns once, and goes on to read its lineup", async (t) => {

    // The walk's load ends at the guide's DOMContentLoaded and then settles the network. A guide whose connections never quiet lapses the settle at its bound,
    // which warns once and lets the load return, so the walk still reaches its lineup wait and answers the lineup once it lands.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const provider = makeProvider();
    const fake = makeFakePage({ onEvaluate: (call) => { call.resolve("interactive"); }, onGoto: (call) => { call.resolve(null); } });
    const walk = track(provider.discoverChannels(fake.page).then(({ channels }) => channels));

    await tick(t, 0);

    assert.deepEqual(fake.networkIdleWaits.map((call) => call.args[0]), [{ concurrency: 2, idleTime: 500, timeout: CONFIG.streaming.navigationTimeout }],
      "the load settles the network once, bounded at the navigation timeout");
    assert.deepEqual(fake.navigations.map((call) => call.args[1]), [{ timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS }],
      "after its guide load under the load's default ceiling, a walk's, the goto's timer just past it");

    await tick(t, CONFIG.streaming.navigationTimeout);

    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]),
      ["The network on the page at %s did not settle within %s, so the load continues with the page as it stands."], "the settle's lapse warns once");
    assert.equal(walk(), "pending", "and the walk waits on for its lineup");

    fake.emit("response", channelmapResponse(FIRST_LINEUP));
    await tick(t, 400);

    assert.deepEqual(namesOf(walk() as DiscoveredChannel[]), [ "Alpha Network", "Bravo Network" ], "the walk answers the lineup once it lands");
  });

  test("a guide whose TV-APP element never shows answers that the guide did not render, so the coordinator reloads it", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage();
    const outcome = track(executeTune(makeProvider(), fake.page));

    await tick(t, CONFIG.streaming.videoTimeout - 1);

    assert.equal(outcome(), "pending", "the element's wait holds for the stall window");

    await tick(t, 1);

    assert.deepEqual(outcome(), { guideUnavailable: true, reason: "Comcast Polymer Test guide page did not load within timeout.", success: false },
      "and the stalled guide answers as unrendered, with its reason");
    assert.equal(fake.listeners.length, 0, "and the wait left nothing on the page");
  });

  test("a channel map that never fills clears the replayed response and answers its reason", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const provider = makeProvider();
    const fake = makeFakePage({ cdpSession: new FakeCdpSession(null), onWaitForSelector: (call) => { call.resolve({}); } });

    await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page);
    fake.emit("response", channelmapResponse(FIRST_LINEUP));
    await immediate();

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const outcome = track(executeTune(provider, fake.page));

    // The waits ahead of this one answer at once, so the chain reaches it before the clock moves.
    for(let turn = 0; turn < 3; turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn lets the chain reach its next wait.
      await tick(t, 0);
    }

    await tick(t, CONFIG.streaming.videoTimeout);

    assert.deepEqual(outcome(), { reason: "Comcast Polymer Test channel lineup did not load within timeout.", success: false }, "the stalled map answers its reason");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === INVALIDATED_LINE).length, 1, "and the replayed response was cleared");
  });

  test("a lineup that never reaches the Node-side cache answers its reason", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ onWaitForFunction: (call) => { call.resolve(true); }, onWaitForSelector: (call) => { call.resolve({}); } });
    const outcome = track(executeTune(makeProvider(), fake.page));

    // The waits ahead of this one answer at once, so the chain reaches it before the clock moves.
    for(let turn = 0; turn < 3; turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn lets the chain reach its next wait.
      await tick(t, 0);
    }

    await tick(t, CONFIG.streaming.videoTimeout - 1);

    assert.equal(outcome(), "pending", "the cache's wait holds for the stall window");

    await tick(t, 1);

    assert.deepEqual(outcome(), { reason: "Comcast Polymer Test channel lineup API did not respond within timeout.", success: false },
      "and the empty cache answers its reason");
  });

  test("a channel switch whose evaluate lapses answers its reason and carries the lapse itself as its cause", async () => {

    /* The lineup is in the Node-side cache and every wait answers at once, so the tune reaches the channel switch, whose evaluate lapses at its bound. The
     * answer states the lapse after its prefix for the log, and carries the lapse object as its cause, so the tune's failure reads it as a time limit by its
     * type rather than from the reason's text. The page's document reads answer complete, and only the switch, the one evaluate handed an argument, lapses.
     */
    const lapse = new EvaluateTimeoutError(15000);
    const provider = makeProvider();
    const fake = makeFakePage({ cdpSession: new FakeCdpSession(null), onEvaluate: (call) => {

      if(call.args.length > 1) {

        call.reject(lapse);

        return;
      }

      call.resolve("complete");
    }, onWaitForFunction: (call) => { call.resolve(true); }, onWaitForSelector: (call) => { call.resolve({}); } });

    await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page);
    fake.emit("response", channelmapResponse(FIRST_LINEUP));
    await immediate();

    assert.deepEqual(await executeTune(provider, fake.page), { cause: lapse, reason: "Failed to switch Comcast Polymer Test channel: " + lapse.message,
      success: false }, "the switch's lapse answers with its prefix, the lapse its cause");
  });

  test("each of the tune's waits holds one video timeout as its ceiling, measured from its own start", async (t) => {

    // Every read of the document answers that it is still loading, so no wait stalls and each wait's own ceiling alone ends it.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ onEvaluate: (call) => { call.resolve("loading"); } });
    const outcome = track(executeTune(makeProvider(), fake.page));

    // Each wait answers 10 seconds in, inside its own ceiling, and the chain moves to the next wait before the clock moves on.
    await tick(t, 10000);
    nthOf(fake.selectorWaits, 0, "element wait").resolve({});
    await tick(t, 0);
    await tick(t, 10000);
    nthOf(fake.functionWaits, 0, "channel map wait").resolve(true);
    await tick(t, 0);
    await tick(t, CONFIG.streaming.videoTimeout - 1);

    assert.equal(outcome(), "pending", "the third wait holds a whole video timeout from its own start");

    await tick(t, 1);

    assert.deepEqual(outcome(), { reason: "Comcast Polymer Test channel lineup API did not respond within timeout.", success: false },
      "and ends there, at its own ceiling, whatever the waits before it spent");
  });

  test("a busy guide that never renders its TV-APP element answers that the guide did not render at one video timeout", async (t) => {

    // The page makes a request every 5 seconds, so its stall window never runs out, and its document reads complete: the element wait's ceiling alone ends it.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ onEvaluate: (call) => { call.resolve("complete"); } });
    const outcome = track(executeTune(makeProvider(), fake.page));
    const beacon = (): void => { fake.emit("request", makePageRequest({ url: "https://comcast-polymer.test/beacon" })); };

    await tick(t, 5000);
    beacon();
    await tick(t, 5000);
    beacon();
    await tick(t, CONFIG.streaming.videoTimeout - 10001);

    assert.equal(outcome(), "pending", "the busy guide holds the element's wait up to its ceiling");

    await tick(t, 1);

    assert.deepEqual(outcome(), { guideUnavailable: true, reason: "Comcast Polymer Test guide page did not load within timeout.", success: false },
      "where it answers that the guide did not render, so the coordinator's reload runs one video timeout in");
    assert.equal(fake.listeners.length, 0, "and the wait left nothing on the page");
  });

  test("a tune whose stream is terminated mid-chain ends its wait with the stream", async (t) => {

    const controller = new AbortController();

    registerAbortController(TUNE_STREAM, controller);
    t.after(() => { unregisterAbortController(TUNE_STREAM); });

    const fake = makeFakePage();
    const outcome = track(executeTune(makeProvider(), fake.page));

    await immediate();
    controller.abort();
    await immediate();
    await immediate();

    assert.deepEqual(outcome(), { guideUnavailable: true, reason: "Comcast Polymer Test guide page did not load within timeout.", success: false },
      "the stream's end ended the element's wait at once, with the step's own answer");
  });
});

describe("Comcast Polymer key precedence", () => {

  /**
   * Builds one channel as the channelmap API lists it, in the entitlement tier the row names.
   * @param callSign - The channel's call sign.
   * @param branch - The channel's branch name.
   * @param tier - The tier: cable HD, cable SD, or TV Everywhere.
   * @param number - The channel number.
   * @param voiceOverHint - The broadcast network's spoken name, for a local affiliate.
   * @returns The channel.
   */
  function apiChannel(callSign: string, branch: string, tier: "hd" | "sd" | "tve", number: number, voiceOverHint?: string): object {

    return { "branchOf/company/callSign": branch, callSign, ...(voiceOverHint ? { callSignVoiceOverHint: voiceOverHint } : {}), entitled: true,
      isHD: tier !== "sd", isTve: tier === "tve", number };
  }

  /**
   * Fills a fresh provider's live cache from one channelmap response, as a tune's listener does, and tunes a selector, answering the call sign the channel
   * switch was handed.
   * @param channels - The channels the response lists, in its order.
   * @param selector - The channel selector to tune.
   * @returns The call sign the tune switched to.
   */
  async function tunedCallSign(channels: readonly object[], selector: string): Promise<unknown> {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, selector);

    fake.emit("response", channelmapResponse(channels));
    await immediate();

    const result = await tuneSelector(provider, fake, selector);

    assert.ok(result.success, "precondition: the tune found " + selector);

    return switches.at(-1)?.[1];
  }

  test("resolves a selector typed with a straight apostrophe to a network name written with a curly one", async () => {

    // The network's name is filed under its normalized form, and the lookup normalizes the selector the same way.
    assert.equal(await tunedCallSign([apiChannel("KIMSHD", "Kim\u2019s Corner", "hd", 40)], "Kim's Corner"), "KIMSHD", "the curly name's channel is tuned");

    // A Pacific feed's display name carries a suffix no key does, so only the display name match reads it.
    assert.equal(await tunedCallSign([apiChannel("KIMSHDP", "Kim\u2019s Corner", "hd", 41)], "Kim's Corner (Pacific)"), "KIMSHDP", "as is the feed the name match finds");
  });

  test("within a tier, a channel's own call sign outranks a sibling network's name", async () => {

    // The sibling is listed first and is named after the network, so its branch name reaches the network's key before the network's own stripped call sign.
    const lineup = [ apiChannel("ESPN2HD", "ESPN", "hd", 32), apiChannel("ESPNHD", "ESPN", "hd", 33) ];

    assert.equal(await tunedCallSign(lineup, "ESPN"), "ESPNHD", "the network's own call sign keeps its key");
  });

  test("across tiers, an HD entry keeps the key an SD entry's call sign names", async () => {

    // The HD entry's branch name claims the key in the cable HD tier, and the SD entry whose call sign is that name comes in the lower SD tier.
    const lineup = [ apiChannel("ESPND", "ESPN", "hd", 173), apiChannel("ESPN", "ESPN", "sd", 31) ];

    assert.equal(await tunedCallSign(lineup, "ESPN"), "ESPND", "the higher tier's entry keeps the key");
  });

  test("past the key's kind, an East feed takes a key a Pacific feed claimed, across tiers as within one", async () => {

    // The Pacific feed is the cable HD entry and the East feed comes in the TV Everywhere tier, so a display-name lookup still resolves to the East feed.
    const lineup = [ apiChannel("AETVHDP", "A&E", "hd", 120), apiChannel("AETVHD", "A&E", "tve", 900) ];

    assert.equal(await tunedCallSign(lineup, "A&E"), "AETVHD", "the display name resolves to the East feed");
  });

  test("a local affiliate's network key carries no claim a later call sign could outrank", async () => {

    // A sibling's branch name claims the network's key, the local affiliate then takes it, and a later channel whose call sign is the network's name follows.
    const lineup = [ apiChannel("NBCXHD", "NBC", "hd", 10), apiChannel("KNBCD", "KNBC", "hd", 4, "national broadcasting company"),
      apiChannel("NBC", "NBC Extra", "hd", 50) ];

    assert.equal(await tunedCallSign(lineup, "NBC"), "KNBCD", "the affiliate keeps the network's key");
  });
});

describe("Comcast Polymer channelmap replay", () => {

  // The line the replay logs once the browser has taken a fulfil, under the test provider's debug category.
  const SERVED_LINE = "Channelmap API: served from cache.";

  // A channelmap URL the replay cells never hold: the same API path the pattern pauses, with another query.
  const OTHER_CHANNELMAP_URL = "https://xtvapi.cloudtv.comcast.net/channelmap/test?lineup=2";

  // A lineup whose one channel's name is not ASCII, so the bytes the replay sends tell a UTF-8 encoding from any other.
  const ACCENTED_LINEUP: readonly ApiChannelFixture[] = [cableChannel("Crème Network", 104)];

  /* The shared session double with a record of how many Fetch.requestPaused listeners stood when Fetch.enable was sent. The double keeps its sends and its
   * listener operations in separate records, so the order of a send against a listener operation is read here, at the moment the domain begins pausing requests.
   */
  class OrderRecordingSession extends FakeCdpSession {

    public pauseListenersAtEnable: Nullable<number> = null;

    public override async send(method: string, params?: unknown): Promise<unknown> {

      if(method === "Fetch.enable") {

        this.pauseListenersAtEnable = this.listenerCount("Fetch.requestPaused");
      }

      return super.send(method, params);
    }
  }

  /**
   * The shared session double with the commands it refuses: each is recorded and answered after a microtask as the double answers every command, then rejected,
   * as Chrome rejects a fulfil it cannot apply and every command on a session whose page has closed.
   * @param refused - The methods the session refuses.
   * @returns The session.
   */
  function refusingSession(refused: readonly string[]): FakeCdpSession {

    return new FakeCdpSession(null, Object.fromEntries(refused.map((method) => [ method, async (): Promise<never> => {

      throw new Error("The session refused " + method + ".");
    } ])));
  }

  // One Fetch.fulfillRequest as the replay sends it.
  interface SentFulfil {

    readonly body: string;
    readonly requestId: string;
    readonly responseCode: number;
    readonly responseHeaders: readonly { readonly name: string; readonly value: string }[];
  }

  /**
   * Opens a tune's replay on a page whose session is the one given, and lands the channelmap response the replay cells then hold.
   * @param provider - The provider to tune.
   * @param session - The session the page hands out.
   * @param channels - The channels the response lists.
   */
  async function tuneWithResponse(provider: ProviderModule, session: FakeCdpSession, channels: readonly ApiChannelFixture[]): Promise<void> {

    const fake = makeFakePage({ cdpSession: session });

    assert.equal(await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page), null, "precondition: the tune resolves no direct URL");

    fake.emit("response", channelmapResponse(channels));

    await immediate();
  }

  test("a tune opens its replay once per page, its pause handler registered before Fetch.enable pauses channelmap requests alone", async () => {

    const provider = makeProvider();
    const session = new OrderRecordingSession(null);
    const fake = makeFakePage({ cdpSession: session });

    await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page);
    await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page);

    assert.deepEqual(session.sent.filter((command) => command.method === "Fetch.enable").map((command) => command.params),
      [{ patterns: [{ requestStage: "Request", urlPattern: "*xtvapi.cloudtv.comcast.net/channelmap*" }] }],
      "a re-tune on the page opens no second replay, and the one replay pauses at the request stage every URL holding the channelmap path, and no other");
    assert.equal(session.pauseListenersAtEnable, 1, "the pause handler was listening when Fetch.enable was sent");
  });

  test("a warm tune's channelmap request is fulfilled from the replay cells in UTF-8, and the served line waits for the fulfil to land", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const servedLines = (): number => debug.mock.calls.filter((call) => (call.arguments[0] === "tuning:xfinity") && (call.arguments[1] === SERVED_LINE)).length;
    const provider = makeProvider();
    const session = new FakeCdpSession(null);
    const body = JSON.stringify({ _embedded: { channels: ACCENTED_LINEUP } });

    await tuneWithResponse(provider, session, ACCENTED_LINEUP);

    session.emitRequestPaused("warm-1", CHANNELMAP_URL);

    assert.deepEqual(commandsFor(session, "warm-1"), ["Fetch.fulfillRequest"], "the held URL's request was fulfilled at once");
    assert.equal(servedLines(), 0, "and the served line waits while the fulfil is still out");

    await immediate();

    const fulfil = session.sent.find((command) => command.method === "Fetch.fulfillRequest")?.params as SentFulfil;

    assert.equal(fulfil.requestId, "warm-1", "the fulfil answers the paused request");
    assert.equal(fulfil.responseCode, 200, "with a served status");
    assert.equal(Buffer.from(fulfil.body, "base64").toString("utf8"), body, "and the body round-trips through base64 encoded in UTF-8, its accent intact");
    assert.deepEqual(fulfil.responseHeaders, [ { name: "content-type", value: "application/json" }, { name: "content-length", value: String(Buffer.byteLength(body)) } ],
      "the held headers go out as name and value pairs, with no encoding header and a content-length counting the body's bytes");
    assert.equal(servedLines(), 1, "the served line is logged once the fulfil lands");
  });

  test("a paused request for a URL the replay cells do not hold continues to the network, cold or warm", async () => {

    const provider = makeProvider();
    const session = new FakeCdpSession(null);
    const fake = makeFakePage({ cdpSession: session });

    await provider.strategy.resolveDirectUrl?.("Alpha Network", fake.page);

    session.emitRequestPaused("cold-1", CHANNELMAP_URL);

    await immediate();

    assert.deepEqual(commandsFor(session, "cold-1"), ["Fetch.continueRequest"], "with no response held, the channelmap request goes to the network");

    fake.emit("response", channelmapResponse(FIRST_LINEUP));

    await immediate();

    session.emitRequestPaused("other-1", OTHER_CHANNELMAP_URL);

    await immediate();

    assert.deepEqual(commandsFor(session, "other-1"), ["Fetch.continueRequest"], "with a response held, a channelmap request for another URL goes to the network");
  });

  test("a fulfil the browser refuses falls back to a continue, and logs no served line", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const provider = makeProvider();
    const session = refusingSession(["Fetch.fulfillRequest"]);

    await tuneWithResponse(provider, session, FIRST_LINEUP);

    session.emitRequestPaused("refused-1", CHANNELMAP_URL);

    await immediate();

    assert.deepEqual(commandsFor(session, "refused-1"), [ "Fetch.fulfillRequest", "Fetch.continueRequest" ], "the refused fulfil's request continued to the network");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === SERVED_LINE).length, 0, "and no served line claims a replay the browser did not take");
  });

  test("a paused request on a page whose session refuses every answer raises nothing", async () => {

    const restore = assertNoUnhandledRejections();

    try {

      const provider = makeProvider();
      const session = refusingSession([ "Fetch.continueRequest", "Fetch.fulfillRequest" ]);

      await tuneWithResponse(provider, session, FIRST_LINEUP);

      session.emitRequestPaused("closing-1", CHANNELMAP_URL);
      session.emitRequestPaused("closing-2", OTHER_CHANNELMAP_URL);

      await immediate();
      await immediate();

      assert.deepEqual(commandsFor(session, "closing-1"), [ "Fetch.fulfillRequest", "Fetch.continueRequest" ], "the held URL's request tried a fulfil, then a continue");
      assert.deepEqual(commandsFor(session, "closing-2"), ["Fetch.continueRequest"], "the other request tried its continue");
    } finally {

      restore();
    }
  });
});

describe("Comcast Polymer playback walls", () => {

  test("every provider the factory builds declares the SPA's out-of-home overlay as its playback wall, its reason naming the site's code", () => {

    /* Traced path: the factory's returned provider. The wall comes from the factory rather than from a provider's configuration, which this test configuration
     * leaves without one, so every provider built on the SPA declares it.
     */
    assert.deepEqual(makeProvider().playbackWalls, [{ reason: "plays this channel only on the account's home network (TVAPP-00101)", selector: "tv-overlay-ooh" }],
      "the overlay's tag is the wall's selector, and its reason names the home network and the site's code");
  });
});

describe("Comcast Polymer away-from-home lineup", () => {

  // The URL a guide load's home status arrives on, carrying the API's host and path the provider matches on.
  const STATUS_URL = "https://xtvapi.cloudtv.comcast.net/partner/drm/test";

  // The one status that changes the lineup, as the service reports it, and a value standing for any other.
  const AWAY_STATUS = "out-of-home";
  const OTHER_STATUS = "elsewhere";

  // The spoken names the channelmap API gives broadcast networks, each of which marks a record as that network's affiliate.
  const CBS_HINT = "columbia broadcasting system";
  const NBC_HINT = "national broadcasting company";

  /**
   * Builds a record's self link as the channelmap API lists it.
   * @param callSign - The record's call sign.
   * @param number - The record's channel number.
   * @returns The link.
   */
  function selfLink(callSign: string, number: number): string {

    return "tag:" + callSign + ":" + String(number);
  }

  /**
   * Builds one channel record as the channelmap API lists it, in the tier the row names.
   * @param callSign - The record's call sign.
   * @param branch - The record's branch name.
   * @param tier - The tier: cable HD, cable SD, or TV Everywhere.
   * @param number - The record's channel number.
   * @param extra - Further fields the record lists.
   * @returns The record.
   */
  function channelRecord(callSign: string, branch: string, tier: "hd" | "sd" | "tve", number: number, extra: object = {}): object {

    return { _links: { self: { href: selfLink(callSign, number) } }, "branchOf/company/callSign": branch, callSign, entitled: true, isHD: tier !== "sd",
      isTve: tier === "tve", number, ...extra };
  }

  /**
   * Builds a cable HD record whose tveVariant link names a TV Everywhere record.
   * @param callSign - The record's call sign.
   * @param branch - The record's branch name.
   * @param number - The record's channel number.
   * @param variant - The self link of the record the link names.
   * @returns The record.
   */
  function linkedRecord(callSign: string, branch: string, number: number, variant: string): object {

    return channelRecord(callSign, branch, "hd", number, { _links: { self: { href: selfLink(callSign, number) }, tveVariant: { href: variant } } });
  }

  // The lineup the rows file, holding a record of each shape the rule tells apart.
  const LINEUP: readonly object[] = [

    // A cable record with no TV Everywhere record, left out away from home.
    channelRecord("ZETAHD", "Zeta", "hd", 7100),

    // A linked cable record and its TV Everywhere record under one call sign.
    linkedRecord("ETAHD", "Eta", 7101, selfLink("ETAHD", 7151)),
    channelRecord("ETAHD", "Eta", "tve", 7151),

    // A linked cable record whose TV Everywhere record has another call sign.
    linkedRecord("THETAHD", "Theta", 7102, selfLink("THETAD", 7152)),
    channelRecord("THETAD", "Theta", "tve", 7152),

    // An unlinked cable record and a TV Everywhere record sharing a call sign.
    channelRecord("IOTAHD", "Iota", "hd", 7103),
    channelRecord("IOTAHD", "Iota", "tve", 7153),

    // An SD cable record, left out away from home.
    channelRecord("KAPPA", "Kappa", "sd", 7104),

    // A lone TV Everywhere record.
    channelRecord("LAMBDA", "Lambda Play", "tve", 7155),

    // A Music Choice TV Everywhere record, which no lineup lists.
    channelRecord("MUHD", "Music Choice Mu", "tve", 7156)
  ];

  // What each lineup lists from that fixture, by selector.
  const HOME_SET = [ "ETAHD", "IOTAHD", "KAPPA", "LAMBDA", "THETAD", "THETAHD", "ZETAHD" ];
  const AWAY_SET = [ "ETAHD", "IOTAHD", "LAMBDA", "THETAD" ];

  /**
   * Builds a home status response as Puppeteer hands it to a response listener, from the read of its body.
   * @param text - Reads the body.
   * @returns The response double.
   */
  function statusResponse(text: () => Promise<string>): unknown {

    return { request: (): unknown => makePageRequest(), status: (): number => 200, text, url: (): string => STATUS_URL };
  }

  /**
   * Builds a home status response whose body answers a status.
   * @param status - The status the body holds, or undefined for a body with no such field.
   * @returns The response double.
   */
  function statusAnswer(status?: string): unknown {

    return statusResponse(async () => JSON.stringify({ tokenSummary: { inHomeStatus: status } }));
  }

  /**
   * Builds the response to a navigation, as Puppeteer hands it to a response listener.
   * @param frame - The frame the navigation started in.
   * @returns The response double.
   */
  function documentResponse(frame: unknown): unknown {

    return { request: (): unknown => makePageRequest({ frame, navigation: true }), status: (): number => 200, url: (): string => GUIDE_URL };
  }

  /**
   * Delivers a page's next document, which starts a new guide load.
   * @param fake - The page double.
   */
  function loadDocument(fake: FakePage): void {

    fake.emit("response", documentResponse(fake.page.mainFrame()));
  }

  /**
   * Lets the bodies of the responses delivered so far land, and what they file settle.
   */
  async function bodiesLanded(): Promise<void> {

    await immediate();
    await immediate();
  }

  /**
   * Delivers a home status answer and lets its body land.
   * @param fake - The page double.
   * @param status - The status the body holds, or undefined for a body with no such field.
   */
  async function deliverStatus(fake: FakePage, status?: string): Promise<void> {

    fake.emit("response", statusAnswer(status));

    await bodiesLanded();
  }

  /**
   * Delivers a channelmap response and lets its body land.
   * @param fake - The page double.
   * @param channels - The channels the response lists.
   */
  async function deliverLineup(fake: FakePage, channels: readonly object[] = LINEUP): Promise<void> {

    fake.emit("response", channelmapResponse(channels));

    await bodiesLanded();
  }

  /**
   * Projects a lineup down to the selectors it lists, sorted, since a lineup's order comes from its names.
   * @param channels - The lineup.
   * @returns The selectors.
   */
  function selectorsOf(channels: Nullable<DiscoveredChannel[]>): string[] {

    return (channels ?? []).map((channel) => channel.channelSelector).sort();
  }

  /**
   * Moves a row's mocked clock across several polls of a tune's wait.
   * @param t - The row's test context, whose timers are mocked.
   */
  async function moveClock(t: TestContext): Promise<void> {

    for(let turn = 0; turn < 5; turn++) {

      t.mock.timers.tick(200);

      // eslint-disable-next-line no-await-in-loop -- Each turn lets the wait read its cache on the moved clock.
      await immediate();
    }
  }

  /**
   * Runs a channel switch's page function, as the page received the call, on a stand-in document whose TV-APP element holds the records given.
   * @param call - The page's call: the page function and its arguments.
   * @param channels - The records the element's channel map holds, in its order.
   * @returns The record the page function switched to.
   */
  function switchedRecord(call: readonly unknown[], channels: Record<string, object>): unknown {

    const [ pageFunction, ...args ] = call as [ (...args: unknown[]) => unknown, ...unknown[] ];
    const globalSlot = globalThis as { document?: unknown };
    let switched: unknown = null;
    const tvApp = { _watchChannelEventHandler: (_event: null, data: { channel: unknown }): void => { switched = data.channel; }, channelMap: { channels } };

    globalSlot.document = { querySelector: (): unknown => tvApp };

    try {

      pageFunction(...args);
    } finally {

      delete globalSlot.document;
    }

    return switched;
  }

  test("a walk whose status lands ahead of the channel map lists the TV Everywhere records alone, and its read is complete", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeGuidePage();
    const walk = makeProvider().discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();
    await deliverStatus(fake, AWAY_STATUS);

    fake.emit("response", channelmapResponse(LINEUP));

    const { channels, complete } = await settle(walk);

    assert.deepEqual(selectorsOf(channels), AWAY_SET, "the cable records, the SD record and the audio record are out");
    assert.equal(complete, true, "and the read is the whole lineup");
  });

  test("a walk whose status lands after the channel map lists the same set", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeGuidePage();
    const walk = makeProvider().discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();
    await deliverLineup(fake);
    await deliverStatus(fake, AWAY_STATUS);

    assert.deepEqual(selectorsOf((await settle(walk)).channels), AWAY_SET, "the status filed the load's lineup again");
  });

  for(const [ label, status ] of [ [ "another value", OTHER_STATUS ], [ "no status field", undefined ] ] as const) {

    test("a tune whose status answer holds " + label + " lists the home set, since any other answer keeps the home lineup", async () => {

      const provider = makeProvider();
      const { fake } = await openTune(provider, "ETAHD");

      await deliverStatus(fake, status);
      await deliverLineup(fake);

      assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "the home lineup files");
    });
  }

  test("a status answer in another casing lists the home set, since only the literal changes the lineup", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverStatus(fake, AWAY_STATUS.toUpperCase());
    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "the home lineup files");
  });

  test("a status body that does not parse, and one that cannot be read, raise nothing and list the home set", async () => {

    const restore = assertNoUnhandledRejections();

    try {

      const provider = makeProvider();
      const { fake } = await openTune(provider, "ETAHD");

      fake.emit("response", statusResponse(async () => "<html>Not a status.</html>"));
      fake.emit("response", statusResponse(async () => { throw new Error("The body of a preflight cannot be read."); }));

      await bodiesLanded();
      await deliverLineup(fake);

      assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "neither body says anything about the connection");
    } finally {

      restore();
    }
  });

  test("a warm home lineup gives way at a load reading away, and the next document with no answer brings the home set back", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "precondition: the first load held the home lineup");

    loadDocument(fake);

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "a load reading away replaces the home lineup whole");

    loadDocument(fake);

    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "and the status did not outlive its load");
  });

  test("a status answer whose body lands after the next document's response changes nothing", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");
    const body = Promise.withResolvers<string>();

    await deliverLineup(fake);

    fake.emit("response", statusResponse(async () => body.promise));
    loadDocument(fake);
    body.resolve(JSON.stringify({ tokenSummary: { inHomeStatus: AWAY_STATUS } }));

    await bodiesLanded();

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "the body from the document before files nothing");
  });

  test("a navigation response from a frame other than the main frame starts no new load", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverStatus(fake, AWAY_STATUS);

    fake.emit("response", documentResponse({}));

    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "the status stands through a subframe's document");
  });

  test("an ordinary main-frame response keeps the load's status", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverStatus(fake, AWAY_STATUS);

    fake.emit("response", { request: (): unknown => makePageRequest({ frame: fake.page.mainFrame() }), status: (): number => 200,
      url: (): string => GUIDE_URL + "/script.js" });

    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "only a document starts a new load");
  });

  test("an empty channel list on a change of status leaves the held lineup", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverLineup(fake);

    loadDocument(fake);

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake, []);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "a read with no channel for this status replaces nothing");
  });

  test("a read holding no channel for this status leaves the held lineup, though its list is not empty", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverLineup(fake);

    loadDocument(fake);

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake, [channelRecord("ZETAHD", "Zeta", "hd", 7100)]);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "no record of this read can play, so the home lineup stands");
  });

  test("a body on the channel map URL with no channel list does not displace the load's lineup for a late status", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverLineup(fake);

    fake.emit("response", { headers: (): Record<string, string> => ({}), status: (): number => 200, text: async (): Promise<string> => "{}",
      url: (): string => CHANNELMAP_URL });

    await bodiesLanded();
    await deliverStatus(fake, AWAY_STATUS);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "the late status files the load's lineup again");
  });

  test("a later answer with no status leaves out-of-home standing", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverStatus(fake);
    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "the answer says nothing, so the load's status stands");
  });

  test("a later answer with another value clears the replay and leaves the lineup, and the next load files the right one", async () => {

    const session = new FakeCdpSession(null);
    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD", session);

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    session.emitRequestPaused("steady", CHANNELMAP_URL);

    await bodiesLanded();

    assert.deepEqual(commandsFor(session, "steady"), ["Fetch.fulfillRequest"], "precondition: the status matches the lineup held, so the replay stands");

    await deliverStatus(fake, OTHER_STATUS);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "a body that landed after the status read was never held, so the answer files nothing");

    session.emitRequestPaused("later", CHANNELMAP_URL);

    await bodiesLanded();

    assert.deepEqual(commandsFor(session, "later"), ["Fetch.continueRequest"], "and the answer differs from the lineup held, so it clears the replay");

    loadDocument(fake);

    await deliverStatus(fake, OTHER_STATUS);
    await deliverLineup(fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "the next load files the lineup its own status calls for");
  });

  for(const [ label, first, later, listed ] of [ [ "files the body", AWAY_STATUS, OTHER_STATUS, AWAY_SET ],
    [ "matches the lineup held", OTHER_STATUS, AWAY_STATUS, HOME_SET ] ] as const) {

    test("a page holds no lineup body once a status that " + label + " has read, so a later answer files nothing", async () => {

      const provider = makeProvider();
      const { fake } = await openTune(provider, "ETAHD");

      await deliverLineup(fake);
      await deliverStatus(fake, first);
      await deliverStatus(fake, later);

      assert.deepEqual(selectorsOf(provider.getCachedChannels()), listed, "the status that read dropped the body");
    });
  }

  test("a page holds the lineup body through an answer with no status, since its status is still unread", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ETAHD");

    await deliverLineup(fake);
    await deliverStatus(fake);
    await deliverStatus(fake, AWAY_STATUS);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "the status that reads files the body");
  });

  // The SPA's records under one call sign, the cable record first, so the first match is the record a connection away from home is refused.
  const SPA_RECORDS = { first: { callSign: "IOTAHD", isTve: false }, second: { callSign: "IOTAHD", isTve: true } };

  test("the channel switch takes the TV Everywhere record on an away lineup", async () => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "IOTAHD");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    assert.ok((await tuneSelector(provider, fake, "IOTAHD")).success, "precondition: the tune found its channel");
    assert.equal(switchedRecord(nthOf(switches, 0, "channel switch"), SPA_RECORDS), SPA_RECORDS.second, "the cable record is passed over");
  });

  test("the channel switch takes the first record under the call sign on a home lineup", async () => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "IOTAHD");

    await deliverLineup(fake);

    assert.ok((await tuneSelector(provider, fake, "IOTAHD")).success, "precondition: the tune found its channel");
    assert.equal(switchedRecord(nthOf(switches, 0, "channel switch"), SPA_RECORDS), SPA_RECORDS.first, "the SPA's first match stands");
  });

  test("a home call sign whose TV Everywhere record has another call sign tunes that record and adds no row", async () => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "THETAHD");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    assert.ok((await tuneSelector(provider, fake, "THETAHD")).success, "precondition: the saved selector still resolves");
    assert.equal(nthOf(switches, 0, "channel switch")[1], "THETAD", "to the record its link names");
    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "and the lineup lists no row for the alias");
  });

  test("a TV Everywhere record's own call sign keeps its key against another record's alias", async () => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "XIHD");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake, [ channelRecord("XIHD", "Xi Other", "tve", 7158), linkedRecord("XIHD", "Xi", 7107, selfLink("XID", 7157)),
      channelRecord("XID", "Xi", "tve", 7157) ]);

    assert.ok((await tuneSelector(provider, fake, "XIHD")).success, "precondition: the tune found its channel");
    assert.equal(nthOf(switches, 0, "channel switch")[1], "XIHD", "the key stays with the record that holds that call sign");
  });

  test("a call sign a home lineup does not list stays unlisted at home, whatever its link names", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "OMICRONHD");

    await deliverStatus(fake, OTHER_STATUS);
    await deliverLineup(fake, [ channelRecord("OMICRONHD", "Omicron", "hd", 7108, { _links: { self: { href: selfLink("OMICRONHD", 7108) },
      tveVariant: { href: selfLink("OMICROND", 7168) } }, entitled: false }), channelRecord("OMICROND", "Omicron", "tve", 7168) ]);

    assert.deepEqual(await tuneSelector(provider, fake, "OMICRONHD"),
      { reason: "Channel OMICRONHD was not found in the Comcast Polymer Test channel lineup.", success: false }, "the home lineup files no alias");
  });

  test("a tune of a channel the away lineup leaves out names the away connection as its cause", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "ZETAHD");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    assert.deepEqual(await tuneSelector(provider, fake, "ZETAHD"),
      { reason: "Channel ZETAHD is not in the Comcast Polymer Test lineup for a connection away from the account's home network.", success: false },
      "the lookup answers with the connection");
  });

  test("a mistyped channel on a home lineup answers that it was not found", async () => {

    const provider = makeProvider();
    const { fake } = await openTune(provider, "NOSUCHHD");

    await deliverLineup(fake);

    assert.deepEqual(await tuneSelector(provider, fake, "NOSUCHHD"),
      { reason: "Channel NOSUCHHD was not found in the Comcast Polymer Test channel lineup.", success: false }, "the lookup says nothing about the connection");
  });

  test("a steady status replays the channel map, and a change of status sends the paused request to the network", async () => {

    const session = new FakeCdpSession(null);
    const { fake } = await openTune(makeProvider(), "ETAHD", session);

    await deliverLineup(fake);

    loadDocument(fake);

    await deliverStatus(fake, OTHER_STATUS);

    session.emitRequestPaused("steady-1", CHANNELMAP_URL);

    await bodiesLanded();

    assert.deepEqual(commandsFor(session, "steady-1"), ["Fetch.fulfillRequest"], "a status that matches the lineup held keeps the replay");

    loadDocument(fake);

    await deliverStatus(fake, AWAY_STATUS);

    session.emitRequestPaused("change-1", CHANNELMAP_URL);

    await bodiesLanded();

    assert.deepEqual(commandsFor(session, "change-1"), ["Fetch.continueRequest"], "and a status that differs from it clears the replay");
  });

  test("a steady away status keeps the replay", async () => {

    const session = new FakeCdpSession(null);
    const { fake } = await openTune(makeProvider(), "ETAHD", session);

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    loadDocument(fake);

    await deliverStatus(fake, AWAY_STATUS);

    session.emitRequestPaused("steady-away", CHANNELMAP_URL);

    await bodiesLanded();

    assert.deepEqual(commandsFor(session, "steady-away"), ["Fetch.fulfillRequest"], "the status matches the lineup held");
  });

  test("on a change of status a warm tune's switch waits for this load's filing, then takes the TV Everywhere record", async (t) => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "IOTAHD");

    await deliverLineup(fake);

    loadDocument(fake);

    await deliverStatus(fake, AWAY_STATUS);

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const tune = tuneSelector(provider, fake, "IOTAHD");

    await moveClock(t);

    assert.equal(switches.length, 0, "the held home lineup does not answer the tune");

    await deliverLineup(fake);
    await moveClock(t);

    assert.equal(switches.length, 1, "the tune goes on once this load's lineup files");
    assert.ok((await tune).success, "and answers its switch");
    assert.deepEqual(nthOf(switches, 0, "channel switch").slice(1), [ "IOTAHD", true ], "which takes the TV Everywhere record");
  });

  test("on a change of status from away a warm tune's switch waits for this load's filing, then takes the first record", async (t) => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "IOTAHD");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake);

    loadDocument(fake);

    await deliverStatus(fake, OTHER_STATUS);

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const tune = tuneSelector(provider, fake, "IOTAHD");

    await moveClock(t);

    assert.equal(switches.length, 0, "the held away lineup does not answer the tune");

    await deliverLineup(fake);
    await moveClock(t);

    assert.equal(switches.length, 1, "the tune goes on once this load's lineup files");
    assert.ok((await tune).success, "and answers its switch");
    assert.deepEqual(nthOf(switches, 0, "channel switch").slice(1), [ "IOTAHD", false ], "which takes the record the home lineup names");
  });

  test("a local affiliate's record takes the network's key away from home, and a network whose only away record is another market's lists that record", async () => {

    const provider = makeProvider();
    const { fake, switches } = await openTune(provider, "NBC");

    await deliverStatus(fake, AWAY_STATUS);
    await deliverLineup(fake, [
      channelRecord("WZZZD", "NBC", "tve", 7160, { callSignVoiceOverHint: NBC_HINT }),
      channelRecord("KQQQD", "NBC", "hd", 7110, { callSignVoiceOverHint: NBC_HINT }),
      channelRecord("KQQQD", "NBC", "tve", 7161, { callSignVoiceOverHint: NBC_HINT }),
      channelRecord("KYYYD", "CBS", "hd", 7111, { callSignVoiceOverHint: CBS_HINT }),
      channelRecord("WYYYD", "CBS", "tve", 7162, { callSignVoiceOverHint: CBS_HINT })
    ]);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), [ "KQQQD", "WYYYD" ], "each network lists one record");

    assert.ok((await tuneSelector(provider, fake, "NBC")).success, "precondition: the network's name resolves");
    assert.equal(nthOf(switches, 0, "channel switch")[1], "KQQQD", "to the local affiliate's record");

    assert.ok((await tuneSelector(provider, fake, "CBS")).success, "precondition: the other network's name resolves");
    assert.equal(nthOf(switches, 1, "channel switch")[1], "WYYYD", "to the only record it has away from home");
  });

  test("after a clear, a read with no status files the home set", async () => {

    const provider = makeProvider();
    const first = await openTune(provider, "ETAHD");

    await deliverStatus(first.fake, AWAY_STATUS);
    await deliverLineup(first.fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), AWAY_SET, "precondition: the first page held the away lineup");

    provider.strategy.clearCache?.();

    const second = await openTune(provider, "ETAHD");

    await deliverLineup(second.fake);

    assert.deepEqual(selectorsOf(provider.getCachedChannels()), HOME_SET, "nothing of the first session's status remains");
  });

  test("the status line logs in the provider's category with the value as its only argument, from a body holding other fields", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const { fake } = await openTune(makeProvider(), "ETAHD");

    fake.emit("response", statusResponse(async () => JSON.stringify({ accountId: "invented-account", tokenSummary: { inHomeStatus: AWAY_STATUS } })));

    await bodiesLanded();

    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === "Home status: %s.").map((call) => call.arguments),
      [[ PROVIDER_CONFIG.debugCategory, "Home status: %s.", AWAY_STATUS ]], "nothing else of the body reaches the log");
  });
});
