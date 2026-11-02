/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * comcastPolymer.test.ts: Unit tests for the Comcast Polymer provider factory behind Xfinity Stream and Cox Contour TV. The guide's lineup arrives in one
 * channelmap API response during the guide's load, so every row drives the provider from the general page double: the double holds the guide load open until
 * the row settles it, and the row delivers the channelmap response through the page's own response event, which is how Puppeteer hands it to the provider.
 *
 * Each row builds its own provider from the factory, so every row starts from the empty caches a fresh provider holds and no row needs a reset. The discovery
 * rows hold a lineup from a first walk and then run a second one, because what discovery has to get right is what happens to a held lineup: a walk that reads
 * the guide replaces it whole, and a walk that fails, is stopped, or rejects leaves it in place. The walk polls its draft on the system clock at its own cadence, so a
 * row that tells a draft-reading poll from a live-reading one delivers its response after the poll's first read, while the poll sleeps. Every call sign and
 * channel number here is invented for these rows.
 *
 * The provider takes no clock, so a row whose walk reaches the poll's sleep puts its pauses on the runner's mock timers through mockPagePauses and awaits the
 * walk through the settle it returns, which steps the mocked clock until the walk answers.
 *
 * A tune opens the channelmap replay on its page, a CDP session that pauses channelmap requests, so the tune rows hand the page double a session double through
 * its cdpSession option and pause requests on that session as the browser would. The session records every command the replay sends, which is what the replay
 * rows read: the pattern it pauses, and for each paused request whether it was fulfilled from the replay cells, with what bytes and headers, or continued.
 */
import type { DiscoveredChannel, Nullable, ProviderModule } from "../../types/index.ts";
import { FakeCdpSession, assertNoUnhandledRejections, makeFakePage, mockPagePauses, nthOf } from "../../testing.helpers.ts";
import type { FakePage, PauseSettle } from "../../testing.helpers.ts";
import { describe, test } from "node:test";
import { CONFIG } from "../../config/index.ts";
import type { ComcastPolymerProviderConfig } from "./comcastPolymer.ts";
import { LOG } from "../../utils/index.ts";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";
import { createComcastPolymerProvider } from "./comcastPolymer.ts";
import { setImmediate as immediate } from "node:timers/promises";

// The guide URL the test provider loads, and the channelmap URL its response arrives on. The URL carries the API's host and path the provider matches on.
const GUIDE_URL = "https://comcast-polymer.test/stream/listings";
const CHANNELMAP_URL = "https://xtvapi.cloudtv.comcast.net/channelmap/test?lineup=1";

// The test provider's configuration. It names Xfinity's debug category and strategy because those are registered values, and nothing else about it is Xfinity's.
const PROVIDER_CONFIG: ComcastPolymerProviderConfig = {

  debugCategory: "tuning:xfinity",
  guideUrl: GUIDE_URL,
  label: "Comcast Polymer Test",
  presetSuffix: "-test",
  profileDescription: "A test provider built from the Comcast Polymer factory.",
  profileName: "comcastPolymerTest",
  profileSummary: "Comcast Polymer test provider",
  slug: "comcast-polymer-test",
  strategyName: "xfinityDirect"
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
function channelmapResponse(channels: readonly ApiChannelFixture[]): unknown {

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
  fake: FakePage = makeFakePage()): Promise<DiscoveredChannel[]> {

  const walk = provider.discoverChannels(fake.page);

  fake.navigations.at(-1)?.resolve(null);

  await untilPollSleeps();

  fake.emit("response", channelmapResponse(channels));

  return settle(walk);
}

describe("Comcast Polymer channel discovery", () => {

  test("a walk that reads the guide replaces the held lineup whole, which serves readers until the read lands", async (t) => {

    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "precondition: the first walk left its lineup cached");

    const fake = makeFakePage();
    const walk = provider.discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();

    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "the held lineup answers while the walk waits for its read");

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    assert.deepEqual(namesOf(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the walk answers its own read");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Charlie Network" ],
      "the read replaced the held lineup, dropping the channel it lacks");
  });

  test("a walk whose guide fails to load keeps the held lineup", async (t) => {

    const settle = mockPagePauses(t);

    t.mock.method(LOG, "warn", () => { /* The load failure's warning is not under test here. */ });

    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeFakePage({ onGoto: (call) => { call.reject(new Error("Navigation failed.")); } });

    assert.deepEqual(await settle(provider.discoverChannels(fake.page)), [], "the failed walk answers an empty list");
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

    const fake = makeFakePage();
    const walk = provider.discoverChannels(fake.page);

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    await immediate();

    nthOf(fake.navigations, 0, "guide load").reject(new Error("Navigation failed."));

    assert.deepEqual(namesOf(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the walk answers the read that landed before the load failed");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Charlie Network" ], "and that read replaced the held lineup");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    // The draft is full and marked complete before the page closes, so the only rule standing between it and the live cache is the closed page.
    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeFakePage();
    const walk = provider.discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();

    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    await immediate();

    fake.setClosed(true);

    assert.deepEqual(namesOf(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and the held lineup stands");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when the guide's response lands after the close", async (t) => {

    const settle = mockPagePauses(t);
    const provider = makeProvider();

    await walkWithResponse(provider, FIRST_LINEUP, settle);

    const fake = makeFakePage();
    const walk = provider.discoverChannels(fake.page);

    nthOf(fake.navigations, 0, "guide load").resolve(null);

    await untilPollSleeps();

    fake.setClosed(true);
    fake.emit("response", channelmapResponse(SECOND_LINEUP));

    assert.deepEqual(namesOf(await settle(walk)), [ "Alpha Network", "Charlie Network" ], "the walk answers the read that landed in its draft");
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

    const fake = makeFakePage();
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

    // The empty-walk retry reruns discovery on the page the first walk used. The first walk's listener is gone with that walk, so the retry's response has to
    // reach the retry's own draft.
    const provider = makeProvider();
    const fake = makeFakePage({ onGoto: (call, index) => { if(index === 0) { call.reject(new Error("Navigation failed.")); } } });

    assert.deepEqual(await settle(provider.discoverChannels(fake.page)), [], "the first walk on the page found nothing");

    assert.deepEqual(namesOf(await walkWithResponse(provider, FIRST_LINEUP, settle, fake)), [ "Alpha Network", "Bravo Network" ], "the retry answers its own read");
    assert.deepEqual(namesOf(provider.getCachedChannels()), [ "Alpha Network", "Bravo Network" ], "and its draft committed");
    assert.equal(fake.listeners.length, 0, "neither walk left a listener on the page");
  });

  test("a walk whose guide load fails on a page still open warns", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const fake = makeFakePage({ onGoto: (call) => { call.reject(new Error("Navigation failed.")); } });

    assert.deepEqual(await makeProvider().discoverChannels(fake.page), [], "the failed walk answers an empty list");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments.slice(0, 2)), [[ "Failed to load %s guide page: %s.", "Comcast Polymer Test" ]],
      "the failure warns once");
    assert.equal(linesOf(debug.mock.calls, CLOSED_LOAD_LINE), 0, "and records no closed page");
  });

  test("a walk whose page closed before its guide load failed records the end at debug level and warns nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const fake = makeFakePage();
    const walk = makeProvider().discoverChannels(fake.page);

    // The caller closed the page to end the walk, and the load it was waiting on fails for that close.
    fake.setClosed(true);
    nthOf(fake.navigations, 0, "guide load").reject(new Error("Navigation failed because the target closed."));

    assert.deepEqual(await walk, [], "the stopped walk answers an empty list");
    assert.equal(warn.mock.calls.length, 0, "the close's failed load warns nothing");
    assert.equal(linesOf(debug.mock.calls, CLOSED_LOAD_LINE), 1, "and is recorded once at debug level, in the provider's category");
  });

  test("a walk whose lineup read finds nothing on a page still open warns", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const videoTimeout = CONFIG.streaming.videoTimeout;

    // A zero ceiling reads the draft once, so the poll lapses on its first read rather than waiting out the video timeout on the system clock.
    CONFIG.streaming.videoTimeout = 0;
    t.after(() => { CONFIG.streaming.videoTimeout = videoTimeout; });

    const fake = makeFakePage({ onGoto: (call) => { call.resolve(null); } });

    assert.deepEqual(await makeProvider().discoverChannels(fake.page), [], "the empty walk answers an empty list");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "%s channel lineup did not return any channels.", "Comcast Polymer Test" ]],
      "the empty read warns once");
    assert.equal(linesOf(debug.mock.calls, CLOSED_READ_LINE), 0, "and records no closed page");
  });

  test("a walk whose page closed before its lineup read landed records the end at debug level and warns nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });
    const fake = makeFakePage();
    const walk = makeProvider().discoverChannels(fake.page);

    // The caller closed the page to end the walk, so the poll's first read after the load finds the page gone and the draft empty.
    fake.setClosed(true);
    nthOf(fake.navigations, 0, "guide load").resolve(null);

    assert.deepEqual(await walk, [], "the stopped walk answers an empty list");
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

  /**
   * Reads the commands a session was sent for one paused request, in the order they were sent.
   * @param session - The session.
   * @param requestId - The paused request's id.
   * @returns The methods sent for that request.
   */
  function commandsFor(session: FakeCdpSession, requestId: string): string[] {

    return session.sent.filter((command) => (command.params as Nullable<{ requestId?: string }>)?.requestId === requestId).map((command) => command.method);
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
