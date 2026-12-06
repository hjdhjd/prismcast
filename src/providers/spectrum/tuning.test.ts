/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the Spectrum TV provider's watch-address construction, its durable lineup export, and its discovery read, which reads the guide
 * on every call. The guide is non-virtualized, so each evaluate round-trip reads every row rendered so far - which is what makes the provider drivable from the
 * general page double answering each read with a canned guide read, with no browser behind it, as YouTube TV's suite drives its provider. A read holds for the settle's
 * quiet window, so the rows run on mocked timers, apart from the walk whose guide is still loading, which runs on a test clock the row hands its entry, because
 * the page wait measures its stall on the monotonic reading, which the mocked timers never move. A row that stops a walk holds the double's guide wait or its
 * first read open and closes the page before answering it.
 *
 * What these rows exist to assert is a single-source-of-truth property rather than a behavior: the watch address has exactly one construction site, and all three of
 * its consumers - the strategy's direct navigation, the cached-URL resolver, and the durable-lineup export - produce the identical string for the same channel. A
 * second inlined copy would drift silently, and the failure would surface as a persisted hint that navigates somewhere the tune path does not expect.
 *
 * The lineup fixture makes both of its channels alias-keyed on purpose. The cache files one entry object under a callsign key, a stripped-display-name key, and
 * (for a broadcast affiliate) a network-name key, so a projection that iterated the map's values without reducing to distinct entries would report two channels as
 * five.
 */

import type { ChannelSelectionProfile, Nullable } from "../../types/index.ts";
import type { FakePage, FakePageOptions, PendingPageCall } from "../../testing.helpers.ts";
import { LOG, formatProseDuration, runWithStreamContext } from "../../utils/index.ts";
import { afterEach, describe, test } from "node:test";
import { loadedUrlsOf, makeFakePage, mockPagePauses, rowClock, settleOnMockTimers } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { DISCOVERY_WALK_TIMEOUT } from "../../browser/tuning/shared.ts";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../../browser/page/navigation.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { isPageWaitError } from "../../browser/page/pageWait.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { spectrumProvider } from "./tuning.ts";

// One raw guide row as the strategy reads it out of the channel header and its rowheader.
interface GuideRow {

  readonly callsign: string;
  readonly channelNumber: string;
  readonly displayName: string;
  readonly tmsid: string;
}

/**
 * Builds a page double answering the calls the provider makes - the grid-render wait, the evaluate that reads the lineup, and the navigation to a watch URL -
 * each at once, the read with the rows given and the navigation with a null response. evaluateWithAbort only ever calls evaluate() on the context it is
 * handed, so a double whose evaluate ignores the page function and answers the canned rows is a faithful stand-in for the whole read.
 * @param rows - The guide rows the read answers with.
 * @param handlers - The handlers a row answers the guide wait, the read or the watch page's load with itself, in place of the double's own.
 * @returns The page double.
 */
function makeGuidePage(rows: GuideRow[], handlers: Pick<FakePageOptions, "onEvaluate" | "onGoto" | "onWaitForSelector"> = {}): FakePage {

  return makeFakePage({

    documentReadyState: "complete",
    onEvaluate: (call) => { call.resolve(rows); },
    onGoto: (call) => { call.resolve(null); },
    onWaitForSelector: (call) => { call.resolve(null); },
    ...handlers
  });
}

/**
 * Reads the running length of the empty-guide streak each empty tune warned with, from a mocked warning logger's calls.
 * @param calls - The calls the mock recorded.
 * @returns Each warning's streak length, in order.
 */
function emptyStreakOf(calls: readonly { readonly arguments: readonly unknown[] }[]): unknown[] {

  return calls.filter((call) => String(call.arguments[0]).includes("no channels were discovered")).map((call) => call.arguments[2]);
}

// Narrows a neutral profile to what the strategy requires: the Spectrum selection strategy and a non-null channel selector.
function makeSpectrumProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "spectrumGrid" }, channelSelector }) as ChannelSelectionProfile;
}

/* A guide read carrying one cable channel and one broadcast affiliate. Both alias: ESPN is filed under its callsign "espnhd" and its stripped name "espn", and the
 * affiliate under "wqqcdt", "nbc (wqqc)", and the network name "nbc" - five keys, two entry objects.
 */
const LINEUP: GuideRow[] = [
  { callsign: "ESPNHD", channelNumber: "30", displayName: "ESPN HD", tmsid: "10001" },
  { callsign: "WQQCDT", channelNumber: "37", displayName: "NBC (WQQC) HD", tmsid: "12345" }
];

// A later guide read over the same account: a channel the lineup above lacks joins it, and the affiliate leaves.
const LATE_LINEUP: GuideRow[] = [
  { callsign: "CNNHD", channelNumber: "20", displayName: "CNN HD", tmsid: "10002" },
  { callsign: "ESPNHD", channelNumber: "30", displayName: "ESPN HD", tmsid: "10001" }
];

// A guide read where one channel's stripped name is another channel's callsign: "Travel HD" strips to "travel", the callsign key of Travel Channel.
const COLLIDING_LINEUP: GuideRow[] = [
  { callsign: "TRAVEL", channelNumber: "40", displayName: "Travel Channel", tmsid: "10040" },
  { callsign: "TRVLHD", channelNumber: "41", displayName: "Travel HD", tmsid: "10041" }
];

// The same collision with the order turned: "Travel HD" comes first in the guide and strips to "travel", the callsign key of Travel Channel after it.
const CALLSIGN_LATER_LINEUP: GuideRow[] = [
  { callsign: "TRVLHD", channelNumber: "39", displayName: "Travel HD", tmsid: "10039" },
  { callsign: "TRAVEL", channelNumber: "40", displayName: "Travel Channel", tmsid: "10040" }
];

// A guide read where an affiliate's network name is a cable channel's stripped name: "FOX (WQQF) HD" files the network key "fox", and "Fox HD" strips to
// "fox". The affiliate comes first in the guide, and turning the list puts the cable channel first.
const NETWORK_COLLIDING_LINEUP: GuideRow[] = [
  { callsign: "WQQFDT", channelNumber: "1", displayName: "FOX (WQQF) HD", tmsid: "20001" },
  { callsign: "FOXHD", channelNumber: "50", displayName: "Fox HD", tmsid: "20050" }
];

// The address each channel's Gracenote station ID builds, written out here rather than composed, so a row asserting it cannot agree with the production helper by
// sharing its mistake.
const ESPN_WATCH_URL = "https://watch.spectrum.net/livetv?tmsid=10001";
const FOX_AFFILIATE_WATCH_URL = "https://watch.spectrum.net/livetv?tmsid=20001";
const FOX_CABLE_WATCH_URL = "https://watch.spectrum.net/livetv?tmsid=20050";
const NBC_WATCH_URL = "https://watch.spectrum.net/livetv?tmsid=12345";
const TRAVEL_WATCH_URL = "https://watch.spectrum.net/livetv?tmsid=10040";

afterEach(() => {

  // The channel cache and the empty-discovery counter are module state, so every row starts from the cleared state a browser restart produces.
  spectrumProvider.strategy.clearCache?.();
});

describe("watch address construction", () => {

  test("the strategy navigates to the address the channel's station ID builds", async (t) => {

    const settle = mockPagePauses(t);

    // Consumer one. The tune path's own navigation is the address in its most consequential use: get this wrong and the tune lands on the wrong channel.
    const guide = makeGuidePage(LINEUP);

    const result = await settle(spectrumProvider.strategy.execute(guide.page, makeSpectrumProfile("ESPN")));

    assert.equal(result.success, true, "a channel present in the guide tunes successfully");
    assert.deepEqual(loadedUrlsOf(guide), [ESPN_WATCH_URL], "the strategy navigated to the address built from the matched channel's station ID");
    assert.equal((guide.selectorWaits[0]?.args[1] as { timeout?: number }).timeout, 0, "after a row wait the shared guide wait bounds, its own timer off");
  });

  test("a watch page that never loads gives up at the navigation timeout, its answer keeping its prefix", async (t) => {

    // The watch page loads on the tune path, so its ceiling is the navigation timeout. A page that never loads and shows no progress gives up there, before
    // the stall window, and the answer carries the give-up after its own prefix and the give-up itself as its cause.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const guide = makeGuidePage(LINEUP, { onGoto: () => { /* The watch page never loads. */ } });
    const result = spectrumProvider.strategy.execute(guide.page, makeSpectrumProfile("ESPN"));

    // The guide's read holds for the settle's quiet window before the watch page's load is issued.
    for(let step = 0; (step < 20) && (guide.navigations.length === 0); step++) {

      // eslint-disable-next-line no-await-in-loop
      await immediate();
      t.mock.timers.tick(100);
    }

    await immediate();

    // The load's ceiling shows in its goto's own timer, read before the clock moves, so a load under any other ceiling fails here by name.
    assert.equal((guide.navigations[0]?.args[1] as { timeout?: number } | undefined)?.timeout, CONFIG.streaming.navigationTimeout + NAVIGATION_RELEASE_MARGIN_MS,
      "the watch page loads under a ceiling of the navigation timeout, the goto's timer just past it");

    t.mock.timers.tick(CONFIG.streaming.navigationTimeout);

    const { cause, ...answer } = await result;

    assert.deepEqual(answer, { reason: "Failed to navigate to Spectrum watch page: The wait for the page at " + ESPN_WATCH_URL + " to load reached its " +
      formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity.", success: false },
    "the load gave up at the navigation timeout, answered with its prefix and the give-up");
    assert.ok(isPageWaitError(cause) && (cause.kind === "ceiling"), "and the answer carries the load's give-up as its cause");
  });

  test("resolves a selector typed with a straight apostrophe to a guide name written with a curly one", async (t) => {

    const settle = mockPagePauses(t);

    // The guide files the channel under its normalized stripped name, and the lookup normalizes the selector the same way.
    const guide = makeGuidePage([{ callsign: "KIMSHD", channelNumber: "40", displayName: "Kim\u2019s Corner HD", tmsid: "10050" }]);

    await settle(spectrumProvider.strategy.execute(guide.page, makeSpectrumProfile("Kim's Corner")));

    assert.deepEqual(loadedUrlsOf(guide), ["https://watch.spectrum.net/livetv?tmsid=10050"], "the tune loads the channel the curly name files");
  });

  test("all three consumers produce the identical address for one channel", async (t) => {

    const settle = mockPagePauses(t);

    /* The single-source-of-truth assertion. The strategy's navigation, the cached-URL resolver, and the durable-lineup export each reach for the same construction site;
     * a second inlined copy would satisfy any one of these rows on its own and drift from the others the moment Spectrum's watch-page shape changed.
     */
    const guide = makeGuidePage(LINEUP);

    await settle(spectrumProvider.strategy.execute(guide.page, makeSpectrumProfile("ESPN")));

    const resolved = await spectrumProvider.strategy.resolveDirectUrl?.("ESPN", guide.page);
    const exported = spectrumProvider.exportDurableLineup?.()?.find((channel) => channel.channelSelector === "ESPN");

    assert.equal(loadedUrlsOf(guide)[0], ESPN_WATCH_URL, "the strategy navigation");
    assert.equal(resolved, ESPN_WATCH_URL, "the cached-URL resolver");
    assert.equal(exported?.watchUrl, ESPN_WATCH_URL, "the durable-lineup export");
  });
});

describe("durable lineup export", () => {

  test("reports nothing while the cache is cold", () => {

    // Null is what the discovery-outcome recorder reads as "this provider contributed nothing", which is distinct from a statement that it carries no channels.
    assert.equal(spectrumProvider.exportDurableLineup?.(), null, "a cold cache exports nothing");
  });

  test("exports one row per channel with its watch address, however many keys point at it", async (t) => {

    const settle = mockPagePauses(t);

    /* Five cache keys, two channels. Projecting the map's values without reducing them to distinct entries would persist each channel two or three times, and the
     * duplicates would carry into the channel-form suggestion list and every later boot's fallback.
     */
    const guide = makeGuidePage(LINEUP);

    await settle(spectrumProvider.discoverChannels(guide.page));

    assert.deepEqual(spectrumProvider.exportDurableLineup?.(), [

      { channelSelector: "ESPN", name: "ESPN", watchUrl: ESPN_WATCH_URL },
      { channelSelector: "NBC", name: "NBC (WQQC)", watchUrl: NBC_WATCH_URL }
    ], "each channel is exported once, keyed by the selector a channel record would carry");
  });

  test("carries the affiliate's network selector rather than its callsign", async (t) => {

    const settle = mockPagePauses(t);

    // The persisted lookup matches on channelSelector, and a user's channel record for a local NBC affiliate carries "NBC". A row keyed by the callsign would be
    // invisible to the tune that needs it.
    const guide = makeGuidePage(LINEUP);

    await settle(spectrumProvider.discoverChannels(guide.page));

    const exported: Nullable<{ channelSelector: string }[]> = spectrumProvider.exportDurableLineup?.() ?? null;

    assert.deepEqual(exported?.map((channel) => channel.channelSelector), [ "ESPN", "NBC" ], "the affiliate is keyed by its network name");
  });

  test("mirrors the lineup the discovery walk reported", async (t) => {

    const settle = mockPagePauses(t);

    // The export and the discovery output describe the same cache, so a channel in one has to be in the other - a divergence would mean the store and the
    // suggestion list disagree about what the provider carries.
    const guide = makeGuidePage(LINEUP);

    const { channels: discovered } = await settle(spectrumProvider.discoverChannels(guide.page));

    assert.deepEqual(spectrumProvider.exportDurableLineup?.()?.map((channel) => channel.name).sort(), discovered.map((channel) => channel.name).sort(),
      "the durable lineup names the same channels the walk reported");
  });
});

describe("channel discovery", () => {

  test("reads the guide on every call with a complete lineup cached, and the new read replaces it", async (t) => {

    const settle = mockPagePauses(t);

    // The second page carries only the cable channel, so an answer still naming the affiliate could only have come from the cache rather than from a read.
    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));

    assert.ok(spectrumProvider.getCachedChannels(), "precondition: the first read left a complete lineup cached");

    const { channels: second } = await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP.slice(0, 1)).page));

    assert.deepEqual(second.map((channel) => channel.name), ["ESPN"], "the second call answered what its own read found");
    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), ["ESPN"], "and that read replaced the cached lineup");
  });

  test("a read that finds channels ends the streak of empty guide loads, so the next empty tune counts from one", async (t) => {

    const settle = mockPagePauses(t);

    // Each empty tune warns with the streak's running length, which is what this row reads. The streak stays short of the recovery threshold throughout, so no
    // tune reaches the site-data recovery.
    const warn = t.mock.method(LOG, "warn", () => { /* The streak's warnings are read from the mock's calls. */ });
    const profile = makeSpectrumProfile("ESPN");

    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));
    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));
    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));
    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));

    assert.deepEqual(emptyStreakOf(warn.mock.calls), [ 1, 2, 1 ], "the empty tune after the read counts from one");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    const settle = mockPagePauses(t);

    // The page closes while the read is out, so the walk finishes that read and fills its draft before it returns: the only rule standing between the draft and
    // the live cache is the closed page. The read saw channels, so it still ends the streak the empty tune before it began.
    const warn = t.mock.method(LOG, "warn", () => { /* The streak's warnings are read from the mock's calls. */ });
    const profile = makeSpectrumProfile("ESPN");

    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));
    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));

    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_LINEUP, { onEvaluate: (call, index) => { if(index === 0) { read.resolve(call); } else { call.resolve(LATE_LINEUP); } } });
    const walk = spectrumProvider.discoverChannels(fake.page);
    const heldRead = await settle(read.promise);

    fake.setClosed(true);
    heldRead.resolve(LATE_LINEUP);

    assert.deepEqual((await settle(walk)).channels.map((channel) => channel.name), [ "CNN", "ESPN" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), [ "ESPN", "NBC (WQQC)" ], "and the held lineup stands");

    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));

    assert.deepEqual(emptyStreakOf(warn.mock.calls), [ 1, 1 ], "the empty tune after the stopped walk counts from one");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when its read lands after the close", async (t) => {

    const settle = mockPagePauses(t);

    // The page closes while the guide wait is out, so the read runs on a closed page and lands in the draft after the close. It saw channels, so it still ends
    // the streak the empty tune before it began.
    const warn = t.mock.method(LOG, "warn", () => { /* The streak's warnings are read from the mock's calls. */ });
    const profile = makeSpectrumProfile("ESPN");

    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));
    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));

    const wait = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_LINEUP, { onWaitForSelector: wait.resolve });
    const walk = spectrumProvider.discoverChannels(fake.page);
    const heldWait = await settle(wait.promise);

    fake.setClosed(true);
    heldWait.resolve(null);

    assert.deepEqual((await settle(walk)).channels.map((channel) => channel.name), [ "CNN", "ESPN" ], "the walk answers the read it made after the close");
    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), [ "ESPN", "NBC (WQQC)" ], "and the held lineup stands");

    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));

    assert.deepEqual(emptyStreakOf(warn.mock.calls), [ 1, 1 ], "the empty tune after the stopped walk counts from one");
  });
});

describe("the settling read", () => {

  test("waits on rows standing while their names arrive, and reads the names", async (t) => {

    const settle = mockPagePauses(t);
    const bare = LINEUP.map((row) => ({ ...row, displayName: row.callsign }));
    const partial = [ LINEUP[0], bare[1] ];

    // The rows stand through the quiet window a count of rows alone would read as settled, and the names land one at a time from its last read.
    const fake = makeGuidePage([], { onEvaluate: (call, index) => { call.resolve((index < 4) ? bare : ((index === 4) ? partial : LINEUP)); } });
    const { channels, complete } = await settle(spectrumProvider.discoverChannels(fake.page));

    assert.deepEqual(channels.map((channel) => channel.name), [ "ESPN", "NBC (WQQC)" ], "the rowheaders that landed after the rows were read");
    assert.equal(complete, true, "and the count that held claims the whole lineup");
  });

  test("a guide still changing under a stream answers at the video timeout, unmarked, so a cold cache answers null", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const rowsOf = (count: number): GuideRow[] => Array.from({ length: count }, (_, row) => ({ callsign: "C" + String(row), channelNumber: String(row),
      displayName: "Channel " + String(row), tmsid: String(row) }));
    const fake = makeGuidePage([], { onEvaluate: (call, index) => { call.resolve(rowsOf(index + 1)); } });
    const { complete } = await settleOnMockTimers(runWithStreamContext({ streamId: "spectrum-lapse" }, async () => spectrumProvider.discoverChannels(fake.page)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "the wait gave up at the tune's window");
    assert.equal(complete, false, "the read claims nothing");
    assert.equal(spectrumProvider.getCachedChannels(), null, "so a cold cache answers nothing");
  });
});

describe("a tune's settling read", () => {

  const rowsOf = (count: number): GuideRow[] => Array.from({ length: count }, (_, row) => ({ callsign: "C" + String(row), channelNumber: String(row),
    displayName: "Channel " + String(row), tmsid: String(row) }));

  test("a guide still changing under a stream leaves the held lineup standing", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const settle = async <T>(work: Promise<T>): Promise<T> => settleOnMockTimers(work, { maxSteps: 400, stepMs: 500, timers: t.mock.timers });

    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));

    const fake = makeGuidePage([], { onEvaluate: (call, index) => { call.resolve(rowsOf(index + 1)); } });

    await settle(runWithStreamContext({ streamId: "spectrum-tune-lapse" }, async () => spectrumProvider.strategy.execute(fake.page, makeSpectrumProfile("ESPN"))));

    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), [ "ESPN", "NBC (WQQC)" ],
      "the tune's unsettled read replaces no complete lineup");
  });

  test("a recovery read still changing under a stream marks nothing, though the empty read before it settled", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The streak's and the wait's lines are read by their own rows. */ });
    t.mock.method(LOG, "info", () => { /* Not under test here. */ });

    const settle = async <T>(work: Promise<T>): Promise<T> => settleOnMockTimers(work, { maxSteps: 800, stepMs: 500, timers: t.mock.timers });
    const profile = makeSpectrumProfile("ESPN");

    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));
    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));
    await settle(spectrumProvider.strategy.execute(makeGuidePage([]).page, profile));

    // The first read's five empty reads hold, so it settled, and the streak's third sends the tune to the recovery, whose read grows to the wait's lapse. A sibling page
    // of the guide's origin keeps the recovery to its reload.
    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call, index) => { call.resolve((index < 5) ? [] : rowsOf(index)); },
      onGoto: (call) => { call.resolve(null); }, onWaitForSelector: (call) => { call.resolve(null); },
      pages: [{ url: (): string => "https://watch.spectrum.net/guide" }] });

    await settle(runWithStreamContext({ streamId: "spectrum-recovery-lapse" }, async () => spectrumProvider.strategy.execute(fake.page, profile)));

    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), [ "ESPN", "NBC (WQQC)" ],
      "the recovery's unsettled read replaces no complete lineup");
  });
});

describe("channel cache across reads", () => {

  test("a tune's read replaces the cached lineup, dropping a channel the read lacks", async (t) => {

    const settle = mockPagePauses(t);

    await settle(spectrumProvider.strategy.execute(makeGuidePage(LINEUP).page, makeSpectrumProfile("ESPN")));

    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), [ "ESPN", "NBC (WQQC)" ], "precondition: the first tune cached its read");

    await settle(spectrumProvider.strategy.execute(makeGuidePage(LINEUP.slice(0, 1)).page, makeSpectrumProfile("ESPN")));

    assert.deepEqual(spectrumProvider.getCachedChannels()?.map((channel) => channel.name), ["ESPN"], "the second tune's read replaced it, dropping the affiliate");
  });

  test("a second read where one channel's stripped name is another's callsign keeps that key with the callsign's channel", async (t) => {

    const settle = mockPagePauses(t);

    // The held lineup lacks the colliding key, so the first-wins check that settles the collision has only the second read's own keys to consult: the
    // callsign, filed in the first pass, keeps its key over the stripped name the second pass would file under it.
    await settle(spectrumProvider.discoverChannels(makeGuidePage(LINEUP).page));
    await settle(spectrumProvider.discoverChannels(makeGuidePage(COLLIDING_LINEUP).page));

    assert.equal(await spectrumProvider.strategy.resolveDirectUrl?.("Travel", makeGuidePage([]).page), TRAVEL_WATCH_URL,
      "the colliding key resolves to the channel whose callsign it is");
  });
});

describe("channel cache keys", () => {

  test("a read where an earlier channel's stripped name is a later channel's callsign keeps that key with the callsign's channel", async (t) => {

    const settle = mockPagePauses(t);

    // Travel HD comes first in the guide, so a rule letting the channel earlier in the guide hold a colliding key would hand it "travel". The callsign key is
    // filed in the first pass and the second pass never takes one, so the key stays with Travel Channel after it.
    await settle(spectrumProvider.discoverChannels(makeGuidePage(CALLSIGN_LATER_LINEUP).page));

    assert.equal(await spectrumProvider.strategy.resolveDirectUrl?.("Travel", makeGuidePage([]).page), TRAVEL_WATCH_URL,
      "the colliding key resolves to the later channel whose callsign it is");
  });

  test("an affiliate ahead of a cable channel keeps the network key", async (t) => {

    const settle = mockPagePauses(t);

    // The affiliate comes first in the guide, so the second pass files its network key "fox" before it reaches the cable channel, whose stripped name then
    // finds the key held. A rule filing every stripped name ahead of any network key would hand "fox" to the cable channel.
    await settle(spectrumProvider.discoverChannels(makeGuidePage(NETWORK_COLLIDING_LINEUP).page));

    assert.equal(await spectrumProvider.strategy.resolveDirectUrl?.("Fox", makeGuidePage([]).page), FOX_AFFILIATE_WATCH_URL,
      "the colliding key resolves to the affiliate, the channel earlier in the guide");
  });

  test("a cable channel ahead of an affiliate keeps the stripped-name key", async (t) => {

    const settle = mockPagePauses(t);

    // The same collision with the order turned: the cable channel comes first, so its stripped name takes "fox" and the affiliate's network key finds it held.
    await settle(spectrumProvider.discoverChannels(makeGuidePage(NETWORK_COLLIDING_LINEUP.toReversed()).page));

    assert.equal(await spectrumProvider.strategy.resolveDirectUrl?.("Fox", makeGuidePage([]).page), FOX_CABLE_WATCH_URL,
      "the colliding key resolves to the cable channel, the channel earlier in the guide");
  });
});

describe("Spectrum's guide waits", () => {

  test("a walk whose guide is still loading holds its row wait past the video timeout, to the walk's budget", async () => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    const { clock, settle } = rowClock();
    const fake = makeFakePage({ clock, documentReadyState: "interactive" });
    const startedAt = clock.monotonic();
    const { channels } = await settle(spectrumProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(clock.monotonic() - startedAt, DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its wait, past the video timeout");
  });
});
