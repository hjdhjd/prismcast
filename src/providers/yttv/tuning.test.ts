/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the YouTube TV provider module. The strategy reads the entire lineup from the guide sections' data through the exported in-page
 * reader, repeating it until its count holds - which is what makes the whole provider drivable from the general page double answering that reader with a canned guide
 * read, with no browser behind it. A read holds for the settle's quiet window, so the rows run on mocked timers, apart from the walk whose guide is still
 * loading, which runs on a test clock the row hands its entry, because the page wait measures its stall on the monotonic reading, which the mocked timers never
 * move.
 *
 * The describes split by behavior surface. The reader rows run the exported in-page reader against a synthetic document whose guide sections carry fixture data,
 * every channel name and id in it invented, and one of them runs the reader from its own source in a context holding only the page's globals, as the page does.
 * The tune flow, the durable lineup export, the discovery path, and the channel-cache lifecycle each get their own block, over a double that answers the reader
 * alone, so a strategy that evaluates anything else fails them. A discovery row that stops a walk holds the double's guide wait or its read open and closes the
 * page before answering it.
 *
 * The lifecycle block carries the assertion that matters most. Every guide read is complete, so the cache mirrors the read it was built from rather than accumulating
 * every lineup a browser session has ever seen: a channel dropped from the lineup has to be gone from discovery output after the next read. The tiered lookup's
 * alias keys are collateral of that replacement, which is why the affiliate resolve is asserted on both sides of a repopulation - the eviction has to stay
 * invisible to callers.
 */

import type { ChannelSelectionProfile, DiscoveredChannel, Nullable } from "../../types/index.ts";
import type { FakePage, FakePageOptions, PendingPageCall } from "../../testing.helpers.ts";
import { LOG, formatProseDuration, runWithStreamContext } from "../../utils/index.ts";
import { afterEach, describe, test } from "node:test";
import { loadedUrlsOf, makeFakePage, mockPagePauses, rowClock, settleOnMockTimers, withDocument } from "../../testing.helpers.ts";
import { readYttvLineup, yttvProvider } from "./tuning.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { DISCOVERY_WALK_TIMEOUT } from "../../browser/tuning/shared.ts";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../../browser/page/navigation.ts";
import type { YttvLineupRow } from "./tuning.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { isPageWaitError } from "../../browser/page/pageWait.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { runInNewContext } from "node:vm";

// The page double, with the lineup its guide read answers swappable between reads. Its evaluations count the guide reads, which is what distinguishes a cache hit
// from a fresh read.
interface GuidePage extends FakePage {

  // Swaps the lineup the next guide read returns, standing in for a channel joining or leaving between two tunes.
  readonly setLineup: (rows: YttvLineupRow[]) => void;
}

/* makeGuidePage builds a page double answering the calls the provider makes - the grid wait, the evaluate that reads the lineup, and the navigation to a watch
 * URL - each at once. evaluateWithAbort only ever calls .evaluate() on the context it is handed, so a double whose evaluate answers the canned lineup is a
 * faithful stand-in for the whole read. It answers only when handed the exported reader itself and rejects any other page function, so a strategy that evaluates
 * an inline copy of the reader, or anything else, fails every row built on the double. A row that holds the guide wait, the read or the watch page's load open
 * hands in its own handler for it.
 */
function makeGuidePage(rows: YttvLineupRow[] = [], handlers: Pick<FakePageOptions, "onEvaluate" | "onGoto" | "onWaitForSelector"> = {}): GuidePage {

  let lineup = rows;

  const fake = makeFakePage({

    documentReadyState: "complete",
    onEvaluate: (call) => {

      if(call.args[0] !== readYttvLineup) {

        call.reject(new Error("The strategy evaluated a page function other than the exported lineup reader."));

        return;
      }

      call.resolve(lineup);
    },
    onGoto: (call) => { call.resolve(null); },
    onWaitForSelector: (call) => { call.resolve(null); },
    ...handlers
  });

  return {

    ...fake,
    setLineup: (next: YttvLineupRow[]): void => {

      lineup = next;
    }
  };
}

/**
 * Reads the running length of the empty-guide streak each empty tune warned with, from a mocked warning logger's calls.
 * @param calls - The calls the mock recorded.
 * @returns Each warning's streak length, in order.
 */
function emptyStreakOf(calls: readonly { readonly arguments: readonly unknown[] }[]): unknown[] {

  return calls.filter((call) => String(call.arguments[0]).includes("no channels were discovered")).map((call) => call.arguments[2]);
}

// makeYttvProfile narrows a neutral profile to what the strategy requires: the YouTube TV selection strategy and a non-null channel selector.
function makeYttvProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "youtubeGrid" }, channelSelector }) as ChannelSelectionProfile;
}

// namesOf projects a discovery result down to the names it reports, which is the shape every lineup assertion below compares against.
function namesOf(channels: Nullable<DiscoveredChannel[]>): string[] {

  return (channels ?? []).map((channel) => channel.name);
}

// A guide read carrying two plainly-named channels and one local affiliate in the "{Network} {Number}" shape that the prefix-plus-digit lookup tier matches.
const FULL_LINEUP: YttvLineupRow[] = [
  { name: "Alpha Channel", watchPath: "watch/alpha" },
  { name: "Beta Channel", watchPath: "watch/beta" },
  { name: "NBC 99", watchPath: "watch/nbc99" }
];

// The same guide read with one channel gone, standing in for a lineup that changed between two tunes.
const TRIMMED_LINEUP: YttvLineupRow[] = [
  { name: "Alpha Channel", watchPath: "watch/alpha" },
  { name: "NBC 99", watchPath: "watch/nbc99" }
];

// A later guide read over the same account: a channel the full lineup lacks joins it, and Beta Channel leaves.
const LATE_LINEUP: YttvLineupRow[] = [
  { name: "Alpha Channel", watchPath: "watch/alpha" },
  { name: "Gamma Channel", watchPath: "watch/gamma" },
  { name: "NBC 99", watchPath: "watch/nbc99" }
];

/**
 * Builds one item of a guide section's contents as the guide's data carries it. The row names its channel through its station icon's accessibility label and its
 * live stream through its own watch endpoint. Its current airing carries a video id of its own that names the program, "program-" and the row's id, so it differs
 * from the row's id on every row and a reader of the airing's id fails. A live row's airing opens the row's own endpoint, and a recording row's opens the guide's
 * join-live dialog instead, so a reader of the airing's endpoint misses the recording channel.
 * @param options - The row's station label and live id, each left out for a row that lacks it, and whether the channel has a recording in progress.
 * @returns The contents item.
 */
function guideItem({ label, liveId, recording = false }: { label?: string; liveId?: string; recording?: boolean }): Record<string, unknown> {

  const rowEndpoint = (liveId === undefined) ? { browseEndpoint: { browseId: "upsell" } } : { watchEndpoint: { videoId: liveId } };
  const airingEndpoint = recording ? { unpluggedPopupEndpoint: { popup: {} } } : rowEndpoint;

  return {

    epgRowRenderer: {

      airings: [{ epgAiringRenderer: { navigationEndpoint: airingEndpoint, videoId: "program-" + (liveId ?? "none") } }],
      navigationEndpoint: rowEndpoint,
      station: { epgStationRenderer: { icon: { accessibility: (label === undefined) ? {} : { accessibilityData: { label } } } } }
    }
  };
}

/**
 * Runs a body against a synthetic document holding one ytu-epg-section element per entry, each element's data set to its entry the way the guide's own section
 * elements carry their rows. An entry left undefined mounts an element with no data at all.
 * @param sections - Each section element's data, in document order.
 * @param body - What runs against the document.
 * @returns What the body returns.
 */
function withSections<T>(sections: readonly unknown[], body: () => T): T {

  return withDocument("<ytu-epg-section></ytu-epg-section>".repeat(sections.length), () => {

    for(const [ index, element ] of Array.from(document.querySelectorAll("ytu-epg-section")).entries()) {

      if(sections[index] !== undefined) {

        (element as unknown as { data: unknown }).data = sections[index];
      }
    }

    return body();
  });
}

afterEach(() => {

  // The channel cache and the empty-discovery counter are module state, so every test has to start from the cleared state a browser restart produces.
  yttvProvider.strategy.clearCache?.();
});

describe("readYttvLineup - the in-page lineup reader", () => {

  test("reads every row's station label and live watch path, section by section in guide order", () => {

    const sections = [
      { contents: [ guideItem({ label: "Harbor News", liveId: "harborLive" }), guideItem({ label: "Summit Sports", liveId: "summitLive" }) ] },
      { contents: [guideItem({ label: "Meadow Movies", liveId: "meadowLive" })] }
    ];

    assert.deepEqual(withSections(sections, readYttvLineup), [
      { name: "Harbor News", watchPath: "watch/harborLive" },
      { name: "Summit Sports", watchPath: "watch/summitLive" },
      { name: "Meadow Movies", watchPath: "watch/meadowLive" }
    ], "each row's own live id rather than its airing's program id, and the second section's rows after the first's");
  });

  test("reads a recording channel's live watch path from its row while its current airing opens the join-live dialog", () => {

    // A channel with a recording in progress shows a live link in place of its tile's watch link, and its current airing opens the guide's join-live dialog
    // rather than the stream. The row's own watch endpoint still names the live stream, which is what a tune navigates to.
    const sections = [{ contents: [guideItem({ label: "Lantern Kids", liveId: "lanternLive", recording: true })] }];

    assert.deepEqual(withSections(sections, readYttvLineup), [{ name: "Lantern Kids", watchPath: "watch/lanternLive" }],
      "the recording channel resolves to its live stream");
  });

  test("skips a row whose station carries no label or whose row carries no watch endpoint", () => {

    const contents = [
      guideItem({ liveId: "quietLive" }),
      guideItem({ label: "", liveId: "blankLive" }),
      guideItem({ label: "Orchard Premium" }),
      guideItem({ label: "Harbor News", liveId: "harborLive" })
    ];

    assert.deepEqual(withSections([{ contents }], readYttvLineup), [{ name: "Harbor News", watchPath: "watch/harborLive" }],
      "only the row carrying a name and a live id is read");
  });

  test("reads every row carrying a label and an endpoint, rows whose names are equal ignoring case included", () => {

    // The channel cache decides which row a name resolves to, so the reader hands it every row.
    const contents = [ guideItem({ label: "Harbor News", liveId: "harborLive" }), guideItem({ label: "HARBOR NEWS", liveId: "harborEast" }) ];

    assert.deepEqual(withSections([{ contents }], readYttvLineup), [ { name: "Harbor News", watchPath: "watch/harborLive" },
      { name: "HARBOR NEWS", watchPath: "watch/harborEast" } ], "every row is read");
  });

  test("answers empty for a page with no guide section, a section with no data, and data whose contents is not an array", () => {

    assert.deepEqual(withSections([], readYttvLineup), [], "a page with no ytu-epg-section reads empty");
    assert.deepEqual(withSections([undefined], readYttvLineup), [], "a section with no data reads empty");
    assert.deepEqual(withSections([{ contents: { rows: [] } }], readYttvLineup), [], "data whose contents is not an array reads empty");
  });

  test("runs from its own source with nothing in scope but the page's document and window", () => {

    /* The reader crosses page.evaluate as its source text, so a name it reaches outside its own body resolves in node through the module's scope and fails only
     * in the page. Running the source in a fresh context holding only the page's globals gives it the page's scope, so such a name throws here. The answer is
     * copied into this realm before it is compared, because the fresh context builds its arrays and objects on its own prototypes, which strict deep equality
     * compares.
     */
    const sections = [{ contents: [guideItem({ label: "Harbor News", liveId: "harborLive" })] }];
    const rows = withSections(sections, (): unknown => runInNewContext("(" + readYttvLineup.toString() + ")()", { document, window }));

    assert.deepEqual(structuredClone(rows), [{ name: "Harbor News", watchPath: "watch/harborLive" }], "the reader's source runs in the page's scope alone");
  });
});

describe("youtubeGrid tune flow", () => {

  test("reads the guide in one pass, resolves the target channel, and navigates to its watch URL", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage(FULL_LINEUP);

    const result = await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel")));

    assert.equal(result.success, true, "a channel present in the guide tunes successfully");
    assert.deepEqual(loadedUrlsOf(guide), ["https://tv.youtube.com/watch/alpha"], "the strategy navigates to the matched channel's full watch URL");
    assert.ok(guide.evaluations.length >= 1, "the lineup is read through the exported reader");
    assert.equal((guide.selectorWaits[0]?.args[1] as { timeout?: number }).timeout, 0, "after a row wait the shared guide wait bounds, its own timer off");
  });

  test("tunes the first of the rows whose names normalize alike, a straight apostrophe reaching a curly one", async (t) => {

    const settle = mockPagePauses(t);

    // The cache files each channel under its normalized name, the first row in guide order keeping it, so a later row normalizing alike never takes the name.
    const guide = makeGuidePage([ { name: "Kim\u2019s Corner", watchPath: "watch/kimLive" }, { name: "KIM'S CORNER", watchPath: "watch/kimEast" } ]);

    const result = await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Kim's Corner")));

    assert.equal(result.success, true, "the selector typed with a straight apostrophe tunes the guide's curly one");
    assert.deepEqual(loadedUrlsOf(guide), ["https://tv.youtube.com/watch/kimLive"], "and the first row's watch URL is the one tuned");
    assert.equal(await yttvProvider.strategy.resolveDirectUrl?.("KIM\u2019S CORNER", guide.page), "https://tv.youtube.com/watch/kimLive",
      "and a selector typed with a curly apostrophe resolves to it from the cache");
  });

  test("reports the empty-guide failure distinctly from a channel-name mismatch", async (t) => {

    const settle = mockPagePauses(t);

    // A degraded guide renders its grid container without any channel entries. That failure has to read differently from "your channel name is wrong", because
    // the two send the user to completely different places.
    const guide = makeGuidePage([]);

    const result = await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel")));

    assert.equal(result.success, false, "a guide that yields no channels fails the tune");
    assert.match(result.reason ?? "", /guide is empty/, "the reason names the empty guide rather than a missing channel");
    assert.deepEqual(loadedUrlsOf(guide), [], "nothing is navigated to when there is no channel to tune");
  });

  test("a watch page that never loads gives up at the navigation timeout, its answer keeping its prefix", async (t) => {

    // The watch page loads on the tune path, so its ceiling is the navigation timeout. A page that never loads and shows no progress gives up there, before
    // the stall window, and the answer carries the give-up after its own prefix and the give-up itself as its cause.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const guide = makeGuidePage(FULL_LINEUP, { onGoto: () => { /* The watch page never loads. */ } });
    const result = yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel"));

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

    assert.deepEqual(answer, { reason: "Failed to navigate to YouTube TV watch page: The wait for the page at https://tv.youtube.com/watch/alpha to load " +
      "reached its " + formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity.", success: false },
    "the load gave up at the navigation timeout, answered with its prefix and the give-up");
    assert.ok(isPageWaitError(cause) && (cause.kind === "ceiling"), "and the answer carries the load's give-up as its cause");
  });
});

describe("durable lineup export", () => {

  test("reports nothing while the cache is cold", () => {

    // The store must never be handed an empty lineup as though it were a statement about the provider, and a browser session that has read no guide has nothing
    // to state. Null is what the recorder reads as "this provider contributed nothing", which is distinct from "this provider has no channels".
    assert.equal(yttvProvider.exportDurableLineup?.(), null, "a cold cache exports nothing");
  });

  test("exports one row per channel with its watch URL, however many alias keys point at it", async (t) => {

    const settle = mockPagePauses(t);

    /* The tiered lookup files an entry under the caller's own spelling when a non-exact tier matches, so tuning to "NBC" leaves two keys pointing at the single
     * "NBC 99" entry object. Projecting the map's values without reducing them to distinct entries would persist that channel twice, and the duplicate would then
     * carry into the channel-form suggestion list and every later boot's fallback.
     */
    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("NBC")));

    assert.deepEqual(loadedUrlsOf(guide), ["https://tv.youtube.com/watch/nbc99"], "the affiliate resolved through a non-exact tier, which is what writes the alias");

    assert.deepEqual(yttvProvider.exportDurableLineup?.(), [

      { channelSelector: "Alpha Channel", name: "Alpha Channel", watchUrl: "https://tv.youtube.com/watch/alpha" },
      { channelSelector: "Beta Channel", name: "Beta Channel", watchUrl: "https://tv.youtube.com/watch/beta" },
      { channelSelector: "NBC", name: "NBC 99", watchUrl: "https://tv.youtube.com/watch/nbc99" }
    ], "each channel is exported once, keyed by the selector a channel record would carry and holding the watch URL that survives a browser session");
  });
});

describe("channel discovery", () => {

  test("populates the cache from the guide and returns the full lineup on the first call", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage(FULL_LINEUP);

    const { channels: discovered } = await settle(yttvProvider.discoverChannels(guide.page));

    assert.deepEqual(namesOf(discovered), [ "Alpha Channel", "Beta Channel", "NBC 99" ], "every guide row is discovered, sorted by name");
    assert.equal(discovered.find((channel) => channel.name === "NBC 99")?.affiliate, "NBC", "a local affiliate is tagged with the network it belongs to");
  });

  test("tags a channel the alternates table names as its network's affiliate, however the guide spaces the name", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage([ { name: "KQED", watchPath: "watch/kqed" }, { name: "NJ\u00A0PBS", watchPath: "watch/njpbs" } ]);

    const { channels: discovered } = await settle(yttvProvider.discoverChannels(guide.page));

    assert.deepEqual(discovered.map((channel) => channel.affiliate), [ "PBS", "PBS" ], "each row is tagged with the table's network");
  });

  test("reads the guide on every call with a complete lineup cached, and the new read replaces it", async (t) => {

    const settle = mockPagePauses(t);

    // A caller that wants the held lineup reads it from the cache, so discovery itself always reads the guide: a refresh or a precache walk is a request for a
    // fresh read, and a channel the provider dropped has to leave the cached lineup when that read lands.
    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.discoverChannels(guide.page));

    assert.ok(yttvProvider.getCachedChannels(), "precondition: the first read left a complete lineup cached");

    const firstReads = guide.evaluations.length;

    guide.setLineup(TRIMMED_LINEUP);

    const { channels: second } = await settle(yttvProvider.discoverChannels(guide.page));

    assert.ok(guide.evaluations.length > firstReads, "the second discovery call read the guide again");
    assert.deepEqual(namesOf(second), [ "Alpha Channel", "NBC 99" ], "and answered what that read found");
    assert.deepEqual(namesOf(yttvProvider.getCachedChannels()), [ "Alpha Channel", "NBC 99" ], "the read replaced the cached lineup");
  });

  test("an empty read leaves the cached lineup in place", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.discoverChannels(guide.page));

    guide.setLineup([]);

    const { channels: second } = await settle(yttvProvider.discoverChannels(guide.page));

    assert.deepEqual(second, [], "the empty read answers its own empty result");
    assert.deepEqual(namesOf(yttvProvider.getCachedChannels()), [ "Alpha Channel", "Beta Channel", "NBC 99" ], "and the lineup the cache held stands");
  });

  test("a read that finds channels ends the streak of empty guide loads, so the next empty tune counts from one", async (t) => {

    const settle = mockPagePauses(t);

    // Each empty tune warns with the streak's running length, which is what this row reads. The streak stays short of the recovery threshold throughout, so no
    // tune reaches the site-data recovery.
    const warn = t.mock.method(LOG, "warn", () => { /* The streak's warnings are read from the mock's calls. */ });
    const profile = makeYttvProfile("Alpha Channel");

    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));
    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));
    await settle(yttvProvider.discoverChannels(makeGuidePage(FULL_LINEUP).page));
    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));

    assert.deepEqual(emptyStreakOf(warn.mock.calls), [ 1, 2, 1 ], "the empty tune after the read counts from one");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async (t) => {

    const settle = mockPagePauses(t);

    // The page closes while the read is out, so the walk finishes that read and fills its draft before it returns: the only rule standing between the draft and
    // the live cache is the closed page. The read saw channels, so it still ends the streak the empty tune before it began.
    const warn = t.mock.method(LOG, "warn", () => { /* The streak's warnings are read from the mock's calls. */ });
    const profile = makeYttvProfile("Alpha Channel");

    await settle(yttvProvider.discoverChannels(makeGuidePage(FULL_LINEUP).page));
    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));

    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_LINEUP, { onEvaluate: (call, index) => { if(index === 0) { read.resolve(call); } else { call.resolve(LATE_LINEUP); } } });
    const walk = yttvProvider.discoverChannels(fake.page);
    const heldRead = await settle(read.promise);

    fake.setClosed(true);
    heldRead.resolve(LATE_LINEUP);

    assert.deepEqual(namesOf((await settle(walk)).channels), [ "Alpha Channel", "Gamma Channel", "NBC 99" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(namesOf(yttvProvider.getCachedChannels()), [ "Alpha Channel", "Beta Channel", "NBC 99" ], "and the held lineup stands");

    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));

    assert.deepEqual(emptyStreakOf(warn.mock.calls), [ 1, 1 ], "the empty tune after the stopped walk counts from one");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when its read lands after the close", async (t) => {

    const settle = mockPagePauses(t);

    // The page closes while the guide wait is out, so the read runs on a closed page and lands in the draft after the close. It saw channels, so it still ends
    // the streak the empty tune before it began.
    const warn = t.mock.method(LOG, "warn", () => { /* The streak's warnings are read from the mock's calls. */ });
    const profile = makeYttvProfile("Alpha Channel");

    await settle(yttvProvider.discoverChannels(makeGuidePage(FULL_LINEUP).page));
    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));

    const wait = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage(LATE_LINEUP, { onWaitForSelector: wait.resolve });
    const walk = yttvProvider.discoverChannels(fake.page);
    const heldWait = await settle(wait.promise);

    fake.setClosed(true);
    heldWait.resolve(null);

    assert.deepEqual(namesOf((await settle(walk)).channels), [ "Alpha Channel", "Gamma Channel", "NBC 99" ], "the walk answers the read it made after the close");
    assert.deepEqual(namesOf(yttvProvider.getCachedChannels()), [ "Alpha Channel", "Beta Channel", "NBC 99" ], "and the held lineup stands");

    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));

    assert.deepEqual(emptyStreakOf(warn.mock.calls), [ 1, 1 ], "the empty tune after the stopped walk counts from one");
  });
});

describe("the settling read", () => {

  test("a lineup that fills in after its first section is read once its count has held, and marks the whole lineup", async (t) => {

    const settle = mockPagePauses(t);
    const fake = makeGuidePage([], { onEvaluate: (call, index) => { call.resolve((index === 0) ? TRIMMED_LINEUP : FULL_LINEUP); } });
    const { channels, complete } = await settle(yttvProvider.discoverChannels(fake.page));

    assert.deepEqual(namesOf(channels), [ "Alpha Channel", "Beta Channel", "NBC 99" ], "the read is the lineup's last count");
    assert.equal(complete, true, "and it held, so it claims the whole lineup");
  });

  test("a lineup still changing under a stream answers at the video timeout, unmarked, so a cold cache answers null", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const rowsOf = (count: number): YttvLineupRow[] => Array.from({ length: count }, (_, row) => ({ name: "Channel " + String(row), watchPath: "watch/" + String(row) }));
    const fake = makeGuidePage([], { onEvaluate: (call, index) => { call.resolve(rowsOf(index + 1)); } });
    const { complete } = await settleOnMockTimers(runWithStreamContext({ streamId: "yttv-lapse" }, async () => yttvProvider.discoverChannels(fake.page)),
      { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "the wait gave up at the tune's window");
    assert.equal(complete, false, "the read claims nothing");
    assert.equal(yttvProvider.getCachedChannels(), null, "so a cold cache answers nothing");
  });
});

describe("a tune's settling read", () => {

  const rowsOf = (count: number): YttvLineupRow[] => Array.from({ length: count }, (_, row) => ({ name: "Channel " + String(row), watchPath: "watch/" + String(row) }));

  test("a lineup still changing under a stream leaves the held lineup standing", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The wait's line is read by the settling read's own rows. */ });

    const settle = async <T>(work: Promise<T>): Promise<T> => settleOnMockTimers(work, { maxSteps: 400, stepMs: 500, timers: t.mock.timers });

    await settle(yttvProvider.discoverChannels(makeGuidePage(rowsOf(2)).page));

    const fake = makeGuidePage([], { onEvaluate: (call, index) => { call.resolve(rowsOf(index + 3)); } });

    await settle(runWithStreamContext({ streamId: "yttv-tune-lapse" }, async () => yttvProvider.strategy.execute(fake.page, makeYttvProfile("Channel 0"))));

    assert.equal(yttvProvider.getCachedChannels()?.length, 2, "the tune's unsettled read replaces no complete lineup");
  });

  test("a recovery read still changing under a stream marks nothing, though the empty read before it settled", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The streak's and the wait's lines are read by their own rows. */ });
    t.mock.method(LOG, "info", () => { /* Not under test here. */ });

    const settle = async <T>(work: Promise<T>): Promise<T> => settleOnMockTimers(work, { maxSteps: 800, stepMs: 500, timers: t.mock.timers });
    const profile = makeYttvProfile("Channel 0");

    await settle(yttvProvider.discoverChannels(makeGuidePage(rowsOf(2)).page));
    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));
    await settle(yttvProvider.strategy.execute(makeGuidePage([]).page, profile));

    // The first read's five empty reads hold, so it settled, and the streak's third sends the tune to the recovery, whose read grows to the wait's lapse. A sibling page
    // of the guide's origin keeps the recovery to its reload.
    const fake = makeFakePage({ documentReadyState: "complete", onEvaluate: (call, index) => { call.resolve((index < 5) ? [] : rowsOf(index)); },
      onGoto: (call) => { call.resolve(null); }, onWaitForSelector: (call) => { call.resolve(null); }, pages: [{ url: (): string => "https://tv.youtube.com/live" }] });

    await settle(runWithStreamContext({ streamId: "yttv-recovery-lapse" }, async () => yttvProvider.strategy.execute(fake.page, profile)));

    assert.equal(yttvProvider.getCachedChannels()?.length, 2, "the recovery's unsettled read replaces no complete lineup");
  });
});

describe("channel cache lifecycle", () => {

  test("drops a channel that has left the lineup on the next guide read", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel")));

    assert.deepEqual(namesOf(yttvProvider.getCachedChannels()), [ "Alpha Channel", "Beta Channel", "NBC 99" ],
      "the first guide read caches every channel it saw");

    guide.setLineup(TRIMMED_LINEUP);

    await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel")));

    assert.deepEqual(namesOf(yttvProvider.getCachedChannels()), [ "Alpha Channel", "NBC 99" ],
      "a channel absent from the latest guide read is absent from the discovery output that read produced");
  });

  test("still resolves an affiliate through its network name after a repopulation evicts the alias key", async (t) => {

    const settle = mockPagePauses(t);

    // The tiered lookup writes an alias key so the second resolve is a plain map hit. A repopulation discards that alias along with everything else, so the
    // guarantee callers actually depend on is that the tiers re-derive it - not that the alias survives.
    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel")));

    const before = await yttvProvider.strategy.resolveDirectUrl?.("NBC", guide.page);

    assert.equal(before, "https://tv.youtube.com/watch/nbc99", "the prefix-plus-digit tier resolves a network name to its local affiliate");

    guide.setLineup(TRIMMED_LINEUP);

    await settle(yttvProvider.strategy.execute(guide.page, makeYttvProfile("Alpha Channel")));

    const after = await yttvProvider.strategy.resolveDirectUrl?.("NBC", guide.page);

    assert.equal(after, "https://tv.youtube.com/watch/nbc99", "the eviction is invisible to callers because the lookup re-derives the alias on the next resolve");
  });

  test("collapses an alias key onto the entry it points at so discovery reports one row per channel", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.discoverChannels(guide.page));
    await yttvProvider.strategy.resolveDirectUrl?.("NBC", guide.page);

    const discovered = yttvProvider.getCachedChannels() ?? [];

    assert.equal(discovered.filter((channel) => channel.name === "NBC 99").length, 1, "the alias key the lookup wrote does not add a second row for one channel");
    assert.equal(discovered.length, 3, "the reported lineup is exactly the channels the guide carried");
  });

  test("reports nothing cached once the browser-restart sweep clears the cache", async (t) => {

    const settle = mockPagePauses(t);

    const guide = makeGuidePage(FULL_LINEUP);

    await settle(yttvProvider.discoverChannels(guide.page));

    assert.ok(yttvProvider.getCachedChannels(), "the discovery call leaves a populated cache behind");

    yttvProvider.strategy.clearCache?.();

    assert.equal(yttvProvider.getCachedChannels(), null, "a cleared cache reports that no enumeration has happened rather than an empty lineup");
  });
});

describe("YouTube TV's guide waits", () => {

  test("a walk whose guide is still loading holds its row wait past the video timeout, to the walk's budget", async () => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    const { clock, settle } = rowClock();
    const fake = makeFakePage({ clock, documentReadyState: "interactive" });
    const startedAt = clock.monotonic();
    const { channels } = await settle(yttvProvider.discoverChannels(fake.page, { clock }));

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(clock.monotonic() - startedAt, DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its wait, past the video timeout");
  });
});
