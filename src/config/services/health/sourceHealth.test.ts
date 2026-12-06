/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sourceHealth.test.ts: Unit tests for the source verbs in sourceHealth.ts: a source's results and the channel's tune read from them, its delivery, its band
 * and its lapse, and its delivered-size records. Tests focus on the read/write contract of the public API - including the delivered-size records' own lifetime rule.
 */

import { BAND_WINDOW_MS, HEALTH_TTL } from "./healthRecords.ts";
import { CHANNEL, OTHER_BINDING, SOURCE, tuneOf, tuneOn } from "./sourceHealth.helpers.ts";
import { CURRENT_SCHEMA_VERSION, FLUSH_DELAY_MS, persistedSource, useHealthStoreOnClock } from "./healthFile.helpers.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { flushHealthStateNow, loadHealthState } from "./healthFile.ts";
import { getHealthSnapshot, subscribeToHealth } from "./health.ts";
import { getLearnedSize, listDeliveredSizeSources, markSourceFailed, markSourcePlayed, raiseDeliveredSize, readSourceBand, readSourceDelivery, recordDeliveredFrameRate,
  recordDeliveredSize, recordSourceDelivery } from "./sourceHealth.ts";
import { getSignInState, markSignInNeedsLogin } from "./signInHealth.ts";
import { readFile, writeFile } from "node:fs/promises";
import { signInOf, site } from "./signInHealth.helpers.ts";
import { CONFIG } from "../../settings/configuration.ts";
import type { HealthEvent } from "./healthFile.ts";
import { PREDEFINED_CHANNELS } from "../../channels/catalog.ts";
import type { SourceBand } from "./health.shared.ts";
import type { SourceOutcome } from "./healthRecords.ts";
import type { SourceRead } from "./sourceHealth.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { buildServiceGroups } from "../services.ts";
import { getDefinedSourceKeys } from "../../channels/userChannels.ts";
import { getHealthFilePath } from "../../paths.ts";
import { isPredefinedChannelDisabled } from "../../channels/pageState.ts";
import { tuningOf } from "../../channels/channelIdentity.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

describe("markSourcePlayed", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("records a played result for the source, which the channel's tune reads as a success naming it", () => {

    markSourcePlayed("nbc", tuneOn("peacocktv.com", "nbc-peacock"), site("peacocktv.com"));

    assert.deepEqual(tuneOf(tuneOn("nbc.com", "nbc"), tuneOn("peacocktv.com", "nbc-peacock")), { source: "nbc-peacock", status: "success",
      timestamp: BASE_TIME_MS }, "the channel's tune names the source it played on");
  });

  test("marks the sign-in subject it names verified, a site's or a sign-in record's", () => {

    markSourcePlayed("nbc", tuneOn("nbc.com"), site("nbc.com"));
    markSourcePlayed("abc", tuneOn("abc.test", "abc-record"), signInOf("stub-record"));

    assert.deepEqual(getSignInState(site("nbc.com")), { status: "verified", timestamp: BASE_TIME_MS }, "the site's state reads verified");
    assert.deepEqual(getSignInState(signInOf("stub-record")), { status: "verified", timestamp: BASE_TIME_MS }, "and so does the record's");
    assert.equal(getSignInState(site("abc.test")), null, "while the site of the record's source holds none");
  });

  test("marks no sign-in subject when it names none", () => {

    // Boundary: Sling Freestream channels succeed without proving subscription auth.
    markSourcePlayed("freestream-channel", tuneOn("sling-freestream.com"), null);

    assert.equal(getSignInState(site("sling-freestream.com")), null, "the play leaves its domain's site unverified");
    assert.equal(tuneOf(tuneOn("sling-freestream.com"))?.status, "success", "while the play stands as the source's result");
  });

  test("emits one event naming the channel, the source and the sign-in subject the play verified", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSourcePlayed("abc", tuneOn("abc.com"), site("abc.com"));

      assert.deepEqual(captured, [{ channelKey: "abc", source: SOURCE, status: "success", subject: site("abc.com"), timestamp: BASE_TIME_MS }]);
    } finally {

      unsubscribe();
    }
  });

  test("emits exactly one event per call on both the verifying and the plain paths, its subject set only when the play verified one", () => {

    /* Event-contract assertion for the verified write chokepoint: the verifying branch routes through setSignInVerified, which emits the event on the caller's
     * behalf naming the subject it verified, while the plain branch emits directly and names no subject, since it moved no sign-in state. If the chokepoint
     * refactor ever double-emitted the verifying count below would read 2; if the chokepoint dropped the source or a plain play named a subject the payload
     * assertions would catch it.
     */
    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSourcePlayed("event-count-markauth", tuneOn("event-count.com", "event-count-markauth"), site("event-count.com"));

      assert.equal(captured.length, 1, "the verifying path emits exactly one event");
      assert.deepEqual(captured[0], { channelKey: "event-count-markauth", source: "event-count-markauth", status: "success", subject: site("event-count.com"),
        timestamp: BASE_TIME_MS });

      markSourcePlayed("event-count-plain", tuneOn("event-count.com", "event-count-plain"), null);

      assert.equal(captured.length, 2, "the plain path emits exactly one additional event");
      assert.deepEqual(captured[1], { channelKey: "event-count-plain", source: "event-count-plain", status: "success", subject: null, timestamp: BASE_TIME_MS });
    } finally {

      unsubscribe();
    }
  });

  test("overwrites a needs-sign-in entry to verified (success evidence clears the flag)", () => {

    /* Tri-state transition assertion: needsLogin -> verified through markSourcePlayed's verifying path. The scenario enters setSignInVerified with an existing
     * needsLogin entry in the map; the state map's set there is the mutation under test - if it stopped overwriting (e.g., a guard that skipped existing entries),
     * the read below would still see needsLogin.
     */
    markSignInNeedsLogin(site("overwrite-flag.com"));

    assert.equal(getSignInState(site("overwrite-flag.com"))?.status, "needsLogin", "precondition: flag set");

    markSourcePlayed("overwrite-flag-channel", tuneOn("overwrite-flag.com"), site("overwrite-flag.com"));

    assert.deepEqual(getSignInState(site("overwrite-flag.com")), { status: "verified", timestamp: BASE_TIME_MS }, "success evidence overwrites to verified");
  });
});

describe("markSourceFailed", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("records a failed result, which the channel's tune reads as a failure naming the source, without affecting sign-in state", () => {

    markSourceFailed("cbs", tuneOn("cbs.com"), "failed");

    assert.deepEqual(tuneOf(tuneOn("cbs.com")), { source: SOURCE, status: "failed", timestamp: BASE_TIME_MS }, "the tune failed on the source it tried");
    assert.equal(getSignInState(site("cbs.com")), null, "failure does not mark the source's site as signed in");
  });

  test("leaves an existing needs-sign-in entry untouched (failures never mutate sign-in state)", () => {

    /* Behavior-contract assertion: markSourceFailed must not touch sign-in state in either direction. The scenario seeds a needsLogin entry so a regression that
     * made failures delete or overwrite sign-in states (the mutation would live in markSourceFailed's body) is observable - the entry must read back unchanged.
     */
    markSignInNeedsLogin(site("failure-preserves.com"));
    markSourceFailed("failure-preserves-channel", tuneOn("failure-preserves.com"), "failed");

    assert.deepEqual(getSignInState(site("failure-preserves.com")), { status: "needsLogin", timestamp: BASE_TIME_MS }, "needsLogin entry survives a source's failure");
  });

  test("emits one event per result naming the channel and the source and no sign-in subject, whatever the failure's outcome", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      for(const outcome of [ "ended", "excused", "failed" ] as const) {

        markSourceFailed("fox", tuneOn("fox.com"), outcome);
      }

      assert.deepEqual(captured, Array.from({ length: 3 }, () => ({ channelKey: "fox", source: SOURCE, status: "failed", subject: null, timestamp: BASE_TIME_MS })),
        "each result is one event, which moves no sign-in state");
    } finally {

      unsubscribe();
    }
  });
});

describe("readChannelTune", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("answers null when no source holds a result", () => {

    assert.equal(tuneOf(tuneOn("never.com", "never-marked")), null);
  });

  test("answers the newest played, failed or excused result among the sources, reading excused as a failed tune and passing over an ended one", () => {

    const hulu = tuneOn("hulu.com", "abc-hulu");
    const yttv = tuneOn("tv.youtube.com", "abc-yttv");

    markSourcePlayed("abc", hulu, null);
    clock.advance(1000);
    markSourceFailed("abc", yttv, "excused");

    assert.deepEqual(tuneOf(hulu, yttv), { source: "abc-yttv", status: "failed", timestamp: BASE_TIME_MS + 1000 },
      "the newest result, an excused one, reads as a tune that failed on the source it tried");

    clock.advance(1000);
    markSourceFailed("abc", hulu, "ended");

    assert.deepEqual(tuneOf(hulu, yttv), { source: "abc-yttv", status: "failed", timestamp: BASE_TIME_MS + 1000 },
      "an ended result ends a play mid-stream rather than a tune, so the read passes over it");

    clock.advance(1000);
    markSourceFailed("abc", hulu, "failed");

    assert.deepEqual(tuneOf(hulu, yttv), { source: "abc-hulu", status: "failed", timestamp: BASE_TIME_MS + 3000 }, "and a failed result is a tune's");
  });

  test("of results written at one instant, as a time limit's cut writes each attempt it cut, the one written last is the newest", () => {

    const first = tuneOn("first-cut.com", "cut-first");
    const last = tuneOn("last-cut.com", "cut-last");

    markSourceFailed("cut", first, "excused");
    markSourceFailed("cut", last, "excused");

    assert.equal(tuneOf(first, last)?.source, "cut-last", "the attempt cut last is the source last tuned");
    assert.equal(tuneOf(last, first)?.source, "cut-last", "whichever order the channel lists its sources in");
  });

  test("a result past the 7-day TTL reads as none before any prune has shed it", () => {

    markSourcePlayed("ttl-test", tuneOn("ttl.com"), null);

    // Advance time by 8 days; the result should now be considered expired, though no write or snapshot has pruned it.
    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(tuneOf(tuneOn("ttl.com")), null);
  });

  test("a read under another domain or another binding reads none and deletes the source's entry, so its return finds nothing", () => {

    const stored = tuneOn("old.com", "moved-source");

    markSourcePlayed("moved", stored, null);

    assert.equal(tuneOf({ ...stored, domain: "new.com" }), null, "a read under another domain reads none");
    assert.equal(tuneOf(stored), null, "and deleted the entry");

    markSourcePlayed("moved", stored, null);

    assert.equal(tuneOf({ ...stored, channel: OTHER_BINDING }), null, "a read under another binding reads none");
    assert.equal(tuneOf(stored), null, "and deleted the entry too");
  });
});

describe("a source's results", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a result under another domain or another binding replaces the source's entry rather than joining its results", async () => {

    const stored = tuneOn("old.com", "rebound");

    markSourceFailed("rebound-channel", stored, "failed");
    markSourceFailed("rebound-channel", { ...stored, domain: "new.com" }, "failed");

    assert.deepEqual(await persistedSource("rebound"), { binding: tuningOf(CHANNEL), domain: "new.com", results: [{ at: BASE_TIME_MS, outcome: "failed" }] },
      "a result on a new domain starts the entry afresh");

    markSourcePlayed("rebound-channel", { ...stored, channel: OTHER_BINDING, domain: "new.com" }, null);

    assert.deepEqual(await persistedSource("rebound"), { binding: tuningOf(OTHER_BINDING), domain: "new.com",
      results: [{ at: BASE_TIME_MS, outcome: "played" }] }, "and so does a result under a new binding");
  });

  test("a source keeps its newest results, a sixth dropping the oldest", async () => {

    for(const at of [ 0, 1000, 2000, 3000, 4000, 5000 ]) {

      clock.advance((BASE_TIME_MS + at) - clock.now());
      markSourceFailed("capped", tuneOn("capped.com", "capped"), "failed");
    }

    const entry = await persistedSource("capped") as { results: { at: number }[] };

    assert.deepEqual(entry.results.map(({ at }) => at - BASE_TIME_MS), [ 1000, 2000, 3000, 4000, 5000 ], "the oldest result dropped");
  });

  test("an excused result replaces the entry's earlier excused one and leaves every counted result standing", async () => {

    const tune = tuneOn("excused.com", "excused-source");

    markSourceFailed("excused", tune, "failed");
    clock.advance(1000);
    markSourceFailed("excused", tune, "excused");
    clock.advance(1000);
    markSourcePlayed("excused", tune, null);
    clock.advance(1000);
    markSourceFailed("excused", tune, "excused");

    const entry = await persistedSource("excused-source") as { results: unknown[] };

    assert.deepEqual(entry.results, [ { at: BASE_TIME_MS, outcome: "failed" }, { at: BASE_TIME_MS + 2000, outcome: "played" },
      { at: BASE_TIME_MS + 3000, outcome: "excused" } ], "the newer excused result took the earlier one's place");
  });

  test("a result past the TTL drops at the write's prune and at a snapshot, and a source left with none drops whole", async () => {

    const tune = tuneOn("aging.com", "aging");
    const fourDays = 4 * 24 * 60 * 60 * 1000;

    markSourceFailed("aging", tune, "failed");
    clock.advance(fourDays);
    markSourcePlayed("aging", tune, null);
    clock.advance(fourDays);

    assert.deepEqual(await persistedSource("aging"), { binding: tuningOf(CHANNEL), domain: "aging.com", results: [{ at: BASE_TIME_MS + fourDays, outcome: "played" }] },
      "the write's prune shed the result past the TTL and kept the one inside it");

    markSourceFailed("aging", tuneOn("aging.com", "aging-other"), "failed");
    clock.advance(fourDays);

    assert.equal(getHealthSnapshot().sources["aging"], undefined, "the snapshot's prune dropped the source whose every result aged out");
    assert.ok(getHealthSnapshot().sources["aging-other"], "and kept the source whose result is inside the TTL");
  });

  test("a load drops each result past the TTL and each malformed one, a source left with none, and every source the defined keys lack", async () => {

    const aged = BASE_TIME_MS - (8 * 24 * 60 * 60 * 1000);

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {},
      sites: {},
      sources: {

        kept: { binding: "kept-binding", domain: "kept.com", results: [ { at: aged, outcome: "failed" }, { at: BASE_TIME_MS, outcome: "played" } ] },
        malformed: { domain: 5, results: [{ at: BASE_TIME_MS, outcome: "played" }] },
        mixed: { domain: "mixed.com", results: [ { at: "late", outcome: "played" }, { at: BASE_TIME_MS, outcome: "unknown" }, { at: BASE_TIME_MS, outcome: "ended" } ] },
        stale: { domain: "stale.com", results: [{ at: aged, outcome: "played" }] },
        undefined: { domain: "undefined.com", results: [{ at: BASE_TIME_MS, outcome: "played" }] }
      }
    }), "utf8");
    await loadHealthState(new Set([ "kept", "malformed", "mixed", "stale" ]), clock);

    assert.deepEqual(getHealthSnapshot().sources, {

      kept: { at: BASE_TIME_MS, outcome: "played" },
      mixed: { at: BASE_TIME_MS, outcome: "ended" }
    }, "only the well-formed results inside the TTL of the defined sources stand");
    assert.deepEqual(await persistedSource("kept"), { binding: "kept-binding", domain: "kept.com", results: [{ at: BASE_TIME_MS, outcome: "played" }] },
      "in exactly the shape the store writes");
  });
});

describe("delivered-size records", () => {

  // The sizes the rows record, named for the height each carries. Their pixel areas order them as their heights do.
  const SIZE_1080 = { height: 1080, width: 1920 };
  const SIZE_720 = { height: 720, width: 1280 };
  const SIZE_540 = { height: 540, width: 960 };
  const SIZE_480 = { height: 480, width: 854 };

  // A week and a day, past the results' TTL.
  const PAST_TTL_MS = 8 * 24 * 60 * 60 * 1000;

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  /**
   * Reads the delivered-size entry health.json holds for a channel, as the file stands, with no flush of its own.
   * @param channelKey - The channel whose written entry to read.
   * @returns The written entry, or undefined when the file holds none for the channel.
   */
  async function writtenEntry(channelKey: string): Promise<unknown> {

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { deliveredSizes?: Record<string, unknown> };

    return written.deliveredSizes?.[channelKey];
  }

  /**
   * Lands every record made so far with an immediate flush and returns the delivered-size entry health.json holds for a channel.
   * @param channelKey - The channel whose persisted entry to read.
   * @returns The persisted entry, or undefined when the file holds none for the channel.
   */
  async function persistedEntry(channelKey: string): Promise<unknown> {

    await flushHealthStateNow();

    return writtenEntry(channelKey);
  }

  /**
   * Writes a current-version health.json carrying the given delivered-size map and nothing else, for the load rows to read.
   * @param deliveredSizes - The map to write, as a hand-edited file might hold it.
   */
  async function writeDeliveredSizes(deliveredSizes: Record<string, unknown>): Promise<void> {

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes, schemaVersion: CURRENT_SCHEMA_VERSION, signIns: {}, sites: {}, sources: {} }), "utf8");
  }

  test("each source keeps its own records, so a fallback's record and read leave another source's standing", () => {

    // A channel's own entry on one service and the variant a fallback played on another file under their own keys and domains, so recording the variant's
    // size, and reading it, neither replaces nor deletes the own entry's.
    recordDeliveredSize("abc", "abc.com", SIZE_720);
    recordDeliveredSize("abc-hulu", "hulu.com", SIZE_540);

    assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), SIZE_540, "the fallback's size is learned under its own key and domain");
    assert.deepEqual(getLearnedSize("abc", "abc.com"), SIZE_720, "and the own entry's record stands");
  });

  test("records survive a flush and a reload in order, and the fourth record drops the oldest", async () => {

    // The round trip runs through the write chokepoint's assignment and the parser's default, so a map any step of it omits reads back empty here.
    recordDeliveredSize("history", "history.com", SIZE_1080);
    recordDeliveredSize("history", "history.com", SIZE_720);
    recordDeliveredSize("history", "history.com", SIZE_540);

    assert.deepEqual(await persistedEntry("history"), { domain: "history.com", sizes: [ SIZE_1080, SIZE_720, SIZE_540 ] }, "the records persist, oldest first");

    await loadHealthState(null, clock);

    assert.deepEqual(getLearnedSize("history", "history.com"), SIZE_1080, "the reload reads the persisted records back");

    recordDeliveredSize("history", "history.com", SIZE_480);

    assert.deepEqual(await persistedEntry("history"), { domain: "history.com", sizes: [ SIZE_720, SIZE_540, SIZE_480 ] }, "the fourth record drops the oldest");
    assert.deepEqual(getLearnedSize("history", "history.com"), SIZE_720, "and the learned size leaves out the dropped record");
  });

  test("a record arms the debounced flush, and the flush that follows writes nothing because the debounced write carried the record", async () => {

    // The file is read before the record so a write an earlier step left behind cannot stand in for the one this record arms.
    assert.equal(await persistedEntry("armed"), undefined, "precondition: health.json holds no entry for the channel");
    assert.equal(clock.pending, 0, "precondition: the immediate flush left nothing armed");

    recordDeliveredSize("armed", "armed.com", SIZE_720);

    assert.equal(clock.pending, 1, "the record armed the flush");

    clock.advance(FLUSH_DELAY_MS);

    assert.equal(clock.pending, 0, "the armed flush fired rather than lingering");

    /* The flush awaits the write the fired debounce made and finds no change newer than it, so it writes nothing, and the record reaches the file only through
     * the debounced write. A debounce that wrote nothing would leave the record unpersisted, and the flush would then write it and answer true.
     */
    assert.equal(await flushHealthStateNow(), false, "the flush wrote nothing, because the debounced write had carried the record");
    assert.deepEqual(await writtenEntry("armed"), { domain: "armed.com", sizes: [SIZE_720] }, "the debounced write carries the record");
  });

  test("a flush before the debounce fires writes the record itself and leaves nothing armed", async () => {

    // The first flush writes the state the load derived, so the record below is the only change the second flush can find.
    assert.equal(await flushHealthStateNow(), true, "precondition: the first flush writes the state the load derived");

    recordDeliveredSize("early", "early.com", SIZE_720);

    assert.equal(clock.pending, 1, "the record armed the debounce, which has not fired");
    assert.equal(await flushHealthStateNow(), true, "the flush wrote the record the debounce had not yet written");
    assert.equal(clock.pending, 0, "the flush retired the armed debounce");
    assert.deepEqual(await writtenEntry("early"), { domain: "early.com", sizes: [SIZE_720] }, "the flush carried the record to health.json");
  });

  test("the learned size is the largest record by pixel area, neither the newest, the widest nor the tallest", () => {

    // The widest record and the tallest each lose to the one covering the most pixels, and that one is neither the first nor the last recorded.
    const widest = { height: 500, width: 2000 };
    const largest = { height: 1000, width: 1200 };
    const tallest = { height: 1500, width: 600 };

    recordDeliveredSize("area", "area.com", widest);
    recordDeliveredSize("area", "area.com", largest);
    recordDeliveredSize("area", "area.com", tallest);

    assert.deepEqual(getLearnedSize("area", "area.com"), largest);
  });

  test("a raise lifts the newest record in place and never lowers it", async () => {

    recordDeliveredSize("raise", "raise.com", SIZE_480);
    recordDeliveredSize("raise", "raise.com", SIZE_720);
    raiseDeliveredSize("raise", "raise.com", SIZE_540);

    assert.deepEqual(await persistedEntry("raise"), { domain: "raise.com", sizes: [ SIZE_480, SIZE_720 ] }, "a smaller size leaves the newest record as it was");

    raiseDeliveredSize("raise", "raise.com", SIZE_1080);

    assert.deepEqual(await persistedEntry("raise"), { domain: "raise.com", sizes: [ SIZE_480, SIZE_1080 ] }, "a larger size replaces the newest record in place");
  });

  test("a raise compares against the newest record, not the largest", async () => {

    // The raise is smaller than the older record and larger than the newest, so a comparison against the largest would refuse it.
    recordDeliveredSize("newest", "newest.com", SIZE_1080);
    recordDeliveredSize("newest", "newest.com", SIZE_480);
    raiseDeliveredSize("newest", "newest.com", SIZE_720);

    assert.deepEqual(await persistedEntry("newest"), { domain: "newest.com", sizes: [ SIZE_1080, SIZE_720 ] });
  });

  test("a raise compares pixel area, not width", async () => {

    // The raise is narrower than the record but covers more pixels, 1555200 against 1536000, so a width comparison would refuse it.
    const wide = { height: 800, width: 1920 };
    const tall = { height: 1080, width: 1440 };

    recordDeliveredSize("area-raise", "area-raise.com", wide);
    raiseDeliveredSize("area-raise", "area-raise.com", tall);

    assert.deepEqual(await persistedEntry("area-raise"), { domain: "area-raise.com", sizes: [tall] });
  });

  test("a raise compares pixel area, not height", async () => {

    // The raise is shorter than the record but covers more pixels, 2048000 against 1555200, so a height comparison would refuse it.
    const tall = { height: 1080, width: 1440 };
    const wide = { height: 800, width: 2560 };

    recordDeliveredSize("height-raise", "height-raise.com", tall);
    raiseDeliveredSize("height-raise", "height-raise.com", wide);

    assert.deepEqual(await persistedEntry("height-raise"), { domain: "height-raise.com", sizes: [wide] });
  });

  test("a raise arms the flush only when it changes a record", async () => {

    // A raise that changes nothing re-arming the debounce would hold back the write the marks around it armed, so only a raise that lifts a record arms one.
    recordDeliveredSize("arm", "arm.com", SIZE_720);
    await flushHealthStateNow();

    assert.equal(clock.pending, 0, "precondition: the immediate flush retired the record's arm");

    raiseDeliveredSize("arm", "arm.com", SIZE_720);
    raiseDeliveredSize("arm", "arm.com", SIZE_540);

    assert.equal(clock.pending, 0, "a raise at a size the record already covers arms nothing");

    raiseDeliveredSize("arm", "arm.com", SIZE_1080);

    assert.equal(clock.pending, 1, "a raise that lifts the record arms the flush");
  });

  test("a raise on an open record refuses a size the next load would drop, leaving the record and the debounce as they were", async () => {

    // The fractional size covers more pixels than the record, so the size check is the only test that refuses it.
    recordDeliveredSize("refused-raise", "refused-raise.com", SIZE_480);
    await flushHealthStateNow();

    assert.equal(clock.pending, 0, "precondition: the immediate flush retired the record's arm");

    raiseDeliveredSize("refused-raise", "refused-raise.com", { height: 720.5, width: 1280 });

    assert.equal(clock.pending, 0, "the refused raise arms nothing");
    assert.deepEqual(await persistedEntry("refused-raise"), { domain: "refused-raise.com", sizes: [SIZE_480] }, "the record is as it was");
  });

  test("a raise with no record on its domain opens one, replacing records learned on another domain", async () => {

    raiseDeliveredSize("fresh", "fresh.com", SIZE_540);

    assert.deepEqual(getLearnedSize("fresh", "fresh.com"), SIZE_540, "a raise with no entry records the size");

    recordDeliveredSize("moved", "before.com", SIZE_1080);
    recordDeliveredSize("moved", "before.com", SIZE_720);
    raiseDeliveredSize("moved", "after.com", SIZE_480);

    assert.deepEqual(await persistedEntry("moved"), { domain: "after.com", sizes: [SIZE_480] }, "a raise on a new domain opens a fresh entry");
  });

  test("a record on another domain replaces the entry rather than appending to it", async () => {

    recordDeliveredSize("switch", "before.com", SIZE_1080);
    recordDeliveredSize("switch", "after.com", SIZE_480);

    assert.deepEqual(await persistedEntry("switch"), { domain: "after.com", sizes: [SIZE_480] });
  });

  test("a record reports the source's learned size on the domain when it moves it, and null when the learned size stands or the size is refused", async () => {

    /* The second size is smaller than the first, so the newest record moves to it while the learned size stays at the first, and a report read against the newest
     * record would answer it as a change. Its repeat stands below the learned size too, and each is recorded all the same, because every healthy stream adds to
     * the history. The fourth record fills the history past its bound and drops the first, the record that held the learned size, so the learned size falls to
     * the largest record left although the size repeats the newest record.
     */
    const smaller = { height: 576, width: 1024 };

    assert.deepEqual(recordDeliveredSize("learned", "learned.com", SIZE_720), SIZE_720, "the first record on the domain moves the learned size to it");
    assert.equal(recordDeliveredSize("learned", "learned.com", smaller), null, "a smaller size leaves the learned size where it stood");
    assert.equal(recordDeliveredSize("learned", "learned.com", smaller), null, "and so does its repeat");
    assert.deepEqual(await persistedEntry("learned"), { domain: "learned.com", sizes: [ SIZE_720, smaller, smaller ] }, "and each is recorded all the same");
    assert.deepEqual(recordDeliveredSize("learned", "learned.com", smaller), smaller, "the record that drops the largest moves the learned size to the largest left");
    assert.deepEqual(recordDeliveredSize("learned", "moved.com", SIZE_480), SIZE_480, "on another domain the first record moves it, whatever stood on learned.com");
    assert.equal(recordDeliveredSize("learned", "moved.com", { height: 0, width: 1280 }), null, "and a size the store refuses moves nothing");
  });

  test("a record reports a learned size that moved in width alone or in height alone", () => {

    // Each record covers more pixels than the one before it and differs from it in one dimension alone, so a report that reads only the width or only the height
    // misses one of them.
    const wider = { height: 720, width: 1440 };
    const taller = { height: 800, width: 1440 };

    recordDeliveredSize("dimension", "dimension.com", SIZE_720);

    assert.deepEqual(recordDeliveredSize("dimension", "dimension.com", wider), wider, "a learned size that moved in width alone is reported");
    assert.deepEqual(recordDeliveredSize("dimension", "dimension.com", taller), taller, "and so is one that moved in height alone");
  });

  test("a raise reports the learned size it lifts the newest record past, null when the learned size stands, and the record's report when it opens one", () => {

    const largest = { height: 1440, width: 2560 };

    assert.deepEqual(raiseDeliveredSize("raise-report", "raise-report.com", SIZE_540), SIZE_540, "a raise with no record opens one and reports what it reports");

    recordDeliveredSize("raise-report", "raise-report.com", SIZE_1080);
    recordDeliveredSize("raise-report", "raise-report.com", SIZE_480);

    assert.equal(raiseDeliveredSize("raise-report", "raise-report.com", SIZE_480), null, "a raise at the newest record's size changes nothing");
    assert.equal(raiseDeliveredSize("raise-report", "raise-report.com", SIZE_720), null, "a raise that stays below an older record leaves the learned size standing");
    assert.deepEqual(getLearnedSize("raise-report", "raise-report.com"), SIZE_1080, "the older record still holds the learned size");
    assert.deepEqual(raiseDeliveredSize("raise-report", "raise-report.com", largest), largest, "a raise past the learned size moves it");
    assert.equal(raiseDeliveredSize("raise-report", "raise-report.com", { height: 2160.5, width: 3840 }), null, "and a size the store refuses moves nothing");
  });

  test("a read with no entry answers null, and a read on another domain deletes the entry", async () => {

    assert.equal(getLearnedSize("absent", "absent.com"), null, "no entry answers null");

    recordDeliveredSize("stale", "before.com", SIZE_1080);

    assert.equal(getLearnedSize("stale", "after.com"), null, "a read on another domain answers null");
    assert.equal(getLearnedSize("stale", "before.com"), null, "and deleted the entry, so a read on the original domain answers null too");
    assert.equal(await persistedEntry("stale"), undefined, "the deletion reaches disk with the next write");
  });

  test("the list names every source holding records, and a record, a raise, a domain change and a read on another domain move it", () => {

    assert.deepEqual(listDeliveredSizeSources(), [], "a fresh store lists no source");

    recordDeliveredSize("first", "first.com", SIZE_720);
    raiseDeliveredSize("second", "second.com", SIZE_1080);
    recordDeliveredSize("first", "first.com", SIZE_1080);

    assert.deepEqual(listDeliveredSizeSources(), [ "first", "second" ], "a record and a raise each list their source once, however many records it holds");

    recordDeliveredSize("second", "moved.com", SIZE_480);

    assert.deepEqual(listDeliveredSizeSources(), [ "first", "second" ], "a record on another domain keeps the source listed under its new records");
    assert.equal(getLearnedSize("first", "other.com"), null, "precondition: a read on another domain answers null");
    assert.deepEqual(listDeliveredSizeSources(), ["second"], "and drops the source whose records it deleted");

    recordDeliveredSize("refused", "refused.com", { height: 0, width: 1280 });

    assert.deepEqual(listDeliveredSizeSources(), ["second"], "a size the store refuses lists no source");
  });

  test("a record or a raise that moves the learned size publishes the source's change, one that leaves it and a read publish nothing, and none touches the " +
    "source's results", () => {

    const events: HealthEvent[] = [];

    markSourcePlayed("observed", tuneOn("observed.com", "observed"), site("observed.com"));

    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    // Each step names whether it moves the learned size, so the events read one per step that does.
    const steps: [ () => unknown, boolean ][] = [

      [ (): unknown => recordDeliveredSize("observed", "observed.com", SIZE_720), true ],
      [ (): unknown => recordDeliveredSize("observed", "observed.com", SIZE_480), false ],
      [ (): unknown => raiseDeliveredSize("observed", "observed.com", SIZE_1080), true ],
      [ (): unknown => raiseDeliveredSize("observed", "observed.com", SIZE_540), false ],
      [ (): unknown => getLearnedSize("observed", "observed.com"), false ],
      [ (): unknown => recordDeliveredSize("observed", "elsewhere.com", SIZE_480), true ],
      [ (): unknown => getLearnedSize("observed", "observed.com"), false ]
    ];

    try {

      for(const [ step, moves ] of steps) {

        const before = events.length;

        step();

        assert.equal(events.length - before, moves ? 1 : 0, (moves ? "a step that moves the learned size publishes once" : "a step that leaves it publishes nothing"));
      }
    } finally {

      unsubscribe();
    }

    assert.deepEqual(events, steps.filter(([ , moves ]) => moves).map(() => ({ channelKey: "", source: "observed", subject: null, timestamp: BASE_TIME_MS })),
      "each change names the source, no channel and no sign-in subject, and records no status");
    assert.deepEqual(tuneOf(tuneOn("observed.com", "observed")), { source: "observed", status: "success", timestamp: BASE_TIME_MS },
      "the source's results are as the play left them");
  });

  test("records outlive the TTL and the prune that sheds an expired result", async () => {

    markSourcePlayed("aged", tuneOn("aged.com", "aged"), null);
    recordDeliveredSize("aged", "aged.com", SIZE_720);

    clock.advance(PAST_TTL_MS);

    // A fresh result arms a write, and the immediate flush runs the write chokepoint's prune; the snapshot runs it again on the read side.
    markSourcePlayed("fresh-mark", tuneOn("fresh-mark.com", "fresh-mark"), null);

    const persisted = await persistedEntry("aged");

    getHealthSnapshot();

    assert.equal(tuneOf(tuneOn("aged.com", "aged")), null, "precondition: the source's result expired");
    assert.deepEqual(persisted, { domain: "aged.com", sizes: [SIZE_720] }, "the records persist through the write chokepoint's prune");
    assert.deepEqual(getLearnedSize("aged", "aged.com"), SIZE_720, "and the learned size survives each prune");
  });

  test("a load given the defined source keys drops the records of every key the set lacks, and a load with none keeps them all", async () => {

    await writeDeliveredSizes({

      defined: { domain: "defined.com", sizes: [SIZE_720] },
      deleted: { domain: "deleted.com", sizes: [SIZE_1080] }
    });

    await loadHealthState(new Set(["defined"]), clock);

    assert.deepEqual(getLearnedSize("defined", "defined.com"), SIZE_720, "a defined source keeps its records");
    assert.equal(getLearnedSize("deleted", "deleted.com"), null, "a source the set lacks loses them");

    await loadHealthState(null, clock);

    assert.deepEqual(getLearnedSize("deleted", "deleted.com"), SIZE_1080, "a load with no set drops nothing");
  });

  test("a load given the boot's defined source keys keeps the records of a disabled predefined channel and of a service variant", async () => {

    /* A disabled channel is still defined and may be enabled again, so its learned sizes are worth keeping, and a service variant is a source a fallback plays,
     * so its own are too. The key set is the one the boot hands the load, read through getDefinedSourceKeys while the channel is disabled and the catalog's
     * groups are built, so a set that left disabled channels or variants out would drop their records here. The key no channel defines shows the load swept
     * against that set.
     */
    const savedDisabled = [...CONFIG.channels.disabledPredefined];

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      CONFIG.channels.disabledPredefined = ["nbc"];

      const definedKeys = getDefinedSourceKeys();

      assert.ok(isPredefinedChannelDisabled("nbc"), "precondition: nbc is a disabled predefined channel");
      assert.ok(definedKeys.has("nbc"), "the defined source keys name the disabled channel's own entry");
      assert.ok(definedKeys.has("abc-hulu"), "and a service variant");

      await writeDeliveredSizes({

        "abc-hulu": { domain: "hulu.com", sizes: [SIZE_540] },
        "nbc": { domain: "nbc.com", sizes: [SIZE_720] },
        "removed-channel": { domain: "removed.test", sizes: [SIZE_1080] }
      });
      await loadHealthState(definedKeys, clock);

      assert.deepEqual(getLearnedSize("nbc", "nbc.com"), SIZE_720, "and its records survive the load's sweep");
      assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), SIZE_540, "as do the variant's");
      assert.equal(getLearnedSize("removed-channel", "removed.test"), null, "while the records of a key no channel defines are dropped");
    } finally {

      CONFIG.channels.disabledPredefined = savedDisabled;
      buildServiceGroups({});
    }
  });

  test("a load clears the records held in memory before it reads health.json", async () => {

    // The record is never flushed, so the file the load reads lacks it, and the control entry shows the load read that file.
    recordDeliveredSize("unflushed", "unflushed.com", SIZE_720);

    await writeDeliveredSizes({ control: { domain: "control.com", sizes: [SIZE_480] } });
    await loadHealthState(null, clock);

    assert.equal(getLearnedSize("unflushed", "unflushed.com"), null, "the record the file lacks is gone after the load");
    assert.deepEqual(getLearnedSize("control", "control.com"), SIZE_480, "and the entry the file holds loaded");
  });

  test("a load drops a malformed entry whole and keeps a well-formed one in exactly the shape the store writes", async () => {

    /* The entry whose domain is not a string is seeded with the rest, but no read here can show its drop: a learned-size read on any domain string deletes an
     * entry whose domain is a number, kept or not. The row that reads the written file is that entry's guard.
     */
    await writeDeliveredSizes({

      bareString: "1280x720",
      emptySizes: { domain: "bad.com", sizes: [] },
      fractional: { domain: "bad.com", sizes: [{ height: 720.5, width: 1280 }] },
      numericDomain: { domain: 7, sizes: [SIZE_720] },
      oneBadRecord: { domain: "bad.com", sizes: [ SIZE_720, { height: -720, width: 1280 } ] },
      sizesNotArray: { domain: "bad.com", sizes: SIZE_720 },
      tooMany: { domain: "bad.com", sizes: [ SIZE_480, SIZE_540, SIZE_720, SIZE_1080 ] },
      wellFormed: { domain: "good.com", note: "kept out", sizes: [{ ...SIZE_720, reason: "kept out" }] },
      zeroWidth: { domain: "bad.com", sizes: [{ height: 720, width: 0 }] }
    });

    await loadHealthState(null, clock);

    for(const key of [ "bareString", "emptySizes", "fractional", "oneBadRecord", "sizesNotArray", "tooMany", "zeroWidth" ]) {

      assert.equal(getLearnedSize(key, "bad.com"), null, key + " is dropped at load");
    }

    assert.deepEqual(getLearnedSize("wellFormed", "good.com"), SIZE_720, "the well-formed entry loads");
    assert.deepEqual(await persistedEntry("wellFormed"), { domain: "good.com", sizes: [SIZE_720] }, "carrying nothing beyond the shape the store writes");
  });

  test("a load drops an entry whose domain is not a string, so the write that follows carries only the well-formed entry", async () => {

    await writeDeliveredSizes({ numericDomain: { domain: 7, sizes: [SIZE_720] }, wellFormed: { domain: "good.com", sizes: [SIZE_720] } });
    await loadHealthState(null, clock);
    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { deliveredSizes: Record<string, unknown> };

    // The file is read rather than the store, because a learned-size read on any domain string deletes an entry whose domain is a number, kept or not.
    assert.deepEqual(Object.keys(written.deliveredSizes), ["wellFormed"]);
  });

  test("a size the next load would drop is never recorded, and a wider object is recorded as its width and height", async () => {

    recordDeliveredSize("refused", "refused.com", { height: 0, width: 0 });
    raiseDeliveredSize("refused", "refused.com", { height: 719.5, width: 1280 });

    assert.equal(getLearnedSize("refused", "refused.com"), null, "neither verb records a size the load would drop");
    assert.equal(clock.pending, 0, "and neither arms a flush");

    const surface = { ...SIZE_720, reason: "fitted" };

    recordDeliveredSize("surface", "surface.com", surface);

    assert.deepEqual(await persistedEntry("surface"), { domain: "surface.com", sizes: [SIZE_720] }, "only the width and height reach health.json");
  });
});

describe("a source's delivery", () => {

  // The sizes the rows record.
  const SIZE_1080 = { height: 1080, width: 1920 };
  const SIZE_720 = { height: 720, width: 1280 };

  // A relay's delivery as its manifest declares it.
  const RELAYED = { bandwidth: 6000000, frameRate: 59.94, mode: "native", size: SIZE_1080 } as const;

  // A week and a day, past the results' TTL.
  const PAST_TTL_MS = 8 * 24 * 60 * 60 * 1000;

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  /**
   * Builds the read a source's delivery is recorded and read under: the source's channel and its domain.
   * @param domain - The registrable domain of the source's URL.
   * @param channel - The channel the source is tuned as.
   * @returns The read.
   */
  function readOn(domain: string, channel = CHANNEL): SourceRead {

    return { channel, domain };
  }

  test("a relayed delivery reads the size, frame rate and bandwidth its manifest declared, and a captured one its learned size and its measured rate", () => {

    recordSourceDelivery("relayed", readOn("relayed.com"), RELAYED);
    recordSourceDelivery("captured", readOn("captured.com"), { mode: "capture" });

    assert.deepEqual(readSourceDelivery("relayed", readOn("relayed.com")), { ...RELAYED, at: BASE_TIME_MS }, "the relay reads what its manifest declared");
    assert.deepEqual(readSourceDelivery("captured", readOn("captured.com")), { at: BASE_TIME_MS, bandwidth: null, frameRate: null, mode: "capture", size: null },
      "a capture reads no size or rate before its first minute measures them");

    // The capture's first minute closes: the learned size is recorded on the domain, and the rate the page delivered beside the delivery.
    recordDeliveredSize("captured", "captured.com", SIZE_720);
    recordDeliveredFrameRate("captured", readOn("captured.com"), 30);

    assert.deepEqual(readSourceDelivery("captured", readOn("captured.com")), { at: BASE_TIME_MS, bandwidth: null, frameRate: 30, mode: "capture", size: SIZE_720 },
      "a capture reads its learned size and its measured rate");
  });

  test("a delivery under another domain or another binding reads as none and is deleted, and a write under another replaces the source's entry", () => {

    recordSourceDelivery(SOURCE, readOn("first.com"), RELAYED);
    markSourcePlayed("chan", tuneOn("first.com"), site("first.com"));

    assert.equal(readSourceDelivery(SOURCE, readOn("first.com", OTHER_BINDING)), null, "a read under another binding reads none");
    assert.equal(readSourceDelivery(SOURCE, readOn("first.com")), null, "and deleted the entry, so its own binding then finds none");
    assert.equal(tuneOf(tuneOn("first.com")), null, "results and all");

    recordSourceDelivery(SOURCE, readOn("first.com"), RELAYED);
    recordSourceDelivery(SOURCE, readOn("second.com"), { mode: "capture" });

    assert.equal(readSourceDelivery(SOURCE, readOn("second.com"))?.mode, "capture", "a delivery on another domain replaces the entry");
    assert.equal(readSourceDelivery(SOURCE, readOn("first.com")), null, "and the first domain's delivery is gone");

    recordSourceDelivery(SOURCE, readOn("second.com"), RELAYED);
    markSourceFailed("chan", tuneOn("second.com", SOURCE, OTHER_BINDING), "failed");

    assert.equal(readSourceDelivery(SOURCE, readOn("second.com", OTHER_BINDING)), null, "a result under another binding replaces the entry, its delivery with it");
  });

  test("a capture's establishment keeps the rate an earlier capture measured, a relay's replaces it, and a measured rate lands only beside a capture", () => {

    recordDeliveredFrameRate(SOURCE, readOn("rates.com"), 30);

    assert.equal(readSourceDelivery(SOURCE, readOn("rates.com")), null, "a source with no establishment records no rate");

    recordSourceDelivery(SOURCE, readOn("rates.com"), { mode: "capture" });
    recordDeliveredFrameRate(SOURCE, readOn("rates.com"), 30);
    recordSourceDelivery(SOURCE, readOn("rates.com"), { mode: "capture" });

    assert.equal(readSourceDelivery(SOURCE, readOn("rates.com"))?.frameRate, 30, "the next capture keeps the rate until its own first minute measures one");

    recordSourceDelivery(SOURCE, readOn("rates.com"), { ...RELAYED, frameRate: 50 });
    recordDeliveredFrameRate(SOURCE, readOn("rates.com"), 25);

    assert.equal(readSourceDelivery(SOURCE, readOn("rates.com"))?.frameRate, 50, "a relay's declared rate stands against a capture's measurement");

    recordSourceDelivery(SOURCE, readOn("rates.com"), { mode: "capture" });

    assert.equal(readSourceDelivery(SOURCE, readOn("rates.com"))?.frameRate, null, "and a capture after a relay starts with no rate");
  });

  test("a delivery leaves the results beside it standing, and stays through their writes and their ageing", async () => {

    markSourcePlayed("chan", tuneOn("aged.com"), null);
    recordSourceDelivery(SOURCE, readOn("aged.com"), RELAYED);
    markSourceFailed("chan", tuneOn("aged.com"), "failed");

    assert.equal(tuneOf(tuneOn("aged.com"))?.status, "failed", "the results stand beside the delivery");
    assert.equal(readSourceDelivery(SOURCE, readOn("aged.com"))?.mode, "native", "and the delivery beside the results");

    clock.advance(PAST_TTL_MS);

    // A fresh result arms the write whose prune sheds the aged results, and the snapshot prunes again.
    markSourcePlayed("fresh", tuneOn("fresh.com", "fresh"), null);

    const persisted = await persistedSource(SOURCE);

    assert.deepEqual(persisted, { binding: tuningOf(CHANNEL), delivery: { ...RELAYED, at: BASE_TIME_MS }, domain: "aged.com", results: [] },
      "the aged results drop and the delivery persists with its entry");
    assert.equal(getHealthSnapshot().sources[SOURCE], undefined, "a delivery alone names no result in the snapshot");
    assert.equal(readSourceDelivery(SOURCE, readOn("aged.com"))?.mode, "native", "and reads as before");
  });

  test("a delivery survives a load, a malformed one drops while the results beside it stand, and an entry with neither drops whole", async () => {

    const written = BASE_TIME_MS - 1000;
    const sources = {

      held: { binding: tuningOf(CHANNEL), delivery: { at: written, bandwidth: 0, frameRate: 29.97, mode: "native", size: SIZE_720 }, domain: "held.com", results: [] },
      malformed: { binding: tuningOf(CHANNEL), delivery: { at: written, mode: "relay" }, domain: "malformed.com", results: [{ at: written, outcome: "played" }] },
      neither: { binding: tuningOf(CHANNEL), delivery: { mode: "capture" }, domain: "neither.com", results: [] }
    };

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, schemaVersion: CURRENT_SCHEMA_VERSION, signIns: {}, sites: {}, sources }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(readSourceDelivery("held", readOn("held.com")), { at: written, bandwidth: null, frameRate: 29.97, mode: "native", size: SIZE_720 },
      "a delivery alone holds its entry, a zero bandwidth read as unknown");
    assert.equal(readSourceDelivery("malformed", readOn("malformed.com")), null, "a malformed delivery drops");
    assert.equal(tuneOf(tuneOn("malformed.com", "malformed"))?.status, "success", "while the result beside it stands");
    assert.equal(await persistedSource("neither"), undefined, "and an entry left with neither drops whole");
  });
});

describe("a source's band and its lapse", () => {

  // Half an hour, the step between a row's failures.
  const HALF_HOUR_MS = 30 * 60 * 1000;

  // The read a row's band is read under: the source's channel and its domain.
  const READ: SourceRead = { channel: CHANNEL, domain: "band.com" };

  let clock: TestClock;
  let dispose: () => Promise<void>;
  let events: HealthEvent[];
  let unsubscribe: () => void;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
    events = [];
    unsubscribe = subscribeToHealth((event) => { events.push(event); });
  });

  afterEach(async () => {

    unsubscribe();
    await dispose();
  });

  // Records an outcome of the row's source under the row's read.
  const record = (outcome: SourceOutcome): void => {

    if(outcome === "played") {

      markSourcePlayed("band", tuneOn(READ.domain), null);

      return;
    }

    markSourceFailed("band", tuneOn(READ.domain), outcome);
  };

  // Reads the band of the row's source under the row's read.
  const band = (): SourceBand => readSourceBand(SOURCE, READ).band;

  // Reads the lapse events the row's source published since the given count of events, each naming the source and no domain, with no status.
  const lapsesSince = (from: number): HealthEvent[] => events.slice(from).filter((event) => (event.source === SOURCE) && (event.status === undefined));

  test("one failure since the newest play reads shaky and more read failing, and the band lifts as each failure leaves the window", () => {

    assert.equal(band(), "healthy", "a source with no result reads healthy");

    record("failed");

    assert.equal(band(), "shaky", "one failure reads shaky");

    clock.advance(HALF_HOUR_MS);
    record("ended");

    assert.equal(band(), "failing", "a second failure, a mid-stream ending among them, reads failing");

    clock.advance(BAND_WINDOW_MS - HALF_HOUR_MS);

    assert.equal(band(), "shaky", "the first failure left the window a window's length after it was written");

    clock.advance(HALF_HOUR_MS);

    assert.equal(band(), "healthy", "and once the newest has left it too the source reads healthy");
  });

  test("a play clears the band at once, and the failures before it never count again", () => {

    record("failed");
    record("failed");

    assert.equal(band(), "failing", "precondition: the failures read failing");

    record("played");

    assert.equal(band(), "healthy", "the play clears the band at once");

    record("failed");

    assert.equal(band(), "shaky", "and only a failure after it counts");
  });

  test("an excused result changes no band, neither counting nor clearing", () => {

    record("excused");

    assert.equal(band(), "healthy", "an excused result counts against no source");

    record("failed");
    record("excused");

    assert.equal(band(), "shaky", "and clears no failure before it");
  });

  test("a band read under another binding or another domain reads healthy", () => {

    record("failed");
    record("failed");

    assert.equal(readSourceBand(SOURCE, { ...READ, domain: "elsewhere.com" }).band, "healthy", "another domain reads healthy");

    record("failed");
    record("failed");

    assert.equal(readSourceBand(SOURCE, { ...READ, channel: OTHER_BINDING }).band, "healthy", "another binding reads healthy");
    assert.equal(band(), "healthy", "and each read deleted the entry it found under another");
  });

  test("a lapse publishes the source's change when a failure leaves the window and again when its result ages out, each once", () => {

    record("failed");

    const before = events.length;

    clock.advance(BAND_WINDOW_MS - 1);

    assert.deepEqual(lapsesSince(before), [], "nothing is published before the failure leaves the window");

    clock.advance(1);

    assert.deepEqual(lapsesSince(before), [{ channelKey: "", source: SOURCE, subject: null, timestamp: BASE_TIME_MS + BAND_WINDOW_MS }],
      "the failure leaving the window publishes one change naming the source and no sign-in subject");
    assert.equal(band(), "healthy", "and the band it published reads healthy");

    clock.advance(HEALTH_TTL - BAND_WINDOW_MS);

    assert.deepEqual(lapsesSince(before).map(({ timestamp }) => timestamp), [ BASE_TIME_MS + BAND_WINDOW_MS, BASE_TIME_MS + HEALTH_TTL ],
      "the result ageing out publishes once more");
    assert.equal(tuneOf(tuneOn(READ.domain)), null, "having dropped the aged result");
    assert.equal(clock.pending, 0, "and a source with no result left holds no lapse");
  });

  test("a write arms the lapse again at the next failure's window, and an entry's removal disposes it", () => {

    record("failed");
    clock.advance(HALF_HOUR_MS);
    record("failed");

    const before = events.length;

    clock.advance(BAND_WINDOW_MS - HALF_HOUR_MS);

    assert.equal(lapsesSince(before).length, 1, "the older failure leaving the window publishes");

    clock.advance(HALF_HOUR_MS);

    assert.equal(lapsesSince(before).length, 2, "and the lapse armed again publishes the newer one's leaving");

    record("failed");
    readSourceBand(SOURCE, { ...READ, channel: OTHER_BINDING });

    const removed = events.length;

    clock.advance(HEALTH_TTL);

    assert.deepEqual(lapsesSince(removed), [], "an entry a read under another binding removed publishes no lapse");
  });

  test("a load arms the lapse of each source it keeps on its own clock, so a band read from health.json lifts on time", async () => {

    const failedAt = BASE_TIME_MS - HALF_HOUR_MS;

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, schemaVersion: CURRENT_SCHEMA_VERSION, signIns: {}, sites: {},
      sources: { [SOURCE]: { binding: tuningOf(CHANNEL), domain: READ.domain, results: [{ at: failedAt, outcome: "failed" }] } } }), "utf8");

    await loadHealthState(null, clock);

    assert.equal(band(), "shaky", "the persisted failure reads in the band after the load");

    const before = events.length;

    clock.advance(BAND_WINDOW_MS - HALF_HOUR_MS);

    assert.deepEqual(lapsesSince(before).map(({ timestamp }) => timestamp), [failedAt + BAND_WINDOW_MS], "the lapse the load armed publishes on time");
    assert.equal(band(), "healthy", "and the band lifted");
  });

  test("a delivery that moves what it records publishes the source's change, and one that repeats it publishes nothing", () => {

    const delivered = (): number => lapsesSince(0).length;
    const relayed = { bandwidth: 6000000, frameRate: 59.94, mode: "native", size: { height: 1080, width: 1920 } } as const;

    recordSourceDelivery(SOURCE, READ, relayed);

    assert.equal(delivered(), 1, "a first delivery publishes");

    recordSourceDelivery(SOURCE, READ, relayed);

    assert.equal(delivered(), 1, "a delivery repeating it publishes nothing");

    recordSourceDelivery(SOURCE, READ, { ...relayed, bandwidth: 3000000 });
    recordSourceDelivery(SOURCE, READ, { mode: "capture" });
    recordDeliveredFrameRate(SOURCE, READ, 30);

    assert.equal(delivered(), 4, "a moved bandwidth, a moved mode and a measured rate each publish once");
  });

  test("a band reading counts the failures that set the band, those since the newest play, and passes over an excused result", () => {

    // The hold a failing source's band reads is stated by the editor's note, in whole hours, so the rows reading it sit with that note, and this row reads no
    // failure near the window's edge.
    const counts = (read: SourceRead = READ): { failures: number; label: SourceBand } => {

      const { band: label, failures } = readSourceBand(SOURCE, read);

      return { failures, label };
    };

    assert.deepEqual(readSourceBand(SOURCE, READ), { band: "healthy", failures: 0, heldMs: 0 }, "a source with no result reads healthy with no failure and no hold");

    record("failed");
    clock.advance(HALF_HOUR_MS);
    record("played");
    clock.advance(HALF_HOUR_MS);
    record("excused");
    record("ended");

    assert.deepEqual(counts(), { failures: 1, label: "shaky" }, "the play clears the failure before it, the excused result is passed over and the ended one counts");

    clock.advance(HALF_HOUR_MS);
    record("failed");

    assert.deepEqual(counts(), { failures: 2, label: "failing" }, "a failure since the play is another the band counts");
    assert.deepEqual(counts({ ...READ, domain: "other-band.com" }), { failures: 0, label: "healthy" }, "a read under another domain reads none");
    assert.deepEqual(counts(), { failures: 0, label: "healthy" }, "and deletes the entry, as every band read does");
  });
});
