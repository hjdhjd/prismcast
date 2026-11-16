/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.test.ts: Unit tests for the source health, domain auth and delivered-size tracking module. The module owns in-memory maps (each source's results, domain
 * auth, and delivered sizes) backed by debounced writes to health.json. Tests focus on the read/write contract of the public API - including a source's results and
 * the channel's tune read from them, the tri-state domain auth transitions (verified / needsLogin / unknown), the status-aware TTL exemption, and the
 * delivered-size records' own lifetime rule. The rows that read health.json read it directly, the file store framework's own behavior is exercised in
 * persistence.test.ts, and the schema migrations are exercised here for the steps over the channel records and the source bindings and at the integration tier
 * (test/e2e/persistence/health-state-persistence.test.ts).
 */
import type { HealthEvent, MarkedTune, SourceBand, SourceOutcome, SourceRead } from "./health.ts";
import { LOGIN_ATTEMPT_ENDS, LOGIN_ATTEMPT_STOPS, clearDomainAuthRequirement, clearLoginAttempt, endLoginAttempt, endLoginAttemptTooSlow, flushHealthStateNow,
  getDomainAuthState, getDomainsNeedingLogin, getDomainsWithStoppedLoginAttempts, getHealthSnapshot, getLearnedSize, getLoginAttemptEnd, getLoginAttemptSlowTries,
  isHealthStateLoaded, isLoginAttemptStanding, isLoginAttemptStop, listDeliveredSizeSources, loadHealthState, markDomainAuth, markDomainAuthRequired,
  markSourceFailed, markSourcePlayed, raiseDeliveredSize, readChannelTune, readSourceBand, readSourceDelivery, recordDeliveredFrameRate, recordDeliveredSize,
  recordLoginAttempt, recordSourceDelivery, subscribeToHealth } from "./health.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { firstOf, withTempDir } from "../testing.helpers.ts";
import { getDefinedSourceKeys, isPredefinedChannelDisabled } from "./userChannels.ts";
import { getHealthFilePath, initializeDataDir } from "./paths.ts";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { CONFIG } from "./index.ts";
import { LOG } from "../utils/index.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import { SERVICE_ASKS } from "../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { buildServiceGroups } from "./services.ts";
import { tuningOf } from "./channelIdentity.ts";
import { useHealthStoreOnClock } from "./health.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// The module's write debounce, restated here because it is private to health.ts. The rows that drive a flush advance by exactly this window.
const FLUSH_DELAY_MS = 2000;

// The schema version health.ts writes, restated here because it is private to health.ts. A row writing a file at this version reads it with no migration run.
const CURRENT_SCHEMA_VERSION = 7;

// The source a row's tune reaches, unless the row names its own.
const SOURCE = "first-source";

// The channel a row's tune reaches its source as, whose binding the source's results are recorded under, unless the row names its own.
const CHANNEL: MarkedTune["channel"] = { url: "https://www.stub-health.test/live" };

// The same source under another binding, as a profile edit or a request's profile override leaves it.
const OTHER_BINDING: MarkedTune["channel"] = { ...CHANNEL, profile: "stub-profile" };

/**
 * Builds what a result names: a source on a domain, tuned as a channel whose binding the result is recorded under.
 * @param domain - The source's auth domain.
 * @param source - The source the tune reached.
 * @param channel - The channel the source was tuned as.
 * @returns The marked tune.
 */
function tuneOn(domain: string, source = SOURCE, channel = CHANNEL): MarkedTune {

  return { channel, domain, source };
}

/**
 * Reads a channel's tune over the sources the given tunes name, each under the binding and domain its tune names.
 * @param tunes - The channel's sources, as the rows' tunes name them.
 * @returns The channel's tune, or null when none stands.
 */
function tuneOf(...tunes: MarkedTune[]): ReturnType<typeof readChannelTune> {

  return readChannelTune(tunes.map(({ channel, domain, source }) => ({ channel, domain, sourceKey: source })));
}

/**
 * Lands every write made so far with an immediate flush and reads the entry health.json holds for a source.
 * @param source - The source whose persisted entry to read.
 * @returns The persisted entry, or undefined when the file holds none for the source.
 */
async function persistedSource(source: string): Promise<unknown> {

  await flushHealthStateNow();

  const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

  return written.sources[source];
}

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

    markSourcePlayed("nbc", tuneOn("peacocktv.com", "nbc-peacock"));

    assert.deepEqual(tuneOf(tuneOn("nbc.com", "nbc"), tuneOn("peacocktv.com", "nbc-peacock")), { source: "nbc-peacock", status: "success",
      timestamp: BASE_TIME_MS }, "the channel's tune names the source it played on");
  });

  test("marks the domain as authenticated by default", () => {

    markSourcePlayed("nbc", tuneOn("nbc.com"));

    assert.deepEqual(getDomainAuthState("nbc.com"), { status: "verified", timestamp: BASE_TIME_MS });
  });

  test("does NOT mark the domain when markAuth=false", () => {

    // Boundary: Sling Freestream channels succeed without proving subscription auth.
    markSourcePlayed("freestream-channel", tuneOn("sling-freestream.com"), false);

    assert.equal(getDomainAuthState("sling-freestream.com"), null, "the play leaves its domain unverified");
    assert.equal(tuneOf(tuneOn("sling-freestream.com"))?.status, "success", "while the play stands as the source's result");
  });

  test("emits one event naming the channel, the source and the domain the play verified", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSourcePlayed("abc", tuneOn("abc.com"));

      assert.deepEqual(captured, [{ channelKey: "abc", domain: "abc.com", source: SOURCE, status: "success", timestamp: BASE_TIME_MS }]);
    } finally {

      unsubscribe();
    }
  });

  test("emits exactly one event per call on both the markAuth and non-markAuth paths, its domain set only when the play verified it", () => {

    /* Event-contract assertion for the verified write chokepoint: the markAuth branch routes through setDomainVerified, which emits the event on the caller's behalf
     * naming the domain it verified, while the non-markAuth branch emits directly and names no domain, since it moved no domain's auth state. If the chokepoint
     * refactor ever double-emitted the markAuth count below would read 2; if the chokepoint dropped the source or a plain play named its domain the payload
     * assertions would catch it.
     */
    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSourcePlayed("event-count-markauth", tuneOn("event-count.com", "event-count-markauth"));

      assert.equal(captured.length, 1, "markAuth path emits exactly one event");
      assert.deepEqual(captured[0], { channelKey: "event-count-markauth", domain: "event-count.com", source: "event-count-markauth", status: "success",
        timestamp: BASE_TIME_MS });

      markSourcePlayed("event-count-plain", tuneOn("event-count.com", "event-count-plain"), false);

      assert.equal(captured.length, 2, "non-markAuth path emits exactly one additional event");
      assert.deepEqual(captured[1], { channelKey: "event-count-plain", domain: "", source: "event-count-plain", status: "success", timestamp: BASE_TIME_MS });
    } finally {

      unsubscribe();
    }
  });

  test("overwrites a needs-sign-in entry to verified (success evidence clears the flag)", () => {

    /* Tri-state transition assertion: needsLogin -> verified through markSourcePlayed's markAuth path. The scenario enters setDomainVerified with an existing
     * needsLogin entry in the map; the domainAuth.set there is the mutation under test - if it stopped overwriting (e.g., a guard that skipped existing entries),
     * the read below would still see needsLogin.
     */
    markDomainAuthRequired("overwrite-flag.com");

    assert.equal(getDomainAuthState("overwrite-flag.com")?.status, "needsLogin", "precondition: flag set");

    markSourcePlayed("overwrite-flag-channel", tuneOn("overwrite-flag.com"));

    assert.deepEqual(getDomainAuthState("overwrite-flag.com"), { status: "verified", timestamp: BASE_TIME_MS }, "success evidence overwrites to verified");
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

  test("records a failed result, which the channel's tune reads as a failure naming the source, without affecting domain auth", () => {

    markSourceFailed("cbs", tuneOn("cbs.com"), "failed");

    assert.deepEqual(tuneOf(tuneOn("cbs.com")), { source: SOURCE, status: "failed", timestamp: BASE_TIME_MS }, "the tune failed on the source it tried");
    assert.equal(getDomainAuthState("cbs.com"), null, "failure does not mark the domain as authenticated");
  });

  test("leaves an existing needs-sign-in entry untouched (failures never mutate domain auth)", () => {

    /* Behavior-contract assertion: markSourceFailed must not touch domain auth in either direction. The scenario seeds a needsLogin entry so a regression that made
     * failures delete or overwrite domain entries (the mutation would live in markSourceFailed's body) is observable - the entry must read back unchanged.
     */
    markDomainAuthRequired("failure-preserves.com");
    markSourceFailed("failure-preserves-channel", tuneOn("failure-preserves.com"), "failed");

    assert.deepEqual(getDomainAuthState("failure-preserves.com"), { status: "needsLogin", timestamp: BASE_TIME_MS }, "needsLogin entry survives a source's failure");
  });

  test("emits one event per result naming the channel and the source and no domain, whatever the failure's outcome", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      for(const outcome of [ "ended", "excused", "failed" ] as const) {

        markSourceFailed("fox", tuneOn("fox.com"), outcome);
      }

      assert.deepEqual(captured, Array.from({ length: 3 }, () => ({ channelKey: "fox", domain: "", source: SOURCE, status: "failed", timestamp: BASE_TIME_MS })),
        "each result is one event, which moves no domain's auth state");
    } finally {

      unsubscribe();
    }
  });
});

describe("markDomainAuth", () => {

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

  test("marks the domain as authenticated without recording any source's result", () => {

    markDomainAuth("just-domain-" + String(Date.now()));

    // Most-recently-marked domain auth is a verified entry stamped exactly Date.now().
    const domain = "just-domain-" + String(Date.now());

    markDomainAuth(domain);
    assert.deepEqual(getDomainAuthState(domain), { status: "verified", timestamp: BASE_TIME_MS });
  });

  test("emits a healthChanged event with empty channelKey", () => {

    let captured: { channelKey?: string } | undefined;
    const unsubscribe = subscribeToHealth((event) => {

      captured = event;
    });

    try {

      markDomainAuth("nbc.com");
      assert.equal(captured?.channelKey, "");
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

    markSourcePlayed("abc", hulu, false);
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

    markSourcePlayed("ttl-test", tuneOn("ttl.com"), false);

    // Advance time by 8 days; the result should now be considered expired, though no write or snapshot has pruned it.
    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(tuneOf(tuneOn("ttl.com")), null);
  });

  test("a read under another domain or another binding reads none and deletes the source's entry, so its return finds nothing", () => {

    const stored = tuneOn("old.com", "moved-source");

    markSourcePlayed("moved", stored, false);

    assert.equal(tuneOf({ ...stored, domain: "new.com" }), null, "a read under another domain reads none");
    assert.equal(tuneOf(stored), null, "and deleted the entry");

    markSourcePlayed("moved", stored, false);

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

    markSourcePlayed("rebound-channel", { ...stored, channel: OTHER_BINDING, domain: "new.com" }, false);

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
    markSourcePlayed("excused", tune, false);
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
    markSourcePlayed("aging", tune, false);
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
      domains: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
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

      kept: { at: BASE_TIME_MS, domain: "kept.com", outcome: "played" },
      mixed: { at: BASE_TIME_MS, domain: "mixed.com", outcome: "ended" }
    }, "only the well-formed results inside the TTL of the defined sources stand");
    assert.deepEqual(await persistedSource("kept"), { binding: "kept-binding", domain: "kept.com", results: [{ at: BASE_TIME_MS, outcome: "played" }] },
      "in exactly the shape the store writes");
  });
});

describe("getDomainAuthState", () => {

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

  test("returns null when the domain has no recorded auth", () => {

    assert.equal(getDomainAuthState("never-auth-" + String(Date.now())), null);
  });

  test("returns null when a verified entry is older than TTL", () => {

    markDomainAuth("ttl-domain-test");

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(getDomainAuthState("ttl-domain-test"), null);
  });

  test("returns a needs-sign-in entry past the TTL window (needsLogin is exempt from expiry)", () => {

    /* TTL-exemption assertion for the single-key read path. The scenario ages a needsLogin entry past HEALTH_TTL and reads it: the read enters getDomainAuthState's
     * isDomainAuthExpired guard, whose status === "verified" conjunct is the mutation under test - if the predicate dropped the status check (expiring every
     * entry by age alone), the read would return null and delete the entry.
     */
    markDomainAuthRequired("ttl-exempt-domain-test");

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getDomainAuthState("ttl-exempt-domain-test"), { status: "needsLogin", timestamp: BASE_TIME_MS },
      "needsLogin entry survives past the TTL with its original timestamp");
  });
});

describe("markDomainAuthRequired", () => {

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

  test("records a needs-sign-in entry without touching any source's results", () => {

    const domain = "needs-login-" + String(Math.random());

    markDomainAuthRequired(domain);

    assert.deepEqual(getDomainAuthState(domain), { status: "needsLogin", timestamp: BASE_TIME_MS });
  });

  test("overwrites an existing verified entry (a fresh auth wall trumps stale verification)", () => {

    /* Tri-state transition assertion: verified -> needsLogin. The scenario enters markDomainAuthRequired with a verified entry already in the map; the unconditional
     * domainAuth.set there is the mutation under test - a guard that preserved existing verified entries would leave the read below green.
     */
    markDomainAuth("wall-after-verified.com");
    markDomainAuthRequired("wall-after-verified.com");

    assert.equal(getDomainAuthState("wall-after-verified.com")?.status, "needsLogin", "the wall observation overwrites the verified entry");
  });

  test("emits a healthChanged event with empty channelKey and the needsLogin status", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markDomainAuthRequired("needs-login-event.com");

      assert.equal(captured.length, 1, "exactly one event per call");
      assert.deepEqual(captured[0], { channelKey: "", domain: "needs-login-event.com", status: "needsLogin", timestamp: BASE_TIME_MS });
    } finally {

      unsubscribe();
    }
  });
});

/* The ask a needs-sign-in entry carries when the page that raised it asks a person for something besides a login. An entry raised by a login page carries no ask
 * key at all, so every row reads an entry whole, where a key planted with no value would show.
 */
describe("the needs-sign-in entry's ask", () => {

  // The domain the replacement rows mark.
  const DOMAIN = "ask-remarked.test";

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a mark with each ask SERVICE_ASKS holds reads back with it, survives a flush and a reload, and lists as needing login", async () => {

    const domains = SERVICE_ASKS.map((ask) => [ "ask-" + ask + ".test", ask ] as const);

    for(const [ domain, ask ] of domains) {

      markDomainAuthRequired(domain, ask);

      assert.deepEqual(getDomainAuthState(domain), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, domain + " reads back with its ask");
    }

    await flushHealthStateNow();
    await loadHealthState(null, clock);

    for(const [ domain, ask ] of domains) {

      assert.deepEqual(getDomainAuthState(domain), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, domain + " keeps its ask through the flush and the reload");
      assert.ok(getDomainsNeedingLogin().includes(domain), domain + " lists as needing login");
    }
  });

  test("a plain mark, a verified mark and a later plain mark each replace an entry carrying an ask with one carrying no ask key", () => {

    markDomainAuthRequired(DOMAIN, "zipCode");
    markDomainAuthRequired(DOMAIN);

    assert.deepEqual(getDomainAuthState(DOMAIN), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a plain mark replaces it");

    markDomainAuthRequired(DOMAIN, "zipCode");
    markDomainAuth(DOMAIN);

    assert.deepEqual(getDomainAuthState(DOMAIN), { status: "verified", timestamp: BASE_TIME_MS }, "a verified mark replaces it");

    markDomainAuthRequired(DOMAIN);

    assert.deepEqual(getDomainAuthState(DOMAIN), { status: "needsLogin", timestamp: BASE_TIME_MS }, "and a later plain mark carries no ask");
  });

  test("an ask SERVICE_ASKS does not hold, and an ask on a verified entry, load with no ask key", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      domains: {

        "unheld-ask.test": { ask: "securityQuestion", status: "needsLogin", timestamp: BASE_TIME_MS },
        "verified-ask.test": { ask: "zipCode", status: "verified", timestamp: BASE_TIME_MS }
      },
      loginAttempts: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getHealthSnapshot().domains, {

      "unheld-ask.test": { status: "needsLogin", timestamp: BASE_TIME_MS },
      "verified-ask.test": { status: "verified", timestamp: BASE_TIME_MS }
    }, "each entry loads as the store would write it, with no ask key");
  });
});

describe("clearDomainAuthRequirement", () => {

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

  test("removes a needs-sign-in entry, returning the domain to unknown, and emits a change event", () => {

    /* Tri-state transition assertion: needsLogin -> unknown (the user's dismissal). The scenario enters clearDomainAuthRequirement with a needsLogin entry, so
     * the status guard passes and removeDomainAuth's domainAuth.delete is the mutation under test - without the delete, the read below would still see the flag.
     * The event assertion locks in the removal notification the health bridge relies on to re-render affected rows.
     */
    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markDomainAuthRequired("clear-flag.com");

      captured.length = 0;

      clearDomainAuthRequirement("clear-flag.com");

      assert.equal(getDomainAuthState("clear-flag.com"), null, "the entry is removed");
      assert.equal(captured.length, 1, "exactly one event per removal");

      const removalEvent = firstOf(captured, "removal event");

      assert.equal(removalEvent.channelKey, "", "removal events carry an empty channelKey");
      assert.equal(removalEvent.domain, "clear-flag.com", "removal events carry the domain");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on a verified entry (a dismissal never deletes verification)", () => {

    /* The status guard is the mutation under test: the scenario enters clearDomainAuthRequirement with a verified entry, so the needsLogin comparison fails and
     * removeDomainAuth must never run. Without the guard, dismissing the login alert of a service whose domain reads verified would erase legitimate verified state.
     */
    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markDomainAuth("clear-verified.com");

      captured.length = 0;

      clearDomainAuthRequirement("clear-verified.com");

      assert.deepEqual(getDomainAuthState("clear-verified.com"), { status: "verified", timestamp: BASE_TIME_MS }, "verified entry untouched");
      assert.equal(captured.length, 0, "no event fires when nothing changes");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on an unknown domain (no entry, no event)", () => {

    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      clearDomainAuthRequirement("never-flagged-" + String(Math.random()));

      assert.equal(captured.length, 0, "no event fires for an absent entry");
    } finally {

      unsubscribe();
    }
  });
});

describe("getDomainsNeedingLogin", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline, and every row starts from empty maps.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("lists every domain that needs sign-in and no verified or unknown one", () => {

    markDomainAuthRequired("reader-flagged-a.com");
    markDomainAuth("reader-verified.com");
    markDomainAuthRequired("reader-flagged-b.com");

    assert.deepEqual(getDomainsNeedingLogin().toSorted(), [ "reader-flagged-a.com", "reader-flagged-b.com" ]);
  });

  test("keeps a needs-sign-in domain past the TTL window and drops it once it clears", () => {

    markDomainAuthRequired("reader-aged.com");
    markDomainAuthRequired("reader-verified-later.com");

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getDomainsNeedingLogin().toSorted(), [ "reader-aged.com", "reader-verified-later.com" ], "needs-sign-in entries never age out");

    clearDomainAuthRequirement("reader-aged.com");
    markDomainAuth("reader-verified-later.com");

    assert.deepEqual(getDomainsNeedingLogin(), [], "a dismissal and a verified overwrite each take a domain off the list");
  });

  test("answers an empty list when no domain needs sign-in", () => {

    assert.deepEqual(getDomainsNeedingLogin(), []);
  });
});

describe("getHealthSnapshot", () => {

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

  test("returns each source's newest result and the domains map", () => {

    markSourceFailed("snap-channel", tuneOn("snap.com", "snap-source"), "failed");
    clock.advance(1000);
    markSourcePlayed("snap-channel", tuneOn("snap.com", "snap-source"), false);
    markDomainAuth("only-domain.com");

    const snapshot = getHealthSnapshot();

    // Lock the shape of the snapshot. The maps are objects keyed by source and domain; a source's value is its newest result, a domain's its status-bearing entry.
    assert.deepEqual(snapshot.sources["snap-source"], { at: BASE_TIME_MS + 1000, domain: "snap.com", outcome: "played" }, "the source's newest result");
    assert.deepEqual(snapshot.domains["only-domain.com"], { status: "verified", timestamp: BASE_TIME_MS + 1000 });
  });

  test("includes a needs-sign-in entry past the TTL window (needsLogin is exempt from the snapshot prune)", () => {

    /* TTL-exemption assertion for the bulk prune path. getHealthSnapshot calls pruneExpiredEntries before serializing; the domains loop's isDomainAuthExpired call is
     * the mutation under test - an age-only predicate there would delete the aged needsLogin entry and the snapshot below would omit it.
     */
    const domain = "snap-needs-login-" + String(Math.random());

    markDomainAuthRequired(domain);

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getHealthSnapshot().domains[domain], { status: "needsLogin", timestamp: BASE_TIME_MS }, "aged needsLogin entry survives the snapshot prune");
  });

  test("excludes stale entries (older than TTL) from the snapshot", () => {

    markSourcePlayed("stale-channel", tuneOn("stale.com", "stale-source"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    const snapshot = getHealthSnapshot();

    assert.equal(snapshot.sources["stale-source"], undefined);
  });
});

describe("subscribeToHealth", () => {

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

  test("returns an unsubscribe function that detaches the listener", () => {

    let calls = 0;
    const unsubscribe = subscribeToHealth(() => {

      calls++;
    });

    markSourcePlayed("sub-test-1", tuneOn("x.com"));
    assert.equal(calls, 1, "subscribed callback fired");

    unsubscribe();

    markSourcePlayed("sub-test-2", tuneOn("x.com"));
    assert.equal(calls, 1, "after unsubscribe, callback no longer fires");
  });
});

describe("expired-entry pruning (memory hygiene)", () => {

  let clock: TestClock;

  beforeEach(() => {

    // Each row below establishes the store itself, in its own data directory, so the shared setup is only the clock those establishments are handed.
    clock = new TestClock(BASE_TIME_MS);
  });

  test("getHealthSnapshot excludes expired results and domain entries from its result", async () => {

    // The snapshot is a read-side chokepoint that both filters its own result and prunes the live maps. The directly observable, isolated behavior is the result
    // exclusion: an entry aged past the 7-day TTL must not appear in the returned snapshot. The pruning of the live maps it performs as a side effect is proven on disk
    // by the dedicated flush tests below, which read the persisted file rather than the snapshot result.
    const dispose = await useHealthStoreOnClock(clock);

    try {

      const channelKey = "prune-snap-channel-" + String(Math.random());
      const domainKey = "prune-snap-domain-" + String(Math.random());

      markSourcePlayed(channelKey, tuneOn(domainKey, channelKey));

      // Age both entries one day past the 7-day TTL so the next snapshot reads them as expired and prunes them.
      clock.advance((7 * 24 * 60 * 60 * 1000) + (24 * 60 * 60 * 1000));

      const expiredSnapshot = getHealthSnapshot();

      assert.equal(expiredSnapshot.sources[channelKey], undefined, "expired source excluded from snapshot");
      assert.equal(expiredSnapshot.domains[domainKey], undefined, "expired domain excluded from snapshot");
    } finally {

      await dispose();
    }
  });

  test("an expired single-key read returns null, and the expired entry is never persisted", async () => {

    /* Asserts the observable contract for the single-key read path: an entry aged past the TTL reads back as null and does not survive to disk. We mark, expire,
     * read, then mark a separate fresh key and flush. Whether the touched-expired key is skipped by the read path (readChannelTune) or dropped by the write-path
     * prune at flush is not independently observable here - with a monotonic clock, anything expired at read time is still expired at flush time, so an on-disk read
     * cannot isolate the two - but both enforce the same no-persist-expired guarantee. The write-path prune is asserted on its own by the flush test below.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      // Reload clears the module-level maps from any residue left by prior tests so this assertion observes only the keys we mark below.
      await loadHealthState(null, clock);

      const channelKey = "prune-single-channel-" + String(Math.random());
      const freshChannel = "prune-single-fresh-" + String(Math.random());

      markSourcePlayed(channelKey, tuneOn("prune-single.com", channelKey), false);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      // An expired single-key read returns null.
      assert.equal(tuneOf(tuneOn("prune-single.com", channelKey)), null, "expired single-key read returns null");

      // Mark a fresh key inside the current (post-tick) window so the flush has a reason to write and the fresh key survives.
      markSourcePlayed(freshChannel, tuneOn("fresh.com", freshChannel), false);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

      assert.equal(written.sources[channelKey], undefined, "the expired key is not persisted");
      assert.ok(written.sources[freshChannel], "the fresh key marked after the expired read survives the flush");
    });
  });

  test("an expired single-key domain read returns null, and the expired entry is never persisted", async () => {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadHealthState(null, clock);

      const domainKey = "prune-single-domain-" + String(Math.random());
      const freshDomain = "prune-single-fresh-domain-" + String(Math.random());

      markDomainAuth(domainKey);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      // An expired single-key domain read returns null (and drops the touched key from the live map).
      assert.equal(getDomainAuthState(domainKey), null, "expired single-key domain read returns null");

      markDomainAuth(freshDomain);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { domains: Record<string, { status: string; timestamp: number }> };

      assert.equal(written.domains[domainKey], undefined, "the expired domain is not persisted");
      assert.ok(written.domains[freshDomain], "the fresh domain marked after the expired read survives the flush");
    });
  });

  test("a needs-sign-in entry aged past the TTL still persists through the flush prune (needsLogin is exempt)", async () => {

    /* TTL-exemption assertion for the write-chokepoint prune path. writeHealthState calls pruneExpiredEntries before serializing; the domains loop's isDomainAuthExpired
     * call is the mutation under test - an age-only predicate there would shed the aged needsLogin entry and the on-disk readback below would miss it. A verified
     * entry aged identically is asserted absent in the same write, proving the exemption branches on status rather than skipping the prune entirely.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadHealthState(null, clock);

      const flaggedDomain = "flush-exempt-needs-login-" + String(Math.random());
      const verifiedDomain = "flush-exempt-verified-" + String(Math.random());

      markDomainAuthRequired(flaggedDomain);
      markDomainAuth(verifiedDomain);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { domains: Record<string, { status: string; timestamp: number }> };

      assert.deepEqual(written.domains[flaggedDomain], { status: "needsLogin", timestamp: BASE_TIME_MS }, "aged needsLogin entry persists");
      assert.equal(written.domains[verifiedDomain], undefined, "the identically-aged verified entry is pruned");
    });
  });

  test("flushHealthStateNow does not write expired entries to health.json", async () => {

    // The write chokepoint prunes before serializing, so the on-disk record must never carry stale entries. We load a fresh in-memory state from an isolated data dir,
    // mark one entry that will expire and one that will stay fresh, age past the TTL only for the first, then flush and read the file back. Only the fresh entry may be
    // present on disk.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      // Reload clears the module-level maps from any residue left by prior tests so this assertion sees only the keys we mark below.
      await loadHealthState(null, clock);

      const expiredChannel = "flush-expired-channel-" + String(Math.random());
      const freshChannel = "flush-fresh-channel-" + String(Math.random());
      const expiredDomain = "flush-expired-domain-" + String(Math.random());
      const freshDomain = "flush-fresh-domain-" + String(Math.random());

      // Mark the soon-to-expire entries first, then advance the clock past the TTL, then mark the fresh entries so only the latter remain inside the window at flush.
      markSourcePlayed(expiredChannel, tuneOn(expiredDomain, expiredChannel));

      clock.advance(8 * 24 * 60 * 60 * 1000);

      markSourcePlayed(freshChannel, tuneOn(freshDomain, freshChannel));

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { domains: Record<string, unknown>; sources: Record<string, unknown> };

      assert.equal(written.sources[expiredChannel], undefined, "expired source must not be persisted");
      assert.equal(written.domains[expiredDomain], undefined, "expired domain must not be persisted");
      assert.ok(written.sources[freshChannel], "fresh source persisted");
      assert.ok(written.domains[freshDomain], "fresh domain persisted");
    });
  });
});

describe("the flush debounce", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("coalesces marks made inside the window into one armed write", async () => {

    /* The debounce is the registry's replace-on-register rule under a single key: the second mark retires the arm the first one made rather than adding a second.
     * A per-call key would leave two arms here and write twice, which is the regression this row reads. Each source a mark writes holds its lapse one-shot on
     * the same clock, so the count reads the flush beside one lapse per source.
     */
    markSourcePlayed("debounce-first", tuneOn("debounce.com", "debounce-first"), false);
    markSourcePlayed("debounce-second", tuneOn("debounce.com", "debounce-second"), false);

    assert.equal(clock.pending, 3, "two marks inside the window leave exactly one armed flush, beside each source's lapse");

    clock.advance(FLUSH_DELAY_MS);

    assert.equal(clock.pending, 2, "the armed flush fired rather than lingering, and the lapses stand");

    // The fired debounce made the module's pending write, so the immediate flush awaits it and resolves once it has committed.
    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

    assert.ok(written.sources["debounce-first"], "the first mark is carried by the single write");
    assert.ok(written.sources["debounce-second"], "the second mark is carried by the same write");
  });

  test("a load retires the flush the previous establishment armed", async () => {

    /* A load is the store's one establishment, so it disposes the registry that held any armed debounce before it takes the caller's clock. Without that disposal
     * the earlier arm survives the load and fires afterwards, rewriting the state the load just read.
     */
    const successor = new TestClock(BASE_TIME_MS);

    markSourcePlayed("pre-load-mark", tuneOn("pre-load.com"), false);

    assert.equal(clock.pending, 2, "the mark armed a flush and its source's lapse on the establishment's clock");

    await loadHealthState(null, successor);

    assert.equal(clock.pending, 0, "the load retired the arm the previous registry held, and the lapse with it");
    assert.equal(successor.pending, 0, "the load arms nothing of its own");
  });

  test("an immediate flush retires the armed debounce and writes the mark it carried", async () => {

    // flushHealthStateNow clears the pending arm before it writes, so a shutdown flush leaves no timer behind and the write carries the mark that armed it.
    markSourcePlayed("flush-now", tuneOn("flush-now.com", "flush-now"), false);

    assert.equal(clock.pending, 2, "the mark armed the debounce beside its source's lapse");

    await flushHealthStateNow();

    assert.equal(clock.pending, 1, "the immediate flush retired the armed debounce, leaving the lapse");

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

    assert.ok(written.sources["flush-now"], "the immediate flush carried the mark");
  });

  test("an immediate flush the store refuses resolves false and warns in the shutdown line, and the next flush writes the mark it left", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // The first flush lands a write, so the version the refused write leaves standing is a landed one rather than none at all.
    assert.equal(await flushHealthStateNow(), true, "precondition: a write landed");

    await rm(getHealthFilePath(), { force: true });
    await mkdir(getHealthFilePath());

    markSourcePlayed("refused-flush", tuneOn("refused-flush.test", "refused-flush"), false);

    assert.equal(await flushHealthStateNow(), false, "a write the store refuses resolves false rather than rejecting");
    assert.ok(warn.mock.calls.some((call) => call.arguments[0] === "Failed to write health state during shutdown: %s."), "and warns in the shutdown line");

    await rm(getHealthFilePath(), { force: true, recursive: true });

    assert.equal(await flushHealthStateNow(), true, "the next flush writes once the file can be written");

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

    assert.ok(written.sources["refused-flush"], "and carries the mark the refused write left");
  });
});

/* The load decides whether the store may write at all: a read that failed or found no usable copy of the file answers defaults, which the first write once the
 * file came back would put in its place. Every row runs after the clean load each row's establishment makes, so an unclean load here has to close a chokepoint the
 * earlier load opened. The adopter rows read what a load keeps from a file holding malformed entries and maps, which a load must survive rather than end startup on.
 */
describe("the load's trust in health.json", () => {

  // The line the load warns once when its read was not clean, read off the warn mock by its text.
  const UNREAD_LINE = "The health state could not be read, so changes to it stay in memory until PrismCast restarts and health.json is left as it is.";

  // The valid file a row puts in place of the one the load could not read, so the store's own guards would let a write through.
  const VALID_FILE = JSON.stringify({ deliveredSizes: {}, domains: {}, schemaVersion: CURRENT_SCHEMA_VERSION, sources: {} });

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
   * Replaces whatever stands at health.json's path with the valid file, marks a source, and answers whether the flush that follows wrote.
   * @returns What the immediate flush answered.
   */
  async function markOverValidFile(): Promise<boolean> {

    await rm(getHealthFilePath(), { force: true, recursive: true });
    await writeFile(getHealthFilePath(), VALID_FILE, "utf8");

    markSourcePlayed("after-unclean-load", tuneOn("after-unclean-load.test", "after-unclean-load"));

    return flushHealthStateNow();
  }

  test("a load that meets health.json as a directory writes nothing once a valid file takes its place, until a clean load, and warns once", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await mkdir(getHealthFilePath());
    await loadHealthState(null, clock);

    assert.equal(await markOverValidFile(), false, "the flush after the unclean load wrote nothing");
    assert.equal(await readFile(getHealthFilePath(), "utf8"), VALID_FILE, "and left the file that came back byte-identical");

    await loadHealthState(null, clock);

    markSourcePlayed("after-clean-load", tuneOn("after-clean-load.test", "after-clean-load"));

    assert.equal(await flushHealthStateNow(), true, "a clean load afterward opens the chokepoint again");

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

    assert.ok(written.sources["after-clean-load"], "and its flush carried the mark made after it");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === UNREAD_LINE).length, 1, "the unclean load warned once, and the clean one not at all");
  });

  test("a load that meets an unparseable health.json with no backup writes nothing once a valid file takes its place, and warns once", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await writeFile(getHealthFilePath(), "this-is-not-valid-json", "utf8");
    await loadHealthState(null, clock);

    assert.equal(await markOverValidFile(), false, "the flush after the unclean load wrote nothing");
    assert.equal(await readFile(getHealthFilePath(), "utf8"), VALID_FILE, "and left the file that came back byte-identical");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === UNREAD_LINE).length, 1, "the load warned once");
  });

  test("the loaded reader answers true after a clean load and false after a load that could not read health.json, whichever way it could not", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The load's lines are not under test here. */ });

    assert.equal(isHealthStateLoaded(), true, "the row's establishment read a data directory with no health.json cleanly");

    await mkdir(getHealthFilePath());
    await loadHealthState(null, clock);

    assert.equal(isHealthStateLoaded(), false, "a load that met health.json as a directory could not read it");

    await rm(getHealthFilePath(), { force: true, recursive: true });
    await writeFile(getHealthFilePath(), VALID_FILE, "utf8");
    await loadHealthState(null, clock);

    assert.equal(isHealthStateLoaded(), true, "a load of a valid file read it cleanly");

    // Nothing in this row writes health.json, so the store has rotated no backup a later read could recover from.
    await writeFile(getHealthFilePath(), "this-is-not-valid-json", "utf8");
    await loadHealthState(null, clock);

    assert.equal(isHealthStateLoaded(), false, "and a load that met an unparseable file with no backup could not");
  });

  test("a load drops a null or unknown-status domain value and a malformed source entry, keeps the well-formed ones, and resolves", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      domains: {

        "domain-bogus.test": { status: "pending", timestamp: BASE_TIME_MS },
        "domain-good.test": { status: "needsLogin", timestamp: BASE_TIME_MS },
        "domain-null.test": null
      },
      schemaVersion: CURRENT_SCHEMA_VERSION,
      sources: {

        bogusOutcome: { domain: "source-bogus.test", results: [{ at: BASE_TIME_MS, outcome: "pending" }] },
        nullEntry: null,
        numericDomain: { domain: 7, results: [{ at: BASE_TIME_MS, outcome: "played" }] },
        wellFormed: { domain: "source-good.test", results: [{ at: BASE_TIME_MS, outcome: "played" }] }
      }
    }), "utf8");

    await assert.doesNotReject(loadHealthState(null, clock), "the load resolves over the malformed entries");

    // The snapshot is read rather than the single-key readers, because a source read on any domain string answers null for an entry whose domain is a number.
    assert.deepEqual(getHealthSnapshot(), {

      domains: { "domain-good.test": { status: "needsLogin", timestamp: BASE_TIME_MS } },
      sources: { wellFormed: { at: BASE_TIME_MS, domain: "source-good.test", outcome: "played" } }
    }, "only the well-formed entries load");
  });

  test("a version 1 file whose domains is a string, and a current file whose maps are an array and a string, load as empty maps", async () => {

    // A version 1 file runs every domain auth conversion over its domains, so a map the parser handed through as a string would throw inside that migration.
    await writeFile(getHealthFilePath(), JSON.stringify({ channels: {}, domains: "not-a-map", schemaVersion: 1 }), "utf8");

    await assert.doesNotReject(loadHealthState(null, clock), "the version 1 file loads");
    assert.deepEqual(getHealthSnapshot(), { domains: {}, sources: {} }, "with empty maps");

    // A current file runs no migration, so the parser alone stands between these maps and the load's walk over them.
    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: [{ domain: "array.test", sizes: [{ height: 720, width: 1280 }] }],
      domains: "verified",
      schemaVersion: CURRENT_SCHEMA_VERSION,
      sources: [{ domain: "array.test", results: [{ at: BASE_TIME_MS, outcome: "played" }] }]
    }), "utf8");

    await assert.doesNotReject(loadHealthState(null, clock), "the current file loads");
    assert.deepEqual(getHealthSnapshot(), { domains: {}, sources: {} }, "with empty source and domain maps");
    assert.deepEqual(listDeliveredSizeSources(), [], "and an empty delivered-size map");
  });
});

/* The automatic login attempt record: written at once before its verb answers true, standing through every mark, the dismissal, the TTL and the prune, ended
 * by a stop only while it stands, and lifted only by its remover. The rows read it through the verb answering false while one stands, through the end reader,
 * and through health.json, read after a write that copied the maps once the step under test had run.
 */
describe("the automatic login attempt record", () => {

  // The auth domain each row records its attempt under.
  const DOMAIN = "attempt.test";

  // A week and a day, past the verified entry's TTL.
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
   * Reads the login attempt records health.json holds, as the file stands, with no flush of its own.
   * @returns The written records, or undefined when the file holds no map of them.
   */
  async function writtenAttempts(): Promise<Record<string, unknown> | undefined> {

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { loginAttempts?: Record<string, unknown> };

    return written.loginAttempts;
  }

  /**
   * Marks an unrelated source played and flushes, so health.json holds a write that copied the maps after the step a row just ran, and answers the records it
   * carried. The mark's own presence in the file is what shows the write came after the step, whichever write carried it: the flush's, or a debounce the row's
   * clock fired.
   * @returns The records health.json holds after the flush.
   */
  async function attemptsAfterWrite(): Promise<Record<string, unknown> | undefined> {

    const sourceKey = "unrelated-" + String(Math.random());

    markSourcePlayed(sourceKey, tuneOn("unrelated.test", sourceKey), false);

    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { loginAttempts?: Record<string, unknown>; sources: Record<string, unknown> };

    assert.ok(written.sources[sourceKey], "precondition: health.json holds a write that copied the maps after the step");

    return written.loginAttempts;
  }

  test("answers true for a new record, false while it stands, and true again once it is lifted", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "a new record lands");
    assert.equal(await recordLoginAttempt(DOMAIN), false, "a standing record refuses another attempt");

    clearLoginAttempt(DOMAIN);

    assert.equal(await recordLoginAttempt(DOMAIN), true, "a lifted record allows the next one");
  });

  test("health.json holds the record the moment the verb answers true, with no flush between", async () => {

    // The first flush puts the file in place, so a record the verb left to the debounce reads absent below rather than failing the read.
    await flushHealthStateNow();

    assert.equal(await recordLoginAttempt(DOMAIN), true, "the record landed");
    assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "unfinished" } }, "and the file holds it, unfinished, with nothing flushed after the answer");
  });

  test("two calls in one turn give one true", async () => {

    assert.deepEqual(await Promise.all([ recordLoginAttempt(DOMAIN), recordLoginAttempt(DOMAIN) ]), [ true, false ]);
  });

  test("answers false when its record is lifted before its write copies the maps, and a record set in its place answers true", async () => {

    // The lift runs in the same turn as the call, after the set and before the write the call awaits copies the maps, so that write carries no record.
    const lifted = recordLoginAttempt(DOMAIN);

    clearLoginAttempt(DOMAIN);

    assert.equal(await lifted, false, "a record lifted before its write answers false");
    assert.deepEqual(await writtenAttempts(), {}, "and health.json holds no record");

    const earlier = recordLoginAttempt(DOMAIN);

    clearLoginAttempt(DOMAIN);

    const later = recordLoginAttempt(DOMAIN);

    assert.deepEqual(await Promise.all([ earlier, later ]), [ false, true ], "only the record standing at the answer answers true");
    assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "unfinished" } }, "and health.json holds it, unfinished");
  });

  test("a source play, a verified mark, a needs-sign-in mark and a snapshot each leave the record standing", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");

    markSourcePlayed("attempt-source", tuneOn(DOMAIN, "attempt-source"));

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "a source play, which marks the domain verified, leaves it");

    markDomainAuth(DOMAIN);

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "a verified mark leaves it");

    markDomainAuthRequired(DOMAIN);

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "a needs-sign-in mark leaves it");

    getHealthSnapshot();

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "the snapshot's prune leaves it");
    assert.equal(await recordLoginAttempt(DOMAIN), false, "and the record still stands in memory");
  });

  test("the dismissal of the domain's needs-sign-in flag leaves the record standing", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");

    markDomainAuthRequired(DOMAIN);
    clearDomainAuthRequirement(DOMAIN);

    assert.equal(getDomainAuthState(DOMAIN), null, "precondition: the dismissal removed the domain's entry");
    assert.equal(await recordLoginAttempt(DOMAIN), false, "the record still stands");

    // The dismissal armed the debounce, so the flush writes the maps as the dismissal left them.
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the dismissal");
    assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "unfinished" } }, "and the file still holds it");
  });

  test("a verified entry's expiry leaves the record standing through the single-key read, the snapshot and a flush", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");

    markDomainAuth(DOMAIN);
    clock.advance(PAST_TTL_MS);

    assert.equal(getDomainAuthState(DOMAIN), null, "precondition: the single-key read expired the verified entry");
    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "the record survives the read's deletion");

    getHealthSnapshot();

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "and the snapshot's prune");
    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "unfinished" } }, "and the write chokepoint's prune");
  });

  test("answers false after a load that met health.json as a directory, and after one that met an unparseable file with no backup", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The load's lines are not under test here. */ });

    await mkdir(getHealthFilePath());
    await loadHealthState(null, clock);

    assert.equal(await recordLoginAttempt(DOMAIN), false, "a load that could not read the file allows no attempt");

    await rm(getHealthFilePath(), { force: true, recursive: true });
    await writeFile(getHealthFilePath(), "this-is-not-valid-json", "utf8");
    await loadHealthState(null, clock);

    assert.equal(await recordLoginAttempt(DOMAIN), false, "and neither does a load that found no usable copy of it");
  });

  test("answers false when the write is refused, keeps the record in memory, and a later write carries it", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // The first flush lands a write, so the version a refused write leaves standing is a landed one rather than none at all.
    assert.equal(await flushHealthStateNow(), true, "precondition: a write landed");

    await rm(getHealthFilePath(), { force: true });
    await mkdir(getHealthFilePath());

    assert.equal(await recordLoginAttempt(DOMAIN), false, "a write the store refuses answers false");
    assert.ok(warn.mock.calls.some((call) => call.arguments[0] === "Failed to write health state: %s."), "and the refusal is reported in the write's own line");
    assert.equal(await recordLoginAttempt(DOMAIN), false, "the record stands in memory, so the process makes no further attempt on the domain");

    await rm(getHealthFilePath(), { force: true, recursive: true });

    assert.equal(await flushHealthStateNow(), true, "the next write lands once the file can be written");
    assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "unfinished" } }, "and carries the record");
  });

  test("a record beside an armed debounce lands at once and carries the change the debounce held", async () => {

    // The first flush puts the file in place, so what the record's write carried reads apart from a write the debounce left.
    await flushHealthStateNow();

    markSourcePlayed("armed-beside", tuneOn("armed-beside.test", "armed-beside"), false);

    assert.equal(clock.pending, 2, "precondition: the mark armed the debounce beside its source's lapse");
    assert.equal(await recordLoginAttempt(DOMAIN), true, "the record landed");
    assert.equal(clock.pending, 1, "the record's write retired the debounce, whose change it carried, leaving the lapse");

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { loginAttempts: Record<string, unknown>; sources: Record<string, unknown> };

    assert.deepEqual(written.loginAttempts, { [DOMAIN]: { end: "unfinished" } }, "the file holds the record");
    assert.ok(written.sources["armed-beside"], "and the mark the debounce held");
  });

  test("lifting a record arms the debounce, and the next flush writes the maps without it, while lifting none arms nothing", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(clock.pending, 0, "precondition: nothing is armed");

    clearLoginAttempt("never-recorded.test");

    assert.equal(clock.pending, 0, "lifting a record that never stood arms nothing");

    clearLoginAttempt(DOMAIN);

    assert.equal(clock.pending, 1, "lifting the record armed the debounce");
    assert.equal(await flushHealthStateNow(), true, "the flush wrote the lift");
    assert.deepEqual(await writtenAttempts(), {}, "and the file no longer holds the record");
  });

  test("each end LOGIN_ATTEMPT_ENDS holds but too slow loads as itself, and an end it does not hold or a value that is no record loads as unfinished and stands",
    async () => {

      const members = Object.fromEntries(LOGIN_ATTEMPT_ENDS.filter((end) => end !== "tooSlow").map((end) => [ "member-" + end + ".test", { end } ]));

      await writeFile(getHealthFilePath(), JSON.stringify({

        deliveredSizes: {},
        domains: {},
        loginAttempts: { ...members, "not-a-record.test": 7, "unknown-end.test": { end: "stoppedByTheOwner" } },
        schemaVersion: CURRENT_SCHEMA_VERSION,
        sources: {}
      }), "utf8");

      await loadHealthState(null, clock);

      const domains = [ ...Object.keys(members), "not-a-record.test", "unknown-end.test" ];

      assert.deepEqual(await Promise.all(domains.map(async (domain) => recordLoginAttempt(domain))), domains.map(() => false), "every record stands after the load");
      assert.deepEqual(await attemptsAfterWrite(), { ...members, "not-a-record.test": { end: "unfinished" }, "unknown-end.test": { end: "unfinished" } },
        "each member loads as itself, and the rest as unfinished");
    });

  test("a too-slow record loads with its whole count or a count of 1, stands for nothing, and an unfinished record carrying a count loads with none", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      domains: {},
      loginAttempts: {

        "counted.test": { end: "tooSlow", slowTries: 4 },
        "fractional-count.test": { end: "tooSlow", slowTries: 2.5 },
        "no-count.test": { end: "tooSlow" },
        "text-count.test": { end: "tooSlow", slowTries: "3" },
        "unfinished-with-count.test": { end: "unfinished", slowTries: 2 },
        "zero-count.test": { end: "tooSlow", slowTries: 0 }
      },
      schemaVersion: CURRENT_SCHEMA_VERSION,
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual([ "counted.test", "fractional-count.test", "no-count.test", "text-count.test", "zero-count.test" ].map(getLoginAttemptSlowTries), [ 4, 1, 1, 1, 1 ],
      "a positive whole count is kept, and any other gives way to the least a too-slow end carries");
    assert.equal(isLoginAttemptStanding("counted.test"), false, "a too-slow record stands for nothing");
    assert.equal(getLoginAttemptSlowTries("unfinished-with-count.test"), 0, "an unfinished record carries no count");
    assert.equal(isLoginAttemptStanding("unfinished-with-count.test"), true, "and stands");
    assert.deepEqual((await attemptsAfterWrite())?.["unfinished-with-count.test"], { end: "unfinished" }, "and is written back with none");
    assert.deepEqual((await attemptsAfterWrite())?.["no-count.test"], { end: "tooSlow", slowTries: 1 }, "while a too-slow record is written back with its count");
  });

  test("the stops hold each stop, and the ends hold unfinished, each stop and too slow, in that order", () => {

    assert.deepEqual(LOGIN_ATTEMPT_STOPS, [ "needsPerson", "stayedSlow", "unrecognized" ]);
    assert.deepEqual(LOGIN_ATTEMPT_ENDS, [ "unfinished", "needsPerson", "stayedSlow", "unrecognized", "tooSlow" ]);
  });

  test("the stop test answers true for each stop alone, and false for unfinished, too slow and no record", () => {

    assert.deepEqual(LOGIN_ATTEMPT_ENDS.map(isLoginAttemptStop), [ false, true, true, true, false ], "each stop and no other end");
    assert.equal(isLoginAttemptStop(null), false, "and no record");
  });

  test("a record stands while it is unfinished or ends in a stop, and neither a too-slow record nor no record stands", async () => {

    assert.equal(isLoginAttemptStanding(DOMAIN), false, "no record stands");
    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(isLoginAttemptStanding(DOMAIN), true, "an unfinished record stands");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(DOMAIN, stop), true, "precondition: the " + stop + " stop ended the record");
      assert.equal(isLoginAttemptStanding(DOMAIN), true, "a record ending in " + stop + " stands");
    }

    clearLoginAttempt(DOMAIN);

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the next record landed");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 1), true, "precondition: the record ended too slow");
    assert.equal(isLoginAttemptStanding(DOMAIN), false, "a too-slow record stands for nothing");
  });

  test("a too-slow end on a standing unfinished record carries its count, arms the debounce, emits no health event and answers true", async () => {

    const events: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
      assert.equal(clock.pending, 0, "precondition: nothing is armed");
      assert.equal(getLoginAttemptSlowTries(DOMAIN), 0, "an unfinished record carries no count");
      assert.equal(endLoginAttemptTooSlow(DOMAIN, 2), true, "the too-slow end took the record");
      assert.equal(getLoginAttemptEnd(DOMAIN), "tooSlow", "which ends too slow");
      assert.equal(getLoginAttemptSlowTries(DOMAIN), 2, "carrying the count");
      assert.equal(clock.pending, 1, "the end armed the debounce");
      assert.equal(await flushHealthStateNow(), true, "the flush wrote the end");
      assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "tooSlow", slowTries: 2 } }, "and health.json holds the record with its count");
      assert.deepEqual(events, [], "and the end emitted no health event");
    } finally {

      unsubscribe();
    }
  });

  test("a too-slow end writes nothing and answers false with no record, on a stopped record and on a too-slow one", async () => {

    assert.equal(endLoginAttemptTooSlow(DOMAIN, 1), false, "no record took the end");
    assert.equal(getLoginAttemptEnd(DOMAIN), null, "and none was written");
    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 1), true, "precondition: the record ended too slow");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the end");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 2), false, "a too-slow record takes no other too-slow end");
    assert.equal(getLoginAttemptSlowTries(DOMAIN), 1, "and keeps its count");
    assert.equal(clock.pending, 0, "and nothing was armed");

    clearLoginAttempt(DOMAIN);

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the next record landed");
    assert.equal(endLoginAttempt(DOMAIN, "needsPerson"), true, "precondition: the stop ended the record");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the stop");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 1), false, "a stopped record takes no too-slow end");
    assert.equal(getLoginAttemptEnd(DOMAIN), "needsPerson", "and keeps its stop");
    assert.equal(clock.pending, 0, "and nothing was armed");
  });

  test("a stop writes nothing on a too-slow record, which reads as none", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 1), true, "precondition: the record ended too slow");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the end");
    assert.equal(endLoginAttempt(DOMAIN, "unrecognized"), false, "a too-slow record takes no stop");
    assert.equal(getLoginAttemptEnd(DOMAIN), "tooSlow", "and keeps its end");
    assert.equal(getLoginAttemptSlowTries(DOMAIN), 1, "and its count");
    assert.equal(clock.pending, 0, "and nothing was armed");
  });

  test("a new record refuses each standing record and replaces a too-slow one whole, plain and unfinished, its count gone", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(await recordLoginAttempt(DOMAIN), false, "an unfinished record refuses another");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(DOMAIN, stop), true, "precondition: the " + stop + " stop ended the record");
      // eslint-disable-next-line no-await-in-loop -- Each stop is read in turn.
      assert.equal(await recordLoginAttempt(DOMAIN), false, "a record ending in " + stop + " refuses another");
    }

    clearLoginAttempt(DOMAIN);

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the next record landed");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 2), true, "precondition: the record ended too slow");
    assert.equal(await recordLoginAttempt(DOMAIN), true, "a too-slow record leaves the way open");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "the new record is unfinished");
    assert.equal(getLoginAttemptSlowTries(DOMAIN), 0, "and carries no count");
    assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "unfinished" } }, "and health.json holds it plain, with nothing flushed after the answer");
  });

  test("a source play and a verified mark each lift a too-slow record with its count, in the one event each already makes", async () => {

    const events: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      for(const verify of [ (): void => { markSourcePlayed("attempt-source", tuneOn(DOMAIN, "attempt-source")); }, (): void => { markDomainAuth(DOMAIN); } ]) {

        // eslint-disable-next-line no-await-in-loop -- Each verified reading starts from a too-slow record of its own.
        assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
        assert.equal(endLoginAttemptTooSlow(DOMAIN, 2), true, "precondition: the record ended too slow");

        events.length = 0;
        verify();

        assert.equal(getLoginAttemptEnd(DOMAIN), null, "the verified reading lifted the too-slow record");
        assert.equal(getLoginAttemptSlowTries(DOMAIN), 0, "and its count");
        assert.equal(events.length, 1, "in the one event the reading makes");
        // eslint-disable-next-line no-await-in-loop -- The write is read before the next reading starts.
        assert.deepEqual(await attemptsAfterWrite(), {}, "and health.json holds no record of it");
      }
    } finally {

      unsubscribe();
    }
  });

  test("a source play that marks no auth and a needs-sign-in mark each leave a too-slow record and its count", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(DOMAIN, 2), true, "precondition: the record ended too slow");

    markSourcePlayed("attempt-source", tuneOn(DOMAIN, "attempt-source"), false);

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "tooSlow", slowTries: 2 } }, "a play that marks no auth leaves it");

    markDomainAuthRequired(DOMAIN);

    assert.deepEqual(await attemptsAfterWrite(), { [DOMAIN]: { end: "tooSlow", slowTries: 2 } }, "a needs-sign-in mark leaves it");
  });

  test("an end on a standing record takes the stop in place of unfinished, arms the debounce, emits no health event and answers whether the end changed",
    async () => {

      const events: unknown[] = [];
      const unsubscribe = subscribeToHealth((event) => {

        events.push(event);
      });

      try {

        assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
        assert.equal(clock.pending, 0, "precondition: nothing is armed");
        assert.equal(endLoginAttempt(DOMAIN, "needsPerson"), true, "the end changed the record");
        assert.equal(getLoginAttemptEnd(DOMAIN), "needsPerson", "and the record ends in the stop");
        assert.equal(clock.pending, 1, "the end armed the debounce");
        assert.equal(await flushHealthStateNow(), true, "the flush wrote the end");
        assert.deepEqual(await writtenAttempts(), { [DOMAIN]: { end: "needsPerson" } }, "and health.json holds the record with its stop");
        assert.equal(endLoginAttempt(DOMAIN, "needsPerson"), false, "the stop the record already holds changes nothing");
        assert.equal(clock.pending, 0, "and arms nothing");
        assert.equal(endLoginAttempt(DOMAIN, "unrecognized"), true, "another stop takes its place");
        assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "as the record's end");
        assert.deepEqual(events, [], "and no end emitted a health event");
      } finally {

        unsubscribe();
      }

      assert.equal(await recordLoginAttempt(DOMAIN), false, "the ended record still stands, so no other attempt records one");
    });

  test("an end with no record standing answers false, writes no record and arms nothing, before any record and after a lift alike", async () => {

    assert.equal(endLoginAttempt(DOMAIN, "unrecognized"), false, "no record took the end");
    assert.equal(getLoginAttemptEnd(DOMAIN), null, "and none was written");
    assert.equal(clock.pending, 0, "and nothing was armed");
    assert.equal(await recordLoginAttempt(DOMAIN), true, "so the next attempt records one");

    clearLoginAttempt(DOMAIN);

    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the lift");
    assert.equal(endLoginAttempt(DOMAIN, "needsPerson"), false, "a lifted record takes no end");
    assert.equal(clock.pending, 0, "and nothing was armed");
    assert.deepEqual(await writtenAttempts(), {}, "health.json holds no record");
  });

  test("the end reader answers null with no record, unfinished for a new record, the stop that ended it, and null once the record is lifted", async () => {

    assert.equal(getLoginAttemptEnd(DOMAIN), null, "no record stands");
    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "a new record is unfinished");
    assert.equal(endLoginAttempt(DOMAIN, "unrecognized"), true, "precondition: the end changed the record");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "an ended record answers its stop");

    clearLoginAttempt(DOMAIN);

    assert.equal(getLoginAttemptEnd(DOMAIN), null, "and a lifted one answers null");
  });

  test("the stopped-record reader answers each domain whose record ends in a stop, and no unfinished record or domain with none", async () => {

    assert.deepEqual(getDomainsWithStoppedLoginAttempts(), [], "no record stands");

    for(const domain of [ "unfinished.test", "needs-person.test", "unrecognized.test" ]) {

      // eslint-disable-next-line no-await-in-loop
      assert.equal(await recordLoginAttempt(domain), true, "precondition: the record on " + domain + " landed");
    }

    assert.equal(endLoginAttempt("needs-person.test", "needsPerson"), true, "precondition: the needs-person stop ended its record");
    assert.equal(endLoginAttempt("unrecognized.test", "unrecognized"), true, "precondition: the unrecognized stop ended its record");

    assert.deepEqual(getDomainsWithStoppedLoginAttempts().toSorted(), [ "needs-person.test", "unrecognized.test" ], "each stopped record, and no unfinished one");
  });

  test("the stopped-record reader leaves out a too-slow record, which is no stop", async () => {

    assert.equal(await recordLoginAttempt("too-slow.test"), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow("too-slow.test", 3), true, "precondition: the record ended too slow");
    assert.deepEqual(getDomainsWithStoppedLoginAttempts(), [], "a too-slow record is no stopped one");
  });

  test("a stopped record stays in the reader through a dismissal and a mark, leaves it with the lift, and the read emits no health event", async () => {

    assert.equal(await recordLoginAttempt(DOMAIN), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(DOMAIN, "needsPerson"), true, "precondition: the stop ended the record");

    markDomainAuthRequired(DOMAIN, "oneTimeCode");
    clearDomainAuthRequirement(DOMAIN);

    assert.equal(getDomainAuthState(DOMAIN), null, "precondition: the dismissal cleared the flag");
    assert.deepEqual(getDomainsWithStoppedLoginAttempts(), [DOMAIN], "the dismissal leaves the stopped record");

    markDomainAuth(DOMAIN);

    assert.deepEqual(getDomainsWithStoppedLoginAttempts(), [DOMAIN], "a verified mark leaves it too");

    const events: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      getDomainsWithStoppedLoginAttempts();
    } finally {

      unsubscribe();
    }

    assert.deepEqual(events, [], "the read emitted no health event");

    clearLoginAttempt(DOMAIN);

    assert.deepEqual(getDomainsWithStoppedLoginAttempts(), [], "the lift takes the domain off the reader");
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

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes, domains: {}, schemaVersion: CURRENT_SCHEMA_VERSION, sources: {} }), "utf8");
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

    markSourcePlayed("observed", tuneOn("observed.com", "observed"));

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

    assert.deepEqual(events, steps.filter(([ , moves ]) => moves).map(() => ({ channelKey: "", domain: "", source: "observed", timestamp: BASE_TIME_MS })),
      "each change names the source, no channel and no domain, and records no status");
    assert.deepEqual(tuneOf(tuneOn("observed.com", "observed")), { source: "observed", status: "success", timestamp: BASE_TIME_MS },
      "the source's results are as the play left them");
  });

  test("records outlive the TTL and the prune that sheds an expired result", async () => {

    markSourcePlayed("aged", tuneOn("aged.com", "aged"), false);
    recordDeliveredSize("aged", "aged.com", SIZE_720);

    clock.advance(PAST_TTL_MS);

    // A fresh result arms a write, and the immediate flush runs the write chokepoint's prune; the snapshot runs it again on the read side.
    markSourcePlayed("fresh-mark", tuneOn("fresh-mark.com", "fresh-mark"), false);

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
   * @param domain - The source's auth domain.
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
    markSourcePlayed("chan", tuneOn("first.com"));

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

    markSourcePlayed("chan", tuneOn("aged.com"), false);
    recordSourceDelivery(SOURCE, readOn("aged.com"), RELAYED);
    markSourceFailed("chan", tuneOn("aged.com"), "failed");

    assert.equal(tuneOf(tuneOn("aged.com"))?.status, "failed", "the results stand beside the delivery");
    assert.equal(readSourceDelivery(SOURCE, readOn("aged.com"))?.mode, "native", "and the delivery beside the results");

    clock.advance(PAST_TTL_MS);

    // A fresh result arms the write whose prune sheds the aged results, and the snapshot prunes again.
    markSourcePlayed("fresh", tuneOn("fresh.com", "fresh"), false);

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

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, domains: {}, schemaVersion: CURRENT_SCHEMA_VERSION, sources }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(readSourceDelivery("held", readOn("held.com")), { at: written, bandwidth: null, frameRate: 29.97, mode: "native", size: SIZE_720 },
      "a delivery alone holds its entry, a zero bandwidth read as unknown");
    assert.equal(readSourceDelivery("malformed", readOn("malformed.com")), null, "a malformed delivery drops");
    assert.equal(tuneOf(tuneOn("malformed.com", "malformed"))?.status, "success", "while the result beside it stands");
    assert.equal(await persistedSource("neither"), undefined, "and an entry left with neither drops whole");
  });
});

describe("a source's band and its lapse", () => {

  // The window a failure holds its source in a lower band, restated here because it is private to health.ts.
  const BAND_WINDOW_MS = 2 * 60 * 60 * 1000;

  // Half an hour, the step between a row's failures.
  const HALF_HOUR_MS = 30 * 60 * 1000;

  // The results' TTL, restated for the same reason.
  const HEALTH_TTL_MS = 7 * 24 * 60 * 60 * 1000;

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

      markSourcePlayed("band", tuneOn(READ.domain), false);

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

    assert.deepEqual(lapsesSince(before), [{ channelKey: "", domain: "", source: SOURCE, timestamp: BASE_TIME_MS + BAND_WINDOW_MS }],
      "the failure leaving the window publishes one change naming the source and no domain");
    assert.equal(band(), "healthy", "and the band it published reads healthy");

    clock.advance(HEALTH_TTL_MS - BAND_WINDOW_MS);

    assert.deepEqual(lapsesSince(before).map(({ timestamp }) => timestamp), [ BASE_TIME_MS + BAND_WINDOW_MS, BASE_TIME_MS + HEALTH_TTL_MS ],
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

    clock.advance(HEALTH_TTL_MS);

    assert.deepEqual(lapsesSince(removed), [], "an entry a read under another binding removed publishes no lapse");
  });

  test("a load arms the lapse of each source it keeps on its own clock, so a band read from health.json lifts on time", async () => {

    const failedAt = BASE_TIME_MS - HALF_HOUR_MS;

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, domains: {}, schemaVersion: CURRENT_SCHEMA_VERSION,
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

describe("schema steps over the channel records", () => {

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
   * Writes a health.json of the given schema version holding the given channel records and nothing else, for the load rows to read.
   * @param schemaVersion - The version the file is stamped with.
   * @param channels - The channel records, as an older binary wrote them.
   */
  async function writeChannelRecords(schemaVersion: number, channels: Record<string, unknown>): Promise<void> {

    await writeFile(getHealthFilePath(), JSON.stringify({ channels, deliveredSizes: {}, domains: {}, schemaVersion }), "utf8");
  }

  /**
   * Lands the load's form with an immediate flush and reads health.json as written.
   * @returns The written file.
   */
  async function writtenFile(): Promise<{ channels?: unknown; migrationsApplied: string[]; schemaVersion: number; sources: Record<string, unknown> }> {

    await flushHealthStateNow();

    return JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { channels?: unknown; migrationsApplied: string[]; schemaVersion: number;
      sources: Record<string, unknown>; };
  }

  test("a v3 file's record that names no source is dropped, one naming its source becomes its result, and the first write stamps the current version with " +
    "each step", async () => {

    await writeChannelRecords(3, {

      named: { domain: "named.com", firstSource: "named", source: "named", status: "success", timestamp: BASE_TIME_MS },
      sourceless: { domain: "sourceless.com", status: "success", timestamp: BASE_TIME_MS }
    });
    await loadHealthState(null, clock);

    const written = await writtenFile();

    assert.equal(written.schemaVersion, CURRENT_SCHEMA_VERSION, "the write stamps the current version");
    assert.deepEqual(written.sources, { named: { domain: "named.com", results: [{ at: BASE_TIME_MS, outcome: "played" }] } },
      "and carries only the result of the record that names its source");
    assert.ok(written.migrationsApplied.includes("Drop channel records that name no source"), "with the schema 4 step's description in the audit trail");
    assert.ok(written.migrationsApplied.includes("Keep each channel record as a result of the source it names"), "and the schema 5 step's");
  });

  test("a v4 file's success and failure records load as a played and a failed result on the sources they name, the channel records gone", async () => {

    await writeChannelRecords(4, {

      cbs: { domain: "cbs.com", firstSource: "cbs", source: "cbs", status: "failed", timestamp: BASE_TIME_MS - 1000 },
      nbc: { domain: "peacocktv.com", firstSource: "nbc", source: "nbc-peacock", status: "success", timestamp: BASE_TIME_MS - 2000 }
    });
    await loadHealthState(null, clock);

    assert.deepEqual(tuneOf(tuneOn("peacocktv.com", "nbc-peacock")), { source: "nbc-peacock", status: "success", timestamp: BASE_TIME_MS - 2000 },
      "the success is a played result on the source it names, read as current under the binding a tune reads it with");
    assert.deepEqual(tuneOf(tuneOn("cbs.com", "cbs")), { source: "cbs", status: "failed", timestamp: BASE_TIME_MS - 1000 }, "and the failure a failed one");

    const written = await writtenFile();

    assert.equal(written.schemaVersion, CURRENT_SCHEMA_VERSION, "the write stamps the current version");
    assert.equal(written.channels, undefined, "and carries no channel record");
    assert.deepEqual(written.sources, {

      "cbs": { domain: "cbs.com", results: [{ at: BASE_TIME_MS - 1000, outcome: "failed" }] },
      "nbc-peacock": { domain: "peacocktv.com", results: [{ at: BASE_TIME_MS - 2000, outcome: "played" }] }
    }, "each record is a result on its source, the converted entries naming no binding");
    assert.ok(written.migrationsApplied.includes("Keep each channel record as a result of the source it names"), "with the step's description in the audit trail");
  });

  test("records naming one source merge on it in time order, under the newest record's domain", async () => {

    // The newer record is listed first, so the merge orders by time rather than by the file's order.
    await writeChannelRecords(4, {

      "espn": { domain: "hulu.com", firstSource: "espn", source: "espn-hulu", status: "failed", timestamp: BASE_TIME_MS - 1000 },
      "espn-hulu": { domain: "old.hulu.com", firstSource: "espn-hulu", source: "espn-hulu", status: "success", timestamp: BASE_TIME_MS - 2000 }
    });
    await loadHealthState(null, clock);

    assert.deepEqual((await writtenFile()).sources, { "espn-hulu": { domain: "hulu.com", results: [ { at: BASE_TIME_MS - 2000, outcome: "played" },
      { at: BASE_TIME_MS - 1000, outcome: "failed" } ] } }, "two results on the source, oldest first, kept under the newest record's domain");
  });

  test("a converted entry keeps its results when its next write stamps the binding that write reads", async () => {

    await writeChannelRecords(4, { cbs: { domain: "cbs.com", firstSource: "cbs", source: "cbs", status: "failed", timestamp: BASE_TIME_MS - 1000 } });
    await loadHealthState(null, clock);

    markSourcePlayed("cbs", tuneOn("cbs.com", "cbs"), false);

    assert.deepEqual(await persistedSource("cbs"), { binding: tuningOf(CHANNEL), domain: "cbs.com", results: [ { at: BASE_TIME_MS - 1000, outcome: "failed" },
      { at: BASE_TIME_MS, outcome: "played" } ] }, "the converted result stands beside the new one under the binding the write read");
  });
});

describe("the schema 7 step over the source bindings", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("gives the profile each binding names its current name, a current builtin name the custom name, and leaves a binding it cannot read " +
    "as it stands", async () => {

    // Each binding is tuningOf's composition for the channel's URL and a profile, the form a v6 file holds, beside two a hand edit could leave.
    const bound = (profile: string | undefined): string => tuningOf({ ...CHANNEL, profile });
    const results = [{ at: BASE_TIME_MS - 1000, outcome: "played" }];
    const bindings: Record<string, string> = {

      custom: bound("my-own"),
      former: bound("keyboardIframe"),
      introduced: bound("multiVideo"),
      malformed: "not a binding",
      none: bound(undefined),
      short: JSON.stringify([ null, "keyboardIframe" ])
    };
    const sources = Object.fromEntries(Object.entries(bindings).map(([ source, binding ]) => [ source, { binding, domain: "stub-health.test", results } ]));

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, domains: {}, loginAttempts: {}, schemaVersion: 6, sources }), "utf8");
    await loadHealthState(null, clock);
    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { schemaVersion: number; sources: Record<string, { binding?: string }> };

    assert.equal(written.schemaVersion, CURRENT_SCHEMA_VERSION, "the write stamps the current version");
    assert.deepEqual(Object.fromEntries(Object.entries(written.sources).map(([ source, entry ]) => [ source, entry.binding ])), {

      custom: bound("my-own"),
      former: bound("embeddedPlayer"),
      introduced: bound("multiVideo-custom"),
      malformed: "not a binding",
      none: bound(undefined),
      short: JSON.stringify([ null, "keyboardIframe" ])
    }, "the former name reads as the binding its channel composes, byte for byte, and only the bindings the step can read change");
  });

  test("keeps a source's results under the binding its channel composes after the profile takes its current name", async () => {

    const channel = { ...CHANNEL, profile: "embeddedPlayer" };
    const recorded = { binding: tuningOf({ ...CHANNEL, profile: "keyboardIframe" }), domain: "stub-health.test", results: [{ at: BASE_TIME_MS - 1000,
      outcome: "failed" }] };

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, domains: {}, loginAttempts: {}, schemaVersion: 6, sources: { [SOURCE]: recorded } }),
      "utf8");
    await loadHealthState(null, clock);

    markSourcePlayed(SOURCE, tuneOn("stub-health.test", SOURCE, channel), false);

    assert.deepEqual(await persistedSource(SOURCE), { binding: tuningOf(channel), domain: "stub-health.test", results: [ { at: BASE_TIME_MS - 1000,
      outcome: "failed" }, { at: BASE_TIME_MS, outcome: "played" } ] }, "the result recorded before the rename stands beside the new one");
  });
});
