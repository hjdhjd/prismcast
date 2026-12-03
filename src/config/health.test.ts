/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.test.ts: Unit tests for the source health, sign-in state and delivered-size tracking module. The module owns in-memory maps (each source's results, each
 * sign-in record's and each site's sign-in state, the automatic login attempt records, and delivered sizes) backed by debounced writes to health.json. Tests
 * focus on the read/write contract of the public API - including a source's results and the channel's tune read from them, the tri-state sign-in transitions
 * (verified / needsLogin / unknown) of a record and of a site, the status-aware TTL exemption, and the delivered-size records' own lifetime rule. The rows that
 * read health.json read it directly, the file store framework's own behavior is exercised in persistence.test.ts, and the schema migrations are exercised here
 * for the steps over the channel records, the source bindings and the sign-in state, and at the integration tier (test/e2e/persistence/health-state-persistence.test.ts).
 */
import type { HealthEvent, MarkedTune, SourceOutcome, SourceRead } from "./health.ts";
import { LOG, getPackageVersion } from "../utils/index.ts";
import { LOGIN_ATTEMPT_ENDS, LOGIN_ATTEMPT_STOPS, TV_EVERYWHERE_LOGIN_ENDS, TV_EVERYWHERE_LOGIN_STOPS, anySignInNeedsLogin, clearLoginAttempt, clearSignInNeedsLogin,
  clearTvEverywhereLoginNotes, endLoginAttempt, endLoginAttemptTooSlow, endTvEverywhereLogin, flushHealthStateNow, getChromeVersionRecord, getHealthSnapshot,
  getLearnedSize, getLinkEntry, getLoginAttemptEnd, getLoginAttemptSlowTries, getSignInState, getSignInsWithStoppedLoginAttempts, getSubjectsNeedingLogin,
  getSubjectsWithTvEverywhereLoginEnds, getSubjectsWithTvEverywhereLoginStops, isHealthStateLoaded, isLoginAttemptStanding, isLoginAttemptStop,
  liftTvEverywhereLoginEnd, liftTvEverywhereLoginEndForRetry, listDeliveredSizeSources, loadHealthState, markSignInNeedsLogin, markSignInVerified, markSourceFailed,
  markSourcePlayed, noteChromeLaunchVersion, noteTvEverywhereLoginProvider, raiseDeliveredSize, readChannelTune, readSourceBand, readSourceDelivery,
  recordDeliveredFrameRate, recordDeliveredSize, recordLoginAttempt, recordSourceDelivery, recordTvEverywhereLoginStart, subscribeToHealth } from "./health.ts";
import { SERVICE_ASKS, sameSignInSubject } from "../types/index.ts";
import { SIGN_INS, getSignInForDomain } from "../providers/index.ts";
import type { SignIn, SignInSubject } from "../types/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { firstOf, withTempDir } from "../testing.helpers.ts";
import { getDefinedSourceKeys, isPredefinedChannelDisabled } from "./userChannels.ts";
import { getHealthFilePath, initializeDataDir } from "./paths.ts";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { CONFIG } from "./index.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import type { SourceBand } from "./health.shared.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { buildServiceGroups } from "./services.ts";
import { makeSignIn } from "../providers/index.helpers.ts";
import { tuningOf } from "./channelIdentity.ts";
import { useHealthStoreOnClock } from "./health.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// The module's write debounce, restated here because it is private to health.ts. The rows that drive a flush advance by exactly this window.
const FLUSH_DELAY_MS = 2000;

// The schema version health.ts writes, restated here because it is private to health.ts. A row writing a file at this version reads it with no migration run.
const CURRENT_SCHEMA_VERSION = 9;

// The source a row's tune reaches, unless the row names its own.
const SOURCE = "first-source";

// The channel a row's tune reaches its source as, whose binding the source's results are recorded under, unless the row names its own.
const CHANNEL: MarkedTune["channel"] = { url: "https://www.stub-health.test/live" };

// The same source under another binding, as a profile edit or a request's profile override leaves it.
const OTHER_BINDING: MarkedTune["channel"] = { ...CHANNEL, profile: "stub-profile" };

/**
 * Names a site's sign-in subject, the subject a site no sign-in record holds keeps its state under. The rows' domains are hosts no record holds.
 * @param domain - The site's registrable domain.
 * @returns The site's subject.
 */
function site(domain: string): SignInSubject {

  return { domain, kind: "site" };
}

/**
 * Names a sign-in record's subject by its id, the subject a record keeps its state under. The store reads a subject's id as given, so a row names any id.
 * @param id - The record's id.
 * @returns The record's subject.
 */
function signInOf(id: string): SignInSubject {

  return { id, kind: "signIn" };
}

/**
 * Builds what a result names: a source on a domain, tuned as a channel whose binding the result is recorded under.
 * @param domain - The registrable domain of the source's URL.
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

// The maps of health.json a row reads back: each sign-in record's entry and each site's, and each source's.
interface WrittenHealth {

  signIns: Record<string, { attempt?: unknown; state?: unknown }>;
  sites: Record<string, { state?: unknown }>;
  sources: Record<string, unknown>;
}

/**
 * Reads health.json as the file stands, with no flush of its own.
 * @returns The file's maps.
 */
async function readWritten(): Promise<WrittenHealth> {

  return JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth;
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

describe("markSignInVerified", () => {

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

  test("marks a site or a sign-in record verified without recording any source's result", () => {

    markSignInVerified(site("just-domain.test"));
    markSignInVerified(signInOf("just-record"));

    // A mark is a verified entry stamped at the store's clock, in the map its subject's kind keeps.
    assert.deepEqual(getSignInState(site("just-domain.test")), { status: "verified", timestamp: BASE_TIME_MS }, "the site reads verified");
    assert.deepEqual(getSignInState(signInOf("just-record")), { status: "verified", timestamp: BASE_TIME_MS }, "and so does the record");
    assert.deepEqual(getHealthSnapshot().sources, {}, "and no source holds a result");
  });

  test("keeps a sign-in record's state and a site's apart, though the site's domain spells the record's id", () => {

    markSignInVerified(signInOf("shared-key"));
    markSignInNeedsLogin(site("shared-key"));

    assert.deepEqual(getSignInState(signInOf("shared-key")), { status: "verified", timestamp: BASE_TIME_MS }, "the record keeps its own state");
    assert.deepEqual(getSignInState(site("shared-key")), { status: "needsLogin", timestamp: BASE_TIME_MS }, "and the site its own");
  });

  test("emits a healthChanged event with empty channelKey naming the subject", () => {

    let captured: Partial<HealthEvent> | undefined;
    const unsubscribe = subscribeToHealth((event) => {

      captured = event;
    });

    try {

      markSignInVerified(signInOf("stub-record"));
      assert.equal(captured?.channelKey, "");
      assert.deepEqual(captured.subject, signInOf("stub-record"));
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

describe("getSignInState", () => {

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

  test("returns null when the subject has no recorded state", () => {

    assert.equal(getSignInState(site("never-auth.test")), null, "a site with no state");
    assert.equal(getSignInState(signInOf("never-auth")), null, "and a record with none");
  });

  test("returns null when a verified entry is older than TTL, a record's and a site's alike", () => {

    markSignInVerified(site("ttl-domain-test"));
    markSignInVerified(signInOf("ttl-record"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(getSignInState(site("ttl-domain-test")), null, "the site's verified state expired");
    assert.equal(getSignInState(signInOf("ttl-record")), null, "and so did the record's");
  });

  test("returns a needs-sign-in entry past the TTL window (needsLogin is exempt from expiry)", () => {

    /* TTL-exemption assertion for the single-key read path. The scenario ages a needsLogin entry past HEALTH_TTL and reads it: the read enters getSignInState's
     * isSignInStateExpired guard, whose status === "verified" conjunct is the mutation under test - if the predicate dropped the status check (expiring every
     * entry by age alone), the read would return null and delete the entry.
     */
    markSignInNeedsLogin(site("ttl-exempt-domain-test"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getSignInState(site("ttl-exempt-domain-test")), { status: "needsLogin", timestamp: BASE_TIME_MS },
      "needsLogin entry survives past the TTL with its original timestamp");
  });
});

describe("markSignInNeedsLogin", () => {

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

    markSignInNeedsLogin(site(domain));

    assert.deepEqual(getSignInState(site(domain)), { status: "needsLogin", timestamp: BASE_TIME_MS });
  });

  test("overwrites an existing verified entry (a fresh auth wall trumps stale verification)", () => {

    /* Tri-state transition assertion: verified -> needsLogin. The scenario enters markSignInNeedsLogin with a verified entry already in the map; the unconditional
     * set on the state map there is the mutation under test - a guard that preserved existing verified entries would leave the read below green.
     */
    markSignInVerified(site("wall-after-verified.com"));
    markSignInNeedsLogin(site("wall-after-verified.com"));

    assert.equal(getSignInState(site("wall-after-verified.com"))?.status, "needsLogin", "the wall observation overwrites the verified entry");
  });

  test("emits a healthChanged event with empty channelKey and the needsLogin status", () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSignInNeedsLogin(site("needs-login-event.com"));
      markSignInNeedsLogin(signInOf("needs-login-record"));

      assert.equal(captured.length, 2, "exactly one event per call");
      assert.deepEqual(captured, [ { channelKey: "", status: "needsLogin", subject: site("needs-login-event.com"), timestamp: BASE_TIME_MS },
        { channelKey: "", status: "needsLogin", subject: signInOf("needs-login-record"), timestamp: BASE_TIME_MS } ], "each naming its subject");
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

      markSignInNeedsLogin(site(domain), { ask });

      assert.deepEqual(getSignInState(site(domain)), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, domain + " reads back with its ask");
    }

    await flushHealthStateNow();
    await loadHealthState(null, clock);

    for(const [ domain, ask ] of domains) {

      assert.deepEqual(getSignInState(site(domain)), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, domain + " keeps its ask through the flush and the reload");
      assert.ok(getSubjectsNeedingLogin().some((subject) => sameSignInSubject(subject, site(domain))), domain + " lists as needing login");
    }
  });

  test("a plain mark, a verified mark and a later plain mark each replace an entry carrying an ask with one carrying no ask key", () => {

    markSignInNeedsLogin(site(DOMAIN), { ask: "zipCode" });
    markSignInNeedsLogin(site(DOMAIN));

    assert.deepEqual(getSignInState(site(DOMAIN)), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a plain mark replaces it");

    markSignInNeedsLogin(site(DOMAIN), { ask: "zipCode" });
    markSignInVerified(site(DOMAIN));

    assert.deepEqual(getSignInState(site(DOMAIN)), { status: "verified", timestamp: BASE_TIME_MS }, "a verified mark replaces it");

    markSignInNeedsLogin(site(DOMAIN));

    assert.deepEqual(getSignInState(site(DOMAIN)), { status: "needsLogin", timestamp: BASE_TIME_MS }, "and a later plain mark carries no ask");
  });

  test("an ask SERVICE_ASKS does not hold, and an ask on a verified entry, load with no ask key, a record's and a site's alike", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {

        "unheld-ask": { state: { ask: "securityQuestion", status: "needsLogin", timestamp: BASE_TIME_MS } },
        "verified-ask": { state: { ask: "zipCode", status: "verified", timestamp: BASE_TIME_MS } }
      },
      sites: {

        "unheld-ask.test": { state: { ask: "securityQuestion", status: "needsLogin", timestamp: BASE_TIME_MS } },
        "verified-ask.test": { state: { ask: "zipCode", status: "verified", timestamp: BASE_TIME_MS } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    const loaded = { needsLogin: { status: "needsLogin", timestamp: BASE_TIME_MS }, verified: { status: "verified", timestamp: BASE_TIME_MS } } as const;
    const { signIns, sites } = getHealthSnapshot();

    assert.deepEqual({ signIns, sites }, {

      signIns: { "unheld-ask": loaded.needsLogin, "verified-ask": loaded.verified },
      sites: { "unheld-ask.test": loaded.needsLogin, "verified-ask.test": loaded.verified }
    }, "each entry loads as the store would write it, with no ask key");
  });
});

/* The TV provider link kind a site's needs-sign-in entry carries when a channel website's failed tune raised it at the site's link. It is written only with such
 * a mark and goes with the entry, so every row reads an entry whole, where a key planted with no value would show.
 */
describe("the needs-sign-in entry's TV provider link kind", () => {

  // The site the rows mark, a channel website no sign-in record holds.
  const DOMAIN = "link-kind.test";
  const SITE = site(DOMAIN);

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a link wall's mark carries the kind, read by the single-key read and the snapshot, and a mark given none carries no key", () => {

    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS }, "the single-key read carries the kind");
    assert.deepEqual(getHealthSnapshot().sites[DOMAIN], { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS }, "and so does the snapshot");

    markSignInNeedsLogin(site("no-kind.test"));
    markSignInNeedsLogin(site("no-kind-ask.test"), { ask: "zipCode" });

    assert.deepEqual(getSignInState(site("no-kind.test")), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a plain mark carries no kind key");
    assert.deepEqual(getSignInState(site("no-kind-ask.test")), { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "nor does an ask's mark");
  });

  test("a later mark of the other kind takes the kind off, and a link wall's mark over it puts the kind back", () => {

    markSignInNeedsLogin(SITE, { providerLink: true });
    markSignInNeedsLogin(SITE);

    assert.deepEqual(getSignInState(SITE), { status: "needsLogin", timestamp: BASE_TIME_MS }, "a mark at the site's own sign-in takes it off");

    clock.advance(1000);
    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS + 1000 }, "and a link wall's mark puts it back");
  });

  test("a dismissal and a verified mark each take the kind with the flag", () => {

    markSignInNeedsLogin(SITE, { providerLink: true });
    clearSignInNeedsLogin(SITE);

    assert.equal(getSignInState(SITE), null, "the dismissal takes the flag and its kind");

    markSignInNeedsLogin(SITE, { providerLink: true });
    markSignInVerified(SITE);

    assert.deepEqual(getSignInState(SITE), { status: "verified", timestamp: BASE_TIME_MS }, "and a verified mark replaces the flag and its kind with no kind key");
  });

  test("the kind survives a flush and a reload, and the load keeps it only as true on a needs-sign-in entry", async () => {

    markSignInNeedsLogin(SITE, { providerLink: true });

    await flushHealthStateNow();
    await loadHealthState(null, clock);

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS }, "a written kind loads back");

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {},
      sites: {

        "kind-false.test": { state: { providerLink: false, status: "needsLogin", timestamp: BASE_TIME_MS } },
        "kind-text.test": { state: { providerLink: "true", status: "needsLogin", timestamp: BASE_TIME_MS } },
        "kind-true.test": { state: { ask: "zipCode", providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS } },
        "kind-verified.test": { state: { providerLink: true, status: "verified", timestamp: BASE_TIME_MS } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getHealthSnapshot().sites, {

      "kind-false.test": { status: "needsLogin", timestamp: BASE_TIME_MS },
      "kind-text.test": { status: "needsLogin", timestamp: BASE_TIME_MS },
      "kind-true.test": { ask: "zipCode", providerLink: true, status: "needsLogin", timestamp: BASE_TIME_MS },
      "kind-verified.test": { status: "verified", timestamp: BASE_TIME_MS }
    }, "true is kept on a needs-sign-in entry, and any other value, or one on a verified entry, is left out");
  });
});

describe("clearSignInNeedsLogin", () => {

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

  test("removes a needs-sign-in entry, returning the subject to unknown, and emits a change event", () => {

    /* Tri-state transition assertion: needsLogin -> unknown (the user's dismissal). The scenario enters clearSignInNeedsLogin with a needsLogin entry, so the
     * status guard passes and removeSignInState's delete is the mutation under test - without the delete, the read below would still see the flag. The event
     * assertion locks in the removal notification the health bridge relies on to re-render affected rows.
     */
    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSignInNeedsLogin(site("clear-flag.com"));

      captured.length = 0;

      clearSignInNeedsLogin(site("clear-flag.com"));

      assert.equal(getSignInState(site("clear-flag.com")), null, "the entry is removed");
      assert.equal(captured.length, 1, "exactly one event per removal");

      const removalEvent = firstOf(captured, "removal event");

      assert.equal(removalEvent.channelKey, "", "removal events carry an empty channelKey");
      assert.deepEqual(removalEvent.subject, site("clear-flag.com"), "removal events carry the subject");
      assert.equal(removalEvent.status, "failed", "and the removal's own status");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on a verified entry (a dismissal never deletes verification)", () => {

    /* The status guard is the mutation under test: the scenario enters clearSignInNeedsLogin with a verified entry, so the needsLogin comparison fails and
     * removeSignInState must never run. Without the guard, dismissing the login alert of a service that reads verified would erase legitimate verified state.
     */
    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markSignInVerified(site("clear-verified.com"));

      captured.length = 0;

      clearSignInNeedsLogin(site("clear-verified.com"));

      assert.deepEqual(getSignInState(site("clear-verified.com")), { status: "verified", timestamp: BASE_TIME_MS }, "verified entry untouched");
      assert.equal(captured.length, 0, "no event fires when nothing changes");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on an unknown subject (no entry, no event)", () => {

    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      clearSignInNeedsLogin(site("never-flagged.test"));
      clearSignInNeedsLogin(signInOf("never-flagged"));

      assert.equal(captured.length, 0, "no event fires for an absent entry");
    } finally {

      unsubscribe();
    }
  });
});

describe("getSubjectsNeedingLogin", () => {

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

    markSignInNeedsLogin(site("reader-flagged-a.com"));
    markSignInVerified(site("reader-verified.com"));
    markSignInNeedsLogin(site("reader-flagged-b.com"));
    markSignInNeedsLogin(signInOf("reader-record"));
    markSignInVerified(signInOf("reader-verified-record"));

    assert.deepEqual(getSubjectsNeedingLogin(), [ signInOf("reader-record"), site("reader-flagged-a.com"), site("reader-flagged-b.com") ],
      "the records first, then the sites");
  });

  test("keeps a needs-sign-in subject past the TTL window and drops it once it clears", () => {

    markSignInNeedsLogin(site("reader-aged.com"));
    markSignInNeedsLogin(site("reader-verified-later.com"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getSubjectsNeedingLogin(), [ site("reader-aged.com"), site("reader-verified-later.com") ], "needs-sign-in entries never age out");

    clearSignInNeedsLogin(site("reader-aged.com"));
    markSignInVerified(site("reader-verified-later.com"));

    assert.deepEqual(getSubjectsNeedingLogin(), [], "a dismissal and a verified overwrite each take a subject off the list");
  });

  test("answers an empty list when no subject needs sign-in", () => {

    assert.deepEqual(getSubjectsNeedingLogin(), []);
  });

  test("the any-subject read answers true while a record or a site needs sign-in, and false otherwise", () => {

    assert.equal(anySignInNeedsLogin(), false, "nothing is flagged");

    markSignInVerified(signInOf("any-verified"));
    markSignInVerified(site("any-verified.test"));

    assert.equal(anySignInNeedsLogin(), false, "a verified state flags nothing");

    for(const subject of [ signInOf("any-record"), site("any-site.test") ]) {

      markSignInNeedsLogin(subject);

      assert.equal(anySignInNeedsLogin(), true, "a flagged " + subject.kind + " reads true");

      clearSignInNeedsLogin(subject);

      assert.equal(anySignInNeedsLogin(), false, "and its dismissal false again");
    }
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

  test("returns each source's newest result, each sign-in record's state and each site's", () => {

    markSourceFailed("snap-channel", tuneOn("snap.com", "snap-source"), "failed");
    clock.advance(1000);
    markSourcePlayed("snap-channel", tuneOn("snap.com", "snap-source"), null);
    markSignInVerified(site("only-domain.com"));
    markSignInNeedsLogin(signInOf("only-record"), { ask: "zipCode" });

    // Lock the shape of the snapshot. The maps are objects keyed by source, by record id and by site domain; a source's value is its newest result, and a
    // record's or a site's its status-bearing entry.
    assert.deepEqual(getHealthSnapshot(), {

      signIns: { "only-record": { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS + 1000 } },
      sites: { "only-domain.com": { status: "verified", timestamp: BASE_TIME_MS + 1000 } },
      sources: { "snap-source": { at: BASE_TIME_MS + 1000, outcome: "played" } }
    });
  });

  test("includes a needs-sign-in entry past the TTL window (needsLogin is exempt from the snapshot prune)", () => {

    /* TTL-exemption assertion for the bulk prune path. getHealthSnapshot calls pruneExpiredEntries before serializing; the state maps' isSignInStateExpired call is
     * the mutation under test - an age-only predicate there would delete the aged needsLogin entry and the snapshot below would omit it.
     */
    markSignInNeedsLogin(site("snap-needs-login.test"));
    markSignInNeedsLogin(signInOf("snap-needs-login"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    const { signIns, sites } = getHealthSnapshot();

    assert.deepEqual(sites["snap-needs-login.test"], { status: "needsLogin", timestamp: BASE_TIME_MS }, "the aged needsLogin site survives the snapshot prune");
    assert.deepEqual(signIns["snap-needs-login"], { status: "needsLogin", timestamp: BASE_TIME_MS }, "and so does the aged needsLogin record");
  });

  test("excludes stale entries (older than TTL) from the snapshot", () => {

    markSourcePlayed("stale-channel", tuneOn("stale.com", "stale-source"), site("stale.com"));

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

    markSourcePlayed("sub-test-1", tuneOn("x.com"), site("x.com"));
    assert.equal(calls, 1, "subscribed callback fired");

    unsubscribe();

    markSourcePlayed("sub-test-2", tuneOn("x.com"), site("x.com"));
    assert.equal(calls, 1, "after unsubscribe, callback no longer fires");
  });
});

describe("expired-entry pruning (memory hygiene)", () => {

  let clock: TestClock;

  beforeEach(() => {

    // Each row below establishes the store itself, in its own data directory, so the shared setup is only the clock those establishments are handed.
    clock = new TestClock(BASE_TIME_MS);
  });

  test("getHealthSnapshot excludes expired results and sign-in states from its result", async () => {

    // The snapshot is a read-side chokepoint that both filters its own result and prunes the live maps. The directly observable, isolated behavior is the result
    // exclusion: an entry aged past the 7-day TTL must not appear in the returned snapshot. The pruning of the live maps it performs as a side effect is proven on disk
    // by the dedicated flush tests below, which read the persisted file rather than the snapshot result.
    const dispose = await useHealthStoreOnClock(clock);

    try {

      const channelKey = "prune-snap-channel-" + String(Math.random());
      const recordId = "prune-snap-record-" + String(Math.random());

      markSourcePlayed(channelKey, tuneOn("prune-snap.test", channelKey), signInOf(recordId));

      // Age both entries one day past the 7-day TTL so the next snapshot reads them as expired and prunes them.
      clock.advance((7 * 24 * 60 * 60 * 1000) + (24 * 60 * 60 * 1000));

      const expiredSnapshot = getHealthSnapshot();

      assert.equal(expiredSnapshot.sources[channelKey], undefined, "expired source excluded from snapshot");
      assert.equal(expiredSnapshot.signIns[recordId], undefined, "expired sign-in state excluded from snapshot");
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

      markSourcePlayed(channelKey, tuneOn("prune-single.com", channelKey), null);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      // An expired single-key read returns null.
      assert.equal(tuneOf(tuneOn("prune-single.com", channelKey)), null, "expired single-key read returns null");

      // Mark a fresh key inside the current (post-tick) window so the flush has a reason to write and the fresh key survives.
      markSourcePlayed(freshChannel, tuneOn("fresh.com", freshChannel), null);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

      assert.equal(written.sources[channelKey], undefined, "the expired key is not persisted");
      assert.ok(written.sources[freshChannel], "the fresh key marked after the expired read survives the flush");
    });
  });

  test("an expired single-key sign-in read returns null, and the expired entry is never persisted", async () => {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadHealthState(null, clock);

      const recordId = "prune-single-record-" + String(Math.random());
      const freshRecord = "prune-single-fresh-record-" + String(Math.random());

      markSignInVerified(signInOf(recordId));

      clock.advance(8 * 24 * 60 * 60 * 1000);

      // An expired single-key sign-in read returns null (and drops the touched key from the live map).
      assert.equal(getSignInState(signInOf(recordId)), null, "expired single-key sign-in read returns null");

      markSignInVerified(signInOf(freshRecord));

      await flushHealthStateNow();

      const written = await readWritten();

      assert.equal(written.signIns[recordId], undefined, "the expired record's entry is not persisted");
      assert.ok(written.signIns[freshRecord], "the fresh record marked after the expired read survives the flush");
    });
  });

  test("a needs-sign-in entry aged past the TTL still persists through the flush prune (needsLogin is exempt)", async () => {

    /* TTL-exemption assertion for the write-chokepoint prune path. writeHealthState calls pruneExpiredEntries before serializing; the state maps'
     * isSignInStateExpired call is the mutation under test - an age-only predicate there would shed the aged needsLogin entry and the on-disk readback below
     * would miss it. A verified entry aged identically is asserted absent in the same write, proving the exemption branches on status rather than skipping the
     * prune entirely.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadHealthState(null, clock);

      const flaggedRecord = "flush-exempt-needs-login-" + String(Math.random());
      const verifiedRecord = "flush-exempt-verified-" + String(Math.random());

      markSignInNeedsLogin(signInOf(flaggedRecord));
      markSignInVerified(signInOf(verifiedRecord));

      clock.advance(8 * 24 * 60 * 60 * 1000);

      await flushHealthStateNow();

      const written = await readWritten();

      assert.deepEqual(written.signIns[flaggedRecord], { state: { status: "needsLogin", timestamp: BASE_TIME_MS } }, "aged needsLogin entry persists");
      assert.equal(written.signIns[verifiedRecord], undefined, "the identically-aged verified entry is pruned, leaving no entry for the record");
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
      const expiredRecord = "flush-expired-record-" + String(Math.random());
      const freshRecord = "flush-fresh-record-" + String(Math.random());

      // Mark the soon-to-expire entries first, then advance the clock past the TTL, then mark the fresh entries so only the latter remain inside the window at flush.
      markSourcePlayed(expiredChannel, tuneOn("flush-expired.test", expiredChannel), signInOf(expiredRecord));

      clock.advance(8 * 24 * 60 * 60 * 1000);

      markSourcePlayed(freshChannel, tuneOn("flush-fresh.test", freshChannel), signInOf(freshRecord));

      await flushHealthStateNow();

      const written = await readWritten();

      assert.equal(written.sources[expiredChannel], undefined, "expired source must not be persisted");
      assert.equal(written.signIns[expiredRecord], undefined, "expired sign-in state must not be persisted");
      assert.ok(written.sources[freshChannel], "fresh source persisted");
      assert.ok(written.signIns[freshRecord], "fresh sign-in state persisted");
    });
  });

  test("a verified state past the TTL drops at the load, a record's and a site's, and a site's at the write's prune and at the snapshot's, while a needs-sign-in " +
    "state stands", async (t) => {

    /* A site's state ages as a sign-in record's does, so each prune walks the site map too. The load reads a file holding an aged verified site, a fresh one,
     * an aged needs-sign-in one and an aged verified record; then a site verified after the load ages past the TTL with no read of it, and the write's prune and
     * the snapshot's each shed it. The site left holding nothing takes no entry in the written map. Every read of a record's state prunes or tests its age, so
     * the load's count line is what tells an aged record dropped at the load from one the load kept.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const aged = BASE_TIME_MS - (8 * 24 * 60 * 60 * 1000);

      await writeFile(getHealthFilePath(), JSON.stringify({

        deliveredSizes: {},
        schemaVersion: CURRENT_SCHEMA_VERSION,
        signIns: { "aged-record": { state: { status: "verified", timestamp: aged } } },
        sites: {

          "aged-flag.test": { state: { status: "needsLogin", timestamp: aged } },
          "aged-site.test": { state: { status: "verified", timestamp: aged } },
          "fresh-site.test": { state: { status: "verified", timestamp: BASE_TIME_MS } }
        },
        sources: {}
      }), "utf8");

      await loadHealthState(null, clock);

      assert.deepEqual(info.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Loaded health state")).map((call) => call.arguments.slice(1)),
        [[ 0, 2 ]], "the load counted the fresh site and the aged flag alone, having dropped the aged verified record and site");
      assert.deepEqual(Object.keys(getHealthSnapshot().sites), [ "aged-flag.test", "fresh-site.test" ], "the load dropped the aged verified site alone");

      markSignInVerified(site("write-aged.test"));
      clock.advance(8 * 24 * 60 * 60 * 1000);

      await flushHealthStateNow();

      const written = await readWritten();

      assert.deepEqual(written.sites, { "aged-flag.test": { state: { status: "needsLogin", timestamp: aged } } },
        "the write's prune shed every aged verified site, leaving no entry for any of them, and kept the needs-sign-in one");

      // The mark's debounce writes while the state is fresh, so the snapshot's own prune is what sheds it once it ages.
      markSignInVerified(site("snapshot-aged.test"));
      clock.advance(8 * 24 * 60 * 60 * 1000);

      assert.deepEqual(getHealthSnapshot().sites, { "aged-flag.test": { status: "needsLogin", timestamp: aged } }, "and the snapshot's prune shed the site aged since");

      await flushHealthStateNow();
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
    markSourcePlayed("debounce-first", tuneOn("debounce.com", "debounce-first"), null);
    markSourcePlayed("debounce-second", tuneOn("debounce.com", "debounce-second"), null);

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

    markSourcePlayed("pre-load-mark", tuneOn("pre-load.com"), null);

    assert.equal(clock.pending, 2, "the mark armed a flush and its source's lapse on the establishment's clock");

    await loadHealthState(null, successor);

    assert.equal(clock.pending, 0, "the load retired the arm the previous registry held, and the lapse with it");
    assert.equal(successor.pending, 0, "the load arms nothing of its own");
  });

  test("an immediate flush retires the armed debounce and writes the mark it carried", async () => {

    // flushHealthStateNow clears the pending arm before it writes, so a shutdown flush leaves no timer behind and the write carries the mark that armed it.
    markSourcePlayed("flush-now", tuneOn("flush-now.com", "flush-now"), null);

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

    markSourcePlayed("refused-flush", tuneOn("refused-flush.test", "refused-flush"), null);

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
  const VALID_FILE = JSON.stringify({ deliveredSizes: {}, schemaVersion: CURRENT_SCHEMA_VERSION, signIns: {}, sites: {}, sources: {} });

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

    markSourcePlayed("after-unclean-load", tuneOn("after-unclean-load.test", "after-unclean-load"), site("after-unclean-load.test"));

    return flushHealthStateNow();
  }

  test("a load that meets health.json as a directory writes nothing once a valid file takes its place, until a clean load, and warns once", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await mkdir(getHealthFilePath());
    await loadHealthState(null, clock);

    assert.equal(await markOverValidFile(), false, "the flush after the unclean load wrote nothing");
    assert.equal(await readFile(getHealthFilePath(), "utf8"), VALID_FILE, "and left the file that came back byte-identical");

    await loadHealthState(null, clock);

    markSourcePlayed("after-clean-load", tuneOn("after-clean-load.test", "after-clean-load"), site("after-clean-load.test"));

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

  test("a load drops a malformed sign-in state, an entry that is no entry and a malformed source entry, keeps the well-formed ones, and resolves", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {

        "record-bogus": { state: { status: "pending", timestamp: BASE_TIME_MS } },
        "record-good": { state: { status: "verified", timestamp: BASE_TIME_MS } },
        "record-null": { state: null },
        "record-number": 7
      },
      sites: {

        "domain-bogus.test": { state: { status: "pending", timestamp: BASE_TIME_MS } },
        "domain-good.test": { state: { status: "needsLogin", timestamp: BASE_TIME_MS } },
        "domain-null.test": null,
        "domain-string.test": "verified"
      },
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

      signIns: { "record-good": { status: "verified", timestamp: BASE_TIME_MS } },
      sites: { "domain-good.test": { status: "needsLogin", timestamp: BASE_TIME_MS } },
      sources: { wellFormed: { at: BASE_TIME_MS, outcome: "played" } }
    }, "only the well-formed entries load");
    assert.deepEqual([ "record-bogus", "record-good", "record-number", "record-null" ].map((id) => getLoginAttemptEnd(makeSignIn({}, { id }))),
      [ null, null, null, null ], "and no entry holding no attempt record loads one");
  });

  test("a version 1 file whose domains is a string, and a current file whose maps are an array and a string, load as empty maps", async () => {

    // A version 1 file runs every sign-in state conversion over its domains, so a map the parser handed through as a string would throw inside that migration.
    await writeFile(getHealthFilePath(), JSON.stringify({ channels: {}, domains: "not-a-map", schemaVersion: 1 }), "utf8");

    await assert.doesNotReject(loadHealthState(null, clock), "the version 1 file loads");
    assert.deepEqual(getHealthSnapshot(), { signIns: {}, sites: {}, sources: {} }, "with empty maps");

    // A current file runs no migration, so the parser alone stands between these maps and the load's walk over them.
    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: [{ domain: "array.test", sizes: [{ height: 720, width: 1280 }] }],
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: [{ state: { status: "verified", timestamp: BASE_TIME_MS } }],
      sites: "verified",
      sources: [{ domain: "array.test", results: [{ at: BASE_TIME_MS, outcome: "played" }] }]
    }), "utf8");

    await assert.doesNotReject(loadHealthState(null, clock), "the current file loads");
    assert.deepEqual(getHealthSnapshot(), { signIns: {}, sites: {}, sources: {} }, "with empty source and sign-in state maps");
    assert.deepEqual(listDeliveredSizeSources(), [], "and an empty delivered-size map");
  });
});

/* The automatic login attempt record: written at once before its verb answers true, standing through every mark, the dismissal, the TTL and the prune, ended
 * by a stop only while it stands, and lifted only by its remover. The rows read it through the verb answering false while one stands, through the end reader,
 * and through health.json, read after a write that copied the maps once the step under test had run.
 */
describe("the automatic login attempt record", () => {

  // The sign-in record each row records its attempt on, and its subject, the one its state is kept under.
  const RECORD = makeSignIn({ guideUrl: "https://www.attempt.test/", label: "Attempt Service", slug: "attempt" });
  const SIGN_IN = signInOf(RECORD.id);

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
   * Names a sign-in record double by its id, for the rows whose records a file names.
   * @param id - The record's id.
   * @returns The record double.
   */
  function recordOf(id: string): SignIn {

    return makeSignIn({}, { id });
  }

  /**
   * Reads the attempt records a written sign-in map holds, each by its record's id, leaving out an entry that holds none.
   * @param signIns - The written sign-in map, or undefined when the file holds none.
   * @returns The attempt records, or undefined when the file holds no sign-in map.
   */
  function attemptsOf(signIns: WrittenHealth["signIns"] | undefined): Record<string, unknown> | undefined {

    return (signIns === undefined) ? undefined : Object.fromEntries(Object.entries(signIns).filter(([ , entry ]) => ("attempt" in entry))
      .map(([ id, { attempt } ]) => [ id, attempt ]));
  }

  /**
   * Reads the login attempt records health.json holds, as the file stands, with no flush of its own.
   * @returns The written records, or undefined when the file holds no sign-in map.
   */
  async function writtenAttempts(): Promise<Record<string, unknown> | undefined> {

    return attemptsOf((await readWritten()).signIns);
  }

  /**
   * Marks an unrelated source played and flushes, so health.json holds a write that copied the maps after the step a row just ran, and answers the records it
   * carried. The mark's own presence in the file is what shows the write came after the step, whichever write carried it: the flush's, or a debounce the row's
   * clock fired.
   * @returns The records health.json holds after the flush.
   */
  async function attemptsAfterWrite(): Promise<Record<string, unknown> | undefined> {

    const sourceKey = "unrelated-" + String(Math.random());

    markSourcePlayed(sourceKey, tuneOn("unrelated.test", sourceKey), null);

    await flushHealthStateNow();

    const written = await readWritten();

    assert.ok(written.sources[sourceKey], "precondition: health.json holds a write that copied the maps after the step");

    return attemptsOf(written.signIns);
  }

  test("answers true for a new record, false while it stands, and true again once it is lifted", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "a new record lands");
    assert.equal(await recordLoginAttempt(RECORD), false, "a standing record refuses another attempt");

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "a lifted record allows the next one");
  });

  test("health.json holds the record the moment the verb answers true, with no flush between", async () => {

    // The first flush puts the file in place, so a record the verb left to the debounce reads absent below rather than failing the read.
    await flushHealthStateNow();

    assert.equal(await recordLoginAttempt(RECORD), true, "the record landed");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and the file holds it, unfinished, with nothing flushed after the answer");
  });

  test("two calls in one turn give one true", async () => {

    assert.deepEqual(await Promise.all([ recordLoginAttempt(RECORD), recordLoginAttempt(RECORD) ]), [ true, false ]);
  });

  test("answers false when its record is lifted before its write copies the maps, and a record set in its place answers true", async () => {

    // The lift runs in the same turn as the call, after the set and before the write the call awaits copies the maps, so that write carries no record.
    const lifted = recordLoginAttempt(RECORD);

    clearLoginAttempt(RECORD);

    assert.equal(await lifted, false, "a record lifted before its write answers false");
    assert.deepEqual(await writtenAttempts(), {}, "and health.json holds no record");

    const earlier = recordLoginAttempt(RECORD);

    clearLoginAttempt(RECORD);

    const later = recordLoginAttempt(RECORD);

    assert.deepEqual(await Promise.all([ earlier, later ]), [ false, true ], "only the record standing at the answer answers true");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and health.json holds it, unfinished");
  });

  test("a source play, a verified mark, a needs-sign-in mark and a snapshot each leave the record standing", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");

    markSourcePlayed("attempt-source", tuneOn("attempt.test", "attempt-source"), SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "a source play, which verifies the sign-in, leaves it");

    markSignInVerified(SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "a verified mark leaves it");

    markSignInNeedsLogin(SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "a needs-sign-in mark leaves it");

    getHealthSnapshot();

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "the snapshot's prune leaves it");
    assert.equal(await recordLoginAttempt(RECORD), false, "and the record still stands in memory");
  });

  test("the dismissal of the sign-in's needs-sign-in flag leaves the record standing", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");

    markSignInNeedsLogin(SIGN_IN);
    clearSignInNeedsLogin(SIGN_IN);

    assert.equal(getSignInState(SIGN_IN), null, "precondition: the dismissal removed the sign-in's entry");
    assert.equal(await recordLoginAttempt(RECORD), false, "the record still stands");

    // The dismissal armed the debounce, so the flush writes the maps as the dismissal left them.
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the dismissal");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and the file still holds it");
  });

  test("a verified entry's expiry leaves the record standing through the single-key read, the snapshot and a flush", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");

    markSignInVerified(SIGN_IN);
    clock.advance(PAST_TTL_MS);

    assert.equal(getSignInState(SIGN_IN), null, "precondition: the single-key read expired the verified entry");
    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "the record survives the read's deletion");

    getHealthSnapshot();

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "and the snapshot's prune");
    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "unfinished" } }, "and the write chokepoint's prune");
  });

  test("answers false after a load that met health.json as a directory, and after one that met an unparseable file with no backup", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The load's lines are not under test here. */ });

    await mkdir(getHealthFilePath());
    await loadHealthState(null, clock);

    assert.equal(await recordLoginAttempt(RECORD), false, "a load that could not read the file allows no attempt");

    await rm(getHealthFilePath(), { force: true, recursive: true });
    await writeFile(getHealthFilePath(), "this-is-not-valid-json", "utf8");
    await loadHealthState(null, clock);

    assert.equal(await recordLoginAttempt(RECORD), false, "and neither does a load that found no usable copy of it");
  });

  test("answers false when the write is refused, keeps the record in memory, and a later write carries it", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // The first flush lands a write, so the version a refused write leaves standing is a landed one rather than none at all.
    assert.equal(await flushHealthStateNow(), true, "precondition: a write landed");

    await rm(getHealthFilePath(), { force: true });
    await mkdir(getHealthFilePath());

    assert.equal(await recordLoginAttempt(RECORD), false, "a write the store refuses answers false");
    assert.ok(warn.mock.calls.some((call) => call.arguments[0] === "Failed to write health state: %s."), "and the refusal is reported in the write's own line");
    assert.equal(await recordLoginAttempt(RECORD), false, "the record stands in memory, so the process makes no further attempt on the sign-in");

    await rm(getHealthFilePath(), { force: true, recursive: true });

    assert.equal(await flushHealthStateNow(), true, "the next write lands once the file can be written");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and carries the record");
  });

  test("a record beside an armed debounce lands at once and carries the change the debounce held", async () => {

    // The first flush puts the file in place, so what the record's write carried reads apart from a write the debounce left.
    await flushHealthStateNow();

    markSourcePlayed("armed-beside", tuneOn("armed-beside.test", "armed-beside"), null);

    assert.equal(clock.pending, 2, "precondition: the mark armed the debounce beside its source's lapse");
    assert.equal(await recordLoginAttempt(RECORD), true, "the record landed");
    assert.equal(clock.pending, 1, "the record's write retired the debounce, whose change it carried, leaving the lapse");

    const written = await readWritten();

    assert.deepEqual(written.signIns, { [RECORD.id]: { attempt: { end: "unfinished" } } }, "the file holds the record, alone in its sign-in's entry");
    assert.ok(written.sources["armed-beside"], "and the mark the debounce held");
  });

  test("lifting a record arms the debounce, and the next flush writes the maps without it, while lifting none arms nothing", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(clock.pending, 0, "precondition: nothing is armed");

    clearLoginAttempt(recordOf("never-recorded"));

    assert.equal(clock.pending, 0, "lifting a record that never stood arms nothing");

    clearLoginAttempt(RECORD);

    assert.equal(clock.pending, 1, "lifting the record armed the debounce");
    assert.equal(await flushHealthStateNow(), true, "the flush wrote the lift");
    assert.deepEqual(await writtenAttempts(), {}, "and the file no longer holds the record");
  });

  test("each end LOGIN_ATTEMPT_ENDS holds but too slow loads as itself, and an end it does not hold or a value that is no record loads as unfinished and stands",
    async () => {

      const members = Object.fromEntries(LOGIN_ATTEMPT_ENDS.filter((end) => end !== "tooSlow").map((end) => [ "member-" + end, { end } ]));
      const attempts = { ...members, "not-a-record": 7, "null-record": null, "unknown-end": { end: "stoppedByTheOwner" } };

      await writeFile(getHealthFilePath(), JSON.stringify({

        deliveredSizes: {},
        schemaVersion: CURRENT_SCHEMA_VERSION,
        signIns: Object.fromEntries(Object.entries(attempts).map(([ id, attempt ]) => [ id, { attempt } ])),
        sites: {},
        sources: {}
      }), "utf8");

      await loadHealthState(null, clock);

      const ids = Object.keys(attempts);

      assert.deepEqual(await Promise.all(ids.map(async (id) => recordLoginAttempt(recordOf(id)))), ids.map(() => false), "every record stands after the load");
      assert.deepEqual(await attemptsAfterWrite(), { ...members, "not-a-record": { end: "unfinished" }, "null-record": { end: "unfinished" },
        "unknown-end": { end: "unfinished" } }, "each member loads as itself, and the rest as unfinished");
    });

  test("a too-slow record loads with its whole count or a count of 1, stands for nothing, and an unfinished record carrying a count loads with none", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {

        "counted": { attempt: { end: "tooSlow", slowTries: 4 } },
        "fractional-count": { attempt: { end: "tooSlow", slowTries: 2.5 } },
        "no-count": { attempt: { end: "tooSlow" } },
        "text-count": { attempt: { end: "tooSlow", slowTries: "3" } },
        "unfinished-with-count": { attempt: { end: "unfinished", slowTries: 2 } },
        "zero-count": { attempt: { end: "tooSlow", slowTries: 0 } }
      },
      sites: {},
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual([ "counted", "fractional-count", "no-count", "text-count", "zero-count" ].map((id) => getLoginAttemptSlowTries(recordOf(id))), [ 4, 1, 1, 1, 1 ],
      "a positive whole count is kept, and any other gives way to the least a too-slow end carries");
    assert.equal(isLoginAttemptStanding(recordOf("counted")), false, "a too-slow record stands for nothing");
    assert.equal(getLoginAttemptSlowTries(recordOf("unfinished-with-count")), 0, "an unfinished record carries no count");
    assert.equal(isLoginAttemptStanding(recordOf("unfinished-with-count")), true, "and stands");
    assert.deepEqual((await attemptsAfterWrite())?.["unfinished-with-count"], { end: "unfinished" }, "and is written back with none");
    assert.deepEqual((await attemptsAfterWrite())?.["no-count"], { end: "tooSlow", slowTries: 1 }, "while a too-slow record is written back with its count");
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

    assert.equal(isLoginAttemptStanding(RECORD), false, "no record stands");
    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(isLoginAttemptStanding(RECORD), true, "an unfinished record stands");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(RECORD, stop), true, "precondition: the " + stop + " stop ended the record");
      assert.equal(isLoginAttemptStanding(RECORD), true, "a record ending in " + stop + " stands");
    }

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the next record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), true, "precondition: the record ended too slow");
    assert.equal(isLoginAttemptStanding(RECORD), false, "a too-slow record stands for nothing");
  });

  test("a too-slow end on a standing unfinished record carries its count, arms the debounce, emits no health event and answers true", async () => {

    const events: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
      assert.equal(clock.pending, 0, "precondition: nothing is armed");
      assert.equal(getLoginAttemptSlowTries(RECORD), 0, "an unfinished record carries no count");
      assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "the too-slow end took the record");
      assert.equal(getLoginAttemptEnd(RECORD), "tooSlow", "which ends too slow");
      assert.equal(getLoginAttemptSlowTries(RECORD), 2, "carrying the count");
      assert.equal(clock.pending, 1, "the end armed the debounce");
      assert.equal(await flushHealthStateNow(), true, "the flush wrote the end");
      assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "and health.json holds the record with its count");
      assert.deepEqual(events, [], "and the end emitted no health event");
    } finally {

      unsubscribe();
    }
  });

  test("a too-slow end writes nothing and answers false with no record, on a stopped record and on a too-slow one", async () => {

    assert.equal(endLoginAttemptTooSlow(RECORD, 1), false, "no record took the end");
    assert.equal(getLoginAttemptEnd(RECORD), null, "and none was written");
    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), true, "precondition: the record ended too slow");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the end");
    assert.equal(endLoginAttemptTooSlow(RECORD, 2), false, "a too-slow record takes no other too-slow end");
    assert.equal(getLoginAttemptSlowTries(RECORD), 1, "and keeps its count");
    assert.equal(clock.pending, 0, "and nothing was armed");

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the next record landed");
    assert.equal(endLoginAttempt(RECORD, "needsPerson"), true, "precondition: the stop ended the record");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the stop");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), false, "a stopped record takes no too-slow end");
    assert.equal(getLoginAttemptEnd(RECORD), "needsPerson", "and keeps its stop");
    assert.equal(clock.pending, 0, "and nothing was armed");
  });

  test("a stop writes nothing on a too-slow record, which reads as none", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 1), true, "precondition: the record ended too slow");
    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the end");
    assert.equal(endLoginAttempt(RECORD, "unrecognized"), false, "a too-slow record takes no stop");
    assert.equal(getLoginAttemptEnd(RECORD), "tooSlow", "and keeps its end");
    assert.equal(getLoginAttemptSlowTries(RECORD), 1, "and its count");
    assert.equal(clock.pending, 0, "and nothing was armed");
  });

  test("a new record refuses each standing record and replaces a too-slow one whole, plain and unfinished, its count gone", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(await recordLoginAttempt(RECORD), false, "an unfinished record refuses another");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(RECORD, stop), true, "precondition: the " + stop + " stop ended the record");
      // eslint-disable-next-line no-await-in-loop -- Each stop is read in turn.
      assert.equal(await recordLoginAttempt(RECORD), false, "a record ending in " + stop + " refuses another");
    }

    clearLoginAttempt(RECORD);

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the next record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "precondition: the record ended too slow");
    assert.equal(await recordLoginAttempt(RECORD), true, "a too-slow record leaves the way open");
    assert.equal(getLoginAttemptEnd(RECORD), "unfinished", "the new record is unfinished");
    assert.equal(getLoginAttemptSlowTries(RECORD), 0, "and carries no count");
    assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "unfinished" } }, "and health.json holds it plain, with nothing flushed after the answer");
  });

  test("a source play and a verified mark each lift a too-slow record with its count, in the one event each already makes", async () => {

    const events: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      const verifies = [ (): void => { markSourcePlayed("attempt-source", tuneOn("attempt.test", "attempt-source"), SIGN_IN); },
        (): void => { markSignInVerified(SIGN_IN); } ];

      for(const verify of verifies) {

        // eslint-disable-next-line no-await-in-loop -- Each verified reading starts from a too-slow record of its own.
        assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
        assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "precondition: the record ended too slow");

        events.length = 0;
        verify();

        assert.equal(getLoginAttemptEnd(RECORD), null, "the verified reading lifted the too-slow record");
        assert.equal(getLoginAttemptSlowTries(RECORD), 0, "and its count");
        assert.equal(events.length, 1, "in the one event the reading makes");
        // eslint-disable-next-line no-await-in-loop -- The write is read before the next reading starts.
        assert.deepEqual(await attemptsAfterWrite(), {}, "and health.json holds no record of it");
      }
    } finally {

      unsubscribe();
    }
  });

  test("a source play that verifies no subject, a needs-sign-in mark and a verified mark of a site each leave a too-slow record and its count", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(RECORD, 2), true, "precondition: the record ended too slow");

    markSourcePlayed("attempt-source", tuneOn("attempt.test", "attempt-source"), null);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "a play that verifies no subject leaves it");

    markSignInNeedsLogin(SIGN_IN);

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "a needs-sign-in mark leaves it");

    // A site holds no attempt record, so its verified reading lifts nothing, though its domain spells the record's id.
    markSignInVerified(site(RECORD.id));

    assert.deepEqual(await attemptsAfterWrite(), { [RECORD.id]: { end: "tooSlow", slowTries: 2 } }, "a site's verified mark leaves it");
  });

  test("an end on a standing record takes the stop in place of unfinished, arms the debounce, emits no health event and answers whether the end changed",
    async () => {

      const events: unknown[] = [];
      const unsubscribe = subscribeToHealth((event) => {

        events.push(event);
      });

      try {

        assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
        assert.equal(clock.pending, 0, "precondition: nothing is armed");
        assert.equal(endLoginAttempt(RECORD, "needsPerson"), true, "the end changed the record");
        assert.equal(getLoginAttemptEnd(RECORD), "needsPerson", "and the record ends in the stop");
        assert.equal(clock.pending, 1, "the end armed the debounce");
        assert.equal(await flushHealthStateNow(), true, "the flush wrote the end");
        assert.deepEqual(await writtenAttempts(), { [RECORD.id]: { end: "needsPerson" } }, "and health.json holds the record with its stop");
        assert.equal(endLoginAttempt(RECORD, "needsPerson"), false, "the stop the record already holds changes nothing");
        assert.equal(clock.pending, 0, "and arms nothing");
        assert.equal(endLoginAttempt(RECORD, "unrecognized"), true, "another stop takes its place");
        assert.equal(getLoginAttemptEnd(RECORD), "unrecognized", "as the record's end");
        assert.deepEqual(events, [], "and no end emitted a health event");
      } finally {

        unsubscribe();
      }

      assert.equal(await recordLoginAttempt(RECORD), false, "the ended record still stands, so no other attempt records one");
    });

  test("an end with no record standing answers false, writes no record and arms nothing, before any record and after a lift alike", async () => {

    assert.equal(endLoginAttempt(RECORD, "unrecognized"), false, "no record took the end");
    assert.equal(getLoginAttemptEnd(RECORD), null, "and none was written");
    assert.equal(clock.pending, 0, "and nothing was armed");
    assert.equal(await recordLoginAttempt(RECORD), true, "so the next attempt records one");

    clearLoginAttempt(RECORD);

    assert.equal(await flushHealthStateNow(), true, "precondition: the flush wrote the lift");
    assert.equal(endLoginAttempt(RECORD, "needsPerson"), false, "a lifted record takes no end");
    assert.equal(clock.pending, 0, "and nothing was armed");
    assert.deepEqual(await writtenAttempts(), {}, "health.json holds no record");
  });

  test("the end reader answers null with no record, unfinished for a new record, the stop that ended it, and null once the record is lifted", async () => {

    assert.equal(getLoginAttemptEnd(RECORD), null, "no record stands");
    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(getLoginAttemptEnd(RECORD), "unfinished", "a new record is unfinished");
    assert.equal(endLoginAttempt(RECORD, "unrecognized"), true, "precondition: the end changed the record");
    assert.equal(getLoginAttemptEnd(RECORD), "unrecognized", "an ended record answers its stop");

    clearLoginAttempt(RECORD);

    assert.equal(getLoginAttemptEnd(RECORD), null, "and a lifted one answers null");
  });

  test("the stopped-record reader answers the id of each record whose attempt ends in a stop, and no unfinished record or record with none", async () => {

    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [], "no record stands");

    for(const id of [ "unfinished", "needs-person", "unrecognized" ]) {

      // eslint-disable-next-line no-await-in-loop
      assert.equal(await recordLoginAttempt(recordOf(id)), true, "precondition: the record on " + id + " landed");
    }

    assert.equal(endLoginAttempt(recordOf("needs-person"), "needsPerson"), true, "precondition: the needs-person stop ended its record");
    assert.equal(endLoginAttempt(recordOf("unrecognized"), "unrecognized"), true, "precondition: the unrecognized stop ended its record");

    assert.deepEqual(getSignInsWithStoppedLoginAttempts().toSorted(), [ "needs-person", "unrecognized" ], "each stopped record, and no unfinished one");
  });

  test("the stopped-record reader leaves out a too-slow record, which is no stop", async () => {

    assert.equal(await recordLoginAttempt(recordOf("too-slow")), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(recordOf("too-slow"), 3), true, "precondition: the record ended too slow");
    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [], "a too-slow record is no stopped one");
  });

  test("a stopped record stays in the reader through a dismissal and a mark, leaves it with the lift, and the read emits no health event", async () => {

    assert.equal(await recordLoginAttempt(RECORD), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(RECORD, "needsPerson"), true, "precondition: the stop ended the record");

    markSignInNeedsLogin(SIGN_IN, { ask: "oneTimeCode" });
    clearSignInNeedsLogin(SIGN_IN);

    assert.equal(getSignInState(SIGN_IN), null, "precondition: the dismissal cleared the flag");
    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [RECORD.id], "the dismissal leaves the stopped record");

    markSignInVerified(SIGN_IN);

    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [RECORD.id], "a verified mark leaves it too");

    const events: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      getSignInsWithStoppedLoginAttempts();
    } finally {

      unsubscribe();
    }

    assert.deepEqual(events, [], "the read emitted no health event");

    clearLoginAttempt(RECORD);

    assert.deepEqual(getSignInsWithStoppedLoginAttempts(), [], "the lift takes the record off the reader");
  });
});

describe("the TV provider link entry", () => {

  // The site the rows link, a channel website no sign-in record holds, and a record whose entry the file rows name.
  const DOMAIN = "tv-everywhere-login.test";
  const SITE = site(DOMAIN);

  // A week and a day, past the verified entry's TTL.
  const PAST_TTL_MS = 8 * 24 * 60 * 60 * 1000;

  // The running PrismCast version, which stamps every end a row writes.
  const VERSION = getPackageVersion();

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("the start lands at once, refuses while an end stands, and lands again once the end is lifted", async () => {

    // The first flush puts the file in place, so a start the verb left to the debounce reads absent below rather than failing the read.
    await flushHealthStateNow();

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "a start lands");
    assert.deepEqual((await readWritten()).sites[DOMAIN], { link: { end: "unfinished", endedAt: BASE_TIME_MS, endedBy: VERSION } },
      "and the file holds it, stamped on the store's clock, with nothing flushed after the answer");
    assert.equal(await recordTvEverywhereLoginStart(SITE), false, "a standing start refuses another");
    assert.equal(endTvEverywhereLogin(SITE, "noService"), true, "precondition: a stop takes the start's place");
    assert.equal(await recordTvEverywhereLoginStart(SITE), false, "and a stop refuses a start as well");

    liftTvEverywhereLoginEnd(SITE);

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "a lifted end allows the next start");
  });

  test("the start answers false when a verified mark lifts it before its write copies the maps", async () => {

    const started = recordTvEverywhereLoginStart(SITE);

    markSignInVerified(SITE);

    assert.equal(await started, false, "a start lifted before its write answers false");
    assert.equal(getLinkEntry(SITE), null, "and no entry stands");
  });

  test("an end is written whatever the entry holds, a start standing or none, and answers whether it changed", async () => {

    assert.equal(endTvEverywhereLogin(SITE, "unrecognized"), true, "an end with no start standing is written");
    assert.deepEqual(getLinkEntry(SITE), { end: "unrecognized", endedAt: BASE_TIME_MS, endedBy: VERSION }, "as the entry's end, stamped on the store's clock");
    assert.equal(endTvEverywhereLogin(SITE, "unrecognized"), false, "the same end again changes nothing");

    liftTvEverywhereLoginEnd(SITE);

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "precondition: a start lands");
    assert.equal(endTvEverywhereLogin(SITE, "needsPerson"), true, "an end over a standing start is written");
    assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: BASE_TIME_MS, endedBy: VERSION }, "in the start's place");
  });

  test("the lift removes any end and leaves the provider notes standing", () => {

    noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    endTvEverywhereLogin(SITE, "noService");
    liftTvEverywhereLoginEnd(SITE);

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", refused: ["cox"] }, "the end is gone and the notes stand");
  });

  test("each note keeps its lists: a linked note names the provider and takes it off the refused and needs-person lists, and the others join their own list " +
    "once and leave the other", () => {

    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");

    assert.deepEqual(getLinkEntry(SITE), { needsPerson: ["sling"], refused: ["cox"] }, "each id joins its list once");

    noteTvEverywhereLoginProvider(SITE, "sling", "refused");

    assert.deepEqual(getLinkEntry(SITE), { refused: [ "cox", "sling" ] }, "a refused note takes its id off the needs-person list");

    noteTvEverywhereLoginProvider(SITE, "cox", "needsPerson");

    assert.deepEqual(getLinkEntry(SITE), { needsPerson: ["cox"], refused: ["sling"] }, "and a needs-person note takes its id off the refused list");

    noteTvEverywhereLoginProvider(SITE, "sling", "linked");

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling", needsPerson: ["cox"] }, "a linked note names the provider and takes it off the refused list");

    noteTvEverywhereLoginProvider(SITE, "cox", "linked");

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "cox" }, "and a later linked note replaces it, taking its own id off the needs-person list");
  });

  test("the clear removes the refused and needs-person lists and leaves the end and the linked provider", () => {

    noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
    endTvEverywhereLogin(SITE, "noService");
    clearTvEverywhereLoginNotes(SITE);

    assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: BASE_TIME_MS, endedBy: VERSION, linkedBy: "hulu" });
  });

  test("a verified mark lifts the end inside its one event, the notes standing, a record's and a site's alike", async () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      for(const subject of [ SITE, signInOf("foxone") ]) {

        captured.length = 0;

        noteTvEverywhereLoginProvider(subject, "hulu", "linked");
        // eslint-disable-next-line no-await-in-loop
        assert.equal(await recordTvEverywhereLoginStart(subject), true, "precondition: a start lands");

        markSignInVerified(subject);

        assert.equal(captured.length, 1, "the mark emits its one event and the link verbs none");
        assert.deepEqual(getLinkEntry(subject), { linkedBy: "hulu" }, "the end is lifted and the linked provider stands");
      }
    } finally {

      unsubscribe();
    }
  });

  test("a dismissal, a needs-sign-in mark, the prune and an expired verified state each leave the entry standing", async () => {

    endTvEverywhereLogin(SITE, "needsPerson");
    markSignInNeedsLogin(SITE, { providerLink: true });
    clearSignInNeedsLogin(SITE);
    markSignInVerified(SITE);

    // The verified mark lifted the end, so the rows below read the entry the notes leave.
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    clock.advance(PAST_TTL_MS);
    getHealthSnapshot();
    await flushHealthStateNow();

    assert.equal(getSignInState(SITE), null, "precondition: the verified state expired");
    assert.deepEqual(getLinkEntry(SITE), { refused: ["cox"] }, "the entry stands");
    assert.deepEqual((await readWritten()).sites[DOMAIN], { link: { refused: ["cox"] } }, "and is written as the site's link alone");
  });

  test("the load adopts a valid entry whole and leaves out each field that reads otherwise, and a value that is no entry", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: { foxone: { link: { end: "unfinished", linkedBy: "yttv" } } },
      sites: {

        "malformed.test": { link: { end: "givenUp", linkedBy: 7, needsPerson: [ "sling", 3 ], refused: [ "cox", "cox" ] } },
        "no-entry.test": { link: "linked" },
        "valid.test": { link: { end: "noService", linkedBy: "hulu", needsPerson: ["sling"], refused: ["cox"] }, state: { status: "needsLogin",
          timestamp: BASE_TIME_MS } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getLinkEntry(signInOf("foxone")), { end: "unfinished", linkedBy: "yttv" }, "a record's entry loads whole");
    assert.deepEqual(getLinkEntry(site("valid.test")), { end: "noService", linkedBy: "hulu", needsPerson: ["sling"], refused: ["cox"] }, "and so does a site's");
    assert.deepEqual(getLinkEntry(site("malformed.test")), { refused: ["cox"] }, "a field that reads otherwise is left out, and a list keeps each id once");
    assert.equal(getLinkEntry(site("no-entry.test")), null, "a value that is no entry loads none");
  });

  test("a site holding an entry and no state is written as its link alone, and a subject holding none is written with no link", async () => {

    endTvEverywhereLogin(SITE, "noService");
    markSignInNeedsLogin(site("no-link.test"));
    markSignInNeedsLogin(signInOf("no-link"));
    await flushHealthStateNow();

    const { signIns, sites } = await readWritten();

    assert.deepEqual(sites[DOMAIN], { link: { end: "noService", endedAt: BASE_TIME_MS, endedBy: VERSION } }, "the linked site is written as its link alone");
    assert.deepEqual(sites["no-link.test"], { state: { status: "needsLogin", timestamp: BASE_TIME_MS } }, "a site with no entry is written with no link");
    assert.deepEqual(signIns["no-link"], { state: { status: "needsLogin", timestamp: BASE_TIME_MS } }, "and so is a record");
  });

  test("the subjects with a TV Everywhere login's stop are listed records first, and an unfinished end is no stop", async () => {

    endTvEverywhereLogin(SITE, "noService");
    endTvEverywhereLogin(signInOf("foxone"), "needsPerson");

    assert.equal(await recordTvEverywhereLoginStart(site("started.test")), true, "precondition: a start lands");
    assert.deepEqual(getSubjectsWithTvEverywhereLoginStops(), [ signInOf("foxone"), SITE ]);
  });

  test("the stops hold each stop, and the ends hold unfinished and each stop, in that order", () => {

    assert.deepEqual(TV_EVERYWHERE_LOGIN_STOPS, [ "needsPerson", "noAnswer", "noService", "unrecognized" ]);
    assert.deepEqual(TV_EVERYWHERE_LOGIN_ENDS, [ "unfinished", "needsPerson", "noAnswer", "noService", "unrecognized" ]);
  });

  test("a start and an end stamp the instant they are handed and the running version and keep the retries, and one handed no instant reads the store's clock",
    async () => {

      assert.equal(await recordTvEverywhereLoginStart(SITE, BASE_TIME_MS + 1000), true, "precondition: a start lands");
      assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: BASE_TIME_MS + 1000, endedBy: VERSION }, "the start carries its instant and version");
      assert.equal(endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS + 2000), true, "the stop is written over the start");
      assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: BASE_TIME_MS + 2000, endedBy: VERSION }, "and carries its own instant");

      liftTvEverywhereLoginEndForRetry(SITE, "delay");

      assert.equal(await recordTvEverywhereLoginStart(SITE, BASE_TIME_MS + 3000), true, "precondition: the retry's start lands");
      assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: BASE_TIME_MS + 3000, endedBy: VERSION, retries: 1 }, "the start keeps the retries");
      assert.equal(endTvEverywhereLogin(SITE, "needsPerson", BASE_TIME_MS + 4000), true, "the retry's stop is written");
      assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: BASE_TIME_MS + 4000, endedBy: VERSION, retries: 1 }, "and so does the end");

      clock.advance(5000);
      endTvEverywhereLogin(SITE, "noAnswer");

      assert.equal(getLinkEntry(SITE)?.endedAt, BASE_TIME_MS + 5000, "an end handed no instant reads the store's clock");
    });

  test("the end's instant, its version and the retries round-trip a write and a load, and the load leaves out each that reads otherwise", async () => {

    noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
    endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS + 1000);
    liftTvEverywhereLoginEndForRetry(SITE, "delay");
    endTvEverywhereLogin(SITE, "unrecognized", BASE_TIME_MS + 2000);
    await flushHealthStateNow();

    const written = { end: "unrecognized", endedAt: BASE_TIME_MS + 2000, endedBy: VERSION, linkedBy: "hulu", retries: 1 };

    assert.deepEqual((await readWritten()).sites[DOMAIN], { link: written }, "the write carries every field");

    await loadHealthState(null, clock);

    assert.deepEqual(getLinkEntry(SITE), written, "and the load keeps every field the write wrote");

    await writeFile(getHealthFilePath(), JSON.stringify({

      deliveredSizes: {},
      schemaVersion: CURRENT_SCHEMA_VERSION,
      signIns: {},
      sites: {

        "invalid.test": { link: { end: "noAnswer", endedAt: -1, endedBy: "", retries: 1.5 } },
        "mistyped.test": { link: { end: "noService", endedAt: "soon", endedBy: 7, retries: -1 } },
        "zero.test": { link: { end: "needsPerson", endedAt: 0, endedBy: "0.1.0", retries: 0 } }
      },
      sources: {}
    }), "utf8");

    await loadHealthState(null, clock);

    assert.deepEqual(getLinkEntry(site("invalid.test")), { end: "noAnswer" }, "a negative instant, an empty version and a fractional count are left out");
    assert.deepEqual(getLinkEntry(site("mistyped.test")), { end: "noService" }, "and so are fields of the wrong type and a negative count");
    assert.deepEqual(getLinkEntry(site("zero.test")), { end: "needsPerson", endedAt: 0, endedBy: "0.1.0" }, "the epoch is an instant, and no retries reads absent");
  });

  test("a verified mark and the person's lift each clear the end, its stamp and the retries, leaving the linked provider and the notes", () => {

    for(const lift of [ (): void => { markSignInVerified(SITE); }, (): void => { liftTvEverywhereLoginEnd(SITE); } ]) {

      noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
      endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
      liftTvEverywhereLoginEndForRetry(SITE, "delay");
      endTvEverywhereLogin(SITE, "unrecognized", BASE_TIME_MS);
      noteTvEverywhereLoginProvider(SITE, "cox", "refused");

      assert.equal(getLinkEntry(SITE)?.retries, 1, "precondition: a retry was counted");

      lift();

      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", refused: ["cox"] }, "the end and the whole schedule are gone");

      liftTvEverywhereLoginEndForRetry(SITE, "version");
      endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
      liftTvEverywhereLoginEndForRetry(SITE, "delay");

      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", retries: 1 }, "precondition: a count stands with no end");

      lift();

      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "and a count standing with no end is cleared too");

      clearTvEverywhereLoginNotes(SITE);
    }
  });

  test("the clear of the provider notes keeps the end, its stamp and the retries", () => {

    endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
    liftTvEverywhereLoginEndForRetry(SITE, "delay");
    endTvEverywhereLogin(SITE, "needsPerson", BASE_TIME_MS + 1000);
    noteTvEverywhereLoginProvider(SITE, "cox", "refused");
    noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
    clearTvEverywhereLoginNotes(SITE);

    assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: BASE_TIME_MS + 1000, endedBy: VERSION, retries: 1 });
  });

  test("a retry's lift clears the end, its stamp and the provider notes, keeps the linked provider and counts the retry, a version's retry restarting the count",
    async () => {

      const captured: HealthEvent[] = [];
      const unsubscribe = subscribeToHealth((event) => {

        captured.push(event);
      });

      try {

        noteTvEverywhereLoginProvider(SITE, "hulu", "linked");
        noteTvEverywhereLoginProvider(SITE, "cox", "refused");
        noteTvEverywhereLoginProvider(SITE, "sling", "needsPerson");
        endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu", retries: 1 }, "the first retry is counted and the refused and needs-person lists are cleared");

        endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.equal(getLinkEntry(SITE)?.retries, 2, "the next retry counts one more");

        assert.equal(await recordTvEverywhereLoginStart(SITE, BASE_TIME_MS), true, "precondition: a start lands");

        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.equal(getLinkEntry(SITE)?.retries, 3, "an unfinished start is lifted for a retry as a stop is");

        endTvEverywhereLogin(SITE, "noService", BASE_TIME_MS);
        liftTvEverywhereLoginEndForRetry(SITE, "version");

        assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "a version's retry restarts the count");

        liftTvEverywhereLoginEndForRetry(SITE, "delay");

        assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "with no end standing, a retry's lift changes nothing");
        assert.equal(captured.length, 0, "and no verb emitted a health event");

        await flushHealthStateNow();

        assert.deepEqual((await readWritten()).sites[DOMAIN], { link: { linkedBy: "hulu" } }, "the lift reaches health.json");
      } finally {

        unsubscribe();
      }
    });

  test("the subjects with a TV Everywhere login's end are listed records first, an unfinished start among them", async () => {

    endTvEverywhereLogin(SITE, "noService");
    noteTvEverywhereLoginProvider(site("noted.test"), "cox", "refused");
    endTvEverywhereLogin(signInOf("foxone"), "needsPerson");

    assert.equal(await recordTvEverywhereLoginStart(site("started.test")), true, "precondition: a start lands");
    assert.deepEqual(getSubjectsWithTvEverywhereLoginEnds(), [ signInOf("foxone"), SITE, site("started.test") ], "an entry holding no end is not listed");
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

describe("Chrome's version", () => {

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
   * Lands every write made so far and reads the Chrome version record health.json holds.
   * @returns The record as the file holds it, or undefined when the file holds none.
   */
  async function persistedChrome(): Promise<unknown> {

    await flushHealthStateNow();

    return (JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { chrome?: unknown }).chrome;
  }

  test("a first launch saves its version with no previous one and logs nothing, the same version saves nothing, and a new version after a restart saves the " +
    "previous one and the date and logs once", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    // Each load counts a change of its own, which a flush lands before the note, so the write each read below finds is the one the note asked for.
    await flushHealthStateNow();
    noteChromeLaunchVersion("Chrome/150.0.0.0");

    assert.deepEqual(await persistedChrome(), { version: "Chrome/150.0.0.0" }, "a launch with no saved version saves its own with no previous one");

    noteChromeLaunchVersion("Chrome/150.0.0.0");

    assert.equal(await flushHealthStateNow(), false, "a launch on the saved version leaves nothing to write");

    // A restart reads the record back, so the launch after it compares against the version the run before it saved.
    await loadHealthState(null, clock);
    await flushHealthStateNow();
    clock.advance(60000);
    noteChromeLaunchVersion("Chrome/151.0.0.0");

    const upgraded = { upgrade: { at: BASE_TIME_MS + 60000, from: "Chrome/150.0.0.0" }, version: "Chrome/151.0.0.0" };

    assert.deepEqual(await persistedChrome(), upgraded, "a launch on a new version saves it with the previous one and the instant of the launch");
    assert.deepEqual(getChromeVersionRecord(), upgraded, "and the record reads back as saved");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments), [[ "Chrome was upgraded from %s to %s.", "Chrome/150.0.0.0", "Chrome/151.0.0.0" ]],
      "one line names the previous version and the new one, and only the upgrade logs");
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

    markSourcePlayed("cbs", tuneOn("cbs.com", "cbs"), null);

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

    markSourcePlayed(SOURCE, tuneOn("stub-health.test", SOURCE, channel), null);

    assert.deepEqual(await persistedSource(SOURCE), { binding: tuningOf(channel), domain: "stub-health.test", results: [ { at: BASE_TIME_MS - 1000,
      outcome: "failed" }, { at: BASE_TIME_MS, outcome: "played" } ] }, "the result recorded before the rename stands beside the new one");
  });
});

/* The schema 8 step files a v7 file's domain-keyed sign-in states and attempt records under each subject's entry: a domain a sign-in record holds under that
 * record's id, its attempt record with it, and any other domain under the site of the domain as stored, its attempt record dropped, since only a record has
 * one. The rows load such a file as every row in this suite loads a file, with no boot's write between the step and the load, so the load reads the step's own
 * output; each row then reads the state again after a flush and a reload, as a boot reads it once the step's output is on disk.
 */
describe("the schema 8 step over the sign-in state", () => {

  // The instant every state in the fixture was stamped, inside the TTL on the rows' clock.
  const STAMPED = BASE_TIME_MS - 1000;

  // The sign-in states the fixture's v6 values load as.
  const VERIFIED = { status: "verified", timestamp: STAMPED } as const;
  const NEEDS_LOGIN = { status: "needsLogin", timestamp: STAMPED } as const;
  const NEEDS_LOGIN_ASKING = { ask: "zipCode", status: "needsLogin", timestamp: STAMPED } as const;

  // The step's description, which the audit trail records ahead of the schema 9 step's.
  const STEP_8 = "File sign-in state by sign-in record and site, and automatic login attempt records by sign-in record";

  // The schema 9 step's description, which the audit trail records last, since every file this suite loads predates it.
  const STEP_9 = "Add the Chrome version record";

  // Each record's v6 state in turn, an entry verified, one needing login with an ask and a bare number, beside the state each loads as.
  const RECORD_STATES = [ [ VERIFIED, VERIFIED ], [ NEEDS_LOGIN_ASKING, NEEDS_LOGIN_ASKING ], [ STAMPED, VERIFIED ] ] as const;

  // The attempt records of the first records in the registry, one per end, a too-slow one with its count; every later record holds a state alone.
  const ATTEMPTS = LOGIN_ATTEMPT_ENDS.map((end) => ((end === "tooSlow") ? { end, slowTries: 3 } : { end }));

  // The sites the fixture keys by domain, none a domain a sign-in record holds, each with its v6 value and the state it loads as.
  const SITES: Readonly<Record<string, readonly [unknown, unknown]>> = {

    "10.0.1.50": [ STAMPED, VERIFIED ],
    "example-tv.test": [ NEEDS_LOGIN, NEEDS_LOGIN ],
    "gone.test": [ VERIFIED, VERIFIED ],
    "localhost": [ NEEDS_LOGIN_ASKING, NEEDS_LOGIN_ASKING ],
    "nbc.com": [ VERIFIED, VERIFIED ]
  };

  // The v6 file: every record's domain holding a state, the sites, a malformed value, and attempt records on some records' domains and on a site's.
  const V6_FILE = {

    deliveredSizes: {},
    domains: {

      ...Object.fromEntries(SIGN_INS.map((signIn, index) => [ signIn.domain, RECORD_STATES[index % RECORD_STATES.length]?.[0] ])),
      ...Object.fromEntries(Object.entries(SITES).map(([ domain, [stored] ]) => [ domain, stored ])),
      "malformed.test": { status: "pending", timestamp: STAMPED }
    },
    loginAttempts: { ...Object.fromEntries(SIGN_INS.slice(0, ATTEMPTS.length).map((signIn, index) => [ signIn.domain, ATTEMPTS[index] ])),
      "gone.test": { end: "unfinished" } },
    schemaVersion: 6,
    sources: {}
  };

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
   * Reads every sign-in record's state and attempt end and every site's state as the store holds them, so a row compares the whole of what the step filed.
   * @returns The record states by id, the attempt ends by id, the slow tries by id and the site states by domain.
   */
  function readFiled(): { ends: Record<string, unknown>; signIns: Record<string, unknown>; sites: Record<string, unknown>; slowTries: Record<string, number> } {

    const { signIns, sites } = getHealthSnapshot();

    return { ends: Object.fromEntries(SIGN_INS.map((signIn) => [ signIn.id, getLoginAttemptEnd(signIn) ])), signIns, sites,
      slowTries: Object.fromEntries(SIGN_INS.map((signIn) => [ signIn.id, getLoginAttemptSlowTries(signIn) ])) };
  }

  // What the step and the load file from V6_FILE: each record's state and attempt under its id, a record holding a state alone reading no attempt, and every
  // other domain's state under its site, the malformed value and the site's attempt record dropped.
  const FILED = {

    ends: Object.fromEntries(SIGN_INS.map((signIn, index) => [ signIn.id, ATTEMPTS[index]?.end ?? null ])),
    signIns: Object.fromEntries(SIGN_INS.map((signIn, index) => [ signIn.id, RECORD_STATES[index % RECORD_STATES.length]?.[1] ])),
    sites: Object.fromEntries(Object.entries(SITES).map(([ domain, [ , loaded ] ]) => [ domain, loaded ])),
    slowTries: Object.fromEntries(SIGN_INS.map((signIn, index) => [ signIn.id, ATTEMPTS[index]?.slowTries ?? 0 ]))
  };

  test("files each record's state and attempt under its id and every other domain's state under its site, writes the new maps alone, and reads the same " +
    "after a reload", async () => {

    assert.ok(SIGN_INS.length > ATTEMPTS.length, "precondition: some records hold a state and no attempt record");
    assert.ok([ ...Object.keys(SITES), "malformed.test" ].every((domain) => getSignInForDomain(domain) === undefined),
      "precondition: no site's domain is a record's");

    const events: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      await writeFile(getHealthFilePath(), JSON.stringify(V6_FILE), "utf8");
      await loadHealthState(null, clock);

      assert.deepEqual(readFiled(), FILED, "the load of the step's own output files each subject's state and attempt, and a state alone reads no attempt");

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth & { migrationsApplied: string[]; schemaVersion: number };

      assert.deepEqual(Object.keys(written).toSorted(), [ "chrome", "deliveredSizes", "migrationsApplied", "schemaVersion", "signIns", "sites", "sources" ],
        "the write carries the new maps and no legacy one");
      assert.equal(written.schemaVersion, CURRENT_SCHEMA_VERSION, "stamped with the current version");
      assert.deepEqual(written.migrationsApplied.slice(-2), [ STEP_8, STEP_9 ], "with step 8 and then step 9 last in the trail");
      assert.deepEqual(written.signIns, Object.fromEntries(SIGN_INS.map((signIn, index) => [ signIn.id,
        { ...((ATTEMPTS[index] === undefined) ? {} : { attempt: ATTEMPTS[index] }), state: FILED.signIns[signIn.id] } ])),
      "each record's entry holds its state, and its attempt record only where it held one");
      assert.deepEqual(written.sites, Object.fromEntries(Object.entries(FILED.sites).map(([ domain, state ]) => [ domain, { state } ])),
        "each site's entry holds its state, and the malformed value's site has no entry");

      await loadHealthState(null, clock);

      assert.deepEqual(readFiled(), FILED, "a reload of the written file reads the same, and a state alone still reads no attempt");
      assert.deepEqual(events, [], "neither the step nor the load nor the write emitted a health event");
    } finally {

      unsubscribe();
    }

    // A dismissal leaves a record or a site holding nothing, and nothing stands for it in the file.
    const alone = SIGN_INS.find((signIn, index) => (index >= ATTEMPTS.length) && (FILED.signIns[signIn.id] === NEEDS_LOGIN_ASKING));

    assert.ok(alone, "precondition: a record needing login holds no attempt record");

    clearSignInNeedsLogin(signInOf(alone.id));
    clearSignInNeedsLogin(site("example-tv.test"));
    await flushHealthStateNow();

    const cleared = await readWritten();

    assert.equal(Object.hasOwn(cleared.signIns, alone.id), false, "the dismissed record left holding nothing has no entry");
    assert.equal(Object.hasOwn(cleared.sites, "example-tv.test"), false, "and neither has the dismissed site");
  });

  // The schema 7 step's description, the last entry in the trail of a file written at schema 7.
  const BINDING_STEP = "Rename the profile each source binding names to the current builtin name";

  // A file written at schema 7 binds its sources under the current builtin names, among them names the schema 7 step reads as a custom profile's in older data,
  // so a second run of that step would move each binding off the profile its channel composes.
  const BOUND_SOURCES = Object.fromEntries([ "multiVideo", "standard" ].map((profile) => [ profile, { binding: tuningOf({ ...CHANNEL, profile }),
    domain: "stub-health.test", results: [{ at: STAMPED, outcome: "played" }] } ]));

  test("files the sign-in state of a file written at schema 7 by the schema 8 step alone, its bindings standing as written", async () => {

    // The file holds the domain-keyed maps beside bindings under the current names, the keys a write at schema 7 emits.
    await writeFile(getHealthFilePath(), JSON.stringify({ ...V6_FILE, migrationsApplied: [BINDING_STEP], schemaVersion: 7, sources: BOUND_SOURCES }), "utf8");
    await loadHealthState(null, clock);

    assert.deepEqual(readFiled(), FILED, "the load files each subject's state and attempt as it files a v6 file's");

    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth & { migrationsApplied: string[]; schemaVersion: number };

    assert.deepEqual(written.sources, BOUND_SOURCES, "each source stands as written, its binding under the current name it held");
    assert.deepEqual(written.migrationsApplied, [ BINDING_STEP, STEP_8, STEP_9 ],
      "the trail gains the schema 8 step and then the schema 9 step, with no second run of the schema 7 step");
    assert.equal(written.schemaVersion, CURRENT_SCHEMA_VERSION, "stamped with the current version");
  });

  test("renames a v6 file's binding at the schema 7 step and then files its sign-in state at the schema 8 step", async () => {

    const former = { binding: tuningOf({ ...CHANNEL, profile: "keyboardIframe" }), domain: "stub-health.test", results: [{ at: STAMPED, outcome: "played" }] };

    await writeFile(getHealthFilePath(), JSON.stringify({ ...V6_FILE, sources: { former } }), "utf8");
    await loadHealthState(null, clock);

    assert.deepEqual(readFiled(), FILED, "the load files each subject's state and attempt");

    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth & { migrationsApplied: string[] };

    assert.deepEqual(written.sources, { former: { ...former, binding: tuningOf({ ...CHANNEL, profile: "embeddedPlayer" }) } },
      "the binding names the profile's current name");
    assert.deepEqual(written.migrationsApplied, [ BINDING_STEP, STEP_8, STEP_9 ], "the trail holds the schema 7 step, the schema 8 step and the schema 9 step in order");
  });

  test("reads a file written at the current schema with no step run, its state loading and its bindings, trail and stamp standing", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({ chrome: null, deliveredSizes: {}, migrationsApplied: [ BINDING_STEP, STEP_8, STEP_9 ],
      schemaVersion: CURRENT_SCHEMA_VERSION, signIns: {}, sites: { "nbc.com": { state: VERIFIED } }, sources: BOUND_SOURCES }), "utf8");
    await loadHealthState(null, clock);

    const { signIns, sites } = readFiled();

    assert.deepEqual({ signIns, sites }, { signIns: {}, sites: { "nbc.com": VERIFIED } }, "the site's state loads");

    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth & { migrationsApplied: string[]; schemaVersion: number };

    assert.deepEqual(written.sources, BOUND_SOURCES, "each source stands as written");
    assert.deepEqual(written.migrationsApplied, [ BINDING_STEP, STEP_8, STEP_9 ], "and so does the trail");
    assert.equal(written.schemaVersion, CURRENT_SCHEMA_VERSION, "and the stamp");
  });

  test("the step over its own output, the legacy maps still beside it, changes nothing, and a field a subject's entry already holds wins, field by field",
    async () => {

      await writeFile(getHealthFilePath(), JSON.stringify(V6_FILE), "utf8");
      await loadHealthState(null, clock);
      await flushHealthStateNow();

      const once = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth & { migrationsApplied: string[] };

      await writeFile(getHealthFilePath(), JSON.stringify({ ...once, domains: V6_FILE.domains, loginAttempts: V6_FILE.loginAttempts,
        migrationsApplied: once.migrationsApplied.slice(0, -2), schemaVersion: 7 }), "utf8");
      await loadHealthState(null, clock);
      await flushHealthStateNow();

      const twice = await readWritten();

      assert.deepEqual({ signIns: twice.signIns, sites: twice.sites }, { signIns: once.signIns, sites: once.sites }, "the second run filed what the first did");

      const [held] = SIGN_INS;

      assert.ok(held, "precondition: the registry holds a record");

      await writeFile(getHealthFilePath(), JSON.stringify({

        deliveredSizes: {},
        domains: { [held.domain]: VERIFIED, "nbc.com": VERIFIED },
        loginAttempts: { [held.domain]: { end: "needsPerson" } },
        schemaVersion: 6,
        signIns: { [held.id]: { state: NEEDS_LOGIN } },
        sites: { "nbc.com": { state: NEEDS_LOGIN } },
        sources: {}
      }), "utf8");
      await loadHealthState(null, clock);

      assert.deepEqual(getSignInState(signInOf(held.id)), NEEDS_LOGIN, "the state the record's entry held wins over the legacy one");
      assert.equal(getLoginAttemptEnd(held), "needsPerson", "while the attempt record it lacked is filed from the legacy map");
      assert.deepEqual(getSignInState(site("nbc.com")), NEEDS_LOGIN, "and the state the site's entry held wins too");
    });

  test("files a domain stored as __proto__ under the site __proto__, which survives a flush and a reload", async () => {

    // An object literal's __proto__ key sets its prototype rather than holding an entry, so the v6 map is laid through JSON.parse, which holds the key as its own.
    const domains = JSON.parse("{ \"__proto__\": " + JSON.stringify(NEEDS_LOGIN) + " }") as Record<string, unknown>;

    assert.equal(Object.hasOwn(domains, "__proto__"), true, "precondition: the v6 map holds __proto__ as its own key");

    await writeFile(getHealthFilePath(), JSON.stringify({ deliveredSizes: {}, domains, loginAttempts: {}, schemaVersion: 6, sources: {} }), "utf8");
    await loadHealthState(null, clock);

    assert.deepEqual(getSignInState(site("__proto__")), NEEDS_LOGIN, "the step filed the key under its site, and the load read it");

    await flushHealthStateNow();

    assert.deepEqual(Object.entries((await readWritten()).sites), [[ "__proto__", { state: NEEDS_LOGIN } ]], "the write holds the site's entry as its own key");

    await loadHealthState(null, clock);

    assert.deepEqual(getSignInState(site("__proto__")), NEEDS_LOGIN, "and a reload of the written file reads it again");
  });
});
