/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthFile.test.ts: Unit tests for the health store in healthFile.ts: the prune, the writes, the load and the file's migrations. The module owns in-memory maps
 * (each source's results, each sign-in record's and each site's sign-in state, the automatic login attempt records, and delivered sizes) backed by debounced
 * writes to health.json. The rows that read health.json read it directly, the file store framework's own behavior is exercised in persistence.test.ts, and the
 * schema migrations are exercised here for the steps over the channel records, the source bindings and the sign-in state, and at the integration tier
 * (test/integration/persistence/health-state-persistence.test.ts).
 */

import { CHANNEL, SOURCE, tuneOf, tuneOn } from "./sourceHealth.helpers.ts";
import { CURRENT_SCHEMA_VERSION, FLUSH_DELAY_MS, persistedSource, readWritten, useHealthStoreOnClock } from "./healthFile.helpers.ts";
import { SIGN_INS, getSignInForDomain } from "../../../providers/registry.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearSignInNeedsLogin, getLoginAttemptEnd, getLoginAttemptSlowTries, getSignInState, markSignInNeedsLogin, markSignInVerified } from "./signInHealth.ts";
import { flushHealthStateNow, isHealthStateLoaded, loadHealthState } from "./healthFile.ts";
import { getHealthFilePath, initializeDataDir } from "../../paths.ts";
import { getHealthSnapshot, subscribeToHealth } from "./health.ts";
import { listDeliveredSizeSources, markSourcePlayed } from "./sourceHealth.ts";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { signInOf, site } from "./signInHealth.helpers.ts";
import type { HealthEvent } from "./healthFile.ts";
import { LOG } from "../../../utils/index.ts";
import { LOGIN_ATTEMPT_ENDS } from "./healthRecords.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { WrittenHealth } from "./healthFile.helpers.ts";
import assert from "node:assert/strict";
import { makeSignIn } from "../../../providers/registry.helpers.ts";
import { tuningOf } from "../../channels/channelIdentity.ts";
import { withTempDir } from "../../../testing.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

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
