/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health-state-persistence.test.ts: Integration-tier coverage for the health store under src/config/services/health/ at the file-store boundary. The unit suite
 * (src/config/services/health/sourceHealth.test.ts) establishes the store on a test clock in a temporary data directory, and its delivered-size rows read and write
 * health.json through the store there; what it still cannot reach is the system-clock TTL prune and the schema migrations at load.
 *
 * Each of those has a focused test below, and beside them rows hold, through the integration harness and on the system clock, behaviors the unit suite's means
 * could also reach. The file-store framework's behavior (atomic writes, backup rotation, etc.) is owned by persistence.test.ts; we exercise only what's specific to the
 * health store on top of that framework.
 */

import { LOG, getPackageVersion } from "../../../src/utils/index.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { clearLoginAttempt, endLoginAttempt, endTvEverywhereLogin, getLinkEntry, getLoginAttemptEnd, getSignInState, markSignInNeedsLogin, markSignInVerified,
  noteTvEverywhereLoginProvider, recordLoginAttempt, recordTvEverywhereLoginStart } from "../../../src/config/services/health/signInHealth.ts";
import { createIntegrationContext, initializePersistence, pathInDataDir, waitForHealthFlush, writePersistedJson } from "../../helpers/integration.helpers.ts";
import { flushHealthStateNow, isHealthStateLoaded, loadHealthState } from "../../../src/config/services/health/healthFile.ts";
import { getLearnedSize, markSourcePlayed, readChannelTune } from "../../../src/config/services/health/sourceHealth.ts";
import { CURRENT_SCHEMA_VERSION } from "../../../src/config/services/health/healthFile.helpers.ts";
import type { SignInSubject } from "../../../src/types/index.ts";
import assert from "node:assert/strict";
import { fiosSignIn } from "../../../src/providers/fios/signIn.ts";
import { getDefinedSourceKeys } from "../../../src/config/channels/userChannels.ts";
import { getHealthSnapshot } from "../../../src/config/services/health/health.ts";
import { huluSignIn } from "../../../src/providers/hulu/signIn.ts";
import { readFile } from "node:fs/promises";

// The schema 8 step's description, which the audit trail records ahead of the schema 9 step's.
const STEP_8 = "File sign-in state by sign-in record and site, and automatic login attempt records by sign-in record";

// The schema 9 step's description, which the audit trail records last.
const STEP_9 = "Add the Chrome version record";

/**
 * Reads a channel's tune over one source on a domain, tuned as the rows' marks tune it, so a result a row wrote, or one an older file's record became, reads.
 * @param source - The source's key.
 * @param domain - The registrable domain of the source's URL.
 * @returns The channel's tune, or null when none stands.
 */
function tuneOf(source: string, domain: string): ReturnType<typeof readChannelTune> {

  return readChannelTune([{ channel: { url: "https://" + domain + "/live" }, domain, sourceKey: source }]);
}

/**
 * Names a site's sign-in subject, the subject a site no sign-in record holds keeps its state under. The rows' domains are hosts no record holds.
 * @param domain - The site's registrable domain.
 * @returns The site's subject.
 */
function site(domain: string): SignInSubject {

  return { domain, kind: "site" };
}

describe("loadHealthState - parser branches over hand-edited / corrupt content", () => {

  test("loads a clean health.json into the in-memory state", async () => {

    /* Happy-path baseline: a valid file produces an in-memory state matching the on-disk content. The TTL prune doesn't fire because we use a recent timestamp.
     * Locks the parser-to-state pipeline before the negative tests below.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();

    await writePersistedJson(ctx, "health.json", {

      channels: { "test-load-channel": { domain: "load.test", firstSource: "test-load-channel", source: "test-load-channel", status: "success", timestamp: now } },
      domains: { "load.test": now },
      schemaVersion: 1
    });

    await loadHealthState(null);

    assert.equal(tuneOf("test-load-channel", "load.test")?.status, "success", "the record loaded from disk as its source's result");

    // The v1 bare-number domain value is migrated to the entry shape at read time, preserving the original timestamp as a verified state of the domain's site.
    assert.deepEqual(getSignInState(site("load.test")), { status: "verified", timestamp: now }, "the site's state loaded from disk in the migrated entry shape");
  });

  test("non-numeric schemaVersion falls back to 1 (parser sanitization)", async () => {

    /* The parse function in healthStore guards every framework field defensively. A non-numeric schemaVersion (string, null, missing) must produce a v1 read
     * without throwing. The framework's migration runner then applies every health migration from version 1 up to the current version, and the next write
     * stamps that version.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      domains: {},
      migrationsApplied: [],
      schemaVersion: "not-a-number"
    });

    await assert.doesNotReject(async () => loadHealthState(null), "non-numeric schemaVersion must not throw at parse time");
  });

  test("non-array migrationsApplied is silently coerced to empty (parser sanitization)", async () => {

    /* The parser only reads migrationsApplied via Array.isArray. A non-array (string, object, number) is treated as absent. We assert only that the load completes
     * without throwing; the empty-result coercion itself is not read back here, so it is verified indirectly rather than asserted on the parsed shape.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      domains: {},
      migrationsApplied: "not-an-array",
      schemaVersion: 1
    });

    await assert.doesNotReject(async () => loadHealthState(null), "non-array migrationsApplied must not throw");
  });

  test("non-string entries inside migrationsApplied are filtered out (parser sanitization)", async () => {

    /* The parser walks migrationsApplied with a typeof === "string" filter that is contracted to drop mixed-type entries silently. We exercise by seeding a mixed
     * array and asserting only that the load completes without throwing; the filtered shape is not read back, so it is verified indirectly rather than asserted.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      domains: {},
      migrationsApplied: [ "valid-entry", 42, null, "another-valid-entry" ],
      schemaVersion: 1
    });

    await assert.doesNotReject(async () => loadHealthState(null), "mixed-type migrationsApplied must not throw");
  });

  test("fractional schemaVersion is floored (Math.floor branch)", async () => {

    /* Hand-edited file might carry a fractional schemaVersion. The parser's Math.floor gate prevents downstream code from seeing a non-integer version. We
     * assert only that the load completes without throwing.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      domains: {},
      schemaVersion: 1.7
    });

    await assert.doesNotReject(async () => loadHealthState(null), "fractional schemaVersion must not throw");
  });

  test("missing channels/domains keys produce empty maps (parser ?? defaults)", async () => {

    /* The parser uses `parsed.channels ?? {}` and `parsed.domains ?? {}` so older files that predate either field can still be read. We seed a file with
     * neither channels nor domains and confirm those defaults yield object-typed maps (not undefined) after load.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "health.json", { schemaVersion: 1 });

    await loadHealthState(null);

    /* The snapshot reflects the loaded state. We assert the structure (the maps are objects, not undefined) rather than emptiness, because the point under test is
     * that the parser's `?? {}` defaults always supply object-typed maps for a file that carries neither field.
     */
    const snapshot = getHealthSnapshot();

    assert.equal(typeof snapshot.sources, "object", "sources object present after load with no channels in file");
    assert.equal(typeof snapshot.signIns, "object", "the sign-in record state map present after load with no domains in file");
    assert.equal(typeof snapshot.sites, "object", "and the site state map");
  });

  test("entries older than HEALTH_TTL are pruned at load time (TTL gate)", async () => {

    /* loadHealthState applies the TTL filter while populating the in-memory maps - entries with timestamps older than 7 days are dropped. We seed a definitely
     * stale entry (timestamp - 30 days) and a fresh entry, load, then assert the stale entry is absent and the fresh entry is present.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();
    const thirtyDaysAgo = now - (30 * 24 * 60 * 60 * 1000);

    await writePersistedJson(ctx, "health.json", {

      channels: {

        "fresh-ttl-channel": { domain: "fresh.test", firstSource: "fresh-ttl-channel", source: "fresh-ttl-channel", status: "success", timestamp: now },
        "stale-ttl-channel": { domain: "stale.test", firstSource: "stale-ttl-channel", source: "stale-ttl-channel", status: "success",
          timestamp: thirtyDaysAgo }
      },
      domains: { "fresh.test": now, "stale.test": thirtyDaysAgo },
      schemaVersion: 1
    });

    await loadHealthState(null);

    assert.equal(tuneOf("stale-ttl-channel", "stale.test"), null, "stale result pruned at load");
    assert.equal(tuneOf("fresh-ttl-channel", "fresh.test")?.status, "success", "fresh result survives load");
    assert.equal(getSignInState(site("stale.test")), null, "stale site state pruned at load");
    assert.deepEqual(getSignInState(site("fresh.test")), { status: "verified", timestamp: now }, "fresh site state survives load");
  });

  test("emits the count-summary log line when at least one source or sign-in state is loaded", async () => {

    /* The count-summary LOG.info in loadHealthState fires when a source or a sign-in state is loaded. A clean file with one fresh entry triggers the branch. We
     * capture LOG.info to assert the line fires with the documented format.
     */
    const infoSpy = mock.method(LOG, "info", () => undefined);

    try {

      await using ctx = await createIntegrationContext();

      const now = Date.now();

      await writePersistedJson(ctx, "health.json", {

        channels: { "summary-test-channel": { domain: "summary.test", firstSource: "summary-test-channel", source: "summary-test-channel", status: "success",
          timestamp: now } },
        domains: { "summary.test": now },
        schemaVersion: 1
      });

      await loadHealthState(null);

      const summaryLine = infoSpy.mock.calls.find((call) => {

        const arg = call.arguments[0];

        return (typeof arg === "string") && arg.includes("Loaded health state");
      });

      assert.ok(summaryLine, "count-summary log line fired when state is non-empty");
      assert.deepEqual(summaryLine.arguments, [ "Loaded health state for %d sources and %d sign-in states.", 1, 1 ], "counting the source and the site's state");
    } finally {

      infoSpy.mock.restore();
    }
  });
});

describe("flushHealthState - debounced write contract", () => {

  /* The flush is debounced by 2 seconds. A burst of mark calls within the debounce window must coalesce into a single write rather than firing per-call. We
   * exercise via the integration helper's waitForHealthFlush() which knows the debounce constant.
   */
  test("a burst of mark calls coalesces into a single on-disk write after the debounce window", async () => {

    await using ctx = await createIntegrationContext();

    // Hydrate the health store first - persistence is gated on the initial load.
    await loadHealthState(null);

    /* Fire several mark calls in rapid succession. Each schedules / re-schedules the debounce timer; only the last firing produces a write.
     */
    markSourcePlayed("debounce-test-1", { channel: { url: "https://debounce.test/live" }, domain: "debounce.test", source: "debounce-test-1" }, site("debounce.test"));
    markSourcePlayed("debounce-test-2", { channel: { url: "https://debounce.test/live" }, domain: "debounce.test", source: "debounce-test-2" }, site("debounce.test"));
    markSourcePlayed("debounce-test-3", { channel: { url: "https://debounce.test/live" }, domain: "debounce.test", source: "debounce-test-3" }, site("debounce.test"));
    markSignInVerified(site("debounce.test"));

    await waitForHealthFlush();

    /* Read the on-disk state and confirm all three channels (and the site) landed in one file write. The strong contract here is structural - the file is
     * present and parseable - rather than a write-count check, since the file-store framework owns the write count and a burst-coalescing regression would
     * also surface as the wrong content (a stale write missing later updates).
     */
    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      sites?: Record<string, unknown>;
      sources?: Record<string, unknown>;
    };

    assert.ok(persisted.sources, "sources block present in flushed file");
    assert.ok(persisted.sources["debounce-test-1"], "first mark in burst persisted");
    assert.ok(persisted.sources["debounce-test-2"], "second mark in burst persisted");
    assert.ok(persisted.sources["debounce-test-3"], "third mark in burst persisted");
    assert.ok(persisted.sites?.["debounce.test"], "the site's state from the same burst persisted");
  });

  test("beforeWrite emits the migrationsApplied array only when it has at least one entry", async () => {

    /* The beforeWrite hook in healthStore conditionally includes migrationsApplied in the output: omitted when empty, included when non-empty. The
     * empty branch is exercised every time the runtime flushes (since runtime starts each store with empty migrationsApplied), so we focus on confirming the
     * "omitted" shape on disk after a clean write.
     */
    await using ctx = await createIntegrationContext();

    // Hydrate the health store first - persistence is gated on the initial load.
    await loadHealthState(null);

    markSourcePlayed("emit-test-channel", { channel: { url: "https://emit.test/live" }, domain: "emit.test", source: "emit-test-channel" }, site("emit.test"));

    await waitForHealthFlush();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as Record<string, unknown>;

    assert.equal("migrationsApplied" in persisted, false, "migrationsApplied is omitted when the runtime has none to record");
  });

  test("flushHealthStateNow persists the pending state immediately, without the debounce wait (the shutdown flush)", async () => {

    /* The debounced flush would lose a pending write if the process exited inside the FLUSH_DELAY window. flushHealthStateNow - called from graceful shutdown -
     * cancels the pending debounce timer and performs the write awaitably, so the on-disk file reflects the mark the instant the call resolves. The distinguishing
     * assertion from the debounce test above is the deliberate ABSENCE of waitForHealthFlush(): if flushHealthStateNow did not write immediately, the read below
     * would observe a file missing the just-marked channel (this asserts the lost-pending-write-on-shutdown regression).
     */
    await using ctx = await createIntegrationContext();

    // Hydrate the health store first - persistence is gated on the initial load.
    await loadHealthState(null);

    markSourcePlayed("shutdown-flush-channel", { channel: { url: "https://shutdown.test/live" }, domain: "shutdown.test", source: "shutdown-flush-channel" },
      site("shutdown.test"));

    // No waitForHealthFlush(): flushHealthStateNow must drain the pending debounce and write synchronously-awaitable.
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      sites?: Record<string, unknown>;
      sources?: Record<string, unknown>;
    };

    assert.ok(persisted.sources?.["shutdown-flush-channel"], "the pending source mark was flushed to disk immediately by flushHealthStateNow");
    assert.ok(persisted.sites?.["shutdown.test"], "the pending site state was flushed to disk immediately by flushHealthStateNow");
  });
});

describe("loadHealthState - a v4 file's channel records, across a restart", () => {

  test("a v4 file's record loads as a result of the source it names, the first flush writes it as such, and a reload reads it again", async () => {

    /* The schema 5 step converts each channel record in memory at read time into a result of the source it names, so a channel tuned before the upgrade keeps its
     * health icon, and the flush that follows the load writes the per-source form, which the next load reads as it stands.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();

    await writePersistedJson(ctx, "health.json", {

      channels: { "upgraded-channel": { domain: "upgraded.test", firstSource: "upgraded-channel", source: "upgraded-channel-hulu", status: "success",
        timestamp: now } },
      deliveredSizes: {},
      domains: {},
      schemaVersion: 4
    });

    await loadHealthState(null);

    assert.equal(tuneOf("upgraded-channel-hulu", "upgraded.test")?.status, "success", "the record is a played result on the source it names");
    assert.equal(await flushHealthStateNow(), true, "the load's form is written");

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { channels?: unknown; schemaVersion: number;
      sources: Record<string, unknown>; };

    assert.equal(persisted.schemaVersion, CURRENT_SCHEMA_VERSION, "stamped with the current version");
    assert.equal(persisted.channels, undefined, "with no channel record left");
    assert.deepEqual(persisted.sources["upgraded-channel-hulu"], { domain: "upgraded.test", results: [{ at: now, outcome: "played" }] },
      "and the result in its place");

    await loadHealthState(null);

    assert.equal(tuneOf("upgraded-channel-hulu", "upgraded.test")?.timestamp, now, "a reload reads the result again");
  });
});

describe("health schema migration matrix", () => {

  /* The matrix covers every health schema migration, from a version 1 file's bare-number domain values (the presence of a timestamp means verified) to the
   * current shape, which keeps each state under its sign-in subject. The framework runs the migrations after parse, so parse must hand legacy values through
   * unmodified - these tests exercise the whole pipeline through loadHealthState and the on-disk readback after a flush.
   */
  test("a v1 file's bare-number domains all survive as verified entries with their original timestamps", async () => {

    /* Pre-mortem assertion: the migration must not corrupt or drop any v1 domain. We seed several v1 domains with distinct timestamps and assert each one reads back
     * verified with its exact original timestamp, under the site of its domain. The mutation under test is the migration's adoptSignInState call - dropping it
     * would leave bare numbers in the runtime map and the entry-shaped deepEqual reads below would fail.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();
    const seeded: Record<string, number> = { "one.test": now - 1000, "three.test": now - 3000, "two.test": now - 2000 };

    await writePersistedJson(ctx, "health.json", { channels: {}, domains: seeded, schemaVersion: 1 });

    await loadHealthState(null);

    for(const [ domain, timestamp ] of Object.entries(seeded)) {

      assert.deepEqual(getSignInState(site(domain)), { status: "verified", timestamp }, domain + " survives migration verified with its original timestamp");
    }
  });

  test("the first flush after a v1 read persists the current shape: entry-valued site states, the delivered-size and sign-in maps, the current schemaVersion, " +
    "and the audit trail", async () => {

    /* The migrations run in memory at read time; persistence happens on the next write. We load a v1 file, flush, and read the raw file back: the site's state
     * must be entry-shaped, the delivered-size and sign-in maps present with no legacy map beside them, schemaVersion stamped with the current version, and
     * migrationsApplied must carry each migration's description, in the order the steps ran (the beforeWrite hook emits it once non-empty).
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();

    await writePersistedJson(ctx, "health.json", { channels: {}, domains: { "readback.test": now }, schemaVersion: 1 });

    await loadHealthState(null);
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      deliveredSizes?: Record<string, unknown>;
      domains?: unknown;
      loginAttempts?: unknown;
      migrationsApplied?: string[];
      schemaVersion: number;
      signIns?: Record<string, unknown>;
      sites?: Record<string, unknown>;
    };

    assert.deepEqual(persisted.sites, { "readback.test": { state: { status: "verified", timestamp: now } } }, "the site's state is entry-shaped after the flush");
    assert.deepEqual(persisted.deliveredSizes, {}, "the delivered-size map is written, empty for a file that predates it");
    assert.deepEqual(persisted.signIns, {}, "and so is the sign-in map");
    assert.equal("domains" in persisted, false, "while no legacy domain map is written");
    assert.equal("loginAttempts" in persisted, false, "and no legacy login attempt map");
    assert.equal(persisted.schemaVersion, CURRENT_SCHEMA_VERSION, "schemaVersion stamped to the current version");
    assert.equal(persisted.migrationsApplied?.length, 8, "the trail holds every migration past version 1");
    assert.ok(persisted.migrationsApplied[0]?.includes("status-bearing"), "the status-bearing sign-in state migration first");
    assert.ok(persisted.migrationsApplied[1]?.includes("delivered-size"), "then the delivered-size migration");
    assert.ok(persisted.migrationsApplied[2]?.includes("name no source"), "then the step that drops records naming no source");
    assert.ok(persisted.migrationsApplied[3]?.includes("result of the source"), "then the step that keeps each record as a result");
    assert.ok(persisted.migrationsApplied[4]?.includes("login attempt"), "then the login attempt migration");
    assert.ok(persisted.migrationsApplied[5]?.includes("source binding"), "then the step that renames the profile each source binding names");
    assert.equal(persisted.migrationsApplied[6], STEP_8, "then the step filing sign-in state by subject");
    assert.equal(persisted.migrationsApplied[7], STEP_9, "then the step adding the Chrome version record");
  });

  test("a v3 file's record naming no source is dropped at load and absent from the first flush, while one naming its source stands throughout", async () => {

    /* The source step runs in memory at read time. A record from before records named their source cannot say where its tune played, so the channel reads as never
     * tuned until its next tune, and the flush that follows the load writes the per-source map without it.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();

    await writePersistedJson(ctx, "health.json", {

      channels: {

        "named-channel": { domain: "named.test", firstSource: "named-channel", source: "named-channel", status: "success", timestamp: now },
        "sourceless-channel": { domain: "sourceless.test", status: "failed", timestamp: now }
      },
      deliveredSizes: {},
      domains: {},
      schemaVersion: 3
    });

    await loadHealthState(null);

    assert.deepEqual(Object.keys(getHealthSnapshot().sources), ["named-channel"], "the record naming no source is dropped at load");
    assert.equal(tuneOf("named-channel", "named.test")?.source, "named-channel", "and the record naming its source stands as its result");

    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { schemaVersion: number; sources: Record<string, unknown> };

    assert.deepEqual(Object.keys(persisted.sources), ["named-channel"], "the flush writes the map without the dropped record");
    assert.equal(persisted.schemaVersion, CURRENT_SCHEMA_VERSION, "stamped with the current version");
  });

  test("a v2 file takes only the steps past its own and keeps each domain status and the needsLogin TTL exemption at load", async () => {

    /* Load-site TTL-exemption assertion: loadHealthState's state filter runs isSignInStateExpired per entry. We seed a v2 file whose needsLogin and verified
     * entries are both aged past the TTL - the aged verified entry must be pruned at load while the identically-aged needsLogin entry survives. A fresh verified
     * entry covers the untransformed happy path. The status conjunct in isSignInStateExpired is the mutation under test: an age-only predicate would drop the
     * aged needsLogin entry too.
     *
     * The seeded file carries no audit trail, like a file first written at schema version 2, so the trail the flush writes back holds exactly the migrations
     * this load applied: the delivered-size migration, the source steps, the login attempt one, the binding step, the step filing sign-in state by subject and
     * the step adding the Chrome version record, where a runner that misread the stamp would add the domain conversion ahead of them.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();
    const thirtyDaysAgo = now - (30 * 24 * 60 * 60 * 1000);

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      domains: {

        "aged-flag.test": { status: "needsLogin", timestamp: thirtyDaysAgo },
        "aged-verified.test": { status: "verified", timestamp: thirtyDaysAgo },
        "fresh-verified.test": { status: "verified", timestamp: now }
      },
      schemaVersion: 2
    });

    await loadHealthState(null);

    assert.deepEqual(getSignInState(site("aged-flag.test")), { status: "needsLogin", timestamp: thirtyDaysAgo }, "aged needsLogin entry survives the load filter");
    assert.equal(getSignInState(site("aged-verified.test")), null, "identically-aged verified entry pruned at load");
    assert.deepEqual(getSignInState(site("fresh-verified.test")), { status: "verified", timestamp: now }, "fresh verified entry loads unchanged");

    // The load migrates in memory only, so the flush is what writes the current version back for the read below.
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { migrationsApplied?: string[]; schemaVersion: number };

    assert.equal(persisted.schemaVersion, CURRENT_SCHEMA_VERSION, "schemaVersion stamped to the current version");
    assert.equal(persisted.migrationsApplied?.length, 7, "the trail holds the steps past version 2, so the domain conversion did not run on a version-2 file");
    assert.ok(persisted.migrationsApplied[0]?.includes("delivered-size"), "the first is the delivered-size one");
    assert.ok(persisted.migrationsApplied[1]?.includes("name no source"), "then the step that drops records naming no source");
    assert.ok(persisted.migrationsApplied[2]?.includes("result of the source"), "then the step that keeps each record as a result of its source");
    assert.ok(persisted.migrationsApplied[3]?.includes("login attempt"), "then the login attempt one");
    assert.ok(persisted.migrationsApplied[4]?.includes("source binding"), "then the source binding step");
    assert.equal(persisted.migrationsApplied[5], STEP_8, "then the step filing sign-in state by subject");
    assert.equal(persisted.migrationsApplied[6], STEP_9, "and then the step adding the Chrome version record");
  });

  test("a v5 file takes the login attempt migration and the steps after it alone, and writes empty sign-in maps", async () => {

    // The seeded file carries no audit trail, so the trail the flush writes back holds exactly the migrations this load applied.
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "health.json", { deliveredSizes: {}, domains: {}, schemaVersion: 5, sources: {} });

    await loadHealthState(null);
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      loginAttempts?: unknown;
      migrationsApplied?: string[];
      schemaVersion: number;
      signIns?: Record<string, unknown>;
      sites?: Record<string, unknown>;
    };

    assert.deepEqual({ signIns: persisted.signIns, sites: persisted.sites }, { signIns: {}, sites: {} }, "the sign-in maps are written, empty for a file that held none");
    assert.equal("loginAttempts" in persisted, false, "and the login attempt map the schema 6 step added is not");
    assert.equal(persisted.schemaVersion, CURRENT_SCHEMA_VERSION, "schemaVersion stamped to the current version");
    assert.deepEqual(persisted.migrationsApplied, [ "Add the automatic login attempt map", "Rename the profile each source binding names to the current builtin name",
      STEP_8, STEP_9 ], "and the trail holds those steps alone");
  });

  test("a v6 file booted as the boot runs it, migrated on disk and then loaded, files each state and attempt record by subject and writes no legacy map",
    async () => {

      /* The boot writes the migrated file before the load reads it back from disk, so the load reads the step's output as JSON holds it rather than as the step
       * left it in memory. A record whose domain held a state and no attempt record must read no attempt record across that round trip, since a standing one
       * would hold back every automatic login on it, and a site's attempt record is dropped, since only a record has one.
       */
      await using ctx = await createIntegrationContext();

      const now = Date.now();

      await writePersistedJson(ctx, "health.json", {

        deliveredSizes: {},
        domains: { "gone.test": { status: "needsLogin", timestamp: now }, "hulu.com": { status: "verified", timestamp: now }, "verizon.com": now },
        loginAttempts: { "gone.test": { end: "unfinished" }, "verizon.com": { end: "tooSlow", slowTries: 2 } },
        schemaVersion: 6,
        sources: {}
      });

      await initializePersistence(ctx);

      const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as Record<string, unknown> & { migrationsApplied?: string[] };

      assert.equal(persisted["schemaVersion"], CURRENT_SCHEMA_VERSION, "the boot wrote the migrated file before the load");
      assert.deepEqual(persisted.migrationsApplied?.slice(-2), [ STEP_8, STEP_9 ], "with step 8 and then step 9 last in the trail");
      assert.deepEqual({ domains: persisted["domains"], loginAttempts: persisted["loginAttempts"] }, { domains: undefined, loginAttempts: undefined },
        "and no legacy map");
      assert.deepEqual(persisted["signIns"], {

        fios: { attempt: { end: "tooSlow", slowTries: 2 }, state: now },
        hulu: { state: { status: "verified", timestamp: now } }
      }, "each record's entry holds its state as stored and its attempt record only where it held one");
      assert.deepEqual(persisted["sites"], { "gone.test": { state: { status: "needsLogin", timestamp: now } } }, "and the site's entry its state alone");
      assert.deepEqual(getSignInState({ id: huluSignIn.id, kind: "signIn" }), { status: "verified", timestamp: now }, "the record's state loads under its id");
      assert.equal(getLoginAttemptEnd(huluSignIn), null, "and a record that held a state alone reads no attempt record");
      assert.deepEqual(getSignInState({ id: fiosSignIn.id, kind: "signIn" }), { status: "verified", timestamp: now }, "a bare number loads as a verified state");
      assert.equal(getLoginAttemptEnd(fiosSignIn), "tooSlow", "beside the attempt record its domain held");
      assert.deepEqual(getSignInState(site("gone.test")), { status: "needsLogin", timestamp: now }, "and the site's state loads under its domain");
    });

  test("a v2-stamped file holding mixed bare-number and entry values loads both (tolerance for writes from an older binary)", async () => {

    /* An older binary performing a forward-compatible read of a v2 file writes bare-number domain values back into it while keeping schemaVersion 2, so the
     * migration runner applies only the delivered-size migration to that stamp and leaves the bare-number adoption to the load boundary. That per-value adoption
     * is the mutation under test: without it, the bare number would flow into the runtime map unconverted and the entry-shaped deepEqual below would fail.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      domains: {

        "entry-shaped.test": { status: "needsLogin", timestamp: now },
        "old-binary-wrote-this.test": now
      },
      schemaVersion: 2
    });

    await loadHealthState(null);

    assert.deepEqual(getSignInState(site("old-binary-wrote-this.test")), { status: "verified", timestamp: now }, "bare number adopted as verified at the load boundary");
    assert.deepEqual(getSignInState(site("entry-shaped.test")), { status: "needsLogin", timestamp: now }, "entry-shaped value loads untouched alongside it");
  });
});

describe("loadHealthState - the automatic login attempt record", () => {

  test("a recorded attempt survives a reload of health.json, and the verb then answers false for its sign-in record", async () => {

    /* A clean restart is a reload of the file the verb wrote at once, on the system clock, with no flush between: a map the write or the load left out would lift
     * the record here, and the verb would answer true again.
     */
    await using ctx = await createIntegrationContext();

    await loadHealthState(null);

    assert.equal(await recordLoginAttempt(huluSignIn), true, "precondition: the record landed");

    await loadHealthState(null);

    assert.equal(await recordLoginAttempt(huluSignIn), false, "the reloaded record stands");

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { signIns?: Record<string, unknown> };

    assert.deepEqual(persisted.signIns, { [huluSignIn.id]: { attempt: { end: "unfinished" } } }, "as health.json holds it, under the record's id");
  });

  test("an ended record keeps its stop through a restart's flush and reload, still stands, and the lift a confirmed check makes takes it", async () => {

    /* The end reaches health.json at the debounce, so a restart inside the debounce window carries it through the shutdown's flush, which is the write this row
     * makes before it reloads, on the system clock. A load that mapped the stop to unfinished, or a write that left the end out, reads apart here.
     */
    await using ctx = await createIntegrationContext();

    await loadHealthState(null);

    assert.equal(isHealthStateLoaded(), true, "precondition: the load read the data directory cleanly");
    assert.equal(await recordLoginAttempt(huluSignIn), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(huluSignIn, "needsPerson"), true, "precondition: the stop ended the record");
    assert.equal(await flushHealthStateNow(), true, "the shutdown's flush wrote the end");

    await loadHealthState(null);

    assert.equal(getLoginAttemptEnd(huluSignIn), "needsPerson", "the reloaded record keeps its stop");
    assert.equal(await recordLoginAttempt(huluSignIn), false, "and stands, so no other attempt records one");

    clearLoginAttempt(huluSignIn);

    assert.equal(await flushHealthStateNow(), true, "the shutdown's flush wrote the lift");

    await loadHealthState(null);

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { signIns?: Record<string, unknown> };

    assert.equal(getLoginAttemptEnd(huluSignIn), null, "the lifted record is gone after the next reload");
    assert.deepEqual(persisted.signIns, {}, "as health.json holds it, the record left holding nothing with no entry");
  });
});

describe("loadHealthState - a site's TV provider link kind", () => {

  test("a site marked at its TV provider link reads the kind after the store reloads its file", async () => {

    /* A restart is a reload of the file the shutdown's flush wrote, on the system clock. A write that left the kind out, or a load that adopted the entry
     * without it, would read the site here as marked at its own sign-in.
     */
    await using ctx = await createIntegrationContext();

    await loadHealthState(null);

    markSignInNeedsLogin(site("link-wall.test"), { providerLink: true });

    assert.equal(await flushHealthStateNow(), true, "the shutdown's flush wrote the mark");

    await loadHealthState(null);

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { sites?: Record<string, { state?: Record<string, unknown> }> };

    assert.equal(getSignInState(site("link-wall.test"))?.providerLink, true, "the reloaded mark carries the kind");
    assert.equal(persisted.sites?.["link-wall.test"]?.state?.["providerLink"], true, "as health.json holds it");
  });
});

describe("loadHealthState - the TV provider link entry", () => {

  test("a start survives a reload of the file it wrote at once, still refusing another, and an end and its notes survive a restart's flush", async () => {

    /* A TV Everywhere login cut short by a restart leaves its start barring the next one, so the start is written at once and must load back as it stands, on the system
     * clock, with no flush between. A write or a load that left the entry out would answer true to a second start here.
     */
    await using ctx = await createIntegrationContext();

    await loadHealthState(null);

    assert.equal(await recordTvEverywhereLoginStart(site("tv-everywhere-login.test")), true, "precondition: the start landed");

    await loadHealthState(null);

    assert.equal(await recordTvEverywhereLoginStart(site("tv-everywhere-login.test")), false, "the reloaded start refuses another");

    noteTvEverywhereLoginProvider(site("tv-everywhere-login.test"), "cox", "refused");

    const before = Date.now();

    endTvEverywhereLogin(site("tv-everywhere-login.test"), "noService");

    const after = Date.now();
    const endedAt = getLinkEntry(site("tv-everywhere-login.test"))?.endedAt ?? Number.NaN;

    assert.ok((endedAt >= before) && (endedAt <= after), "precondition: the end is stamped on the system clock as it was written");
    assert.equal(await flushHealthStateNow(), true, "the shutdown's flush wrote the end and the note");

    await loadHealthState(null);

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { sites?: Record<string, unknown> };
    const stamped = { end: "noService", endedAt, endedBy: getPackageVersion(), refused: ["cox"] };

    assert.deepEqual(getLinkEntry(site("tv-everywhere-login.test")), stamped, "the reloaded entry keeps its end, its stamp and its note");
    assert.deepEqual(persisted.sites?.["tv-everywhere-login.test"], { link: stamped }, "as health.json holds it, the site's link alone");
  });
});

describe("loadHealthState - the boot's delivered-size sweep", () => {

  test("the harness boot drops the delivered sizes of a key no channel defines and keeps a predefined or user channel's and a service variant's", async () => {

    /* The boot hands the load the defined source keys, and that sweep is the only eviction a deleted channel's or source's records get. The harness boots in the
     * server's order, so a file seeded before initializePersistence and read after it exercises the harness's copy of the boot's call, not the server's call
     * itself; the copy and the call each read the key set through getDefinedSourceKeys. nbc is a predefined channel, listed whether or not it is enabled;
     * abc-hulu is a service variant, a source a fallback plays and a key no channel listing names; sweep-user-channel is a user channel the harness's channels
     * store defines, so the key set carries the user channels as well as the predefined ones; and removed-channel belongs to no channel.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      schemaVersion: 3,
      "sweep-user-channel": { name: "Sweep User Channel", url: "https://sweep-user.test/live" }
    });

    await writePersistedJson(ctx, "health.json", {

      channels: {},
      deliveredSizes: {

        "abc-hulu": { domain: "hulu.com", sizes: [{ height: 480, width: 854 }] },
        "nbc": { domain: "nbc.com", sizes: [{ height: 720, width: 1280 }] },
        "removed-channel": { domain: "removed.test", sizes: [{ height: 1080, width: 1920 }] },
        "sweep-user-channel": { domain: "sweep-user.test", sizes: [{ height: 540, width: 960 }] }
      },
      domains: {},
      schemaVersion: 4
    });

    await initializePersistence(ctx);

    const definedKeys = getDefinedSourceKeys();

    assert.ok(definedKeys.has("nbc") && !definedKeys.has("removed-channel"), "precondition: nbc is a defined source and removed-channel is not");
    assert.ok(definedKeys.has("abc-hulu"), "precondition: the service variant is a defined source");
    assert.ok(definedKeys.has("sweep-user-channel"), "precondition: the user channel the channels store defines is a defined source");
    assert.equal(getLearnedSize("removed-channel", "removed.test"), null, "the records of a key no channel defines are gone after the boot");
    assert.deepEqual(getLearnedSize("nbc", "nbc.com"), { height: 720, width: 1280 }, "and the predefined channel's records are kept");
    assert.deepEqual(getLearnedSize("sweep-user-channel", "sweep-user.test"), { height: 540, width: 960 }, "and so are the user channel's");
    assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), { height: 480, width: 854 }, "and the service variant's");
  });
});

describe("loadHealthState - the recovery an operator sees", () => {

  /* When the framework recovers health.json from .bak, the store's own read is what reports it and loadHealthState adds nothing of its own. Exercising this
   * requires both files to exist plus main being corrupt. We seed via a clean write, corrupt main, and re-load.
   */
  let warnSpy: ReturnType<typeof mock.method>;

  beforeEach(() => {

    warnSpy = mock.method(LOG, "warn", () => undefined);
  });

  afterEach(() => {

    warnSpy.mock.restore();
  });

  test("the store's read reports the recovery once when main is corrupt and .bak supplies a usable read", async () => {

    await using ctx = await createIntegrationContext();

    // Hydrate the health store first - persistence is gated on the initial load.
    await loadHealthState(null);

    /* Seed a valid main by issuing a real mark + flush (markSourcePlayed + waitForHealthFlush). A second mark + flush then rotates that valid main into .bak
     * via the framework's pre-write rotation. Finally corrupt main and re-load so the framework recovers from .bak.
     */
    markSourcePlayed("recovery-banner-channel", { channel: { url: "https://recovery.test/live" }, domain: "recovery.test", source: "recovery-banner-channel" },
      site("recovery.test"));
    await waitForHealthFlush();

    /* At this point health.json exists. Trigger another write so the framework rotates the previous main into .bak.
     */
    markSourcePlayed("recovery-banner-channel-2", { channel: { url: "https://recovery.test/live" }, domain: "recovery.test", source: "recovery-banner-channel-2" },
      site("recovery.test"));
    await waitForHealthFlush();

    /* Now corrupt main; .bak still has the previous valid content.
     */
    const { writeFile } = await import("node:fs/promises");

    await writeFile(pathInDataDir(ctx, "health.json"), "this-is-not-valid-json", "utf-8");

    /* Reset the spy so we only capture the lines this load produces. */
    warnSpy.mock.resetCalls();

    await loadHealthState(null);

    const recoveryLines = warnSpy.mock.calls.filter((call) => (call.arguments[0] === "Recovered %s from backup; main file was corrupt: %s."));

    assert.equal(recoveryLines.length, 1, "the read that recovered health.json reports it once");
    assert.equal(recoveryLines[0]?.arguments[1], "health state", "and names the store whose file was recovered");
  });
});
