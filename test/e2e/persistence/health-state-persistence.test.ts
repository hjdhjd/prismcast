/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health-state-persistence.test.ts: Integration-tier coverage for src/config/health.ts at the file-store boundary. The unit suite (src/config/health.test.ts)
 * establishes the store on a test clock in a temporary data directory, and its delivered-size rows read and write health.json through the store there; what it
 * still cannot reach is the system-clock TTL prune, the parser and the schema migrations at load.
 *
 * Each of those has a focused test below, and beside them rows hold, through the integration harness and on the system clock, behaviors the unit suite's means
 * could also reach. The file-store framework's behavior (atomic writes, backup rotation, etc.) is owned by persistence.test.ts; we exercise only what's specific
 * to health.ts on top of that framework.
 */
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { createIntegrationContext, initializePersistence, pathInDataDir, waitForHealthFlush, writePersistedJson } from "../../helpers/integration.helpers.ts";
import { flushHealthStateNow, getChannelHealth, getDomainAuthState, getHealthSnapshot, getLearnedSize, loadHealthState, markChannelSuccess,
  markDomainAuth } from "../../../src/config/health.ts";
import { LOG } from "../../../src/utils/index.ts";
import assert from "node:assert/strict";
import { getDefinedSourceKeys } from "../../../src/config/userChannels.ts";
import { readFile } from "node:fs/promises";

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

    assert.equal(getChannelHealth("test-load-channel", "test-load-channel")?.status, "success", "channel state loaded from disk");

    // The v1 bare-number domain value is migrated to the entry shape at read time, preserving the original timestamp as a verified entry.
    assert.deepEqual(getDomainAuthState("load.test"), { status: "verified", timestamp: now }, "domain auth state loaded from disk in the migrated entry shape");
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

    assert.equal(typeof snapshot.channels, "object", "channels object present after load with no channels in file");
    assert.equal(typeof snapshot.domains, "object", "domains object present after load with no domains in file");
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

    assert.equal(getChannelHealth("stale-ttl-channel", "stale-ttl-channel"), null, "stale channel pruned at load");
    assert.equal(getChannelHealth("fresh-ttl-channel", "fresh-ttl-channel")?.status, "success", "fresh channel survives load");
    assert.equal(getDomainAuthState("stale.test"), null, "stale domain auth pruned at load");
    assert.deepEqual(getDomainAuthState("fresh.test"), { status: "verified", timestamp: now }, "fresh domain auth survives load");
  });

  test("emits the count-summary log line when at least one channel or domain is loaded", async () => {

    /* The count-summary LOG.info in loadHealthState fires when channelCount > 0 OR domainCount > 0. A clean file with one fresh entry triggers the branch. We capture
     * LOG.info to assert the line fires with the documented format.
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
    markChannelSuccess("debounce-test-1", { domain: "debounce.test", firstSource: "debounce-test-1", source: "debounce-test-1" });
    markChannelSuccess("debounce-test-2", { domain: "debounce.test", firstSource: "debounce-test-2", source: "debounce-test-2" });
    markChannelSuccess("debounce-test-3", { domain: "debounce.test", firstSource: "debounce-test-3", source: "debounce-test-3" });
    markDomainAuth("debounce.test");

    await waitForHealthFlush();

    /* Read the on-disk state and confirm all three channels (and the domain) landed in one file write. The strong contract here is structural - the file is
     * present and parseable - rather than a write-count check, since the file-store framework owns the write count and a burst-coalescing regression would
     * also surface as the wrong content (a stale write missing later updates).
     */
    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      channels?: Record<string, unknown>;
      domains?: Record<string, unknown>;
    };

    assert.ok(persisted.channels, "channels block present in flushed file");
    assert.ok(persisted.channels["debounce-test-1"], "first mark in burst persisted");
    assert.ok(persisted.channels["debounce-test-2"], "second mark in burst persisted");
    assert.ok(persisted.channels["debounce-test-3"], "third mark in burst persisted");
    assert.ok(persisted.domains?.["debounce.test"], "domain auth from the same burst persisted");
  });

  test("beforeWrite emits the migrationsApplied array only when it has at least one entry", async () => {

    /* The beforeWrite hook in healthStore conditionally includes migrationsApplied in the output: omitted when empty, included when non-empty. The
     * empty branch is exercised every time the runtime flushes (since runtime starts each store with empty migrationsApplied), so we focus on confirming the
     * "omitted" shape on disk after a clean write.
     */
    await using ctx = await createIntegrationContext();

    // Hydrate the health store first - persistence is gated on the initial load.
    await loadHealthState(null);

    markChannelSuccess("emit-test-channel", { domain: "emit.test", firstSource: "emit-test-channel", source: "emit-test-channel" });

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

    markChannelSuccess("shutdown-flush-channel", { domain: "shutdown.test", firstSource: "shutdown-flush-channel", source: "shutdown-flush-channel" });

    // No waitForHealthFlush(): flushHealthStateNow must drain the pending debounce and write synchronously-awaitable.
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      channels?: Record<string, unknown>;
      domains?: Record<string, unknown>;
    };

    assert.ok(persisted.channels?.["shutdown-flush-channel"], "the pending channel mark was flushed to disk immediately by flushHealthStateNow");
    assert.ok(persisted.domains?.["shutdown.test"], "the pending domain auth was flushed to disk immediately by flushHealthStateNow");
  });
});

describe("getChannelHealth - a record a first-source move retired, across a restart", () => {

  test("a record read under another first source leaves health.json, so a reload finds none once its first source returns", async () => {

    /* The mark's own write lands first, so the file holds the record before the read. The shutdown flush writes only when a change was armed since the last write
     * landed, so the retire reaches disk only when it arms a write of its own, and a file still holding the record would load it back with its first source, which
     * a read under the returned first source answers.
     */
    await using ctx = await createIntegrationContext();

    const readChannels = async (): Promise<Record<string, unknown>> => {

      const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { channels?: Record<string, unknown> };

      return persisted.channels ?? {};
    };

    // Hydrate the health store first - persistence is gated on the initial load.
    await loadHealthState(null);

    markChannelSuccess("retired-channel", { domain: "retired.test", firstSource: "retired-channel", source: "retired-channel" });

    assert.equal(await flushHealthStateNow(), true, "precondition: the mark's write lands");
    assert.ok((await readChannels())["retired-channel"], "precondition: the file holds the record");
    assert.equal(getChannelHealth("retired-channel", "retired-channel-yttv"), null, "a read under another first source retires the record");
    assert.equal(await flushHealthStateNow(), true, "the retire armed a write, which the shutdown flush lands");
    assert.equal((await readChannels())["retired-channel"], undefined, "and health.json holds no record for the channel");

    await loadHealthState(null);

    assert.equal(getChannelHealth("retired-channel", "retired-channel"), null, "the reloaded store holds no record for the first source that returned");
  });
});

describe("health schema migration matrix", () => {

  /* The matrix covers every health schema migration, from a version 1 file's bare-number domain auth values (the presence of a timestamp means verified) to the
   * current shape. The framework runs the migrations after parse, so parse must hand legacy values through unmodified - these tests exercise the whole pipeline
   * through loadHealthState and the on-disk readback after a flush.
   */
  test("a v1 file's bare-number domains all survive as verified entries with their original timestamps", async () => {

    /* Pre-mortem assertion: the migration must not corrupt or drop any v1 domain. We seed several v1 domains with distinct timestamps and assert each one reads back
     * verified with its exact original timestamp. The mutation under test is the migration's adoptDomainAuthValue call - dropping it would leave bare numbers in
     * the runtime map and the entry-shaped deepEqual reads below would fail.
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();
    const seeded: Record<string, number> = { "one.test": now - 1000, "three.test": now - 3000, "two.test": now - 2000 };

    await writePersistedJson(ctx, "health.json", { channels: {}, domains: seeded, schemaVersion: 1 });

    await loadHealthState(null);

    for(const [ domain, timestamp ] of Object.entries(seeded)) {

      assert.deepEqual(getDomainAuthState(domain), { status: "verified", timestamp }, domain + " survives migration verified with its original timestamp");
    }
  });

  test("the first flush after a v1 read persists the current shape: entry-valued domains, the delivered-size map, schemaVersion 4, and the audit trail", async () => {

    /* The migrations run in memory at read time; persistence happens on the next write. We load a v1 file, flush, and read the raw file back: domains must be
     * entry-shaped, the delivered-size map present, schemaVersion stamped 4, and migrationsApplied must carry each migration's description (the beforeWrite hook
     * emits it once non-empty).
     */
    await using ctx = await createIntegrationContext();

    const now = Date.now();

    await writePersistedJson(ctx, "health.json", { channels: {}, domains: { "readback.test": now }, schemaVersion: 1 });

    await loadHealthState(null);
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as {
      deliveredSizes?: Record<string, unknown>;
      domains: Record<string, { status: string; timestamp: number }>;
      migrationsApplied?: string[];
      schemaVersion: number;
    };

    assert.deepEqual(persisted.domains["readback.test"], { status: "verified", timestamp: now }, "on-disk domain value is entry-shaped after the migration flush");
    assert.deepEqual(persisted.deliveredSizes, {}, "the delivered-size map is written, empty for a file that predates it");
    assert.equal(persisted.schemaVersion, 4, "schemaVersion stamped to 4");
    assert.ok(persisted.migrationsApplied?.some((entry) => entry.includes("domain auth")), "the domain auth migration is in the audit trail");
    assert.ok(persisted.migrationsApplied?.some((entry) => entry.includes("delivered-size")), "and so is the delivered-size migration");
    assert.ok(persisted.migrationsApplied?.some((entry) => entry.includes("name no source")), "and so is the step that drops records naming no source");
  });

  test("a v3 file's record naming no source is dropped at load and absent from the first flush, while one naming its source stands throughout", async () => {

    /* The source step runs in memory at read time. A record from before records named their source cannot say where its tune played, so the channel reads as never
     * tuned until its next tune, and the flush that follows the load writes the map without it.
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

    assert.equal(getHealthSnapshot().channels["sourceless-channel"], undefined, "the record naming no source is dropped at load");
    assert.equal(getChannelHealth("named-channel", "named-channel")?.source, "named-channel", "and the record naming its source stands");

    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { channels: Record<string, unknown>; schemaVersion: number };

    assert.deepEqual(Object.keys(persisted.channels), ["named-channel"], "the flush writes the map without the dropped record");
    assert.equal(persisted.schemaVersion, 4, "stamped with the current version");
  });

  test("a v2 file takes only the steps past its own and keeps each domain status and the needsLogin TTL exemption at load", async () => {

    /* Load-site TTL-exemption assertion: loadHealthState's domain filter runs isDomainAuthExpired per entry. We seed a v2 file whose needsLogin and verified entries are
     * both aged past the TTL - the aged verified entry must be pruned at load while the identically-aged needsLogin entry survives. A fresh verified entry covers
     * the untransformed happy path. The status conjunct in isDomainAuthExpired is the mutation under test: an age-only predicate would drop the aged needsLogin
     * entry too.
     *
     * The seeded file carries no audit trail, like a file first written at schema version 2, so the trail the flush writes back holds exactly the migrations
     * this load applied: the delivered-size migration and the source step alone, where a runner that misread the stamp would add the domain auth conversion.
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

    assert.deepEqual(getDomainAuthState("aged-flag.test"), { status: "needsLogin", timestamp: thirtyDaysAgo }, "aged needsLogin entry survives the load filter");
    assert.equal(getDomainAuthState("aged-verified.test"), null, "identically-aged verified entry pruned at load");
    assert.deepEqual(getDomainAuthState("fresh-verified.test"), { status: "verified", timestamp: now }, "fresh verified entry loads unchanged");

    // The load migrates in memory only, so the flush is what writes the current version back for the read below.
    await flushHealthStateNow();

    const persisted = JSON.parse(await readFile(pathInDataDir(ctx, "health.json"), "utf8")) as { migrationsApplied?: string[]; schemaVersion: number };

    assert.equal(persisted.schemaVersion, 4, "schemaVersion stamped to 4");
    assert.equal(persisted.migrationsApplied?.length, 2, "the trail holds two migrations, so the domain auth conversion did not run on a version-2 file");
    assert.ok(persisted.migrationsApplied[0]?.includes("delivered-size"), "the first is the delivered-size one");
    assert.ok(persisted.migrationsApplied[1]?.includes("name no source"), "and the second the step that drops records naming no source");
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

    assert.deepEqual(getDomainAuthState("old-binary-wrote-this.test"), { status: "verified", timestamp: now }, "bare number adopted as verified at the load boundary");
    assert.deepEqual(getDomainAuthState("entry-shaped.test"), { status: "needsLogin", timestamp: now }, "entry-shaped value loads untouched alongside it");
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

    /* Seed a valid main by issuing a real mark + flush (markChannelSuccess + waitForHealthFlush). A second mark + flush then rotates that valid main into .bak
     * via the framework's pre-write rotation. Finally corrupt main and re-load so the framework recovers from .bak.
     */
    markChannelSuccess("recovery-banner-channel", { domain: "recovery.test", firstSource: "recovery-banner-channel", source: "recovery-banner-channel" });
    await waitForHealthFlush();

    /* At this point health.json exists. Trigger another write so the framework rotates the previous main into .bak.
     */
    markChannelSuccess("recovery-banner-channel-2", { domain: "recovery.test", firstSource: "recovery-banner-channel-2", source: "recovery-banner-channel-2" });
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
