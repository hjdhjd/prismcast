/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * migrations.test.ts: Integration coverage for the channel-store schema migration runner against real on-disk fixtures. Unit tests in persistence.test.ts exercise the
 * migration FRAMEWORK (run-in-order, gap detection, forward-compat, re-running safely) against synthetic stores; this suite exercises the actual production migrations
 * declared in store/migrations.ts against canonical historical fixtures, catching regressions where a future migration breaks an older shape's upgrade path. The
 * production migrations are:
 *
 *   - schema v1 -> v2: stamp canonicalKey on hyphenated user channel entries whose identity matches a predefined canonical.
 *   - schema v2 -> v3: rename foxcom service references to foxone (and the special case fox-site -> fox-foxone).
 *   - schema v3 -> v4: remove each user-keyed variant that tunes exactly as another entry of its channel, and move a selection naming it to the entry that stays.
 *   - schema v5 -> v6: give each stored profile its current builtin name, then remove the variants that leaves duplicated, moving a source choice naming one.
 *
 * The profiles and health stores' steps for the current builtin profile names run here too, each seeded at the version before its step.
 *
 * Each test seeds a fresh data directory with a v1 channels.json (no schemaVersion field, treated as version 1 by the framework), then drives the migration
 * runner through the initializePersistence helper. That helper calls ensureAllMigrated() first, which runs each store's ensureMigrated() and persists the
 * upgrade to disk; only afterward does it call the load functions (initializeUserChannels) to hydrate module state from the already-migrated, already-persisted
 * content. After ensureAllMigrated has run, the on-disk file is re-read to verify the upgrade landed durably (not just in memory).
 */

import type { CanonicalChannel, VariantChannel } from "../../../src/types/index.ts";
import { createIntegrationContext, initializePersistence, pathInDataDir, readPersistedJson, writePersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { ensureAllMigrated, snapshotAllForRelease } from "../../../src/config/persistence.ts";
import { mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { CURRENT_CONFIG_SCHEMA_VERSION } from "../../../src/config/settings/store/migrations.ts";
import { PREDEFINED_CHANNELS } from "../../../src/config/channels/catalog.ts";
import assert from "node:assert/strict";
import { getServiceGroup } from "../../../src/config/services/services.ts";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { readChannels } from "../../../src/config/channels/store/channelsFile.ts";
import { subscribeToLogs } from "../../../src/utils/logging/logEmitter.ts";

describe("persistence migrations", () => {

  test("v1 channels file with no schemaVersion field migrates to v6 and records the audit trail", async () => {

    /* Seed: a v1-shape channels.json (no schemaVersion key). The framework's parser treats absent schemaVersion as 1, so the runner must apply every migration
     * in sequence. After ensureAllMigrated runs (driven by initializePersistence), the on-disk file should carry schemaVersion: 6 and a migrationsApplied
     * audit list with every description in order.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      // No schemaVersion - framework treats as v1.
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "channels.json");

    assert.ok((typeof persisted === "object") && (persisted !== null), "channels.json should be a JSON object");
    assert.equal((persisted as { schemaVersion: unknown }).schemaVersion, 6, "schemaVersion should be at the current version");

    const migrationsApplied = (persisted as { migrationsApplied?: unknown }).migrationsApplied;

    assert.ok(Array.isArray(migrationsApplied), "migrationsApplied audit trail should be present");
    assert.equal(migrationsApplied.length, 5, "every migration should have been applied (v1->v2, v2->v3, v3->v4, v4->v5 and v5->v6)");
    assert.match(migrationsApplied[0] as string, /canonicalKey/i, "first migration should be the canonicalKey stamping");
    assert.match(migrationsApplied[1] as string, /foxcom|foxone/i, "second migration should be the foxcom rename");
    assert.match(migrationsApplied[2] as string, /duplicate/i, "third migration should be the duplicate removal");
    assert.match(migrationsApplied[3] as string, /selection/i, "fourth migration should be the selection reset");
    assert.match(migrationsApplied[4] as string, /profile/i, "fifth migration should be the profile rename");
  });

  test("v2 channels with a foxcom service selection chain through the rename and the reset, which counts it once", async () => {

    /* Seed a v2-shape channels.json with a serviceSelection referencing a -foxcom variant on the fox canonical. The v2->v3 migration renames it to -foxone.
     * We use the fox canonical specifically because it's a real predefined canonical with a real fox-foxone variant - any other canonical would have its
     * selection cleaned up at startup as referencing a non-existent variant (initializeUserChannels validates selections against the rebuilt service group
     * taxonomy).
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      schemaVersion: 2,
      serviceSelections: { fox: "fox-foxcom" }
    });

    const warnings: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.level === "warn") {

        warnings.push(entry.message);
      }
    });

    await initializePersistence(ctx);
    unsubscribe();

    const persisted = await readPersistedJson(ctx, "channels.json") as { channelSources?: unknown; serviceSelections?: unknown };

    assert.equal(persisted.serviceSelections, undefined, "the selections are gone from the file");
    assert.equal(persisted.channelSources, undefined, "and the reset names no source for the channel");
    assert.equal(warnings.filter((line) => line.startsWith("The upgrade to channel sources reset the service choice of 1 channel.")).length, 1,
      "one warning counts the selection");
  });

  test("foxcom-suffixed channel keys are renamed to foxone-suffixed during v2->v3", async () => {

    await using ctx = await createIntegrationContext();

    /* The v2->v3 migration renames channel KEYS that end in -foxcom to -foxone. We seed a v2 file with a fox-foxcom variant entry whose URL DIFFERS from the
     * predefined fox-foxone (a custom-mirror URL) so normalizeChannelDeltas does not strip it as redundant - if the user's stored entry matched the
     * predefined defaults exactly, normalization would correctly drop it as a no-op delta. The custom URL ensures the migration's key-rename is observable
     * after normalization.
     */
    await writePersistedJson(ctx, "channels.json", {

      "fox-foxcom": { canonicalKey: "fox", url: "https://custom-fox-mirror.example.test/" },
      schemaVersion: 2
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.ok("fox-foxone" in persisted, "renamed key fox-foxone should be present");
    assert.equal("fox-foxcom" in persisted, false, "old key fox-foxcom should be gone");
    assert.equal((persisted["fox-foxone"] as { url: string }).url, "https://custom-fox-mirror.example.test/", "the renamed entry should preserve its url");
  });

  test("a file already at the current schema version is a no-op (repeat-safe)", async () => {

    /* Seed a file that already declares schemaVersion: 6. The runner should treat it as up-to-date and not record any new entries in migrationsApplied. We
     * also re-call initializePersistence a second time to prove no migrations are re-applied even after a full reload cycle.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      migrationsApplied: ["seeded-historical-entry"],
      schemaVersion: 6
    });

    await initializePersistence(ctx);

    const after = await readPersistedJson(ctx, "channels.json") as { migrationsApplied: unknown[]; schemaVersion: number };

    assert.equal(after.schemaVersion, 6, "schemaVersion should still be 6");
    assert.deepEqual(after.migrationsApplied, ["seeded-historical-entry"], "no new migrations should be appended when already at current");
  });

  test("forward-compatible read: a file declaring a newer schemaVersion is preserved without rolling back", async () => {

    /* If a future PrismCast version writes schemaVersion: 99 and an older binary reads it, the framework logs and proceeds without applying migrations -
     * downgrading would be more dangerous than tolerating unknown fields. We assert this contract: the file survives an init pass without losing its declared
     * version or its content.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      "future-channel": { name: "Future", url: "https://example.test/future" },
      schemaVersion: 99
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal(persisted["schemaVersion"], 99, "newer schemaVersion should be preserved on disk");
    assert.ok("future-channel" in persisted, "the unknown-future-shape entry should not be lost");
  });
});

describe("persistence migrations - chain ordering and repeat safety across stores", () => {

  /* This suite asserts the runner's behavior across two regimes that the per-step tests above did not directly exercise:
   *
   *   1. Chain coverage: a v1-fixture boot must apply every migration in chronological order, with each step's transformation visible in the final on-disk state.
   *      The per-step tests in the prior describe block cover individual steps; these tests exercise the whole chain together. We exercise the chain on each store
   *      that carries migrations (config.json's enabledProviders/foxcom/dvrHost migrations and channels.json's canonicalKey/foxcom-rename/duplicate-removal
   *      migrations) so the runner's contract holds independent of which store registers it.
   *
   *   2. Skip-already-applied no-op: a v2 config.json must skip v2 and apply every later migration; a v6 channels.json must skip every one. The skip-fully-current
   *      case is covered by the existing test verifying that a file already at the current schema version is a no-op; this block adds the partial-skip case so the
   *      runner's version-walking loop is asserted end-to-end.
   *
   * Migration descriptions are hard-coded constants in production (configMigrations and channelsMigrations registries). Tests reference them via inline string
   * literals because the registries are module-internal - the constants live in exactly one place in production, so a future rename forces a deliberate test
   * update rather than a silent drift. This is the same SSOT shape the existing tests use (regex match on the description); these tests tighten it to exact
   * equality so the guarantee that migrations run in chain order is enforced structurally.
   */

  // Production-canonical migration descriptions, config.json's from configMigrations in src/config/settings/store/migrations.ts and channels.json's from
  // channelsMigrations in src/config/channels/store/migrations.ts. See the block comment above for why these live as test-side constants.
  const CONFIG_V2_DESCRIPTION = "Rename legacy provider-themed channel field names and foxcom service tag to foxone";
  const CONFIG_V3_DESCRIPTION = "Move dvrHost into channelsDvr.host (split legacy host:port format)";
  const CONFIG_V4_DESCRIPTION = "Drop the retired capture mode setting";
  const CONFIG_V5_DESCRIPTION = "Drop the retired channel lineup precaching list";
  const CONFIG_V6_DESCRIPTION = "Rename the service filter to the ordered service list and mark the upgrade to order it";
  const CHANNELS_V2_DESCRIPTION = "Stamp canonicalKey on legacy user channel variant entries";
  const CHANNELS_V3_DESCRIPTION = "Rename foxcom service references to foxone and persist legacy field name cleanup";
  const CHANNELS_V4_DESCRIPTION = "Remove duplicate channel variants and repoint their selections";
  const CHANNELS_V5_DESCRIPTION = "Reset every channel's service selection to the new source order";
  const CHANNELS_V6_DESCRIPTION = "Rename stored profiles to the current builtin names and remove the variants that leaves duplicated";

  test("v1 config.json with v2 + v3 legacy fields chains both transformations and records descriptions in version order", async () => {

    /* Seed a config.json with no schemaVersion (treated as v1), an enabledProviders array (v2 renames to enabledServices and remaps foxcom -> foxone, and v6 renames that
     * to serviceOrder), AND a legacy dvrHost with an embedded port (v3 splits into channelsDvr.host + channelsDvr.port). After ensureAllMigrated runs, all three
     * transformations must be visible together and migrationsApplied must list every migration's description from v2 on, in version order.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", {

      channels: { enabledProviders: [ "hulu", "foxcom" ] },
      dvrHost: "192.168.1.5:9999"

      // No schemaVersion - framework treats as v1.
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "config.json") as {
      channels?: { enabledProviders?: unknown; enabledServices?: unknown; serviceOrder?: unknown[] };
      channelsDvr?: { host?: string; port?: number };
      migrationsApplied?: unknown[];
      schemaVersion?: number;
    };

    assert.equal(persisted.schemaVersion, CURRENT_CONFIG_SCHEMA_VERSION, "config.json should be at the current schema version after the chain");

    // v2's transformations: enabledProviders renamed AND foxcom remapped to foxone.
    assert.equal(persisted.channels?.enabledProviders, undefined, "legacy enabledProviders key should be deleted by v2");
    assert.deepEqual(persisted.channels?.serviceOrder, [ "hulu", "foxone" ], "v2 and v6 should rename enabledProviders and v2 remap foxcom to foxone");
    assert.equal(persisted.channels.enabledServices, undefined, "v6 should delete the name v2 gave it");

    // v3's transformation: dvrHost split into channelsDvr.host + channelsDvr.port.
    const channelsDvr = persisted.channelsDvr ?? {};

    assert.equal(channelsDvr.host, "192.168.1.5", "v3 should split host portion into channelsDvr.host");
    assert.equal(channelsDvr.port, 9999, "v3 should split embedded port into channelsDvr.port");
    assert.equal((persisted as { dvrHost?: unknown }).dvrHost, undefined, "legacy dvrHost field should be deleted by v3");

    // Application order is the runner's structural rule: applied[0] is the version it ran first.
    assert.deepEqual(persisted.migrationsApplied, [ CONFIG_V2_DESCRIPTION, CONFIG_V3_DESCRIPTION, CONFIG_V4_DESCRIPTION, CONFIG_V5_DESCRIPTION, CONFIG_V6_DESCRIPTION ],
      "migrationsApplied should list every migration from v2 on, in version order");
  });

  test("v1 channels.json chains canonicalKey stamping (v2) and foxcom rename (v3) in a single boot", async () => {

    /* Seed a v1 channels.json that simultaneously triggers BOTH channel migrations: a hyphenated user entry that v2 will canonicalKey-stamp AND a serviceSelection
     * referencing -foxcom that v3 will rename. After the boot, the canonicalKey is stamped AND the selection is renamed AND migrationsApplied lists both
     * descriptions in version order.
     *
     * The hyphenated entry has a key whose prefix is a real predefined canonical (abc) and a custom URL only - no identity fields are set, so the v2
     * shape-compatibility classifier (collectLegacyVariantStamps) sees every CHANNEL_IDENTITY_KEY as undefined-on-stored-side and stamps the entry. Identity
     * divergence (e.g., a custom name) would correctly mark the entry as a user standalone and skip it; we deliberately avoid that path. The fox-foxcom
     * selection refers to the well-known fox-foxone variant post-rename. Together these prove that v2 and v3 ran on the same boot against the same file.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      "abc-custom": { url: "https://abc-custom.example.test/" },
      serviceSelections: { fox: "fox-foxcom" }

      // No schemaVersion - framework treats as v1.
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown> & {
      migrationsApplied?: unknown[];
      schemaVersion?: number;
      serviceSelections?: Record<string, string>;
    };

    assert.equal(persisted.schemaVersion, 6, "channels.json should be at the current schema version after the chain");

    // v2's transformation: canonicalKey stamped on the hyphenated entry whose prefix matches a predefined canonical.
    const abcEntry = persisted["abc-custom"] as { canonicalKey?: string; url?: string } | undefined;

    assert.ok(abcEntry, "abc-custom entry should still exist after migration");
    assert.equal(abcEntry.canonicalKey, "abc", "v2 should stamp canonicalKey on the hyphenated user entry");

    // v3's transformation: foxcom selection renamed to foxone.
    assert.equal(persisted.serviceSelections, undefined, "v5 should reset the selection v3 renamed");

    // Application order: each description in version order in migrationsApplied.
    const inVersionOrder = [ CHANNELS_V2_DESCRIPTION, CHANNELS_V3_DESCRIPTION, CHANNELS_V4_DESCRIPTION, CHANNELS_V5_DESCRIPTION, CHANNELS_V6_DESCRIPTION ];

    assert.deepEqual(persisted.migrationsApplied, inVersionOrder, "migrationsApplied should list every migration in version order");
  });

  test("v2 config.json skips v2 and applies every later migration (partial-chain repeat safety)", async () => {

    /* The runner walks from currentVersion + 1 up to currentSchemaVersion. A file declaring schemaVersion: 2 must skip v2 and apply the chain from v3 to the current
     * version - migrationsApplied gains exactly the descriptions from v3 on, in version order, schemaVersion ends at the current version, and the v3 transformation is
     * visible. The structural assertion is the migrationsApplied shape: the descriptions from v3 on are appended, never v2's. (Note: the persisted file is rewritten
     * by filterDefaults on every save, which strips legacy unknown keys regardless of migration state; we therefore assert the chain-runner contract via
     * migrationsApplied + schemaVersion + the v3 transformation, not via legacy-key survival.)
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", {

      dvrHost: "10.0.0.5",
      migrationsApplied: ["seeded-v2-applied"],
      schemaVersion: 2
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "config.json") as {
      channelsDvr?: { host?: string };
      migrationsApplied?: unknown[];
      schemaVersion?: number;
    };

    assert.equal(persisted.schemaVersion, CURRENT_CONFIG_SCHEMA_VERSION, "schemaVersion should advance to the current version");

    // The positive case: v3 ran exactly once.
    assert.equal(persisted.channelsDvr?.host, "10.0.0.5", "v3 should split dvrHost into channelsDvr.host");

    // The structural rule: migrationsApplied carries the descriptions from v3 on only - never v2's. The seeded historical entry is preserved by the recordMigration
    // hook's append-only contract.
    assert.deepEqual(persisted.migrationsApplied, [ "seeded-v2-applied", CONFIG_V3_DESCRIPTION, CONFIG_V4_DESCRIPTION, CONFIG_V5_DESCRIPTION, CONFIG_V6_DESCRIPTION ],
      "the seeded v2-applied entry should be preserved and only the descriptions from v3 on appended, in version order");
    assert.equal(persisted.migrationsApplied.includes(CONFIG_V2_DESCRIPTION), false,
      "v2 was already declared as applied; its description must not be re-appended");
  });

  test("v6 channels.json skips every migration (full-chain repeat safety)", async () => {

    /* A file already at the current schema version must not have any migration re-applied. The existing no-op-on-repeat test in the prior describe block covers an
     * empty fixture; here we use a richer fixture whose contents would be visibly mutated if a migration ran erroneously. We seed a -foxcom-suffixed key (which v3
     * would rename if executed), a copy of its own sibling (which v4 and v6 would remove) and a profile under a former builtin name (which v6 would rename), and
     * assert each survives byte-for-byte. The negative observation is the structural assertion.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      "abc-copy": { canonicalKey: "abc", url: "https://abc-foxcom.example.test/" },
      "abc-foxcom": { canonicalKey: "abc", url: "https://abc-foxcom.example.test/" },
      migrationsApplied: ["seeded-historical"],
      mine: { name: "Mine", profile: "keyboardIframe", url: "https://example.test/mine" },
      schemaVersion: 6
    });

    await initializePersistence(ctx);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown> & {
      migrationsApplied?: unknown[];
      schemaVersion?: number;
    };

    assert.equal(persisted.schemaVersion, 6, "schemaVersion should still be 6 (no migration ran)");
    assert.deepEqual(persisted.migrationsApplied, ["seeded-historical"], "no new migration entries should be appended when already at current");

    // The negative case: v3, v4 and v6 were skipped. The -foxcom-suffixed key, the copy and the former profile name survive.
    assert.ok("abc-foxcom" in persisted, "v3 was skipped; the -foxcom-suffixed key must survive byte-for-byte");
    assert.equal("abc-foxone" in persisted, false, "v3 was skipped; no foxone-renamed shadow entry should be created");
    assert.ok("abc-copy" in persisted, "v4 and v6 were skipped; the copy must survive byte-for-byte");
    assert.deepEqual(persisted["mine"], { name: "Mine", profile: "keyboardIframe", url: "https://example.test/mine" },
      "v6 was skipped; the stored profile keeps the name it was saved under");
  });
});

describe("persistence migrations - a config step's warning logs through the write", () => {

  /* A boot's step applies a migration at its peek and again at its write, so a warning logged inside the migration would read twice on a boot that lands and once on a
   * boot that fails. Each row reads the warning of the dvrHost conflict across the whole step, as an operator reads the log.
   */
  const CONFLICT_SEED = JSON.stringify({ channelsDvr: { port: 9999 }, dvrHost: "192.168.1.5:8089", schemaVersion: 2 });
  const CONFLICT_LINE = "Schema migration v3: legacy dvrHost \"192.168.1.5:8089\" carried embedded port 8089 but channelsDvr.port is already set to 9999. " +
    "Keeping the explicit port; embedded port discarded.";

  /**
   * Runs a step and collects the conflict's lines, each with its level.
   * @param step - The step to run. A rejection is the row's to expect.
   * @returns The lines' levels, in the order they were logged.
   */
  async function collectConflictLevels(step: () => Promise<unknown>): Promise<string[]> {

    const levels: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.message === CONFLICT_LINE) {

        levels.push(entry.level);
      }
    });

    try {

      await step();
    } finally {

      unsubscribe();
    }

    return levels;
  }

  test("the boot step logs one warning across its peek and its write", async () => {

    await using ctx = await createIntegrationContext();

    await writeFile(pathInDataDir(ctx, "config.json"), CONFLICT_SEED, "utf-8");

    assert.deepEqual(await collectConflictLevels(ensureAllMigrated), ["warn"]);
    assert.deepEqual(await collectConflictLevels(ensureAllMigrated), [], "a restart logs nothing");
  });

  test("a failed write logs no warning, and the next boot's landing write logs it", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "config.json");

    await writeFile(main, CONFLICT_SEED, "utf-8");

    // A directory standing at the store's temp path fails the atomic write before the rename, whichever user runs the suite.
    await mkdir(main + ".tmp");

    assert.deepEqual(await collectConflictLevels(async () => assert.rejects(ensureAllMigrated, { code: "EISDIR" })), [], "the write that failed claims nothing");
    assert.equal(await readFile(main, "utf-8"), CONFLICT_SEED, "the file stands as seeded");

    await rm(main + ".tmp", { recursive: true });

    assert.deepEqual(await collectConflictLevels(ensureAllMigrated), ["warn"], "the next boot's write lands and logs");
  });
});

describe("persistence migrations - schema v3 -> v4 removes provable duplicate variants", () => {

  /* A row seeds a v3 channels.json and runs the boot's migration step, ensureAllMigrated, alone, so the file it reads holds what the steps wrote, the reset following
   * this step and counting what it left: the load functions
   * that follow in a boot can rewrite it through the normalizer. A row's channels are the catalog's amcthrillers, read from the catalog, where the catalog's entries
   * are what it compares against, and otherwise a user channel on an invented domain. Each removal is one line, read off the log as an operator reads it.
   */
  const CATALOG_CANONICAL = PREDEFINED_CHANNELS["amcthrillers"] as CanonicalChannel;
  const CATALOG_VARIANT = PREDEFINED_CHANNELS["amcthrillers-yttv"] as VariantChannel;
  const COPY_OF_CANONICAL = { canonicalKey: "amcthrillers", channelSelector: CATALOG_CANONICAL.channelSelector, url: CATALOG_CANONICAL.url };
  const COPY_OF_VARIANT = { canonicalKey: "amcthrillers", channelSelector: CATALOG_VARIANT.channelSelector, url: CATALOG_VARIANT.url };
  const MINE = { name: "Mine", url: "https://example.test/mine" };
  const MINE_URL = "https://example.test/copy";
  const OVERRIDE_URL = "https://example.test/override";
  const REMOVAL_LINE_OPENING = "Removed the duplicate channel variant";
  const SELECTED_COPY_SEED = JSON.stringify({ "amcthrillers-sling": COPY_OF_CANONICAL, schemaVersion: 3, serviceSelections: { amcthrillers: "amcthrillers-sling" } });
  const Z_URL = "https://example.test/z";

  // The file's metadata, every other top-level key of the file being a channel entry.
  interface UpgradedFile extends Record<string, unknown> {

    migrationsApplied?: string[];
    schemaVersion?: number;
    serviceSelections?: Record<string, string>;
  }

  /* What a row seeds and what the step leaves. A row names its removals as [ removed, kept ] pairs, and every other entry the seed holds must stay as the seed holds
   * it, so each row also reads as a check that the step touched nothing else. A row with a selection names the selections it expects after the step, which the reset that
   * follows reads as its count: a selection the step moved to the canonical is stored as none, so the reset counts it no longer. A row seeding a profile under a
   * former builtin name names the entries it expects, because the v6 step that follows gives that profile its current name.
   */
  interface DuplicateRow {

    channels: Record<string, unknown>;
    expectedChannels?: Record<string, unknown>;
    expectedSelections?: Record<string, string>;
    removals: readonly (readonly [ string, string ])[];
    selections?: Record<string, string>;
    title: string;
  }

  /**
   * Runs a step of a row and collects the removal lines logged while it runs.
   * @param step - The step to run. A rejection is the row's to expect.
   * @returns The lines, in the order they were logged.
   */
  async function collectRemovalLines(step: () => Promise<unknown>): Promise<string[]> {

    const lines: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.message.startsWith(REMOVAL_LINE_OPENING)) {

        lines.push(entry.message);
      }
    });

    try {

      await step();
    } finally {

      unsubscribe();
    }

    return lines;
  }

  /**
   * The line a removal logs.
   * @param removed - The removed key.
   * @param kept - The key that stays.
   * @returns The line.
   */
  function removalLine(removed: string, kept: string): string {

    return "Removed the duplicate channel variant '" + removed + "', which tunes exactly as '" + kept + "'.";
  }

  const ROWS: readonly DuplicateRow[] = [

    {

      channels: { "amcthrillers-sling": COPY_OF_CANONICAL, other: { name: "Other", url: "https://example.test/other" } },
      removals: [[ "amcthrillers-sling", "amcthrillers" ]],
      title: "a copy of the catalog's canonical under a user key goes"
    },
    {

      channels: { "amcthrillers-sling": COPY_OF_CANONICAL },
      expectedSelections: {},
      removals: [[ "amcthrillers-sling", "amcthrillers" ]],
      selections: { amcthrillers: "amcthrillers-sling" },
      title: "a selection on a removed copy clears when the canonical is kept"
    },
    {

      channels: { "amcthrillers-sling": COPY_OF_CANONICAL },
      expectedSelections: { amcthrillers: "amcthrillers-yttv" },
      removals: [[ "amcthrillers-sling", "amcthrillers" ]],
      selections: { amcthrillers: "amcthrillers-yttv" },
      title: "a selection on another entry stays when a copy goes"
    },
    {

      channels: { mine: MINE, "mine-a": { canonicalKey: "mine", url: MINE_URL }, "mine-b": { canonicalKey: "mine", url: MINE_URL } },
      expectedSelections: { mine: "mine-a" },
      removals: [[ "mine-b", "mine-a" ]],
      selections: { mine: "mine-b" },
      title: "two equal user variants leave the lexically first, and a selection on the later moves to it"
    },
    {

      channels: { "amcthrillers-aaa": COPY_OF_VARIANT },
      expectedSelections: { amcthrillers: "amcthrillers-yttv" },
      removals: [[ "amcthrillers-aaa", "amcthrillers-yttv" ]],
      selections: { amcthrillers: "amcthrillers-aaa" },
      title: "a user key goes for a catalog variant it equals though the user key sorts first, and a selection on it moves to the catalog's"
    },
    {

      channels: { aa: { canonicalKey: "zz", url: Z_URL }, zz: { name: "Z", url: Z_URL } },
      expectedSelections: {},
      removals: [[ "aa", "zz" ]],
      selections: { zz: "aa" },
      title: "a user canonical stays and its equal variant goes though the variant's key sorts first"
    },
    {

      channels: { aa: { canonicalKey: "zz", url: Z_URL }, bb: { canonicalKey: "aa", url: "https://example.test/b" }, zz: { name: "Z", url: Z_URL } },
      removals: [],
      title: "a variant another entry's canonicalKey names stays"
    },
    {

      channels: { "amcthrillers-custom": { ...COPY_OF_CANONICAL, url: CATALOG_CANONICAL.url + "?other=1" } },
      removals: [],
      title: "a variant differing by url stays"
    },
    {

      channels: { "amcthrillers-custom": { ...COPY_OF_CANONICAL, channelSelector: "Another Selector" } },
      removals: [],
      title: "a variant differing by channelSelector stays"
    },
    {

      channels: { "amcthrillers-custom": { ...COPY_OF_CANONICAL, profile: "fullscreenApi" } },
      expectedChannels: { "amcthrillers-custom": { ...COPY_OF_CANONICAL, profile: "standard" } },
      removals: [],
      title: "a variant differing by profile stays"
    },
    {

      channels: { mine: MINE, "mine-a": { canonicalKey: "mine", channelSelector: "A Selector", url: MINE.url } },
      removals: [],
      title: "a variant with a channelSelector its canonical lacks stays"
    },
    {

      channels: { mine: MINE, "mine-a": { canonicalKey: "mine", url: MINE.url } },
      removals: [[ "mine-a", "mine" ]],
      title: "a field absent from each entry reads as equal, so such a variant goes"
    },
    {

      channels: { mine: MINE, "mine-a": { canonicalKey: "mine", channelSelector: null, url: MINE.url } },
      removals: [[ "mine-a", "mine" ]],
      title: "an explicit null reads as absent, so such a variant goes"
    },
    {

      channels: { "amcthrillers-yttv": { channelSelector: CATALOG_CANONICAL.channelSelector, url: CATALOG_CANONICAL.url } },
      expectedSelections: { amcthrillers: "amcthrillers-yttv" },
      removals: [],
      selections: { amcthrillers: "amcthrillers-yttv" },
      title: "a builtin variant's stored override equal to the canonical stays"
    },
    {

      channels: { amcthrillers: { url: OVERRIDE_URL }, "amcthrillers-sling": COPY_OF_CANONICAL },
      removals: [],
      title: "a copy beside its original stays, because the original is no entry"
    },
    {

      channels: { amcthrillers: { url: OVERRIDE_URL }, "amcthrillers-copy": { ...COPY_OF_CANONICAL, url: OVERRIDE_URL } },
      removals: [[ "amcthrillers-copy", "amcthrillers" ]],
      title: "a copy of a user override's own binding goes, because the canonical compares as the override resolves"
    },
    {

      channels: { "amcthrillers-sling": { ...COPY_OF_CANONICAL, service: "My Label" } },
      removals: [],
      title: "a copy storing a field past canonicalKey and the compared fields stays"
    },
    {

      channels: { mine: MINE, "mine-a": { canonicalKey: "mine", url: MINE_URL }, other: { name: "Other", url: MINE_URL } },
      removals: [],
      title: "a variant equal to another channel's entry stays"
    },
    {

      channels: { "dangling-a": { canonicalKey: "no-such-channel", url: MINE_URL }, "dangling-b": { canonicalKey: "no-such-channel", url: MINE_URL } },
      removals: [],
      title: "equal variants of a missing canonical stay"
    }
  ];

  for(const { channels, expectedChannels, expectedSelections, removals, selections, title } of ROWS) {

    test(title, async () => {

      await using ctx = await createIntegrationContext();

      await writePersistedJson(ctx, "channels.json", { ...channels, migrationsApplied: ["seeded-historical"], schemaVersion: 3, serviceSelections: selections ?? {} });

      const resetLines: string[] = [];
      const stopReading = subscribeToLogs((entry) => {

        if(entry.message.startsWith("The upgrade to channel sources")) {

          resetLines.push(entry.message);
        }
      });
      const lines = await collectRemovalLines(ensureAllMigrated);

      stopReading();

      const { migrationsApplied, schemaVersion, serviceSelections, ...entries } = await readPersistedJson(ctx, "channels.json") as UpgradedFile;
      const removedKeys = new Set(removals.map(([removed]) => removed));

      assert.equal(schemaVersion, 6, "the steps stamp the file");
      assert.deepEqual(migrationsApplied, [ "seeded-historical", "Remove duplicate channel variants and repoint their selections",
        "Reset every channel's service selection to the new source order",
        "Rename stored profiles to the current builtin names and remove the variants that leaves duplicated" ], "the audit trail gains each step's entry");
      assert.deepEqual(entries, expectedChannels ?? Object.fromEntries(Object.entries(channels).filter(([key]) => !removedKeys.has(key))),
        "every entry but the removals stands as seeded");
      const resetCount = Object.keys(expectedSelections ?? {}).length;

      assert.equal(serviceSelections, undefined, "the reset leaves no selection in the file");
      assert.deepEqual(resetLines, (resetCount === 0) ? [] : ["The upgrade to channel sources reset the service choice of " + String(resetCount) +
        ((resetCount === 1) ? " channel" : " channels") + ". Set your service order on the Services tab."], "the reset counts the selections the step left");
      assert.deepEqual(lines, removals.map(([ removed, kept ]) => removalLine(removed, kept)), "each removal logs one line");
    });
  }

  test("a boot leaves no removed key for a selection to name, so no selection reads as stale", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      mine: MINE,
      "mine-a": { canonicalKey: "mine", url: MINE_URL },
      "mine-b": { canonicalKey: "mine", url: MINE_URL },
      schemaVersion: 3,
      serviceSelections: { mine: "mine-b" }
    });

    const warnings: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.level === "warn") {

        warnings.push(entry.message);
      }
    });

    await initializePersistence(ctx);
    unsubscribe();

    assert.deepEqual(warnings.filter((line) => line.includes("no longer hold")), [], "the group's check finds nothing stale");
    assert.deepEqual(warnings.filter((line) => line.startsWith("The upgrade to channel sources")),
      ["The upgrade to channel sources reset the service choice of 1 channel. Set your service order on the Services tab."],
      "the reset counts the selection the step moved");
    assert.deepEqual(getServiceGroup("mine")?.variants.map((variant) => variant.key), [ "mine", "mine-a" ], "the group holds the entries that stay");
  });

  test("a restart writes nothing and logs nothing", async () => {

    await using ctx = await createIntegrationContext();

    await writeFile(pathInDataDir(ctx, "channels.json"), SELECTED_COPY_SEED, "utf-8");

    assert.equal((await collectRemovalLines(ensureAllMigrated)).length, 1, "precondition: the first boot's step removes the copy");

    const main = pathInDataDir(ctx, "channels.json");
    const before = { bak: await readFile(main + ".bak", "utf-8"), bytes: await readFile(main, "utf-8"), mtimeMs: (await stat(main)).mtimeMs };

    assert.deepEqual(await collectRemovalLines(ensureAllMigrated), [], "the stamped file logs no line");
    assert.deepEqual({ bak: await readFile(main + ".bak", "utf-8"), bytes: await readFile(main, "utf-8"), mtimeMs: (await stat(main)).mtimeMs }, before,
      "neither the main file nor its backup moved");
  });

  test("a corrupt main with a v3 backup repairs through the step, one line for the write that lands it", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "channels.json");

    await writeFile(main, "{ this is not JSON", "utf-8");
    await writeFile(main + ".bak", SELECTED_COPY_SEED, "utf-8");

    const lines = await collectRemovalLines(ensureAllMigrated);
    const file = await readPersistedJson(ctx, "channels.json") as UpgradedFile;

    assert.deepEqual(lines, [removalLine("amcthrillers-sling", "amcthrillers")]);
    assert.equal(file.schemaVersion, 6, "the main file is at the current version");
    assert.equal("amcthrillers-sling" in file, false, "the backup's copy is gone from the main file");
    assert.equal(file.serviceSelections, undefined, "the backup's selection on the copy cleared");
  });

  test("a read claims no removal and writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await writeFile(pathInDataDir(ctx, "channels.json"), SELECTED_COPY_SEED, "utf-8");

    let channels: Record<string, unknown> = {};
    const lines = await collectRemovalLines(async () => { channels = (await readChannels()).channels; });

    assert.equal("amcthrillers-sling" in channels, false, "the read's data holds the removal in memory");
    assert.deepEqual(lines, [], "the read logs no removal");
    assert.equal(await readFile(pathInDataDir(ctx, "channels.json"), "utf-8"), SELECTED_COPY_SEED, "the file stands as seeded");
  });

  test("a failed write logs no removal and leaves the file to the next boot, whose landing write logs it", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "channels.json");

    await writeFile(main, SELECTED_COPY_SEED, "utf-8");

    // A directory standing at the store's temp path fails the atomic write before the rename, whichever user runs the suite.
    await mkdir(main + ".tmp");

    const failed = await collectRemovalLines(async () => assert.rejects(ensureAllMigrated, { code: "EISDIR" }));

    assert.deepEqual(failed, [], "the write that failed claims nothing");
    assert.equal(await readFile(main, "utf-8"), SELECTED_COPY_SEED, "the file stands as seeded");

    await rm(main + ".tmp", { recursive: true });

    assert.deepEqual(await collectRemovalLines(ensureAllMigrated), [removalLine("amcthrillers-sling", "amcthrillers")], "the next boot's write lands and logs");
  });

  test("a write that reaches a v3 file through mutateChannels logs each removal once", async () => {

    await using ctx = await createIntegrationContext();

    await writeFile(pathInDataDir(ctx, "channels.json"), SELECTED_COPY_SEED, "utf-8");

    const lines = await collectRemovalLines(async () => mutateChannels(() => undefined));
    const file = await readPersistedJson(ctx, "channels.json") as UpgradedFile;

    assert.deepEqual(lines, [removalLine("amcthrillers-sling", "amcthrillers")]);
    assert.equal(file.schemaVersion, 6);
    assert.equal("amcthrillers-sling" in file, false);
  });

  test("the release snapshot taken before the step holds the file as the older build left it", async () => {

    await using ctx = await createIntegrationContext();

    await writeFile(pathInDataDir(ctx, "channels.json"), SELECTED_COPY_SEED, "utf-8");
    await snapshotAllForRelease("pre-vtest");
    await ensureAllMigrated();

    assert.equal(await readFile(pathInDataDir(ctx, "snapshots", "channels.json.pre-vtest"), "utf-8"), SELECTED_COPY_SEED);
  });
});

describe("persistence migrations - the current builtin profile names across the stores", () => {

  /* Each row seeds the profiles file at v3, the channels file at v5 and the health file at v6, the versions an older build wrote under the former builtin
   * names, and runs the boot's migration step. Each store's step reads its own file alone, so a current builtin name reads the same way in each: as the
   * custom profile it could only have named, <name>-custom.
   */
  const CHANNEL_URL = "https://example.test/mine";
  const COPY_URL = "https://example.test/copy";

  // A source's binding as tuningOf composes it for the channel's URL and the given profile, the form health.json holds.
  const bindingOf = (profile: string): string => JSON.stringify([ null, profile, CHANNEL_URL ]);

  /**
   * Seeds the profiles, channels and health stores, each naming the given profile, the profiles file holding the given custom profiles.
   * @param ctx - The row's context.
   * @param profile - The profile name every store names.
   * @param profiles - The profiles file's custom profiles.
   */
  async function seedStores(ctx: Parameters<typeof writePersistedJson>[0], profile: string, profiles: Record<string, unknown>): Promise<void> {

    await writePersistedJson(ctx, "profiles.json", { domains: { "mine.example.test": { profile } }, profiles, schemaVersion: 3 });
    await writePersistedJson(ctx, "channels.json", { mine: { name: "Mine", profile, url: CHANNEL_URL }, schemaVersion: 5 });
    await writePersistedJson(ctx, "health.json", { deliveredSizes: {}, domains: {}, loginAttempts: {}, schemaVersion: 6,
      sources: { mine: { binding: bindingOf(profile), domain: "example.test", results: [] } } });
  }

  /**
   * Reads the name each store's reference to the seeded profile holds after the step.
   * @param ctx - The row's context.
   * @returns The domain's, the channel's and the source binding's profile names.
   */
  async function referencesOf(ctx: Parameters<typeof readPersistedJson>[0]): Promise<string[]> {

    const profiles = await readPersistedJson(ctx, "profiles.json") as { domains: Record<string, { profile: string }> };
    const channels = await readPersistedJson(ctx, "channels.json") as Record<string, { profile?: string }>;
    const health = await readPersistedJson(ctx, "health.json") as { sources: Record<string, { binding: string }> };

    const binding = JSON.parse(health.sources["mine"]?.binding ?? "[]") as string[];

    return [ profiles.domains["mine.example.test"]?.profile ?? "", channels["mine"]?.profile ?? "", binding[1] ?? "" ];
  }

  /**
   * Runs the boot's migration step and collects the warnings it logs.
   * @returns The warnings, in the order they were logged.
   */
  async function migrateCollectingWarnings(): Promise<string[]> {

    const warnings: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.level === "warn") {

        warnings.push(entry.message);
      }
    });

    try {

      await ensureAllMigrated();
    } finally {

      unsubscribe();
    }

    return warnings;
  }

  test("every store's former builtin name takes the current one, and each step records its entry", async () => {

    await using ctx = await createIntegrationContext();

    await seedStores(ctx, "keyboardDynamic", { mine: { category: "keyboard", extends: "keyboardFullscreen" } });

    assert.deepEqual(await migrateCollectingWarnings(), [], "a rename the user need not act on warns of nothing");
    assert.deepEqual(await referencesOf(ctx), [ "dynamic", "dynamic", "dynamic" ], "the domain, the channel and the source binding all name the current builtin");

    const profiles = await readPersistedJson(ctx, "profiles.json") as { migrationsApplied: string[]; profiles: Record<string, unknown>; schemaVersion: number };

    assert.deepEqual(profiles.profiles, { mine: { category: "standard", extends: "standard" } }, "the custom profile extends the current name in a current category");
    assert.equal(profiles.schemaVersion, 4, "the profiles file is at its current version");
    assert.deepEqual(profiles.migrationsApplied, ["Rename builtin profile references to the current builtin names"], "with the step's entry");
  });

  test("a custom profile held under a current builtin name takes its custom name, every store following it, with one warning naming each name", async () => {

    await using ctx = await createIntegrationContext();

    await seedStores(ctx, "multiVideo", { multiVideo: { extends: "keyboardMultiVideo" } });

    assert.deepEqual(await migrateCollectingWarnings(), ["The custom profile 'multiVideo' is renamed 'multiVideo-custom', because a builtin profile " +
      "carries its name. Stream URLs naming 'multiVideo' reach the builtin profile and should name 'multiVideo-custom'."], "the boot warns once");
    assert.deepEqual(await referencesOf(ctx), [ "multiVideo-custom", "multiVideo-custom", "multiVideo-custom" ], "every store names the renamed profile");
    assert.deepEqual((await readPersistedJson(ctx, "profiles.json") as { profiles: Record<string, unknown> }).profiles,
      { "multiVideo-custom": { extends: "multiVideo" } }, "which holds the profile under its custom name");
    assert.deepEqual(await migrateCollectingWarnings(), [], "and a restart warns of nothing");
  });

  test("a custom profile whose custom name is taken stays behind the builtin, every store reaching the profile already holding the name", async () => {

    await using ctx = await createIntegrationContext();

    await seedStores(ctx, "dynamic", { dynamic: { extends: "fullscreenApi" }, "dynamic-custom": { extends: "keyboardIframe" } });

    assert.deepEqual(await migrateCollectingWarnings(), ["The custom profile 'dynamic' keeps its name behind the builtin profile 'dynamic', because a custom " +
      "profile named 'dynamic-custom' already exists. Every channel and domain mapping naming 'dynamic' reaches 'dynamic-custom'."], "the boot warns once");
    assert.deepEqual(await referencesOf(ctx), [ "dynamic-custom", "dynamic-custom", "dynamic-custom" ], "every store reaches the profile holding the name");
    assert.deepEqual((await readPersistedJson(ctx, "profiles.json") as { profiles: Record<string, unknown> }).profiles,
      { dynamic: { extends: "standard" }, "dynamic-custom": { extends: "embeddedPlayer" } }, "and each profile keeps its key");
  });

  test("a v5 channels file's variants the rename makes equal leave one, the choice naming the other moving to it, and the boot finds no stale choice", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      channelSources: { mine: { anchors: { "mine-b": true }, first: ["mine-b"] } },
      mine: { name: "Mine", url: CHANNEL_URL },
      "mine-a": { canonicalKey: "mine", profile: "embeddedPlayer", url: COPY_URL },
      "mine-b": { canonicalKey: "mine", profile: "keyboardIframe", url: COPY_URL },
      schemaVersion: 5
    });

    const lines: { level: string; message: string }[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      lines.push({ level: entry.level, message: entry.message });
    });

    await initializePersistence(ctx);
    unsubscribe();

    const file = await readPersistedJson(ctx, "channels.json") as Record<string, unknown> & { channelSources?: Record<string, unknown> };

    assert.equal("mine-b" in file, false, "the later of the equal variants goes");
    assert.deepEqual(file.channelSources, { mine: { anchors: { "mine-a": true }, first: ["mine-a"] } }, "its place and anchor pass to the variant that stays");
    assert.ok(lines.some((line) => line.message === "Removed the duplicate channel variant 'mine-b', which tunes exactly as 'mine-a'."), "the removal logs its line");
    assert.deepEqual(lines.filter((line) => (line.level === "warn") && line.message.startsWith("Dropped the channel source choices")), [],
      "and the boot's check finds no stale choice");
  });

  test("a v5 channels file's choice naming each of the equal variants keeps the one that stays in its own place", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", {

      channelSources: { mine: { first: [ "mine-b", "mine-a" ] } },
      mine: { name: "Mine", url: CHANNEL_URL },
      "mine-a": { canonicalKey: "mine", profile: "embeddedPlayer", url: COPY_URL },
      "mine-b": { canonicalKey: "mine", profile: "keyboardIframe", url: COPY_URL },
      schemaVersion: 5
    });

    await initializePersistence(ctx);

    assert.deepEqual((await readPersistedJson(ctx, "channels.json") as { channelSources?: unknown }).channelSources, { mine: { first: ["mine-a"] } });
  });
});
