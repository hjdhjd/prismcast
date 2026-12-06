/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cross-store-consistency.test.ts: Integration coverage for the rule that keeps an unknown service tag out of the running list. The service list is a list
 * the user saves in config.json, and whether a tag in it is known depends on another store - the tags come from the loaded channels and the user's domain
 * mappings - so the rule spans stores. The services module states it once, in applyServiceOrder, and applies it at boot once the service groups are built and
 * at every reconcile that changes the list: the running list is the saved list restricted to the known tags, the file and CONFIG keep the list as saved, and
 * one warning names each tag the restriction ignores. The file keeps the user's list because a partial store load can shrink the known set, and persisting the
 * restriction would then delete tags that are legitimate once every store loads.
 *
 * The consistency probe reports what an operator must act on and changes nothing, and an unknown tag is not one of those, so the boot rows run it and assert it
 * leaves the file as it was. The probe's own checks are covered in consistency-probe.test.ts.
 *
 * Each row seeds its own data directory and calls initializeConfiguration() after createIntegrationContext and before initializePersistence, so CONFIG and the
 * loaded snapshot are read from that row's file rather than inherited from an earlier row in the same process. A row that leaves a list running clears it at
 * the end, since the running list outlives the context.
 */

import { CONFIG, initializeConfiguration, saveConfiguration } from "../../../src/config/settings/configuration.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { bootApp, createIntegrationContext, initializePersistence, pathInDataDir, postJson, readPersistedJson,
  writePersistedJson } from "../../helpers/integration.helpers.ts";
import { getServiceOrder, isServiceTagEnabled, mutateServiceOrder, setServiceOrder } from "../../../src/config/services/services.ts";
import { CURRENT_CONFIG_SCHEMA_VERSION } from "../../../src/config/settings/store/migrations.ts";
import type { IntegrationContext } from "../../helpers/integration.helpers.ts";
import type { LogEntry } from "../../../src/utils/logging/logEmitter.shared.ts";
import type { SettingsSaveChanges } from "../../../src/routes/config/settings/settings.ts";
import assert from "node:assert/strict";
import { getNestedValue } from "../../../src/config/settings/userConfig.ts";
import { readFile } from "node:fs/promises";
import { runConsistencyProbeAtStartup } from "../../../src/config/consistencyProbe.ts";
import { subscribeToLogs } from "../../../src/utils/logging/logEmitter.ts";

// Every log entry emitted during a row, so a row can select the warnings the restriction logged.
let captured: LogEntry[];

let unsubscribe: () => void;

beforeEach(() => {

  captured = [];
  unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });
});

afterEach(() => {

  unsubscribe();
});

/**
 * Boots a row from a seeded configuration file: the file written, the configuration read from it, and the stores hydrated, which builds the running list.
 * @param ctx - The row's integration context.
 * @param serviceOrder - The service list the configuration file holds.
 */
async function bootWithServices(ctx: IntegrationContext, serviceOrder: readonly string[]): Promise<void> {

  await writePersistedJson(ctx, "config.json", { channels: { serviceOrder }, schemaVersion: CURRENT_CONFIG_SCHEMA_VERSION });
  await initializeConfiguration();
  await initializePersistence(ctx);
}

/**
 * Reads the service list the configuration file holds.
 * @param ctx - The row's integration context.
 * @returns The persisted list, or undefined when the file holds none.
 */
async function persistedServices(ctx: IntegrationContext): Promise<unknown> {

  return getNestedValue(await readPersistedJson(ctx, "config.json"), "channels.serviceOrder");
}

// The opening of the sentence the restriction warns with. The rows select that warning by it, so one selector serves the rows that expect the warning and the
// row that expects none, and a reworded warning fails the positive rows rather than passing the absence row.
const RESTRICTION_WARNING_OPENING = "Ignoring unrecognized service tags in the settings: ";

/**
 * Selects the warnings the restriction logged by the opening of their sentence.
 * @returns The message of each captured restriction warning, in the order logged.
 */
function restrictionWarnings(): string[] {

  return captured.filter((entry) => (entry.level === "warn") && entry.message.startsWith(RESTRICTION_WARNING_OPENING)).map((entry) => entry.message);
}

describe("the running service list is the saved list restricted to the known tags", () => {

  test("a file holding an unknown tag boots with the running list excluding it, the file and CONFIG keeping it, and one warning naming it", async () => {

    await using ctx = await createIntegrationContext();

    const saved = [ "hulu", "sling", "unknown-tag-xyz", "spectrum" ];

    await bootWithServices(ctx, saved);

    try {

      assert.deepEqual(getServiceOrder(), [ "hulu", "sling", "spectrum" ], "the running list keeps the known tags in their saved order");
      assert.deepEqual(CONFIG.channels.serviceOrder, saved, "the running configuration holds the list as saved");
      assert.deepEqual(await persistedServices(ctx), saved, "the file keeps the user's list");
      assert.deepEqual(restrictionWarnings(), [RESTRICTION_WARNING_OPENING + "unknown-tag-xyz."], "one warning names the ignored tag");

      // The probe reports only what an operator must act on, so it neither warns about the tag again nor rewrites the file.
      await runConsistencyProbeAtStartup();

      assert.deepEqual(restrictionWarnings(), [RESTRICTION_WARNING_OPENING + "unknown-tag-xyz."], "the probe adds no warning about the tag");
      assert.deepEqual(await persistedServices(ctx), saved, "the probe leaves the file's list as saved");

      // The file and CONFIG agree on the list, so a save of an unrelated live value finds nothing to hold for the restart and leaves the list as it is.
      const app = await bootApp(ctx);
      const { body, status } = await postJson(app, "/config", { playback: { stallThreshold: 0.2 } });

      assert.equal(status, 200);
      assert.deepEqual((body["changes"] as SettingsSaveChanges).applied, ["playback.stallThreshold"], "precondition: the unrelated live value is applied");
      assert.deepEqual((body["changes"] as SettingsSaveChanges).deferred, [], "nothing is held for a restart");
      assert.equal(body["willRestart"], false, "no restart is scheduled");
      assert.deepEqual(getServiceOrder(), [ "hulu", "sling", "spectrum" ], "the running list is unchanged by the unrelated save");
      assert.deepEqual(await persistedServices(ctx), saved, "the file still keeps the user's list");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a save that writes a list holding an unknown tag restricts the running list, and the file and CONFIG keep the list as saved", async () => {

    await using ctx = await createIntegrationContext();

    await bootWithServices(ctx, []);

    const saved = [ "hulu", "sling", "unknown-tag-xyz" ];
    const outcome = await saveConfiguration((config) => {

      config.channels ??= {};
      config.channels.serviceOrder = [...saved];
    });

    try {

      assert.deepEqual(outcome.applied.map((change) => change.path), ["channels.serviceOrder"], "the list is realized live");
      assert.deepEqual(outcome.deferred, [], "and held for no restart");
      assert.deepEqual(getServiceOrder(), [ "hulu", "sling" ], "the running list excludes the unknown tag");
      assert.deepEqual(CONFIG.channels.serviceOrder, saved, "the running configuration holds the list as saved");
      assert.deepEqual(await persistedServices(ctx), saved, "the file keeps the user's list");
      assert.deepEqual(restrictionWarnings(), [RESTRICTION_WARNING_OPENING + "unknown-tag-xyz."], "one warning names the ignored tag");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a file of known tags boots with the running list equal to it and no restriction warning, and the probe leaves the file as it was", async () => {

    await using ctx = await createIntegrationContext();

    await bootWithServices(ctx, ["hulu"]);

    try {

      assert.deepEqual(getServiceOrder(), ["hulu"], "the running list is the saved list");

      const before = await readFile(pathInDataDir(ctx, "config.json"), "utf8");

      await runConsistencyProbeAtStartup();

      assert.equal(await readFile(pathInDataDir(ctx, "config.json"), "utf8"), before, "the probe leaves the file byte-for-byte as it was");
      assert.deepEqual(restrictionWarnings(), [], "the restriction ignores nothing, so it warns about nothing");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("an empty list boots with no list, so every service is enabled", async () => {

    await using ctx = await createIntegrationContext();

    // A list left by an earlier boot in the same process is what the boot must replace.
    setServiceOrder(["hulu"]);

    assert.equal(isServiceTagEnabled("sling"), false, "precondition: a list excluding sling is running");

    await bootWithServices(ctx, []);

    assert.deepEqual(getServiceOrder(), [], "the running list is empty");
    assert.equal(isServiceTagEnabled("sling"), true, "an empty list enables every service");
    await assert.doesNotReject(() => runConsistencyProbeAtStartup(), "the probe handles an empty list cleanly");
  });
});
