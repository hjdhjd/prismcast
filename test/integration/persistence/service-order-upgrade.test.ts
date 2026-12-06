/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service-order-upgrade.test.ts: The upgrade to Your services across real boots. Each row seeds a data directory and boots in the order src/app.ts boots, which the
 * harness's initializePersistence does not, because it leaves CONFIG at its defaults and so reads no upgrade state. The boot helper below is that order, and a row boots
 * twice to read what a restart does. The running list and CONFIG are module state, so the hook after each row puts them back.
 */

import { CONFIG, initializeConfiguration } from "../../../src/config/settings/configuration.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { createIntegrationContext, pathInDataDir, readPersistedJson, writePersistedJson } from "../../helpers/integration.helpers.ts";
import { getChannelListing, removeUserChannel } from "../../../src/config/channels/userChannels.ts";
import { getChannelSources, getFirstSource, getServiceOrder, isChannelAvailableByService, mutateServiceOrder, setChannelSources,
  setServiceOrder } from "../../../src/config/services/services.ts";
import { getProviderBySlug, isSignInInUse } from "../../../src/browser/tuning/channelSelection.ts";
import { initializeUserChannels, mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mkdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { CURRENT_CONFIG_SCHEMA_VERSION } from "../../../src/config/settings/store/migrations.ts";
import type { IntegrationContext } from "../../helpers/integration.helpers.ts";
import type { LogEntry } from "../../../src/utils/logging/logEmitter.shared.ts";
import assert from "node:assert/strict";
import { closeServicesPrompt } from "../../../src/config/channels/pageState.ts";
import { ensureAllMigrated } from "../../../src/config/persistence.ts";
import { generateUpgradePromptModal } from "../../../src/routes/config/channels/servicesPanel.ts";
import { initializeUserProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { subscribeToLogs } from "../../../src/utils/logging/logEmitter.ts";

// The opening of the sentence the running list's restriction warns with.
const RESTRICTION_WARNING_OPENING = "Ignoring unrecognized service tags in the settings:";

// The channels block of a config file as a row reads it, the old name included so a row can read its absence.
interface PersistedConfig {

  channels?: { enabledServices?: string[]; serviceOrder?: string[]; servicesUpgrade?: string; setupCompleted?: boolean };
  migrationsApplied?: string[];
  schemaVersion?: number;
}

let logged: LogEntry[] = [];

let unsubscribe: () => void = () => undefined;

beforeEach(() => {

  logged = [];
  unsubscribe = subscribeToLogs((entry) => { logged.push(entry); });
});

afterEach(async () => {

  unsubscribe();
  setServiceOrder([]);
  setChannelSources({});
  await initializeConfiguration();
});

/**
 * Boots as src/app.ts boots: the migration step, the configuration read from the file it left, then the stores that read the configuration.
 */
async function bootAsTheApp(): Promise<void> {

  await ensureAllMigrated();
  await initializeConfiguration();
  await initializeUserProfiles();
  await initializeUserChannels();
}

/**
 * Reads a file's bytes and modification time, the two a write moves, or null for a file that is not there.
 * @param ctx - The row's integration context.
 * @param name - The file's name in the data directory.
 * @returns The fingerprint.
 */
async function fingerprint(ctx: IntegrationContext, name: string): Promise<{ bytes: string; mtimeMs: number } | null> {

  const file = pathInDataDir(ctx, name);

  try {

    return { bytes: await readFile(file, "utf-8"), mtimeMs: (await stat(file)).mtimeMs };
  } catch {

    return null;
  }
}

/**
 * Reads the warnings logged since the row began.
 * @returns The warning lines, in the order they were logged.
 */
function warnings(): string[] {

  return logged.filter((entry) => entry.level === "warn").map((entry) => entry.message);
}

describe("the upgrade to channel sources across boots", () => {

  // A file from before the choices: two selections and a copy of the catalog's canonical that a selection names, which the duplicates step folds into no selection.
  const COPY_SEED = {

    "amcthrillers-sling": { canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
    schemaVersion: 3,
    serviceSelections: { amcthrillers: "amcthrillers-sling", cnn: "cnn-yttv" }
  };
  const ONE_RESET_LINE = "The upgrade to channel sources reset the service choice of 1 channel. Set your service order on the Services tab.";

  // The reset's lines with their levels, as an operator reads them.
  const resetLines = (): [ string, string ][] => logged.filter((entry) => entry.message.startsWith("The upgrade to channel sources"))
    .map((entry) => [ entry.level, entry.message ]);

  test("the upgrade resets every selection with one warning naming the count the duplicates step left, and a restart writes and warns nothing", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", COPY_SEED);
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal(file["schemaVersion"], 6);
    assert.equal("serviceSelections" in file, false, "the old key is gone");
    assert.equal("channelSources" in file, false, "the reset names no source");
    assert.equal("amcthrillers-sling" in file, false, "the copy is gone");
    assert.deepEqual(resetLines(), [[ "warn", ONE_RESET_LINE ]], "one warning, at the warn level, counting the selection the duplicates step left");
    assert.deepEqual(getChannelSources(), {});

    const before = await fingerprint(ctx, "channels.json");

    logged = [];
    await bootAsTheApp();

    assert.deepEqual(await fingerprint(ctx, "channels.json"), before, "the restart leaves the file as it was");
    assert.deepEqual(resetLines(), [], "the restart warns nothing");
  });

  test("a failed write at the step logs no warning, and the next boot repeats it and logs one", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "channels.json");
    const seed = JSON.stringify(COPY_SEED);

    await writeFile(main, seed, "utf-8");
    await mkdir(main + ".tmp");

    await assert.rejects(ensureAllMigrated, { code: "EISDIR" });

    assert.deepEqual(resetLines(), [], "the write that failed claims nothing");
    assert.equal(await readFile(main, "utf-8"), seed, "the file stands as seeded");

    await rm(main + ".tmp", { recursive: true });
    await bootAsTheApp();

    assert.deepEqual(resetLines(), [[ "warn", ONE_RESET_LINE ]], "the next boot's write lands and logs");
  });

  test("a corrupt main with a schema 4 backup repairs through the step and warns once", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "channels.json");

    await writeFile(main, "{ this is not JSON", "utf-8");
    await writeFile(main + ".bak", JSON.stringify({ schemaVersion: 4, serviceSelections: { cnn: "cnn-yttv" } }), "utf-8");
    await bootAsTheApp();

    assert.equal((await readPersistedJson(ctx, "channels.json") as { schemaVersion?: number }).schemaVersion, 6);
    assert.deepEqual(resetLines(), [[ "warn", ONE_RESET_LINE ]]);
  });

  test("a file with no selections logs no reset line", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", { mine: { name: "Mine", url: "https://example.test/mine" }, schemaVersion: 4 });
    await bootAsTheApp();

    assert.equal((await readPersistedJson(ctx, "channels.json") as { schemaVersion?: number }).schemaVersion, 6, "the step ran");
    assert.deepEqual(resetLines(), []);
  });

  test("a v1 file chains through every step", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", { providerSelections: { cnn: "cnn-yttv", fox: "fox-site" } });
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "channels.json") as { migrationsApplied?: string[]; schemaVersion?: number };

    assert.equal(file.schemaVersion, 6);
    assert.equal(file.migrationsApplied?.length, 5, "every step ran");
    assert.deepEqual(resetLines(), [[ "warn", "The upgrade to channel sources reset the service choice of 2 channels. Set your service order on the Services tab." ]]);
  });

  test("a channel's choices land in the file under their own key, list as no channel, and hold across a boot", async () => {

    await using ctx = await createIntegrationContext();

    await bootAsTheApp();

    const choice = { first: ["cnn-yttv"], off: ["cnn"] };

    await mutateChannels((data) => {

      data.channelSources["cnn"] = choice;
    });

    assert.deepEqual((await readPersistedJson(ctx, "channels.json") as { channelSources?: unknown }).channelSources, { cnn: choice });

    await bootAsTheApp();

    assert.deepEqual(getChannelSources(), { cnn: choice }, "the second boot holds the order");
    assert.equal(getFirstSource("cnn"), "cnn-yttv");
    assert.equal(getChannelListing().some((entry) => entry.key === "channelSources"), false, "the key lists as no channel");
  });

  test("a boot persists the prune of a name its group lost, and the next boot reads the pruned file", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", { channelSources: { cnn: { first: [ "cnn-gone", "cnn-yttv" ] }, gone: { off: ["gone"] } }, schemaVersion: 5 });
    await bootAsTheApp();

    assert.deepEqual((await readPersistedJson(ctx, "channels.json") as { channelSources?: unknown }).channelSources, { cnn: { first: ["cnn-yttv"] } });
  });

  test("a channels write prunes a name its group lost in the running choices, and the file keeps it until a boot", async () => {

    await using ctx = await createIntegrationContext();

    await bootAsTheApp();
    await mutateChannels((data) => {

      data.channelSources["cnn"] = { first: [ "cnn-gone", "cnn-yttv" ] };
    });

    assert.deepEqual(getChannelSources()["cnn"], { first: ["cnn-yttv"] }, "the running choices drop the name");
    assert.deepEqual((await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, unknown> }).channelSources?.["cnn"],
      { first: [ "cnn-gone", "cnn-yttv" ] }, "the file keeps it");
  });

  test("a channel a write removes takes its choices with it, so a key recreated later starts clean", async () => {

    await using ctx = await createIntegrationContext();

    await bootAsTheApp();
    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channelSources["mine"] = { off: ["mine"] };
    });

    assert.equal(isChannelAvailableByService("mine"), false, "precondition: the channel's one source is off");

    await mutateChannels((data) => {

      removeUserChannel(data.channels, "mine");
    });

    assert.equal(getChannelSources()["mine"], undefined, "the delete dropped the entry");

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
    });

    assert.equal(isChannelAvailableByService("mine"), true, "the recreated key starts on");
  });

  test("a write leaves no empty choice behind", async () => {

    await using ctx = await createIntegrationContext();

    await bootAsTheApp();
    await mutateChannels((data) => {

      data.channelSources["cnn"] = { first: [], off: [] };
    });

    assert.equal(getChannelSources()["cnn"], undefined, "the running choices hold none");
    assert.equal((await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, unknown> }).channelSources?.["cnn"], undefined,
      "and neither does the file");
  });
});

describe("the upgrade to Your services across boots", () => {

  test("an upgraded list takes the default order and owes the prompt, and a restart writes and warns nothing", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { enabledServices: [ "yttv", "hulu" ], setupCompleted: true }, schemaVersion: 5 });
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(file.schemaVersion, CURRENT_CONFIG_SCHEMA_VERSION);
    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "hulu", "yttv" ], "the list holds Channel Website first and the rest in the default order");
    assert.equal(file.channels.servicesUpgrade, "prompt", "the boot's write leaves the prompt owed and no ordering owed");
    assert.equal(file.channels.enabledServices, undefined, "the old name is gone");
    assert.deepEqual(getServiceOrder(), [ "direct", "hulu", "yttv" ], "the running list is the list the write made");
    assert.equal(CONFIG.channels.servicesUpgrade, "prompt");

    const before = await fingerprint(ctx, "config.json");

    logged = [];
    await bootAsTheApp();

    assert.deepEqual(await fingerprint(ctx, "config.json"), before, "the restart leaves the file as it was");
    assert.deepEqual(warnings(), [], "the restart warns nothing");
    assert.deepEqual(getServiceOrder(), [ "direct", "hulu", "yttv" ], "the restart applies the same list");
  });

  test("an upgraded empty list stays empty, leaves setup not completed on its next boot, and counts no provider in use", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { enabledServices: [] }, schemaVersion: 5 });
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(file.channels?.servicesUpgrade, "prompt", "the upgrade still owes the prompt");
    assert.deepEqual(file.channels.serviceOrder ?? [], [], "the file holds no list");
    assert.deepEqual(getServiceOrder(), [], "the running list is not chosen");

    const provider = getProviderBySlug("hulu");

    assert.ok(provider, "precondition: the provider is registered");
    assert.equal(isSignInInUse(provider.signIn), false, "a provider with no sign-in evidence does not count in use");

    await bootAsTheApp();

    assert.equal(CONFIG.channels.setupCompleted, false, "the second boot finds no service chosen, so setup stays not completed");
    assert.deepEqual(getServiceOrder(), [], "the list is still not chosen");
  });

  test("a list write after the upgrade keeps its own order on the next boot", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { enabledServices: [ "hulu", "yttv" ], setupCompleted: true }, schemaVersion: 5 });
    await bootAsTheApp();
    await mutateServiceOrder([ "direct", "yttv", "hulu" ]);
    await bootAsTheApp();

    assert.deepEqual(getServiceOrder(), [ "direct", "yttv", "hulu" ], "the user's order survives the boot");
    assert.deepEqual((await readPersistedJson(ctx, "config.json") as PersistedConfig).channels?.serviceOrder, [ "direct", "yttv", "hulu" ]);
  });

  test("a refused boot write leaves the ordering owed on disk, and a landed list write then takes it off and keeps its own order", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "config.json");

    await writePersistedJson(ctx, "config.json", { channels: { enabledServices: [ "hulu", "yttv" ], setupCompleted: true }, schemaVersion: 5 });
    await ensureAllMigrated();
    await initializeConfiguration();
    await initializeUserProfiles();

    // A directory standing at the store's temp path fails the atomic write before the rename, whichever user runs the suite.
    await mkdir(main + ".tmp");
    await initializeUserChannels();
    await rm(main + ".tmp", { recursive: true });

    assert.equal((await readPersistedJson(ctx, "config.json") as PersistedConfig).channels?.servicesUpgrade, "order", "the refused write left the ordering owed");
    assert.deepEqual(getServiceOrder(), [ "direct", "hulu", "yttv" ], "the running list still took the default order");

    await mutateServiceOrder([ "direct", "yttv", "hulu" ]);

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(file.channels?.servicesUpgrade, undefined, "the landed write is the user's order, which closes the prompt and takes the owed ordering off");
    assert.equal(CONFIG.channels.servicesUpgrade, "done");
    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "yttv", "hulu" ]);

    await bootAsTheApp();

    assert.deepEqual(getServiceOrder(), [ "direct", "yttv", "hulu" ], "the next boot keeps the order the landed write made");
  });

  test("Keep after a refused boot orders the list the boot owed, so a later boot does not find it unsorted for good", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "config.json");

    await writePersistedJson(ctx, "config.json", { channels: { enabledServices: [ "yttv", "hulu" ], setupCompleted: true }, schemaVersion: 5 });
    await ensureAllMigrated();
    await initializeConfiguration();
    await initializeUserProfiles();
    await mkdir(main + ".tmp");
    await initializeUserChannels();
    await rm(main + ".tmp", { recursive: true });

    assert.equal((await readPersistedJson(ctx, "config.json") as PersistedConfig).channels?.servicesUpgrade, "order",
      "precondition: the refused write left the ordering owed");
    assert.equal(CONFIG.channels.servicesUpgrade, "prompt", "precondition: the running state owes the prompt");

    const { persisted } = await closeServicesPrompt();
    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(persisted, true);
    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "hulu", "yttv" ], "the list takes the order the boot owed it");
    assert.equal(file.channels.servicesUpgrade, undefined, "done is the default, which the file does not hold");
    assert.equal(CONFIG.channels.servicesUpgrade, "done");

    await bootAsTheApp();

    assert.deepEqual(getServiceOrder(), [ "direct", "hulu", "yttv" ]);
    assert.equal(CONFIG.channels.servicesUpgrade, "done", "the next boot owes nothing");
  });

  test("Keep leaves a list the prompt was shown alone and closes the prompt, and a restart does not open it", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { serviceOrder: [ "direct", "yttv", "hulu" ], servicesUpgrade: "prompt", setupCompleted: true },
      schemaVersion: CURRENT_CONFIG_SCHEMA_VERSION });
    await bootAsTheApp();

    assert.equal(CONFIG.channels.servicesUpgrade, "prompt", "precondition: the prompt is owed");
    assert.ok(generateUpgradePromptModal().includes("Keep Current Setup"), "precondition: the page carries it");

    await closeServicesPrompt();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "yttv", "hulu" ], "the list stands");
    assert.equal(generateUpgradePromptModal(), "", "the running page's next render carries none");

    await bootAsTheApp();

    assert.equal(CONFIG.channels.servicesUpgrade, "done");
    assert.equal(generateUpgradePromptModal(), "");
    assert.deepEqual(getServiceOrder(), [ "direct", "yttv", "hulu" ]);
  });

  test("Keep with no list saved writes no list, so every channel stays as it tunes today", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { servicesUpgrade: "prompt", setupCompleted: true }, schemaVersion: CURRENT_CONFIG_SCHEMA_VERSION });
    await bootAsTheApp();
    await closeServicesPrompt();

    assert.equal((await readPersistedJson(ctx, "config.json") as PersistedConfig).channels?.serviceOrder, undefined,
      "the empty list is the default, which the file does not hold");
    assert.deepEqual(getServiceOrder(), []);
    assert.equal(CONFIG.channels.servicesUpgrade, "done");
  });

  test("a refused close holds until the restart, which opens the prompt once more", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "config.json");

    await writePersistedJson(ctx, "config.json", { channels: { serviceOrder: [ "direct", "hulu" ], servicesUpgrade: "prompt", setupCompleted: true },
      schemaVersion: CURRENT_CONFIG_SCHEMA_VERSION });
    await bootAsTheApp();
    await mkdir(main + ".tmp");

    const { persisted } = await closeServicesPrompt();

    await rm(main + ".tmp", { recursive: true });

    assert.equal(persisted, false);
    assert.equal(CONFIG.channels.servicesUpgrade, "done", "the close holds for this run");
    assert.equal(generateUpgradePromptModal(), "");

    await bootAsTheApp();

    assert.equal(CONFIG.channels.servicesUpgrade, "prompt", "the file still owes it");
    assert.ok(generateUpgradePromptModal().includes("Keep Current Setup"));
  });

  // Done is the default, so the file holds no state for it.
  for(const [ state, list, expected ] of [

    [ "order", ["hulu"], "done" ],
    [ "prompt", ["hulu"], "done" ],
    [ "order", [], "prompt" ],
    [ "prompt", [], "prompt" ],
    [ undefined, ["hulu"], "done" ],
    [ undefined, [], "done" ]
  ] as const) {

    test("a list of " + String(list.length) + " landing on a stored state of " + String(state) + " leaves " + expected, async () => {

      await using ctx = await createIntegrationContext();

      await writePersistedJson(ctx, "config.json", { channels: { serviceOrder: [ "direct", "yttv" ], ...(state ? { servicesUpgrade: state } : {}), setupCompleted: true },
        schemaVersion: CURRENT_CONFIG_SCHEMA_VERSION });
      await ensureAllMigrated();
      await initializeConfiguration();
      await mutateServiceOrder(list);

      assert.equal((await readPersistedJson(ctx, "config.json") as PersistedConfig).channels?.servicesUpgrade ?? "done", expected);
      assert.equal(CONFIG.channels.servicesUpgrade, expected);
    });
  }

  test("an unknown tag warns once on the upgrade boot and stays last in the file", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { enabledServices: [ "unknown-tag-xyz", "hulu" ], setupCompleted: true }, schemaVersion: 5 });
    await bootAsTheApp();

    assert.deepEqual(warnings().filter((line) => line.startsWith(RESTRICTION_WARNING_OPENING)), [RESTRICTION_WARNING_OPENING + " unknown-tag-xyz."],
      "one warning across the boot");
    assert.deepEqual((await readPersistedJson(ctx, "config.json") as PersistedConfig).channels?.serviceOrder, [ "direct", "hulu", "unknown-tag-xyz" ]);
    assert.deepEqual(getServiceOrder(), [ "direct", "hulu" ], "the unknown tag never reaches the running list");
  });

  test("a file with no channels block gains none and owes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { schemaVersion: 5, server: { port: 6000 } });
    await ensureAllMigrated();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(file.schemaVersion, CURRENT_CONFIG_SCHEMA_VERSION, "the step ran");
    assert.equal(file.channels, undefined, "the step adds no channels block");

    await initializeConfiguration();

    assert.equal(CONFIG.channels.servicesUpgrade, "done");
  });

  test("a fresh install runs no step, owes no prompt, and its second boot leaves setup not completed", async () => {

    await using ctx = await createIntegrationContext();

    await bootAsTheApp();

    assert.equal(CONFIG.channels.servicesUpgrade, "done", "nothing is owed");
    assert.equal(CONFIG.channels.setupCompleted, false);
    assert.deepEqual(getServiceOrder(), []);

    await bootAsTheApp();

    assert.equal(CONFIG.channels.servicesUpgrade, "done");
    assert.equal(CONFIG.channels.setupCompleted, false, "the second boot finds nothing chosen");

    const file = await readPersistedJson(ctx, "config.json").catch(() => null) as PersistedConfig | null;

    assert.equal(file?.channels?.servicesUpgrade, undefined, "the file holds no upgrade state");
  });

  test("no config file beside a channels file owes no prompt", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", { mine: { name: "Mine", url: "https://example.test/mine" }, schemaVersion: 5 });
    await bootAsTheApp();

    assert.equal(CONFIG.channels.servicesUpgrade, "done", "no config file ran no config step");
    assert.equal(CONFIG.channels.setupCompleted, true, "the install's channel still completes setup");
    assert.deepEqual(getServiceOrder(), []);
  });

  test("a v1 config chains through every step and the boot orders its list", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { channels: { enabledProviders: [ "yttv", "foxcom" ], setupCompleted: true } });
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(file.schemaVersion, CURRENT_CONFIG_SCHEMA_VERSION);
    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "foxone", "yttv" ], "the old tag renamed, and the list in the default order");
    assert.equal(file.channels.servicesUpgrade, "prompt");
  });

  test("a failed config write at the step leaves the file for the next boot, which repeats it", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "config.json");
    const seed = JSON.stringify({ channels: { enabledServices: [ "yttv", "hulu" ], setupCompleted: true }, schemaVersion: 5 });

    await writeFile(main, seed, "utf-8");
    await mkdir(main + ".tmp");

    await assert.rejects(ensureAllMigrated, { code: "EISDIR" });

    assert.equal(await readFile(main, "utf-8"), seed, "the file stands as seeded");

    await rm(main + ".tmp", { recursive: true });
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "hulu", "yttv" ], "the next boot repeats the step and the ordering");
    assert.equal(file.channels.servicesUpgrade, "prompt");
  });

  test("a corrupt main with a schema 5 backup repairs through the step and orders the list", async () => {

    await using ctx = await createIntegrationContext();

    const main = pathInDataDir(ctx, "config.json");

    await writeFile(main, "{ this is not JSON", "utf-8");
    await writeFile(main + ".bak", JSON.stringify({ channels: { enabledServices: [ "yttv", "hulu" ], setupCompleted: true }, schemaVersion: 5 }), "utf-8");
    await bootAsTheApp();

    const file = await readPersistedJson(ctx, "config.json") as PersistedConfig;

    assert.equal(file.schemaVersion, CURRENT_CONFIG_SCHEMA_VERSION);
    assert.deepEqual(file.channels?.serviceOrder, [ "direct", "hulu", "yttv" ]);
    assert.equal(file.channels.servicesUpgrade, "prompt");
  });
});
