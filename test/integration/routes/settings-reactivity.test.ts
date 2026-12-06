/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settings-reactivity.test.ts: HTTP-level integration coverage for how a saved setting reaches the running process. Every save goes through the real file
 * store and the reconcile behind saveConfiguration, so these rows hold the model end to end:
 *
 *   1. A restart-class save lands on disk and stays out of CONFIG, answering its path under changes.deferred, and the gap accessor holds it until a restart;
 *      a later unrelated save defers nothing, and a save that writes the running value back empties the pending set. The response's pending view and the
 *      page's marker follow the same gap.
 *   2. A live save commits at once and answers its path under changes.applied.
 *   3. A save whose candidate fails validation answers 400 with the reason, and the file's bytes and CONFIG stay as they were.
 *   4. A leaf the process writes and the file holds - the setup flag - keeps its running value across a save that does not change it.
 *   5. An import of channel display state takes effect live and schedules no restart.
 *   6. An import of the service list and the Channels DVR host takes effect live: the running list and the running host follow it, and nothing is held
 *      for a restart.
 *   7. A save that changes the stream limit sends the page header one status event carrying the new limit, and a save that changes nothing the header
 *      renders sends none.
 *
 * Each row boots its own integration context and calls initializeConfiguration() after createIntegrationContext and before initializePersistence, so CONFIG
 * and the loaded snapshot are read from that row's own data directory rather than inherited from an earlier row in the same process.
 */

import type { BootedApp, IntegrationContext } from "../../helpers/integration.helpers.ts";
import { CONFIG, getConfigurationGap, initializeConfiguration } from "../../../src/config/settings/configuration.ts";
import type { SettingsSaveChanges, SettingsSaveData } from "../../../src/routes/config/settings/settings.ts";
import type { StatusEventType, SystemStatus } from "../../../src/streaming/statusEmitter.shared.ts";
import { bootApp, createIntegrationContext, initializePersistence, pathInDataDir, postJson, readPersistedJson,
  stubDvrHostFetch } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getServiceOrder, mutateServiceOrder } from "../../../src/config/services/services.ts";
import { getStatusSnapshot, subscribeToStatus } from "../../../src/streaming/statusEmitter.ts";
import { isPredefinedChannelDisabled, markSetupCompleted } from "../../../src/config/channels/pageState.ts";
import assert from "node:assert/strict";
import { getAllChannels } from "../../../src/config/channels/userChannels.ts";
import { getDvrHost } from "../../../src/streaming/dvr/showInfo.ts";
import { getNestedValue } from "../../../src/config/settings/userConfig.ts";
import { getPredefinedChannels } from "../../../src/config/channels/predefinedChannels.ts";
import { readFile } from "node:fs/promises";

/**
 * Boots a row: a fresh data directory, the configuration read from it, the stores hydrated, and the routes listening.
 * @param ctx - The row's integration context.
 * @returns The booted app.
 */
async function boot(ctx: IntegrationContext): Promise<BootedApp> {

  await initializeConfiguration();
  await initializePersistence(ctx);

  return bootApp(ctx);
}

/**
 * Reads the outcome by setting a save or import answered with.
 * @param body - The response body.
 * @returns The body's changes member.
 */
function changesOf(body: Record<string, unknown>): SettingsSaveChanges {

  return body["changes"] as SettingsSaveChanges;
}

describe("POST /config - each class reaches the running process as its rule states", () => {

  test("a restart-class save leaves CONFIG unchanged with the value on disk, answers its path as deferred, and stays pending", async () => {

    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);

    const { body, status } = await postJson(app, "/config", { server: { port: 6000 } });

    assert.equal(status, 200);
    assert.deepEqual(changesOf(body).deferred, ["server.port"], "the save holds the change for a restart");
    assert.deepEqual(changesOf(body).applied, [], "nothing is applied live");
    assert.equal(CONFIG.server.port, 5589, "the running configuration keeps the port the listener is bound to");
    assert.equal(getNestedValue(await readPersistedJson(ctx, "config.json"), "server.port"), 6000, "the value is on disk");
    assert.deepEqual(getConfigurationGap().held.map((change) => change.path), ["server.port"]);
  });

  test("a live save commits at once and answers its path as applied", async () => {

    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);

    const { body, status } = await postJson(app, "/config", { playback: { stallThreshold: 0.2 } });

    assert.equal(status, 200);
    assert.deepEqual(changesOf(body).applied, ["playback.stallThreshold"]);
    assert.deepEqual(changesOf(body).deferred, [], "nothing is held for a restart");
    assert.deepEqual(changesOf(body).nextStream, [], "the response carries the next-stream list");
    assert.equal(CONFIG.playback.stallThreshold, 0.2);
  });

  test("an unrelated live save after a restart-class save defers nothing while the earlier change stays pending, and the cancelling save empties both",
    async () => {

      await using ctx = await createIntegrationContext();
      const app = await boot(ctx);

      assert.deepEqual(changesOf((await postJson(app, "/config", { server: { port: 6000 } })).body).deferred, ["server.port"],
        "precondition: the port is held for a restart");

      const unrelated = await postJson(app, "/config", { playback: { stallThreshold: 0.2 } });

      assert.deepEqual(changesOf(unrelated.body).deferred, [], "the unrelated save schedules no restart");
      assert.deepEqual(getConfigurationGap().held.map((change) => change.path), ["server.port"], "the earlier change is still pending");

      const cancelling = await postJson(app, "/config", { server: { port: 5589 } });

      assert.deepEqual(changesOf(cancelling.body).deferred, [], "writing the running value back schedules no restart");
      assert.deepEqual(getConfigurationGap().held, [], "nothing is pending any more");
    });

  test("a candidate that fails a cross-field check answers 400 with the port-conflict reason, and the file's bytes and CONFIG stay as they were", async () => {

    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);

    assert.equal((await postJson(app, "/config", { playback: { stallThreshold: 0.2 } })).status, 200, "precondition: a valid save wrote the file");

    // A direct read rejects on any failure, so the comparison below always reads the file the valid save wrote.
    const bytesBefore = await readFile(pathInDataDir(ctx, "config.json"), "utf8");
    const running = structuredClone(CONFIG);

    // HDHomeRun emulation is on by default and the server binds every interface, so an HDHomeRun port equal to the server port is a conflict.
    const { body, status } = await postJson(app, "/config", { hdhr: { port: CONFIG.server.port } });

    assert.equal(status, 400);
    assert.match(String(body["error"]), /conflicts with the main server port/);
    assert.equal(await readFile(pathInDataDir(ctx, "config.json"), "utf8"), bytesBefore, "the refused save wrote nothing");
    assert.deepEqual(CONFIG, running, "the running configuration is unchanged");
  });
});

describe("POST /config - a leaf the process writes keeps its running value", () => {

  test("an empty save with the setup flag true in CONFIG and on disk defers nothing and leaves the flag true", async () => {

    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);

    await markSetupCompleted();

    assert.equal(getNestedValue(await readPersistedJson(ctx, "config.json"), "channels.setupCompleted"), true, "the setup flag is on disk");
    assert.equal(CONFIG.channels.setupCompleted, true, "precondition: the flag is set in CONFIG");
    assert.deepEqual(changesOf((await postJson(app, "/config", { server: { port: 6000 } })).body).deferred, ["server.port"],
      "precondition: a restart-class save answers its path as deferred");

    const { body, status } = await postJson(app, "/config", {});

    assert.equal(status, 200);
    assert.deepEqual(changesOf(body).deferred, []);
    assert.equal(CONFIG.channels.setupCompleted, true, "the flag survives the save");
  });
});

describe("POST /config/import - channel display state takes effect live", () => {

  test("an import that disables a predefined channel answers its path as applied, schedules no restart, and the listing follows", async () => {

    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);

    const key = Object.keys(getPredefinedChannels()).find((candidate) => candidate in getAllChannels());

    assert.ok(key !== undefined, "precondition: a predefined channel is listed");
    assert.equal(isPredefinedChannelDisabled(key), false, "precondition: the channel starts enabled");

    const { body, status } = await postJson(app, "/config/import", { channels: { disabledPredefined: [key] } });

    assert.equal(status, 200);
    assert.deepEqual(changesOf(body).applied, ["channels.disabledPredefined"], "the disabled list is realized live");
    assert.deepEqual(changesOf(body).deferred, []);
    assert.equal(body["willRestart"], false, "no restart is scheduled");
    assert.equal(isPredefinedChannelDisabled(key), true, "the channel is disabled at once");
    assert.equal(key in getAllChannels(), false, "the listing no longer offers it");
  });
});

describe("POST /config/import - the service list and the DVR host take effect live", () => {

  test("an import changing the service list and the DVR host answers both paths as applied, schedules no restart, and the running values follow", async () => {

    /* The list and the host sit outside the settings metadata and their running copies are not CONFIG alone: the running list is the services module's cache, and the
     * DVR host is read through getDvrHost. Each has a handler that realizes the candidate's value, so the import lands live. A fetch stub answers the imported
     * host at once with an empty list and passes every other request through, so the logo population the host change starts reaches no DVR. The list is
     * cleared at the end, since it outlives the context, and disposing the stub clears the host and the show-info caches the population filled and puts the
     * real fetch back.
     */
    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);
    const importedHost = "settings-dvr.example.invalid";

    assert.deepEqual(getServiceOrder(), [], "precondition: no service list is running");
    assert.equal(getDvrHost(), null, "precondition: no DVR host is known");

    await using dvrStub = stubDvrHostFetch(importedHost);

    try {

      const { body, status } = await postJson(app, "/config/import", { channels: { serviceOrder: ["hulu"] }, channelsDvr: { host: importedHost } });

      assert.equal(status, 200);
      assert.deepEqual(changesOf(body).applied, [ "channels.serviceOrder", "channelsDvr.host" ], "the list and the host are realized live");
      assert.deepEqual(changesOf(body).deferred, [], "nothing is held for a restart");
      assert.equal(body["willRestart"], false, "no restart is scheduled");
      assert.deepEqual(getServiceOrder(), ["hulu"], "the running list follows the import");
      assert.equal(getDvrHost(), importedHost, "the running DVR host follows the import");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config - the pending view the response carries and the page renders", () => {

  test("a restart-class save answers its pending entry and the page marks it, a later save carries it again, and writing the running value back clears it",
    async () => {

      await using ctx = await createIntegrationContext();
      const app = await boot(ctx);
      const marker = "Takes effect after PrismCast restarts. Running value: " + String(CONFIG.server.port) + ".";
      const page = async (): Promise<string> => (await fetch(app.urlFor("/"))).text();
      const labelStart = (html: string): number => html.indexOf("<label class=\"form-label\" for=\"server-port\">");
      const portLabel = (html: string): string => html.slice(labelStart(html), html.indexOf("</label>", labelStart(html)));

      const saved = await postJson(app, "/config", { server: { port: 6000 } });
      const savedData = saved.body as unknown as SettingsSaveData & { message: string };

      assert.equal(saved.status, 200);
      assert.deepEqual(savedData.changes.deferred, ["server.port"], "the save holds the port for a restart");
      assert.equal(savedData.willRestart, false, "manual mode schedules no restart");
      assert.equal(savedData.deferred, false);
      assert.equal(savedData.activeStreams, 0);
      assert.equal(savedData.message, "Settings saved. Restart PrismCast for the settings marked Restart to take effect.");
      assert.deepEqual(savedData.pending, [{ kind: "restart", path: "server.port", text: marker }], "the save's own response carries its pending entry");

      const marked = await page();

      assert.ok(marked.includes("<div class=\"form-pending\" data-pending-path=\"server.port\" data-pending-kind=\"restart\">" + marker + "</div>"),
        "the page shows the port's marker with its kind");
      assert.ok(portLabel(marked).includes("class=\"badge badge-restart\""), "the port's own label carries the restart badge");

      const unrelated = (await postJson(app, "/config", { playback: { stallThreshold: 0.2 } })).body as unknown as SettingsSaveData;

      assert.deepEqual(unrelated.changes.applied, ["playback.stallThreshold"], "the unrelated save applies its own value");
      assert.deepEqual(unrelated.changes.deferred, [], "and holds nothing of its own");
      assert.deepEqual(unrelated.pending.map((entry) => entry.path), ["server.port"], "the earlier save's entry is still pending");

      const cancelling = (await postJson(app, "/config", { server: { port: CONFIG.server.port } })).body as unknown as SettingsSaveData;

      assert.deepEqual(cancelling.pending, [], "writing the running value back leaves nothing pending");
      assert.ok((await page()).includes("<div class=\"form-pending\" data-pending-path=\"server.port\" hidden></div>"), "the page's slot is hidden again");
    });
});

describe("POST /config - a saved stream limit reaches the page header", () => {

  test("a save that changes the stream limit emits one status event carrying it, and a save that changes nothing the header renders emits none", async (t) => {

    /* The harness publishes no browser, so each save's status composition reaches the dedupe before its first await and the save's event lands before its
     * response: the row needs no wait. The first save seeds the status cache, whatever an earlier row in this process left there; the second changes a live
     * setting the header does not render; the third changes the limit. The dedupe compares the memory in whole megabytes as well, which the process reads as it
     * composes each status, so the row holds that reading still for its span, and a move of the process's own memory between the saves sends no event of its own.
     */
    const usage = process.memoryUsage();

    t.mock.method(process, "memoryUsage", () => usage);

    await using ctx = await createIntegrationContext();
    const app = await boot(ctx);

    assert.equal((await postJson(app, "/config", { playback: { stallThreshold: 0.2 } })).status, 200, "precondition: the seeding save succeeds");

    const events: { data: unknown; event: StatusEventType }[] = [];
    const unsubscribe = subscribeToStatus((event, data) => {

      events.push({ data, event });
    });

    try {

      assert.deepEqual(changesOf((await postJson(app, "/config", { playback: { stallThreshold: 0.3 } })).body).applied, ["playback.stallThreshold"],
        "precondition: the unrelated save applies its value");

      const limit = CONFIG.streaming.maxConcurrentStreams + 1;

      assert.deepEqual(changesOf((await postJson(app, "/config", { streaming: { maxConcurrentStreams: limit } })).body).applied,
        ["streaming.maxConcurrentStreams"], "precondition: the limit save applies its value");
      assert.deepEqual(events.filter((entry) => entry.event === "systemStatusChanged").map((entry) => (entry.data as SystemStatus).streams.limit), [limit],
        "exactly one status event reached the subscriber, carrying the new limit");
      assert.equal(getStatusSnapshot().system.streams.limit, limit, "the snapshot a connecting client receives reads the new limit");
    } finally {

      unsubscribe();
    }
  });
});
