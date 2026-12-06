/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settings-preservation.test.ts: HTTP-level integration coverage for the settings-form save path. The handler at POST /config receives a form-shape body
 * (CONFIG_METADATA fields), merges it into the existing config via mergeConfigValues, and persists. Because the save merges into the existing config, fields
 * the form does not carry (disabledPredefined, serviceOrder, hdhr.deviceId) survive it.
 *
 * persistence/upgrade-preservation.test.ts already covers the same rules by driving mutateConfig directly. This suite adds end-to-end HTTP coverage so a
 * regression in the route-handler path (e.g., the body parsing, the validation step, the merge call site) surfaces here even when the underlying
 * mutateConfig rule still holds.
 *
 * The preservation coverage is split into cohesive blocks:
 *
 *   1. Hand-picked named-fingerprint tests for the highest-leverage non-form fields (disabledPredefined, serviceOrder, hdhr.deviceId,
 *      channelsDvr.host) plus the empty-form-body no-op boundary. These remain on purpose, even though the parameterized sweep below also covers each of those
 *      fields - the named tests give the most user-visible fields their own failure messages and serve as low-cost belt-and-suspenders against the most
 *      user-visible regression class. If the parameterized sweep ever skips or mis-seeds one of those fields, the named test still catches the underlying bug.
 *
 *   2. The parameterized preservation sweep driven directly off PROCESS_FIELDS, the production table of the fields the process writes. Adding a field is one
 *      entry in src/config/settings/processFields.ts (the table) plus one line in this file's seed table; the sweep then automatically asserts preservation for the new
 *      field. The drift-check test at the top of the sweep block fails loudly if the seed table and the table get out of sync, so a regression on a field
 *      nobody hand-picked for a test surfaces here automatically the moment the field is added.
 *
 *   3. The list-settings sweep, the same shape over every CONFIG_METADATA setting whose default is an array. A list setting is an ordinary metadata setting,
 *      so the table sweep does not reach it, and its drift check derives the paths from the metadata, so a list setting added later fails until it gets a
 *      seed.
 */

import { DEFAULTS, getNestedValue, setNestedValue } from "../../../src/config/settings/userConfig.ts";
import { bootApp, createIntegrationContext, initializePersistence, readPersistedJson, stubDvrHostFetch } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { CONFIG_METADATA } from "../../../src/config/settings/settingsCatalog.ts";
import { CURRENT_CONFIG_SCHEMA_VERSION } from "../../../src/config/settings/store/migrations.ts";
import { PROCESS_FIELDS } from "../../../src/config/settings/processFields.ts";
import { SEEDED_DEVICE_ID } from "../../../src/config/settings/configuration.helpers.ts";
import assert from "node:assert/strict";
import { mutateConfig } from "../../../src/config/settings/store/configFile.ts";
import { mutateServiceOrder } from "../../../src/config/services/services.ts";

// The DVR host the host rows seed. A save hands a host it changes to the live channelsDvr. handler, which starts a logo population against it, so those rows
// answer its lookups through the shared DVR host stub, each at once with an empty list, and its disposal clears the host and the show-info caches at the end.
// The seed is a name under the reserved .invalid domain, which resolves nowhere, so a lookup that ever reached the network would still find no address there.
const UNRESOLVABLE_DVR_HOST = "dvr.invalid";

describe("POST /config - settings-form save preserves non-form fields", () => {

  test("disabledPredefined survives a settings-form POST", async () => {

    /* Seed the dirty state into the file through the store-level write (the leaf the toggle endpoint writes), then POST a form-shape body that touches only a
     * CONFIG_METADATA field (server.port). The handler's mergeConfigValues call must preserve the disabledPredefined list. We assert the on-disk file directly
     * because the route also schedules a restart when running as a service - running outside a service is the test harness's behavior, so the restart-skip
     * branch fires.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateConfig((config) => {

      config.channels ??= {};
      config.channels.disabledPredefined = [ "abc-hulu", "nbc-yttv" ];
    });

    const response = await fetch(urlFor("/config"), {

      body: JSON.stringify({ server: { port: 9999 } }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "settings POST should succeed");

    const persisted = await readPersistedJson(ctx, "config.json") as { channels: { disabledPredefined: string[] } };

    assert.deepEqual(persisted.channels.disabledPredefined, [ "abc-hulu", "nbc-yttv" ], "disabledPredefined must survive the form save");
  });

  test("serviceOrder (the service list) survives a settings-form POST", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateConfig((config) => {

      config.channels ??= {};
      config.channels.serviceOrder = [ "hulu", "sling" ];
    });

    // The list is cleared at the end, since it outlives the context.
    try {

      const response = await fetch(urlFor("/config"), {

        body: JSON.stringify({ server: { port: 9999 } }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200);

      const persisted = await readPersistedJson(ctx, "config.json") as { channels: { serviceOrder: string[] } };

      assert.deepEqual(persisted.channels.serviceOrder, [ "hulu", "sling" ], "serviceOrder must survive the form save");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("hdhr.deviceId survives a settings-form POST", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateConfig((config) => {

      config.hdhr ??= {};
      config.hdhr.deviceId = SEEDED_DEVICE_ID;
    });

    const response = await fetch(urlFor("/config"), {

      body: JSON.stringify({ server: { port: 9999 } }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "config.json") as { hdhr: { deviceId: string } };

    assert.equal(persisted.hdhr.deviceId, SEEDED_DEVICE_ID, "hdhr.deviceId must survive the form save");
  });

  test("channelsDvr.host survives a settings-form POST", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateConfig((config) => {

      config.channelsDvr = { host: UNRESOLVABLE_DVR_HOST };
    });

    await using dvrStub = stubDvrHostFetch(UNRESOLVABLE_DVR_HOST);

    const response = await fetch(urlFor("/config"), {

      body: JSON.stringify({ server: { port: 9999 } }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "config.json") as { channelsDvr: { host: string } };

    assert.equal(persisted.channelsDvr.host, UNRESOLVABLE_DVR_HOST, "channelsDvr.host must survive the form save");
  });

  test("an empty form body is a no-op against the existing config (no fields to merge)", async () => {

    /* Boundary: the handler iterates CONFIG_METADATA fields and skips any value that comes back undefined. With an empty body every field read comes back
     * undefined, so the merge has nothing to apply and the on-disk config is unchanged. We seed dirty state then post {} - the non-form fields in config.json
     * must survive untouched.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateConfig((config) => {

      config.channels ??= {};
      config.channels.disabledPredefined = ["abc-hulu"];
      config.hdhr = { deviceId: SEEDED_DEVICE_ID };
    });

    const before = await readPersistedJson(ctx, "config.json");

    const response = await fetch(urlFor("/config"), {

      body: JSON.stringify({}),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "an empty form is accepted (no validation error)");

    const after = await readPersistedJson(ctx, "config.json");

    assert.deepEqual(after, before, "empty-form save must not modify config.json");
  });
});

/* Test-side seed values, keyed by PROCESS_FIELDS path. Kept in this file (not in the production module) so test fixture data stays out of production code. A
 * dedicated drift-check test at the top of the sweep asserts this table's keys exactly match the production table's keys - any new field added to
 * PROCESS_FIELDS without a matching seed here fails the suite loudly before any sub-test runs, and any orphan seed without a matching entry fails the same way.
 *
 * Each value is chosen to differ from its DEFAULTS counterpart so filterDefaults preserves it (the seed must differ from the default to survive default-filtering).
 * schemaVersion and migrationsApplied are framework-managed metadata; the values used here mirror what the runtime would already write (the current config
 * schema version and a synthetic migration-applied marker), so they round-trip without colliding with the file-store framework's migration runner.
 */
const SEED_VALUES: Record<string, unknown> = {

  "channels.anchoredServices": [ "hulu", "sling" ],
  "channels.automaticLoginServices": [ "cox", "hulu" ],
  "channels.automaticRanking": true,
  "channels.channelSortDirection": "desc",
  "channels.channelSortField": "channelNumber",
  "channels.disabledPredefined": [ "abc-hulu", "nbc-yttv" ],
  "channels.getStartedCompleted": true,
  "channels.serviceOrder": [ "hulu", "sling" ],
  "channels.servicesUpgrade": "prompt",
  "channels.setupCompleted": true,
  "channels.visibleColumns": [ "channelNumber", "name", "service" ],
  "channelsDvr.host": UNRESOLVABLE_DVR_HOST,
  "hdhr.deviceId": SEEDED_DEVICE_ID,
  "logging.debugFilter": "browser:*",
  "migrationsApplied": ["test-suite-17-marker"],
  "schemaVersion": CURRENT_CONFIG_SCHEMA_VERSION
};

describe("POST /config - parameterized preservation sweep over PROCESS_FIELDS", () => {

  /* The structural guard against a preservation regression landing on a field nobody hand-picked for a test. The sweep iterates the production table
   * directly, seeds a non-default value for each entry, POSTs a settings form that touches a different CONFIG_METADATA field (server.port: 9999 - the same
   * body the named tests above post), and asserts the seeded value survives byte-identical on disk. The table is the single source of truth; a new field
   * added to the table is automatically covered by this sweep without any test edit beyond adding its seed value to the seed table above.
   */

  test("test-side seed table and the PROCESS_FIELDS table agree on coverage", () => {

    /* Drift check: the seed table's keys must equal the production table's keys exactly. A missing seed makes its sub-test below seed and compare undefined,
     * so the row passes without testing anything, and this check is the only thing that catches the gap. An orphan seed would silently grow the table with
     * stale entries. Comparing sorted arrays surfaces each failure mode in one assertion.
     */
    const fieldPaths = Object.keys(PROCESS_FIELDS).toSorted();
    const seedPaths = Object.keys(SEED_VALUES).toSorted();

    assert.deepEqual(seedPaths, fieldPaths, "SEED_VALUES keys must equal PROCESS_FIELDS keys exactly. Update the seed table when adding to the table.");
  });

  for(const fieldPath of Object.keys(PROCESS_FIELDS)) {

    test("preserves " + fieldPath + " across a settings-form POST", async () => {

      /* Per-field shape: seed the value, POST a form that touches a different field, assert the seeded value survives byte-identical on disk. The seed value
       * is looked up from SEED_VALUES (drift-checked above); we never duplicate the field list inside this loop body. Every row clears the service list at
       * the end, since a seeded list outlives the context. The host field's row answers the lookups of the logo population its save starts through the shared
       * stub, whose disposal clears the host and the show-info caches at the end.
       */
      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const { urlFor } = await bootApp(ctx);

      const seed = SEED_VALUES[fieldPath];

      await mutateConfig((config) => {

        setNestedValue(config as Record<string, unknown>, fieldPath, seed);
      });

      await using dvrStub = (fieldPath === "channelsDvr.host") ? stubDvrHostFetch(UNRESOLVABLE_DVR_HOST) : null;

      try {

        const response = await fetch(urlFor("/config"), {

          body: JSON.stringify({ server: { port: 9999 } }),
          headers: { "content-type": "application/json" },
          method: "POST"
        });

        assert.equal(response.status, 200, "settings POST should succeed for " + fieldPath + "; body: " + (await response.clone().text()).slice(0, 200));

        const persisted = await readPersistedJson(ctx, "config.json");
        const persistedValue = getNestedValue(persisted, fieldPath);

        assert.deepEqual(persistedValue, seed, "field " + fieldPath + " must survive a settings-form POST byte-identical to the seeded value");
      } finally {

        await mutateServiceOrder([]);
      }
    });
  }
});

/* Test-side seed values for the list settings, keyed by every CONFIG_METADATA path whose default is an array. Each seed differs from its default, so
 * filterDefaults keeps it, and a settings POST that omits the list must leave it on disk unchanged.
 */
const LIST_SEED_VALUES: Record<string, unknown> = {

  "streaming.captureCodecs": ["h264"]
};

// The list settings, derived from the metadata and the defaults rather than written out, so a list setting added later is a path the drift check names.
const LIST_SETTING_PATHS = Object.values(CONFIG_METADATA).flat().map((setting) => setting.path)
  .filter((settingPath) => Array.isArray(getNestedValue(DEFAULTS, settingPath)));

describe("POST /config - metadata list settings survive a settings POST", () => {

  /* The table sweep's sibling for the list settings. A list setting is an ordinary metadata setting the metadata loop keeps when its members differ from
   * the default's, so this sweep is the route-level check that a form omitting the list leaves the stored list on disk byte-identical.
   */

  test("test-side list seed table and the metadata's list settings agree on coverage", () => {

    assert.deepEqual(Object.keys(LIST_SEED_VALUES).toSorted(), LIST_SETTING_PATHS.toSorted(),
      "LIST_SEED_VALUES keys must equal the metadata paths whose default is an array. Add a seed when adding a list setting.");
  });

  for(const settingPath of LIST_SETTING_PATHS) {

    test("preserves " + settingPath + " across a settings-form POST", async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const { urlFor } = await bootApp(ctx);

      const seed = LIST_SEED_VALUES[settingPath];

      await mutateConfig((config) => {

        setNestedValue(config as Record<string, unknown>, settingPath, seed);
      });

      const response = await fetch(urlFor("/config"), {

        body: JSON.stringify({ server: { port: 9999 } }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200, "settings POST should succeed for " + settingPath + "; body: " + (await response.clone().text()).slice(0, 200));

      const persisted = await readPersistedJson(ctx, "config.json");

      assert.deepEqual(getNestedValue(persisted, settingPath), seed, "list setting " + settingPath + " must survive a settings-form POST byte-identical to the seed");
    });
  }
});

/* Text a user types or pastes into the settings form arrives with whatever the clipboard carried. A path copied out of a terminal brings a trailing newline; a
 * value copied out of a web page can bring a zero-width space. Both are invisible in the field and both break the consumer downstream - a Chrome executable path
 * with a stray character fails to launch. The form save routes host, path, and free-string values through the shared data-collection sanitizer, so what lands on
 * disk is the visible content of what was submitted.
 *
 * These assertions verify the stored bytes rather than the handler's response, because a pre-I/O assertion cannot tell a trimmed value from a padded one.
 */
describe("POST /config - text settings are sanitized before they are persisted", () => {

  test("a padded path value is stored trimmed and stripped of non-printable characters", async () => {

    /* The fixture embeds a zero-width space between two visible segments as well as surrounding padding. A bare trim would leave that character in the middle of
     * the stored path, so this assertion is what distinguishes the shared sanitizer from a trim.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config"), {

      body: JSON.stringify({ paths: { logFile: "  /var/log/prism\u200Bcast.log\n" } }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "the settings POST should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "config.json");

    assert.equal(getNestedValue(persisted, "paths.logFile"), "/var/log/prismcast.log", "the stored path carries only the visible content of what was submitted");
  });

  test("a padded host value is stored trimmed", async () => {

    // host and path share one arm of the parse switch alongside free strings, so asserting a second type proves the arm rather than a single setting.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config"), {

      body: JSON.stringify({ server: { host: "  127.0.0.1  " } }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "the settings POST should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "config.json");

    assert.equal(getNestedValue(persisted, "server.host"), "127.0.0.1", "the stored host carries no padding");
  });
});
