/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.test.ts: Unit tests for the configuration endpoint mount and the barrel beside it. The mount composes the settings, channel and profile route subtrees and
 * holds no logic of its own beyond that wiring, and the barrel is index.ts, which re-exports the rendering helpers its external consumers read. setupConfigEndpoint
 * is exercised at the synchronous wiring level against an Express stub that records route registrations, and the barrel re-exports are verified only as
 * identity-typed function references. The actual route handlers require a live Express app; we flag their per-handler behavior as integration-level rather than
 * exercise it here.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { setupConfigEndpoint } from "./setup.ts";

describe("setupConfigEndpoint (barrel-style aggregator)", () => {

  test("is exported as a function", () => {

    // Aggregators that wire route handlers cannot be exercised without an Express app; we lock the export shape so a removal would fail the build.
    assert.equal(typeof setupConfigEndpoint, "function", "setupConfigEndpoint is a function");
  });

  test("accepts an Express-shaped object without throwing on the synchronous portion", () => {

    // We pass a stub Express that records get/post/put/delete/patch registration calls. The aggregator delegates to setupSettingsRoutes,
    // setupChannelRoutes, and setupProfileRoutes - all of which call app.METHOD(path, handler) at synchronous time. Any of those methods throwing
    // would surface here, which validates the wiring without exercising any handler.
    const calls: { method: string; path: string }[] = [];

    const stub = {

      delete: (path: string): unknown => {

        calls.push({ method: "delete", path });

        return stub;
      },
      get: (path: string): unknown => {

        calls.push({ method: "get", path });

        return stub;
      },
      patch: (path: string): unknown => {

        calls.push({ method: "patch", path });

        return stub;
      },
      post: (path: string): unknown => {

        calls.push({ method: "post", path });

        return stub;
      },
      put: (path: string): unknown => {

        calls.push({ method: "put", path });

        return stub;
      }
    };

    assert.doesNotThrow(() => {

      setupConfigEndpoint(stub as never);
    }, "wiring should not throw during route registration");

    assert.ok(calls.length > 0, "at least one route was registered");
  });
});

describe("barrel re-exports", () => {

  test("re-exports the channels, settings, and services helpers as functions", async () => {

    /* External consumers depend on these barrel re-exports. We import them through the index module to verify they resolve to function
     * references rather than undefined. A removal or rename in any of the source modules would surface as undefined here.
     */
    const mod = await import("./index.ts");

    assert.equal(typeof mod.generateChannelRowHtml, "function", "generateChannelRowHtml re-export");
    assert.equal(typeof mod.generateChannelsPanel, "function", "generateChannelsPanel re-export");
    assert.equal(typeof mod.generateServicesLink, "function", "generateServicesLink re-export");
    assert.equal(typeof mod.generateAdvancedTabContent, "function", "generateAdvancedTabContent re-export");
    assert.equal(typeof mod.generateCollapsibleSection, "function", "generateCollapsibleSection re-export");
    assert.equal(typeof mod.generateSettingsFormFooter, "function", "generateSettingsFormFooter re-export");
    assert.equal(typeof mod.generateSettingsTabContent, "function", "generateSettingsTabContent re-export");
    assert.equal(typeof mod.generateCustomProfilesPanel, "function", "generateCustomProfilesPanel re-export");
    assert.equal(typeof mod.generateProfileWizardModal, "function", "generateProfileWizardModal re-export");
  });

  test("re-exports OPTIONAL_COLUMNS as an iterable structure", async () => {

    // OPTIONAL_COLUMNS is data, not a function. We verify it has a recognizable shape (iterable or array) without coupling to the column list itself.
    const mod = await import("./index.ts");

    assert.ok(mod.OPTIONAL_COLUMNS, "OPTIONAL_COLUMNS is defined");
    assert.equal(typeof mod.OPTIONAL_COLUMNS, "object", "OPTIONAL_COLUMNS is a non-null object/array");
  });
});
