/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frame.test.ts: Unit tests for the landing page's frame: the selector a rule reads a tab group's selection by.
 */
import { describe, test } from "node:test";
import type { TabGroup } from "../root/tabGroups.shared.ts";
import assert from "node:assert/strict";
import { selectedTabSelector } from "./frame.ts";

// A subtab group under a config tab, shaped as the landing page's groups are.
const SUBTAB_GROUP: TabGroup = { attribute: "data-active-config-subtab", ids: [ "settings", "advanced", "backup" ], panelPrefix: "subtab-", parent: "config",
  storageKey: "test-subtab" };

describe("selectedTabSelector", () => {

  test("lists one entry per tab, each matching the tab's element while the root attribute selects that tab", () => {

    assert.equal(selectedTabSelector(SUBTAB_GROUP, (id) => "#subtab-" + id), ":root[data-active-config-subtab=\"settings\"] #subtab-settings, " +
      ":root[data-active-config-subtab=\"advanced\"] #subtab-advanced, :root[data-active-config-subtab=\"backup\"] #subtab-backup");
  });
});
