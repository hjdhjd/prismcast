/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frame.test.ts: Unit tests for the landing page's frame: the selectors a rule reads a tab group's selection by.
 */

import type { TabBarGroup, TabGroup } from "../root/tabGroups.shared.ts";
import { describe, test } from "node:test";
import { selectedButtonSelector, selectedTabSelector } from "./frame.ts";
import assert from "node:assert/strict";

// A subtab group under a config tab, shaped as the landing page's groups are.
const SUBTAB_GROUP: TabGroup = { attribute: "data-active-config-subtab", ids: [ "settings", "advanced", "backup" ], panelPrefix: "subtab-", parent: "config",
  storageKey: "test-subtab" };

describe("selectedTabSelector", () => {

  test("lists one entry per tab, each matching the tab's element while the root attribute selects that tab", () => {

    assert.equal(selectedTabSelector(SUBTAB_GROUP, (id) => "#subtab-" + id), ":root[data-active-config-subtab=\"settings\"] #subtab-settings, " +
      ":root[data-active-config-subtab=\"advanced\"] #subtab-advanced, :root[data-active-config-subtab=\"backup\"] #subtab-backup");
  });
});

describe("selectedButtonSelector", () => {

  test("matches the selected tab's button by the bar's button class and the attribute the button names its tab in", () => {

    const group: TabBarGroup = { ...SUBTAB_GROUP, buttonAttribute: "data-subtab", buttonClass: "subtab-btn", panelClass: "subtab-panel" };

    assert.equal(selectedButtonSelector(group), ":root[data-active-config-subtab=\"settings\"] .subtab-btn[data-subtab=\"settings\"], " +
      ":root[data-active-config-subtab=\"advanced\"] .subtab-btn[data-subtab=\"advanced\"], " +
      ":root[data-active-config-subtab=\"backup\"] .subtab-btn[data-subtab=\"backup\"]");
  });
});
