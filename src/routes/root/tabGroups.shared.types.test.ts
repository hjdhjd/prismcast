/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabGroups.shared.types.test.ts: Compile-time tests for tabGroups.shared.ts: the tab ids a panel id or an address composed from a group takes.
 *
 * The guarantee is the type checker's - a tab id written as a literal names a tab its group lists, so a renamed tab fails the build where a page module or the
 * server still names the old one - and no runtime assertion can observe a call that cannot be written. The legal shapes are written plainly and the illegal ones
 * sit under @ts-expect-error, where a directive that stops being needed is itself a failure. The row still carries a runtime assertion so the suite reports a
 * real test rather than an empty one.
 */

import { CHANNELS_SUBTAB_GROUP, MAIN_TAB_GROUP, panelIdOf, subtabAddressOf } from "./tabGroups.shared.ts";
import { describe, test } from "node:test";
import type { TabGroup } from "./tabGroups.shared.ts";
import assert from "node:assert/strict";

describe("the tab group composers' types", () => {

  test("a literal tab id names a tab its group lists, and an id read at runtime is taken as it stands", () => {

    // The group as the page's tab model takes it, and an id read at runtime, as the page reads one from its markup or its root element.
    const group: TabGroup = CHANNELS_SUBTAB_GROUP;
    const read = group.ids[1] ?? "";

    // @ts-expect-error - "service" is no Channels subtab, so a panel id composed from it names a panel the page does not hold.
    panelIdOf(CHANNELS_SUBTAB_GROUP, "service");

    // @ts-expect-error - "log" is no main tab.
    panelIdOf(MAIN_TAB_GROUP, "log");

    // @ts-expect-error - an address naming a subtab its group does not list opens nothing.
    subtabAddressOf(CHANNELS_SUBTAB_GROUP, "service");

    assert.deepEqual([ panelIdOf(CHANNELS_SUBTAB_GROUP, "services"), panelIdOf(MAIN_TAB_GROUP, "logs"), panelIdOf(group, read),
      subtabAddressOf(CHANNELS_SUBTAB_GROUP, "services", "hulu") ], [ "channels-subtab-services", "panel-logs", "channels-subtab-services",
      "#channels/services/hulu" ]);
  });
});
