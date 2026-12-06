/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frame.types.test.ts: Compile-time tests for frame.ts: the tab ids a selector reading a tab group's selection takes.
 *
 * The guarantee is the type checker's - a tab id written as a literal names a tab its group lists, so a stylesheet rule keyed to a misspelled or renamed tab fails
 * the build rather than matching nothing - and no runtime assertion can observe a call that cannot be written. The legal shapes are written plainly and the
 * illegal ones sit under @ts-expect-error, where a directive that stops being needed is itself a failure. The row still carries a runtime assertion so the suite
 * reports a real test rather than an empty one.
 */

import { describe, test } from "node:test";
import { CHANNELS_SUBTAB_GROUP } from "../root/tabGroups.shared.ts";
import type { TabGroup } from "../root/tabGroups.shared.ts";
import assert from "node:assert/strict";
import { selectsTab } from "./frame.ts";

describe("the tab selection selectors' types", () => {

  test("a literal tab id names a tab its group lists, and an id read at runtime is taken as it stands", () => {

    // The group as the page's tab model takes it, and an id read at runtime, as the page reads one from its markup or its root element.
    const group: TabGroup = CHANNELS_SUBTAB_GROUP;
    const read = group.ids[2] ?? "";

    // @ts-expect-error - "custom-profile" is no Channels subtab, so a rule keyed to it never matches and the toolbar it shows stays hidden.
    selectsTab(CHANNELS_SUBTAB_GROUP, "custom-profile");

    assert.deepEqual([ selectsTab(CHANNELS_SUBTAB_GROUP, "custom-profiles"), selectsTab(group, read) ], [ "[data-active-channels-subtab=\"custom-profiles\"]",
      "[data-active-channels-subtab=\"custom-profiles\"]" ]);
  });
});
