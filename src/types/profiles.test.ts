/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.test.ts: Unit tests for the runtime export of profiles.ts. PROFILE_CATEGORIES is the readonly table the ProfileCategory union derives from, and the
 * profile dropdown, the profile reference, and the custom-profile wizard render each category's title and description from it, in its order. The tests hold its
 * keys to that display order with none repeated, every entry to the title and description its surfaces render, and the selector requirement to the multiChannel
 * category alone.
 */

import { describe, test } from "node:test";
import { PROFILE_CATEGORIES } from "./profiles.ts";
import assert from "node:assert/strict";

describe("PROFILE_CATEGORIES", () => {

  test("lists each category exactly once, in the order every surface displays them", () => {

    // The dropdown, the profile reference, and the custom-profile wizard all iterate this table, so its order is the rendered order and a repeated key would
    // render a category twice.
    const keys = PROFILE_CATEGORIES.map((category) => category.key);

    assert.deepEqual(keys, [ "standard", "embedded", "special", "multiChannel", "custom" ]);
    assert.deepEqual(PROFILE_CATEGORIES.map((category) => category.title), [ "Standard", "Embedded", "Special", "Multi-Channel", "Custom" ],
      "each key's title, in the same order");
    assert.equal(new Set(keys).size, keys.length, "every category key appears exactly once");
  });

  test("every entry carries the title and description its surfaces render, and only multiChannel needs a selector", () => {

    // The renderers read title and description straight out of the table with no fallback of their own, and both the dropdown's \"(needs selector)\" note and
    // the profile reference's channel-selector guide read requiresSelector.
    for(const category of PROFILE_CATEGORIES) {

      assert.ok(category.title.length > 0, category.key + " carries a title");
      assert.ok(category.description.length > 0, category.key + " carries a description");
    }

    assert.deepEqual(PROFILE_CATEGORIES.filter((category) => category.requiresSelector).map((category) => category.key), ["multiChannel"]);
  });
});
