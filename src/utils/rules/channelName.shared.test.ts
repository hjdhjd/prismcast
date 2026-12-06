/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelName.shared.test.ts: Unit tests for normalizeChannelName, the one form channel names are compared in. Its page copy, the function's own source installed by
 * browser/tuning/shared.ts, is asserted beside that install in shared.test.ts.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { normalizeChannelName } from "./channelName.shared.ts";

describe("normalizeChannelName", () => {

  test("lowercases and trims surrounding whitespace", () => {

    assert.equal(normalizeChannelName("  ESPN  "), "espn");
  });

  test("collapses internal whitespace runs - spaces, tabs, and non-breaking spaces - into a single space", () => {

    // Guide data-testid values arrive with double spaces, tabs, or U+00A0 non-breaking spaces that would defeat an exact-string match. The normalizer folds every
    // \s-matched run (which includes \t and U+00A0) to one ASCII space so a padded or non-breaking-spaced name matches its plain-spaced canonical form.
    assert.equal(normalizeChannelName("Cartoon   Network"), "cartoon network");
    assert.equal(normalizeChannelName("Cartoon\tNetwork"), "cartoon network");
    assert.equal(normalizeChannelName("Cartoon\u00A0Network"), "cartoon network");
  });

  test("normalizing an already-normalized name returns it unchanged", () => {

    // Callers on both sides of a match (the predefined channelSelector and the discovered name) normalize independently, so the function must be a fixed point:
    // running it twice yields the same string it produced once, or matching would depend on how many times each side happened to be normalized.
    const once = normalizeChannelName("  A&E  (East) ");

    assert.equal(normalizeChannelName(once), once);
  });

  test("returns an empty string for whitespace-only input", () => {

    assert.equal(normalizeChannelName("   \t \u00A0 "), "");
  });

  test("reads the curly apostrophes as the straight one, so a name typed either way matches", () => {

    assert.equal(normalizeChannelName("Kim\u2019s Convenience"), "kim's convenience", "the right single quotation mark");
    assert.equal(normalizeChannelName("Kim\u2018s Convenience"), "kim's convenience", "the left single quotation mark");
    assert.equal(normalizeChannelName("Kim's Convenience"), "kim's convenience", "the straight apostrophe as it stands");
  });
});
