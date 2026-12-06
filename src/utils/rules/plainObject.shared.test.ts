/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * plainObject.shared.test.ts: Unit tests for the own-entry reader. Every lookup by a key that comes from user data reads through it, so the rows read each answer it
 * gives: the entry a record holds as its own, nothing for a key the record lacks, and nothing for a name every object inherits.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { ownEntry } from "./plainObject.shared.ts";

describe("ownEntry", () => {

  test("answers the entry a record holds as its own, a falsy value among them", () => {

    const record: Record<string, number> = { count: 3, none: 0 };

    assert.equal(ownEntry(record, "count"), 3);
    assert.equal(ownEntry(record, "none"), 0, "an own entry is answered whatever its value");
  });

  test("answers undefined for a key the record does not hold", () => {

    assert.equal(ownEntry({ count: 3 }, "missing"), undefined);
  });

  test("answers undefined for a name every object inherits, and the entry when the record holds that name as its own", () => {

    // Bracket access would answer Object.prototype's members for these names, so the reader is what keeps an inherited name from reading as an entry.
    assert.equal(ownEntry<unknown>({}, "constructor"), undefined, "constructor is inherited, not held");
    assert.equal(ownEntry<unknown>({}, "toString"), undefined, "toString is inherited, not held");
    assert.equal(ownEntry({ constructor: "held" }, "constructor"), "held", "a record holding the name as its own answers its entry");
  });
});
