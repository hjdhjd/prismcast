/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ownOrderLabel.test.ts: Unit tests for the single function wording the count of channels holding an order of their own. ownOrderLabel is read for the words each count
 * takes. The statement generateOwnOrderLabelDeclaration emits is run in a fresh realm holding nothing but the language's built-ins, as the browser runs it inside the
 * shared script, so the words the page shows after a patch are read against the ones the server renders, count by count, and a body that reached past its parameter
 * would fail to run there.
 */
import { describe, test } from "node:test";
import { generateOwnOrderLabelDeclaration, ownOrderLabel } from "./ownOrderLabel.ts";
import assert from "node:assert/strict";
import { runInNewContext } from "node:vm";

describe("ownOrderLabel", () => {

  test("words one channel in the singular, as the link's note and as the card's sentence", () => {

    assert.deepEqual(ownOrderLabel(1), { note: "1 channel has its own order", sentence: "1 channel has its own order and does not follow this list." });
  });

  test("words any other count in the plural", () => {

    for(const count of [ 0, 2, 37 ]) {

      assert.deepEqual(ownOrderLabel(count), { note: String(count) + " channels have their own order",
        sentence: String(count) + " channels have their own order and do not follow this list." });
    }
  });
});

describe("generateOwnOrderLabelDeclaration", () => {

  test("installs the function whose words the page reads, the server's words for every count (parity with the server's render)", () => {

    const shipped = runInNewContext("(function() {\n" + generateOwnOrderLabelDeclaration() + "\n  return ownOrderLabel;\n})()") as typeof ownOrderLabel;

    for(const count of [ 0, 1, 2, 37 ]) {

      assert.deepEqual({ ...shipped(count) }, ownOrderLabel(count), "the page and the server word a count of " + String(count) + " alike");
    }
  });
});
