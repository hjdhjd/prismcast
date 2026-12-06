/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stylesheet.helpers.test.ts: Tests for the test suites' stylesheet block reader (readStylesheetBlocks). Coverage: a brace inside a quoted string or after an
 * escape set aside, a closing brace that closes nothing, a block left open, and a block that holds a block told from one that holds none.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readStylesheetBlocks } from "./stylesheet.helpers.ts";

describe("readStylesheetBlocks", () => {

  test("sets a brace inside a quoted string or after an escape aside, reading each block's prelude, its body and the block it stands in", () => {

    const text = "@layer base { .a::before { content: \"{\"; } .b\\{ { content: '}'; } }";

    assert.deepEqual(readStylesheetBlocks(text), { blocks: [
      { body: " content: \"{\"; ", holdsBlock: false, parent: "@layer base", prelude: ".a::before" },
      { body: " content: '}'; ", holdsBlock: false, parent: "@layer base", prelude: ".b\\{" },
      { body: " .a::before { content: \"{\"; } .b\\{ { content: '}'; } ", holdsBlock: true, parent: "", prelude: "@layer base" }
    ], faults: [] }, "each quoted or escaped brace stands in the text of its block, and the blocks close in the order the text closes them");
  });

  test("reports a closing brace that closes nothing, and reads the blocks around it", () => {

    const { blocks, faults } = readStylesheetBlocks(".a { color: red; } } .b { color: blue; }");

    assert.deepEqual(faults, ["A closing brace closes nothing, after .a { color: red; } }."], "the stray brace is reported with the text before it");
    assert.deepEqual(blocks.map(({ prelude }) => prelude), [ ".a", ".b" ], "the blocks on each side of it are read");
  });

  test("reports a block left open and closes it at the text's end, the innermost first", () => {

    const { blocks, faults } = readStylesheetBlocks("@layer base { .a { color: red; } .b { color: blue;");

    assert.deepEqual(faults, [ "The block .b is left open.", "The block @layer base is left open." ], "each block left open is reported, the innermost first");
    assert.deepEqual(blocks, [
      { body: " color: red; ", holdsBlock: false, parent: "@layer base", prelude: ".a" },
      { body: " color: blue;", holdsBlock: false, parent: "@layer base", prelude: ".b" },
      { body: " .a { color: red; } .b { color: blue;", holdsBlock: true, parent: "", prelude: "@layer base" }
    ], "each block the text opens is read, a block left open to the text's end");
  });

  test("tells a block that holds a block from one that holds none", () => {

    const { blocks } = readStylesheetBlocks("@media (width > 1px) { .a { color: red; } } .b { color: blue; }");

    assert.deepEqual(blocks.map(({ holdsBlock, prelude }) => [ prelude, holdsBlock ]), [ [ ".a", false ], [ "@media (width > 1px)", true ], [ ".b", false ] ],
      "the condition holding a rule holds a block, and neither rule does");
  });
});
