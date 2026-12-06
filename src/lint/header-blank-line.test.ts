/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * header-blank-line.test.ts: The reference rows for the header-blank-line rule, run through ESLint's RuleTester under the TypeScript parser. The rows hold
 * each text the rule passes - a header over one empty line, a header alone, and a text that does not open with a block comment at its first character - and
 * each shape it refuses, a header with an import, a type-only import, a block comment or a line comment directly under it and a header sharing its closing
 * line with a statement, every refused row with the output its fix leaves.
 */

import { describe, test } from "node:test";
import { RuleTester } from "eslint";
// @ts-expect-error - eslint.config.mjs has no .d.ts companion, so TS can't infer a type for the named export. RuleTester validates the rule shape at runtime.
import { rules as eslintRules } from "../../eslint.config.mjs";
import tseslint from "typescript-eslint";

const rules = eslintRules as Record<string, Parameters<RuleTester["run"]>[1]>;

// The project's own sources parse under the TypeScript parser, so the rows do too, with the flat config's module shape and an ecmaVersion of 2024.
const ruleTester = new RuleTester({

  languageOptions: {

    ecmaVersion: 2024,
    parser: tseslint.parser,
    sourceType: "module"
  }
});

const rule = rules["header-blank-line"]!;

// A header in the tree's shape, closing on a line of its own below its first, so each row reads the line the comment closes on rather than the one it opens on.
const HEADER = "/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.\n *\n * sample.ts: A sample module.\n */";

// The one report a refused header makes, spanning the comment.
const REPORT = { endLine: 4, line: 1, messageId: "blankLine" };

describe("prismcast/header-blank-line", () => {

  test("does NOT fire on a header over one empty line, a header alone, or a text that does not open with a block comment", () => {

    // The last row holds the header one line down, so the comment is the first in the text but does not open it.
    ruleTester.run("header-blank-line", rule, {

      invalid: [],
      valid: [
        HEADER + "\n\nimport { describe } from \"node:test\";\n",
        HEADER + "\n",
        HEADER + "\n\n/* A note on the value. */\nconst value = 1;\n",
        "// A note on the value.\nconst value = 1;\n",
        "const value = 1;\n",
        "\n" + HEADER + "\nconst value = 1;\n"
      ]
    });
  });

  test("fires on a header with an import, a type-only import or a comment directly under it, and its fix inserts one line break", () => {

    // TypeScript erases a type-only import from its emit, and the header with it when the two stand together, so that row is the shape the rule exists for.
    ruleTester.run("header-blank-line", rule, {

      invalid: [
        { code: HEADER + "\nimport { describe } from \"node:test\";\n", errors: [REPORT], output: HEADER + "\n\nimport { describe } from \"node:test\";\n" },
        { code: HEADER + "\nimport type { Page } from \"puppeteer-core\";\n", errors: [REPORT], output: HEADER + "\n\nimport type { Page } from \"puppeteer-core\";\n" },
        { code: HEADER + "\n/* A note on the value. */\nconst value = 1;\n", errors: [REPORT], output: HEADER + "\n\n/* A note on the value. */\nconst value = 1;\n" },
        { code: HEADER + "\n// A note on the value.\nconst value = 1;\n", errors: [REPORT], output: HEADER + "\n\n// A note on the value.\nconst value = 1;\n" }
      ],
      valid: []
    });
  });

  test("fires on a header sharing its closing line with a statement, and its fix inserts two line breaks", () => {

    ruleTester.run("header-blank-line", rule, {

      invalid: [
        { code: HEADER + " const value = 1;\n", errors: [REPORT], output: HEADER + "\n\n const value = 1;\n" }
      ],
      valid: []
    });
  });
});
