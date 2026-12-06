/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * path-conventions.test.ts: The reference rows for the stock bans that each hold a path convention: an index.ts under src/ holds re-exports alone, no test
 * helper lives under src/types/, and a file outside src/testing/ reaches the testing helpers through the barrel. Each ban is an entry eslint.config.mjs
 * exports and deploys, so the rows read the deployed entries. What an entry reports is read through ESLint's Linter under the TypeScript parser, with the
 * entry set alone. Which files carry it is read through ESLint's calculateConfigForFile over real and made-up paths, the process entry and a checkout under a
 * directory named src among them, each file's whole setting for the rule compared, so a file that loses an entry it carries beside the ban fails as surely as
 * one that loses the ban.
 */

import { ESLint, Linter } from "eslint";
import { describe, test } from "node:test";
// @ts-expect-error - eslint.config.mjs has no .d.ts companion, so TS can't infer a type for its named exports. Each is given its shape below.
import { helpersInTypes, indexStatements, testingSubmoduleImports } from "../../eslint.config.mjs";
import assert from "node:assert/strict";
import { isDeepStrictEqual } from "node:util";
import path from "node:path";
import tseslint from "typescript-eslint";

// A no-restricted-syntax entry, the shape the index and helper bans take.
interface SyntaxEntry {

  readonly message: string;
  readonly selector: string;
}

// A no-restricted-imports pattern, the shape the barrel ban takes.
interface ImportPattern {

  readonly caseSensitive: boolean;
  readonly message: string;
  readonly regex: string;
}

// A checkout of the repository: the ESLint that reads eslint.config.mjs for it and the directory it stands in.
interface Checkout {

  readonly eslint: ESLint;
  readonly root: string;
}

const indexBan = indexStatements as SyntaxEntry[];
const helpersBan = helpersInTypes as SyntaxEntry[];
const barrelBan = testingSubmoduleImports as ImportPattern[];

// The repository root, which ESLint reads eslint.config.mjs from, and the Linter the report rows run through, its paths read from that root.
const ROOT = path.resolve(import.meta.dirname, "../..");
const linter = new Linter({ configType: "flat", cwd: ROOT });

// The repository where it stands, and the same configuration read as though the repository were checked out under a directory named src, where a reading of
// a file's place from the first src segment of its absolute path would take the process entry for an index.
const REPOSITORY: Checkout = { eslint: new ESLint({ cwd: ROOT }), root: ROOT };
const SRC_CHECKOUT: Checkout = { eslint: new ESLint({ cwd: "/home/user/src/prismcast", overrideConfigFile: path.join(ROOT, "eslint.config.mjs") }),
  root: "/home/user/src/prismcast" };

// Lints one source through the Linter under the TypeScript parser, in module form with ecmaVersion fixed at 2024 as the other lint suites read their rows, with
// one rule set to the given options at error, and answers the line of each report. Each report must carry one of the ban's messages, so a parse failure or a
// report of anything else fails the row.
const reportedLines = (code: string, rule: string, options: readonly unknown[], ban: readonly { message: string }[]): number[] => linter.verify(code, [{

  files: ["**/*.ts"],
  languageOptions: { ecmaVersion: 2024, parser: tseslint.parser, sourceType: "module" },
  rules: { [rule]: [ "error", ...options ] }
}], path.join(ROOT, "row.ts")).map(({ line, message }) => {

  assert.ok(ban.some((entry) => message.endsWith(entry.message)), "each report carries the ban's message: " + message);

  return line;
});

// The setting one file's resolved configuration gives one rule, its severity as 0 to 2 followed by its options, or undefined when no block sets the rule.
const settingOf = async (rule: string, file: string, checkout = REPOSITORY): Promise<unknown[] | undefined> => {

  const config = await checkout.eslint.calculateConfigForFile(path.join(checkout.root, file)) as { rules: Record<string, unknown[] | undefined> };

  return config.rules[rule];
};

// The settings of several files for one rule, in the order the files are named.
const settingsOf = async (rule: string, files: readonly string[], checkout = REPOSITORY): Promise<(unknown[] | undefined)[]> => {

  return Promise.all(files.map(async (file) => settingOf(rule, file, checkout)));
};

// Whether a setting holds every entry of a ban among its options.
const carries = (setting: readonly unknown[] | undefined, ban: readonly unknown[]): boolean => {

  return ban.every((entry) => (setting ?? []).some((option) => isDeepStrictEqual(option, entry)));
};

describe("indexStatements", () => {

  const indexLines = (code: string): number[] => reportedLines(code, "no-restricted-syntax", indexBan, indexBan);

  test("does NOT report a re-export in an index file, in every form a re-export takes", () => {

    for(const code of [ "export { formatError } from \"./errors/errors.ts\";", "export { formatError as describeError } from \"./errors/errors.ts\";",
      "export { default } from \"./format.ts\";", "export type { Nullable } from \"../types/index.ts\";",
      "export { type Nullable, formatError } from \"./errors/errors.ts\";", "export * from \"./format.ts\";", "export * as format from \"./format.ts\";",
      "export * from \"./format.ts\";\nexport type { Nullable } from \"../types/index.ts\";", "// An index with no exports yet holds nothing the ban reads." ]) {

      assert.deepEqual(indexLines(code), [], code);
    }
  });

  test("reports each other kind of top-level statement in an index file", () => {

    for(const code of [ "import { formatError } from \"./errors/errors.ts\";", "import type { Nullable } from \"../types/index.ts\";", "import \"./errors/errors.ts\";",
      "import errors = require(\"./errors/errors.ts\");", "export { name };", "export const name = 1;", "export function name(): void {}", "export default 1;",
      "export type Name = string;", "export interface Name { value: string }", "export = name;", "const name = 1;", "function name(): void {}", "class Name {}",
      "type Name = string;", "interface Name { value: string }", "enum Name { A }", "declare const name: () => void;", "name();", "if(name) { name(); }" ]) {

      assert.deepEqual(indexLines(code), [1], code);
    }
  });

  test("reports once each statement that is not a re-export, beside the re-exports an index holds", () => {

    const code = "export * from \"./table.ts\";\nimport { setup } from \"./setup.ts\";\nexport { setup };\nexport type { Patch } from \"./table.shared.ts\";";

    assert.deepEqual(indexLines(code), [ 2, 3 ]);
  });

  test("is carried at error by every index.ts under src/ but the process entry, beside every entry a server module carries", async () => {

    // A module carries the server code's entries at the preset's warning, and an index carries the same entries at error with the index ban after them. The
    // made-up paths are an index in a new folder, one the browser runs, whose browser entries the index ban covers, and one under the testing helpers.
    const files = [ "src/utils/index.ts", "src/routes/config/channels/index.ts", "src/types/index.ts", "src/made/up/index.ts", "src/webui/made/index.ts",
      "src/testing/made/index.ts" ];
    const [ module, ...indexes ] = await settingsOf("no-restricted-syntax", [ "src/utils/format.ts", ...files ]);

    for(const [ position, setting ] of indexes.entries()) {

      assert.deepEqual(setting, [ 2, ...(module ?? []).slice(1), ...indexBan ], files[position]);
    }
  });

  test("is not carried by the process entry, by a module of another name or by an index.ts outside src/", async () => {

    // The entry runs the process, so it carries what a server module carries and nothing more.
    const [ entry, module, outside ] = await settingsOf("no-restricted-syntax", [ "src/index.ts", "src/utils/format.ts", "test/helpers/index.ts" ]);

    assert.deepEqual(entry, module, "the process entry carries what a server module carries");
    assert.ok(!carries(module, indexBan), "a module of another name");
    assert.ok(!carries(outside, indexBan), "an index.ts outside src/");
  });

  test("reads a file's place from the checkout's own directory, so under a directory named src the entry stays exempt and an index is held", async () => {

    const [ entry, module, index ] = await settingsOf("no-restricted-syntax", [ "src/index.ts", "src/utils/format.ts", "src/utils/index.ts" ], SRC_CHECKOUT);

    assert.deepEqual(entry, module, "the process entry");
    assert.deepEqual(index, [ 2, ...(module ?? []).slice(1), ...indexBan ], "an index.ts");
  });
});

describe("helpersInTypes", () => {

  test("reports a file it is set for once, as the whole file", () => {

    assert.deepEqual(reportedLines("export const x = 1;", "no-restricted-syntax", helpersBan, helpersBan), [1]);
  });

  test("is carried at error by a test helper and its test under src/types/, beside the preset's entries a helper elsewhere carries", async () => {

    const files = [ "src/types/channels.helpers.ts", "src/types/channels.helpers.test.ts", "src/types/nested/channels.helpers.ts" ];
    const [ elsewhere, ...helpers ] = await settingsOf("no-restricted-syntax", [ "src/streaming/registry.helpers.ts", ...files ]);

    for(const [ position, setting ] of helpers.entries()) {

      assert.deepEqual(setting, [ 2, ...(elsewhere ?? []).slice(1), ...helpersBan ], files[position]);
    }
  });

  test("is not carried by a helper outside src/types/ or by a file of another kind under it", async () => {

    // A regular type-definition file, the types index and a suite under src/types/ are no helpers, so the ban reads the helpers naming convention alone.
    const files = [ "src/streaming/registry.helpers.ts", "src/config/channels/userChannels.helpers.ts", "src/routes/http/express.helpers.ts", "src/types/channels.ts",
      "src/types/index.ts", "src/types/selection.test.ts" ];

    for(const [ position, setting ] of (await settingsOf("no-restricted-syntax", files)).entries()) {

      assert.ok(!carries(setting, helpersBan), files[position]);
    }
  });
});

describe("testingSubmoduleImports", () => {

  const barrelLines = (code: string): number[] => reportedLines(code, "no-restricted-imports", [{ patterns: barrelBan }], barrelBan);

  test("reports a direct import of a src/testing/ submodule", () => {

    for(const code of [ "import { silentLog } from '../testing/loggers.helpers.ts';", "import { assertSameShape } from '../testing/parity.helpers.ts';",
      "import { assertSameShape } from '../../testing/parity.helpers.ts';", "import { silentLog } from '../testing/loggers.helpers.test.ts';" ]) {

      assert.deepEqual(barrelLines(code), [1], code);
    }
  });

  test("does NOT report the barrel import", () => {

    // The barrel itself is the canonical entry, so an import path ending in testing.helpers.ts, with no slash after "testing", passes.
    for(const code of [ "import { silentLog } from '../testing.helpers.ts';", "import { silentLog } from '../../testing.helpers.ts';",
      "import { firstOf } from './testing.helpers.ts';" ]) {

      assert.deepEqual(barrelLines(code), [], code);
    }
  });

  test("does NOT report an import that does not touch the testing subtree, a helper module beside its production module among them", () => {

    for(const code of [ "import { foo } from './bar.ts';", "import { something } from '../config/settings/userConfig.ts';", "import { Page } from 'puppeteer-core';",
      "import path from 'node:path';", "import { foo } from '../streaming/registry.helpers.ts';" ]) {

      assert.deepEqual(barrelLines(code), [], code);
    }
  });

  test("does NOT report a similarly named path that is not a testing submodule", () => {

    // A path containing "testing" elsewhere must not match: the ban reads the testing/<name>.helpers(.test).ts suffix alone.
    for(const code of [ "import { foo } from '../some-testing-package/foo.ts';", "import { foo } from '../testing/foo.ts';",
      "import { foo } from '../testing/loggers.ts';" ]) {

      assert.deepEqual(barrelLines(code), [], code);
    }
  });

  test("is carried at error by every TypeScript file under src/ and test/ but the testing helpers' own implementation", async () => {

    const files = [ "src/app.ts", "src/streaming/registry.test.ts", "src/webui/kit/dom.ts", "test/integration/routes/error-envelope.test.ts",
      "test/browser/made.browser.ts" ];

    for(const [ position, setting ] of (await settingsOf("no-restricted-imports", files)).entries()) {

      assert.deepEqual(setting, [ 2, { patterns: barrelBan } ], files[position]);
    }
  });

  test("is not carried by the testing helpers' own implementation, which imports its own submodules", async () => {

    const files = [ "src/testing/loggers.helpers.ts", "src/testing.helpers.ts" ];

    for(const [ position, setting ] of (await settingsOf("no-restricted-imports", files)).entries()) {

      assert.equal(setting, undefined, files[position]);
    }
  });
});
