/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * webui-imports.test.ts: The reference rows for the page modules' import boundary rule, run through ESLint's RuleTester under the TypeScript parser, each row
 * linted as a named file so the rule's reading of the file's kind, its resolution of a relative source against the file's directory and each arm are exercised:
 * a page module, a shared file and any other file, every node kind the rule reads, type-only imports and a source that is not a string literal, every shape in
 * both polarities. Which files the rule reaches, the test-only files left out, is the configuration's, which the lint probes on real paths hold.
 */

import { describe, test } from "node:test";
import { RuleTester } from "eslint";
// @ts-expect-error - eslint.config.mjs has no .d.ts companion, so TS can't infer a type for the named export. RuleTester validates the rule shape at runtime.
import { rules as eslintRules } from "../../eslint.config.mjs";
import tseslint from "typescript-eslint";

const rules = eslintRules as Record<string, Parameters<RuleTester["run"]>[1]>;

// The options mirror the other boundary suites': the TypeScript parser in module form, with ecmaVersion fixed at 2024.
const ruleTester = new RuleTester({

  languageOptions: {

    ecmaVersion: 2024,
    parser: tseslint.parser,
    sourceType: "module"
  }
});

const rule = rules["webui-imports"]!;

// The files the rows are linted as: a page entry at the folder's top, a page module one folder down, a shared file beside its owner, a shared file under
// src/webui/, and a server file.
const ENTRY = "/abs/path/to/src/webui/debug.ts";
const PAGE = "/abs/path/to/src/webui/channels/table.ts";
const SHARED = "/abs/path/to/src/routes/endpoints/debug.shared.ts";
const PAGE_SHARED = "/abs/path/to/src/webui/kit.shared.ts";
const SERVER = "/abs/path/to/src/routes/endpoints/debug.ts";

describe("prismcast/webui-imports", () => {

  test("does NOT fire on a page module's relative source that resolves under src/webui/ or to a shared file, in every node kind the rule reads", () => {

    ruleTester.run("webui-imports", rule, {

      invalid: [],
      valid: [
        { code: "import { openMenu } from \"./kit/menus.ts\";", filename: ENTRY },
        { code: "import { openMenu } from \"../kit/menus.ts\";", filename: PAGE },
        { code: "import { ATTR_GROUP } from \"../routes/endpoints/debug.shared.ts\";", filename: ENTRY },
        { code: "import type { TablePatch } from \"../../routes/config/channels/table.shared.ts\";", filename: PAGE },
        { code: "export { openMenu } from \"../kit/menus.ts\";", filename: PAGE },
        { code: "export type { TablePatch } from \"../../routes/config/channels/table.shared.ts\";", filename: PAGE },
        { code: "export * from \"./kit/menus.ts\";", filename: ENTRY },
        { code: "const loaded = await import(\"./kit/menus.ts\");", filename: ENTRY },
        { code: "type Patch = import(\"../../routes/config/channels/table.shared.ts\").TablePatch;", filename: PAGE },
        { code: "import { openMenu } from \"../../webui/kit/menus.ts\";", filename: PAGE }
      ]
    });
  });

  test("fires on a page module's source that leaves src/webui/ for anything but a shared file, in every node kind the rule reads, type-only imports included", () => {

    // A type-only import is refused as a value import is, because it still pulls its file into the page's compile.
    ruleTester.run("webui-imports", rule, {

      invalid: [
        { code: "import { generateDebugBody } from \"../routes/endpoints/debug.ts\";",
          errors: [{ data: { source: "../routes/endpoints/debug.ts" }, messageId: "pageImport" }], filename: ENTRY },
        { code: "import type { Nullable } from \"../../types/index.ts\";", errors: [{ messageId: "pageImport" }], filename: PAGE },
        { code: "export { LOG } from \"../utils/index.ts\";", errors: [{ messageId: "pageImport" }], filename: ENTRY },
        { code: "export type { Config } from \"../../types/index.ts\";", errors: [{ messageId: "pageImport" }], filename: PAGE },
        { code: "export * from \"../utils/index.ts\";", errors: [{ messageId: "pageImport" }], filename: ENTRY },
        { code: "const loaded = await import(\"../../utils/index.ts\");", errors: [{ messageId: "pageImport" }], filename: PAGE },
        { code: "type Config = typeof import(\"../config/settings/configuration.ts\").CONFIG;", errors: [{ messageId: "pageImport" }], filename: ENTRY },
        { code: "import { openMenu } from \"../webuix/menus.ts\";", errors: [{ messageId: "pageImport" }], filename: ENTRY },
        { code: "import { ATTR_GROUP } from \"../routes/endpoints/debug.shared.js\";", errors: [{ messageId: "pageImport" }], filename: ENTRY }
      ],
      valid: []
    });
  });

  test("fires on a page module's Node builtin or package, which no relative path names", () => {

    ruleTester.run("webui-imports", rule, {

      invalid: [
        { code: "import { readFile } from \"node:fs/promises\";", errors: [{ data: { source: "node:fs/promises" }, messageId: "pageImport" }], filename: ENTRY },
        { code: "import express from \"express\";", errors: [{ messageId: "pageImport" }], filename: PAGE },
        { code: "import type { Page } from \"puppeteer-core\";", errors: [{ messageId: "pageImport" }], filename: PAGE }
      ],
      valid: []
    });
  });

  test("does NOT fire on a shared file's relative source that resolves to another shared file, in every node kind the rule reads", () => {

    ruleTester.run("webui-imports", rule, {

      invalid: [],
      valid: [
        { code: "import { escapeHtml } from \"../../utils/escape.shared.ts\";", filename: SHARED },
        { code: "import type { TabGroupName } from \"../root/tabGroups.shared.ts\";", filename: SHARED },
        { code: "export { escapeHtml } from \"../../utils/escape.shared.ts\";", filename: SHARED },
        { code: "export type { TabGroupName } from \"../root/tabGroups.shared.ts\";", filename: SHARED },
        { code: "export * from \"../root/tabGroups.shared.ts\";", filename: SHARED },
        { code: "const loaded = await import(\"../../utils/escape.shared.ts\");", filename: SHARED },
        { code: "type Name = import(\"../root/tabGroups.shared.ts\").TabGroupName;", filename: SHARED },
        { code: "import { ATTR_GROUP } from \"../routes/endpoints/debug.shared.ts\";", filename: PAGE_SHARED }
      ]
    });
  });

  test("fires on a shared file's source that names anything but a shared file, a page module and its owner among them, wherever the shared file sits", () => {

    // A shared file runs in Node and in the browser alike, so a shared file under src/webui/ is held to shared files as one beside its owner is.
    ruleTester.run("webui-imports", rule, {

      invalid: [
        { code: "import { generateDebugBody } from \"./debug.ts\";", errors: [{ data: { source: "./debug.ts" }, messageId: "sharedImport" }], filename: SHARED },
        { code: "import type { Nullable } from \"../../types/index.ts\";", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "import { openMenu } from \"../../webui/kit/menus.ts\";", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "export { LOG } from \"../../utils/index.ts\";", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "export type { Config } from \"../../types/index.ts\";", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "export * from \"./debug.ts\";", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "const loaded = await import(\"./debug.ts\");", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "type Config = typeof import(\"../../config/settings/configuration.ts\").CONFIG;", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "import { join } from \"node:path\";", errors: [{ messageId: "sharedImport" }], filename: SHARED },
        { code: "import { openMenu } from \"./kit/menus.ts\";", errors: [{ messageId: "sharedImport" }], filename: PAGE_SHARED }
      ],
      valid: []
    });
  });

  test("fires on a source that is not a string literal in a page module and in a shared file, which the boundary cannot read", () => {

    ruleTester.run("webui-imports", rule, {

      invalid: [
        { code: "declare const name: string; const loaded = await import(name);", errors: [{ messageId: "computedSource" }], filename: ENTRY },
        { code: "declare const name: string; const loaded = await import(\"./\" + name);", errors: [{ messageId: "computedSource" }], filename: PAGE },
        { code: "declare const name: string; const loaded = await import(name);", errors: [{ messageId: "computedSource" }], filename: SHARED }
      ],
      valid: []
    });
  });

  test("does NOT fire on another file's sources that resolve outside src/webui/, shared files and computed sources among them", () => {

    ruleTester.run("webui-imports", rule, {

      invalid: [],
      valid: [
        { code: "import { ATTR_GROUP } from \"./debug.shared.ts\";", filename: SERVER },
        { code: "import { LOG } from \"../../utils/index.ts\";", filename: SERVER },
        { code: "import express from \"express\";", filename: SERVER },
        { code: "import { openMenu } from \"../../webuix/menus.ts\";", filename: SERVER },
        { code: "declare const name: string; const loaded = await import(name);", filename: SERVER }
      ]
    });
  });

  test("fires on another file's source that resolves under src/webui/, in every node kind the rule reads, type-only imports and the bare folder included", () => {

    ruleTester.run("webui-imports", rule, {

      invalid: [
        { code: "import { openMenu } from \"../../webui/kit/menus.ts\";", errors: [{ data: { source: "../../webui/kit/menus.ts" }, messageId: "serverImport" }],
          filename: SERVER },
        { code: "import type { MenuOptions } from \"../../webui/kit/menus.ts\";", errors: [{ messageId: "serverImport" }], filename: SERVER },
        { code: "export { openMenu } from \"../../webui/kit/menus.ts\";", errors: [{ messageId: "serverImport" }], filename: SERVER },
        { code: "export type { MenuOptions } from \"../../webui/kit/menus.ts\";", errors: [{ messageId: "serverImport" }], filename: SERVER },
        { code: "export * from \"../../webui/debug.ts\";", errors: [{ messageId: "serverImport" }], filename: SERVER },
        { code: "const loaded = await import(\"../../webui/debug.ts\");", errors: [{ messageId: "serverImport" }], filename: SERVER },
        { code: "type Options = import(\"../../webui/kit/menus.ts\").MenuOptions;", errors: [{ messageId: "serverImport" }], filename: SERVER },
        { code: "import \"../../webui\";", errors: [{ messageId: "serverImport" }], filename: SERVER }
      ],
      valid: []
    });
  });
});
