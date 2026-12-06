/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * capture-entry-only.test.ts: The reference rows for the capture module's entry-only boundary rule, run through ESLint's RuleTester under the TypeScript
 * parser, each row linted as a named file so the rule's reading of its own scope and its resolution of a relative source against the file's directory are each
 * exercised, every shape in both polarities.
 */

import { describe, test } from "node:test";
import { RuleTester } from "eslint";
// @ts-expect-error - eslint.config.mjs has no .d.ts companion, so TS can't infer a type for the named export. RuleTester validates the rule shape at runtime.
import { rules as eslintRules } from "../../eslint.config.mjs";
import tseslint from "typescript-eslint";

const rules = eslintRules as Record<string, Parameters<RuleTester["run"]>[1]>;

// The options mirror the config-write-entry suite's: the TypeScript parser in module form, with ecmaVersion fixed at 2024.
const ruleTester = new RuleTester({

  languageOptions: {

    ecmaVersion: 2024,
    parser: tseslint.parser,
    sourceType: "module"
  }
});

const rule = rules["capture-entry-only"]!;

// The files the rows are linted as: a PrismCast module, an integration suite outside src/, and a file inside the capture module.
const BROWSER = "/abs/path/to/src/browser/window/tabCapture.ts";
const SUITE = "/abs/path/to/test/integration/streaming/capture.test.ts";
const RECORDING = "/abs/path/to/src/capture/recording.ts";

describe("prismcast/capture-entry-only", () => {

  test("does NOT fire on the entry, in every node kind the rule reads", () => {

    ruleTester.run("capture-entry-only", rule, {

      invalid: [],
      valid: [
        { code: "import { startTabCapture } from \"../../capture/index.ts\";", filename: BROWSER },
        { code: "import type { CaptureStream } from \"../../capture/index.ts\";", filename: BROWSER },
        { code: "export { launchWithCaptureExtension } from \"../../capture/index.ts\";", filename: BROWSER },
        { code: "export type { CaptureStream } from \"../../capture/index.ts\";", filename: BROWSER },
        { code: "export * from \"../../capture/index.ts\";", filename: BROWSER },
        { code: "const capture = await import(\"../../capture/index.ts\");", filename: BROWSER },
        { code: "type Capture = typeof import(\"../../capture/index.ts\");", filename: BROWSER },
        { code: "import { startTabCapture } from \"../../src/capture/index.ts\";", filename: SUITE.replace("/streaming", "") }
      ]
    });
  });

  test("does NOT fire on a source outside the module, a package, a computed source, or a file inside the module", () => {

    // A sibling directory whose name merely starts like the module's is another directory, and a file inside the module reaches its own files freely.
    ruleTester.run("capture-entry-only", rule, {

      invalid: [],
      valid: [
        { code: "import { LOG } from \"../../utils/index.ts\";", filename: BROWSER },
        { code: "import { x } from \"../../capturer/index.ts\";", filename: BROWSER },
        { code: "import { launch } from \"puppeteer-core\";", filename: BROWSER },
        { code: "declare const name: string; const loaded = await import(name);", filename: BROWSER },
        { code: "import { startCaptureServer } from \"./launch/server.ts\";", filename: RECORDING }
      ]
    });
  });

  test("fires on any path under the module but its entry, in every node kind the rule reads", () => {

    ruleTester.run("capture-entry-only", rule, {

      invalid: [
        { code: "import { startCaptureServer } from \"../../capture/launch/server.ts\";",
          errors: [{ data: { source: "../../capture/launch/server.ts" }, messageId: "internalImport" }], filename: BROWSER },
        { code: "import type { Hello } from \"../../capture/protocol.ts\";", errors: [{ messageId: "internalImport" }], filename: BROWSER },
        { code: "export { startTabCapture } from \"../../capture/recording.ts\";", errors: [{ messageId: "internalImport" }], filename: BROWSER },
        { code: "export * from \"../../capture/launch/launcher.ts\";", errors: [{ messageId: "internalImport" }], filename: BROWSER },
        { code: "const extension = await import(\"../../capture/launch/extension.ts\");", errors: [{ messageId: "internalImport" }], filename: BROWSER },
        { code: "type Hello = import(\"../../capture/protocol.ts\").Hello;", errors: [{ messageId: "internalImport" }], filename: BROWSER },
        { code: "import { x } from \"../../capture\";", errors: [{ messageId: "internalImport" }], filename: BROWSER },
        { code: "import { x } from \"../../../src/capture/recording.ts\";", errors: [{ messageId: "internalImport" }], filename: SUITE }
      ],
      valid: []
    });
  });
});
