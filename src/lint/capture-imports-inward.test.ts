/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * capture-imports-inward.test.ts: The reference rows for the capture module's inward boundary rule, run through ESLint's RuleTester under the TypeScript parser,
 * each row linted as a named file so the rule's reading of its own scope, its resolution of a relative source against the file's directory, the narrower
 * allowance of the extension's sources and the one path a test file may read beyond the module are each exercised, every shape in both polarities.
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

const rule = rules["capture-imports-inward"]!;

// The files the rows are linted as: a module file one directory down, the module's entry, an extension source, a file outside the module, and a test file one
// directory down.
const SERVER = "/abs/path/to/src/capture/launch/server.ts";
const ENTRY = "/abs/path/to/src/capture/index.ts";
const WORKER = "/abs/path/to/src/capture/extension/worker.ts";
const BROWSER = "/abs/path/to/src/browser/window/tabCapture.ts";
const SUITE = "/abs/path/to/src/capture/launch/launcher.test.ts";

describe("prismcast/capture-imports-inward", () => {

  test("does NOT fire on a relative source that resolves under src/capture/, in every node kind the rule reads", () => {

    ruleTester.run("capture-imports-inward", rule, {

      invalid: [],
      valid: [
        { code: "import { startCaptureServer } from \"./launcher.ts\";", filename: SERVER },
        { code: "import type { Hello } from \"../protocol.ts\";", filename: SERVER },
        { code: "export { startTabCapture } from \"./recording.ts\";", filename: ENTRY },
        { code: "export type { RecordingSettings } from \"./protocol.ts\";", filename: ENTRY },
        { code: "export * from \"./protocol.ts\";", filename: ENTRY },
        { code: "const loaded = await import(\"../recording.ts\");", filename: SERVER },
        { code: "type Settings = import(\"../protocol.ts\").RecordingSettings;", filename: SERVER },
        { code: "import { x } from \"../../capture/index.ts\";", filename: SERVER }
      ]
    });
  });

  test("does NOT fire on a Node builtin, with or without its node: prefix, or on an admitted package, its subpath exports included", () => {

    ruleTester.run("capture-imports-inward", rule, {

      invalid: [],
      valid: [
        { code: "import { once } from \"node:events\";", filename: SERVER },
        { code: "import fs from \"fs\";", filename: SERVER },
        { code: "import { readFile } from \"node:fs/promises\";", filename: SERVER },
        { code: "import { launch } from \"puppeteer-core\";", filename: SERVER },
        { code: "import type { WebSocket } from \"ws\";", filename: SERVER },
        { code: "import { waitWithSignal } from \"homebridge-plugin-utils\";", filename: SERVER },
        { code: "import { TestClock } from \"homebridge-plugin-utils/testing\";", filename: SERVER },
        { code: "const crypto = await import(\"node:crypto\");", filename: SERVER },
        { code: "type Server = typeof import(\"ws\").WebSocketServer;", filename: SERVER }
      ]
    });
  });

  test("does NOT fire on a file outside src/capture/, which the rule leaves to the rest of the configuration", () => {

    ruleTester.run("capture-imports-inward", rule, {

      invalid: [],
      valid: [
        { code: "import { LOG } from \"../../utils/index.ts\";", filename: BROWSER },
        { code: "import express from \"express\";", filename: BROWSER }
      ]
    });
  });

  test("fires on a relative source that leaves src/capture/, in every node kind the rule reads, type-only imports included", () => {

    // An import type in a type position and a type-only import are refused the same as a value import, because a standalone copy of the module breaks on either.
    ruleTester.run("capture-imports-inward", rule, {

      invalid: [
        { code: "import { LOG } from \"../../utils/index.ts\";", errors: [{ data: { source: "../../utils/index.ts" }, messageId: "outsideImport" }],
          filename: SERVER },
        { code: "import type { Nullable } from \"../../types/index.ts\";", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "export { CONFIG } from \"../config/settings/configuration.ts\";", errors: [{ messageId: "outsideImport" }], filename: ENTRY },
        { code: "export type { Config } from \"../types/index.ts\";", errors: [{ messageId: "outsideImport" }], filename: ENTRY },
        { code: "export * from \"../utils/index.ts\";", errors: [{ messageId: "outsideImport" }], filename: ENTRY },
        { code: "const loaded = await import(\"../../utils/index.ts\");", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "type Config = typeof import(\"../../config/settings/configuration.ts\").CONFIG;", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "import { x } from \"../../capturer/index.ts\";", errors: [{ messageId: "outsideImport" }], filename: SERVER }
      ],
      valid: []
    });
  });

  test("fires on a package outside the admitted set, matched on the package's root rather than on a prefix of its name", () => {

    ruleTester.run("capture-imports-inward", rule, {

      invalid: [
        { code: "import express from \"express\";", errors: [{ data: { source: "express" }, messageId: "outsideImport" }], filename: SERVER },
        { code: "import x from \"ws-extra\";", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "import puppeteer from \"puppeteer\";", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "import x from \"homebridge-plugin-utils-extra/testing\";", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "import type { Chrome } from \"@types/chrome\";", errors: [{ messageId: "outsideImport" }], filename: SERVER },
        { code: "import x from \"test\";", errors: [{ messageId: "outsideImport" }], filename: SERVER }
      ],
      valid: []
    });
  });

  test("fires on a dynamic import whose source is not a string literal, which the boundary cannot read", () => {

    ruleTester.run("capture-imports-inward", rule, {

      invalid: [
        { code: "declare const name: string; const loaded = await import(name);", errors: [{ messageId: "computedSource" }], filename: SERVER }
      ],
      valid: []
    });
  });

  test("does NOT fire on a capture test file importing the testing barrel, which an extraction of the module carries with its suites", () => {

    ruleTester.run("capture-imports-inward", rule, {

      invalid: [],
      valid: [
        { code: "import { makeTargetWait } from \"../../testing.helpers.ts\";", filename: SUITE },
        { code: "import type { FakePage } from \"../../testing.helpers.ts\";", filename: SUITE }
      ]
    });
  });

  test("fires on the testing barrel in a capture production file, and on any other path outside the module in a capture test file", () => {

    // The exemption is the barrel alone and for test files alone, so a production file that reads it is refused, and so is a test file that reads past it.
    ruleTester.run("capture-imports-inward", rule, {

      invalid: [
        { code: "import { makeTargetWait } from \"../../testing.helpers.ts\";", errors: [{ data: { source: "../../testing.helpers.ts" }, messageId: "outsideImport" }],
          filename: SERVER },
        { code: "import { makeTargetWait } from \"../../testing/browser.helpers.ts\";", errors: [{ messageId: "outsideImport" }], filename: SUITE },
        { code: "import { LOG } from \"../../utils/index.ts\";", errors: [{ messageId: "outsideImport" }], filename: SUITE }
      ],
      valid: []
    });
  });

  test("holds an extension source to relative paths under src/capture/, refusing packages and builtins", () => {

    // The extension runs in Chrome, where a package typechecks against its Node types and fails only when Chrome loads it, so the narrower allowance is the one
    // that stops it at lint.
    ruleTester.run("capture-imports-inward", rule, {

      invalid: [
        { code: "import type { WebSocket } from \"ws\";", errors: [{ data: { source: "ws" }, messageId: "extensionImport" }], filename: WORKER },
        { code: "import { once } from \"node:events\";", errors: [{ messageId: "extensionImport" }], filename: WORKER },
        { code: "import { x } from \"../../utils/index.ts\";", errors: [{ messageId: "extensionImport" }], filename: WORKER }
      ],
      valid: [
        { code: "import type { CaptureWorker } from \"../protocol.ts\";", filename: WORKER },
        { code: "import type { CaptureHost } from \"./host.ts\";", filename: WORKER }
      ]
    });
  });
});
