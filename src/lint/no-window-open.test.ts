/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * no-window-open.test.ts: The reference rows for the no-window-open rule, run through ESLint's RuleTester under the TypeScript parser, each row linted as the
 * tab-selection module, which opens the shared window's pages. The rows hold each form the rule refuses - the open of window, globalThis or self, called or
 * read, dotted or bracketed, an open destructured from one of them, and a bare open that no declaration binds, left unresolved or resolved to a global with no
 * definition in the source - and each form it leaves alone: an open the source imports or declares, another object's open, a neighboring property, and a string
 * of code.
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

const rule = rules["no-window-open"]!;

// The file the rows are linted as: the tab-selection module, which opens the shared window's pages.
const TAB_SELECTION = "/abs/path/to/src/browser/tabSelection.ts";

describe("prismcast/no-window-open", () => {

  test("fires on the open of window, globalThis or self, called or read, dotted or bracketed", () => {

    // The member is matched rather than a call of it, so a read held for later reports as a call does. The callback row is the shape the call takes inside a
    // page callback, where the window is the page's own.
    ruleTester.run("no-window-open", rule, {

      invalid: [
        { code: "declare const url: string; window.open(url, \"_blank\");", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "declare function evaluate(page: unknown, fn: (target: string) => boolean, args: string[]): Promise<boolean>; declare const page: unknown; " +
          "declare const url: string; evaluate(page, (target: string): boolean => window.open(target, \"_blank\") !== null, [url]);",
        errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "declare const url: string; globalThis.open(url);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "declare const url: string; self.open(url);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "declare const url: string; window[\"open\"](url);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "const opener = window.open;", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION }
      ],
      valid: []
    });
  });

  test("fires on an open destructured from a global object, in a declaration or an assignment", () => {

    // The assignment row declares its open, so the destructured property is the one report and the bare-open reading finds a binding.
    ruleTester.run("no-window-open", rule, {

      invalid: [
        { code: "const { open } = window;", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "let open: unknown; ({ open } = window);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION }
      ],
      valid: []
    });
  });

  test("fires on a bare open that no declaration binds, left unresolved or resolved to a configured global", () => {

    // A bare open stays unresolved with the DOM library as without it, which is how the project's own lint reads one, because the scope manager's library globals
    // carry no declared function. Configured as a global, open resolves to a global-scope variable with no definition in the source, the form a library global
    // takes, so the configured row reads the rule's other half.
    ruleTester.run("no-window-open", rule, {

      invalid: [
        { code: "declare const url: string; open(url);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION },
        { code: "declare const url: string; open(url);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION,
          languageOptions: { parserOptions: { lib: [ "es2024", "dom" ] } } },
        { code: "declare const url: string; open(url);", errors: [{ messageId: "windowOpen" }], filename: TAB_SELECTION,
          languageOptions: { globals: { open: "readonly" } } }
      ],
      valid: []
    });
  });

  test("does NOT fire on an open the source imports or declares, another object's open, a neighboring property, or a string of code", () => {

    // A string of code a page evaluates is never parsed as source, so the rule cannot read the call inside it, and the string row holds that limit.
    ruleTester.run("no-window-open", rule, {

      invalid: [],
      valid: [
        { code: "import { open } from \"node:fs/promises\"; declare const path: string; await open(path);", filename: TAB_SELECTION },
        { code: "function open(): void {} open();", filename: TAB_SELECTION },
        { code: "declare const handle: { open(): void }; handle.open();", filename: TAB_SELECTION },
        { code: "window.openWizard = (): void => {};", filename: TAB_SELECTION },
        { code: "const opener = window.opener;", filename: TAB_SELECTION },
        { code: "declare const key: string; declare const url: string; window[key](url);", filename: TAB_SELECTION },
        { code: "const script = \"window.open(url)\";", filename: TAB_SELECTION }
      ]
    });
  });
});
