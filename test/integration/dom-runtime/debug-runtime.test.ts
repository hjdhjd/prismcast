/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug-runtime.test.ts: DOM-runtime coverage for the /debug page's module (src/webui/debug.ts). Each row seeds the process's debug filter, loads the page the
 * server renders from it into a synthetic Window, runs the entry modules the page names through the harness's module loader, and drives the page through its
 * own controls: the load's one effect, the group toggles and their categories, the field written from the boxes and the boxes set from the field, Select All
 * and Deselect All, and the action bar's clicks with Apply's and Enter's posts. happy-dom's own form submit does nothing, so a row that posts replaces the
 * form's submit with a recorder first and reads what the hidden form held when it was called.
 */

import { CATEGORIES, EXCLUDED, GROUP, GROUP_CATEGORIES, STANDALONE } from "../../helpers/debug.helpers.ts";
import { LEAF_ID_PREFIX, SECTION_ID_PREFIX } from "../../../src/routes/endpoints/debug.shared.ts";
import { describe, test } from "node:test";
import { getCurrentPattern, initDebugFilter } from "../../../src/utils/index.ts";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { createDomTestContext } from "../../helpers/dom.helpers.ts";

// The debug filter the process held as the file loaded, which each row puts back once its page has loaded.
const ORIGINAL_FILTER = getCurrentPattern();

/**
 * Every checkbox's state and the field's value, as the page shows them.
 */
interface PageState {

  // Every category box by its category, in document order, with its checked and indeterminate states.
  readonly categories: Readonly<Record<string, readonly [ boolean, boolean ]>>;

  // The checked categories, in document order.
  readonly checked: readonly string[];

  // The field's value.
  readonly field: string;

  // Every group toggle by its prefix, with its checked and indeterminate states.
  readonly toggles: Readonly<Record<string, readonly [ boolean, boolean ]>>;
}

/**
 * Loads the debug page rendered from a seeded filter, putting back the filter the file started with once the page has loaded. No module runs until the row asks.
 * @param pattern - The filter the page renders.
 * @returns The page's context, which the caller binds with `await using`.
 */
async function openDebugPage(pattern: string): Promise<DisposableDomTestContext> {

  initDebugFilter(pattern);

  try {

    return await createDomTestContext({ path: "/debug" });
  } finally {

    initDebugFilter(ORIGINAL_FILTER);
  }
}

/**
 * Runs the page's entry modules, asserting the page names the debug module alone.
 * @param ctx - The page's context.
 */
async function runPage(ctx: DisposableDomTestContext): Promise<void> {

  assert.deepEqual(await ctx.runEntryModules(), ["webui/debug.ts"], "the page runs the debug module");
}

/**
 * Reads every checkbox's state and the field's value.
 * @param ctx - The page's context.
 * @returns The page's state.
 */
function readState(ctx: DisposableDomTestContext): PageState {

  const { boxes, field } = ctx.evaluateJson("({ boxes: Array.from(document.querySelectorAll('input[type=\"checkbox\"]'), (box) => [ box.id, box.checked, " +
    "box.indeterminate ]), field: document.getElementById('raw-pattern').value })") as { boxes: [ string, boolean, boolean ][]; field: string };
  const named = (prefix: string): [ string, readonly [ boolean, boolean ] ][] => boxes.filter(([id]) => id.startsWith(prefix))
    .map(([ id, checked, indeterminate ]) => [ id.slice(prefix.length), [ checked, indeterminate ] ]);
  const categories = named(LEAF_ID_PREFIX);

  return {

    categories: Object.fromEntries(categories),
    checked: categories.filter(([ , [checked] ]) => checked).map(([category]) => category),
    field,
    toggles: Object.fromEntries(named(SECTION_ID_PREFIX))
  };
}

/**
 * Reads the categories in the page's document order.
 * @param ctx - The page's context.
 * @returns The categories.
 */
function documentOrder(ctx: DisposableDomTestContext): string[] {

  return Object.keys(readState(ctx).categories);
}

/**
 * Sets a checkbox and fires the change a user's click fires, so the page's listener sees the change without happy-dom's own click handling in between.
 * @param ctx - The page's context.
 * @param id - The checkbox's id.
 * @param checked - The state the box changes to.
 */
function change(ctx: DisposableDomTestContext, id: string, checked: boolean): void {

  ctx.evaluate("(() => { const box = document.getElementById(" + JSON.stringify(id) + "); box.checked = " + String(checked) + "; " +
    "box.dispatchEvent(new Event('change', { bubbles: true })); })()");
}

/**
 * Types a value into the field: sets it and fires the input event typing fires.
 * @param ctx - The page's context.
 * @param value - The field's new value.
 */
function typeIn(ctx: DisposableDomTestContext, value: string): void {

  ctx.evaluate("(() => { const field = document.getElementById('raw-pattern'); field.value = " + JSON.stringify(value) + "; " +
    "field.dispatchEvent(new Event('input', { bubbles: true })); })()");
}

/**
 * Presses a key in the field: fires the keydown a key press fires there.
 * @param ctx - The page's context.
 * @param key - The key's name.
 * @returns Whether the page prevented the key's default.
 */
function keyDown(ctx: DisposableDomTestContext, key: string): boolean {

  return ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: " + JSON.stringify(key) + " }); " +
    "document.getElementById('raw-pattern').dispatchEvent(event); return event.defaultPrevented; })()") as boolean;
}

/**
 * Clicks an action button, or an element inside it.
 * @param ctx - The page's context.
 * @param selector - The element to click.
 */
function click(ctx: DisposableDomTestContext, selector: string): void {

  ctx.evaluate("document.querySelector(" + JSON.stringify(selector) + ").dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));");
}

/**
 * Replaces the hidden form's submit with a recorder of the value the form holds at each call, because happy-dom's own submit does nothing.
 * @param ctx - The page's context.
 * @returns Reads the value the form's pattern held at each call.
 */
function recordSubmits(ctx: DisposableDomTestContext): () => string[] {

  ctx.evaluate("window.harnessSubmits = []; document.getElementById('debug-form').submit = () => { " +
    "window.harnessSubmits.push(document.getElementById('debug-form-pattern').value); };");

  return (): string[] => ctx.evaluateJson("window.harnessSubmits") as string[];
}

describe("the debug page's module", () => {

  test("at load the one effect is each marked toggle turning indeterminate: the field keeps the server's text and no state is recomputed", async () => {

    assert.ok(EXCLUDED.length > 0, "precondition: the registry holds a group of more than one category");

    const pattern = "*,-" + EXCLUDED;

    await using ctx = await openDebugPage(pattern);

    const before = readState(ctx);
    const marked = ctx.evaluateJson("Array.from(document.querySelectorAll('[data-indeterminate]'), (box) => box.id)");

    await runPage(ctx);

    const after = readState(ctx);

    assert.deepEqual(marked, [SECTION_ID_PREFIX + GROUP], "precondition: the server marks the excluded category's group alone");
    assert.equal(after.field, pattern, "the field keeps the server's text");
    assert.deepEqual(after.categories, before.categories, "no category box changed");
    assert.deepEqual(after.toggles, { ...before.toggles, [GROUP]: [ false, true ] }, "the marked toggle alone turned indeterminate");
  });

  test("a group toggle sets its categories and clears its own indeterminate, a category sets its group's toggle, and a standalone changes only the field",
    async () => {

      assert.ok((GROUP_CATEGORIES.length > 1) && (STANDALONE.length > 0), "precondition: the registry holds a group of more than one and a standalone");

      await using ctx = await openDebugPage("");

      await runPage(ctx);

      change(ctx, LEAF_ID_PREFIX + EXCLUDED, true);
      assert.deepEqual(readState(ctx).toggles[GROUP], [ false, true ], "one of the group's categories leaves its toggle indeterminate");

      change(ctx, SECTION_ID_PREFIX + GROUP, true);

      const grouped = readState(ctx);

      assert.deepEqual(grouped.toggles[GROUP], [ true, false ], "the toggle is checked, its indeterminate state cleared");
      assert.deepEqual(grouped.checked, documentOrder(ctx).filter((category) => GROUP_CATEGORIES.includes(category)), "the toggle checked each of its categories");

      for(const category of GROUP_CATEGORIES) {

        change(ctx, LEAF_ID_PREFIX + category, false);
      }

      assert.deepEqual(readState(ctx).toggles[GROUP], [ false, false ], "unchecking every category unchecks the toggle");

      const beforeStandalone = readState(ctx);

      change(ctx, LEAF_ID_PREFIX + STANDALONE, true);

      const afterStandalone = readState(ctx);

      assert.deepEqual({ categories: afterStandalone.categories, toggles: afterStandalone.toggles },
        { categories: { ...beforeStandalone.categories, [STANDALONE]: [ true, false ] }, toggles: beforeStandalone.toggles },
        "the standalone's change moves no other box");
      assert.equal(afterStandalone.field, STANDALONE, "the standalone's change writes the field");
    });

  test("every checkbox change writes the field from the category boxes alone, in document order: * with all checked, empty with none, the list otherwise",
    async () => {

      await using ctx = await openDebugPage(GROUP);

      await runPage(ctx);

      const order = documentOrder(ctx);

      change(ctx, LEAF_ID_PREFIX + STANDALONE, true);
      assert.equal(readState(ctx).field, order.filter((category) => (category === STANDALONE) || GROUP_CATEGORIES.includes(category)).join(","),
        "the checked categories in document order, the checked group's toggle named nowhere");

      const checkedNow = readState(ctx).checked;

      for(const category of order.filter((category) => !checkedNow.includes(category))) {

        change(ctx, LEAF_ID_PREFIX + category, true);
      }

      assert.equal(readState(ctx).field, "*", "every category checked writes *");

      for(const category of order) {

        change(ctx, LEAF_ID_PREFIX + category, false);
      }

      assert.equal(readState(ctx).field, "", "no category checked writes an empty field");
    });

  test("typing never rewrites the field and sets the boxes from its trimmed parts, an exclusion winning wherever it stands, then each group's toggle",
    async () => {

      await using ctx = await openDebugPage("");

      await runPage(ctx);

      const order = documentOrder(ctx);
      const cases: readonly { readonly checked: readonly string[]; readonly toggle: readonly [ boolean, boolean ]; readonly typed: string }[] = [

        { checked: [ ...GROUP_CATEGORIES, STANDALONE ], toggle: [ true, false ], typed: " " + GROUP + " , , " + STANDALONE + " " },
        { checked: [], toggle: [ false, false ], typed: "" },
        { checked: CATEGORIES.filter((category) => category !== EXCLUDED), toggle: [ false, true ], typed: "-" + EXCLUDED + ",*" },
        { checked: CATEGORIES.filter((category) => category !== EXCLUDED), toggle: [ false, true ], typed: "*,-" + EXCLUDED },
        { checked: GROUP_CATEGORIES.filter((category) => category !== EXCLUDED), toggle: [ false, true ], typed: "-" + EXCLUDED + "," + GROUP },
        { checked: [], toggle: [ false, false ], typed: EXCLUDED + ",-" + EXCLUDED },
        { checked: CATEGORIES.filter((category) => !category.startsWith(GROUP + ":")), toggle: [ false, false ], typed: "*,-" + GROUP },
        { checked: [], toggle: [ false, false ], typed: GROUP.slice(0, -1) }
      ];

      for(const { checked, toggle, typed } of cases) {

        typeIn(ctx, typed);

        const state = readState(ctx);

        assert.deepEqual({ checked: state.checked, field: state.field, toggle: state.toggles[GROUP] },
          { checked: order.filter((category) => checked.includes(category)), field: typed, toggle }, "the page after typing " + JSON.stringify(typed));
      }
    });

  test("Select All and Deselect All set every checkbox, the group toggles included, clear every indeterminate, and write * or an empty field", async () => {

    await using ctx = await openDebugPage("*,-" + EXCLUDED);

    await runPage(ctx);

    const everyBox = (state: PageState): (readonly [ boolean, boolean ])[] => [ ...Object.values(state.categories), ...Object.values(state.toggles) ];

    click(ctx, "[data-debug-action=\"select-all\"]");

    const selected = readState(ctx);

    click(ctx, "[data-debug-action=\"deselect-all\"]");

    const deselected = readState(ctx);

    assert.deepEqual({ boxes: new Set(everyBox(selected).map(String)), field: selected.field }, { boxes: new Set(["true,false"]), field: "*" },
      "Select All checks every box and clears every indeterminate");
    assert.deepEqual({ boxes: new Set(everyBox(deselected).map(String)), field: deselected.field }, { boxes: new Set(["false,false"]), field: "" },
      "Deselect All unchecks every box");
  });

  test("a click on an element inside an action button resolves to the button", async () => {

    await using ctx = await openDebugPage("");

    await runPage(ctx);

    ctx.evaluate("document.querySelector('[data-debug-action=\"select-all\"]').insertAdjacentHTML('beforeend', '<span id=\"harness-label\"> boxes</span>');");
    click(ctx, "#harness-label");

    assert.equal(readState(ctx).field, "*", "the click inside Select All selected every box");
  });

  test("Apply copies the field's value untrimmed into the hidden form and calls the form's submit", async () => {

    await using ctx = await openDebugPage("");

    await runPage(ctx);

    const submits = recordSubmits(ctx);
    const typed = "  " + STANDALONE + " , " + GROUP + "  ";

    typeIn(ctx, typed);
    click(ctx, "[data-debug-action=\"apply\"]");

    assert.deepEqual(submits(), [typed], "the form was submitted once, holding the field's value as typed");
  });

  test("Enter in the field, its default prevented, copies the field's value untrimmed into the hidden form and calls the form's submit, and another key does neither",
    async () => {

      await using ctx = await openDebugPage("");

      await runPage(ctx);

      const submits = recordSubmits(ctx);
      const typed = " " + STANDALONE + " ";

      typeIn(ctx, typed);

      const other = { prevented: keyDown(ctx, "a"), submits: submits() };
      const prevented = keyDown(ctx, "Enter");

      assert.deepEqual(other, { prevented: false, submits: [] }, "another key's default stands and the form is not submitted");
      assert.deepEqual({ prevented, submits: submits() }, { prevented: true, submits: [typed] }, "Enter's default is prevented and the form submitted once");
    });
});
