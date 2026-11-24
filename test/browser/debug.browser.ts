/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.browser.ts: The /debug page in the installed Google Chrome: a clean load, a seeded filter shown in the field as the server rendered it with its partly
 * enabled group indeterminate, Select All, a typed pattern checking its categories, and Apply's post with the reloaded page showing the saved filter. Each row
 * seeds the process's debug filter for itself and puts back the filter the file started with afterwards, as the route's unit suite does, and each asserts the
 * page as it stands, so the same rows judge the page whatever form its script takes.
 */
import { DEBUG_CATEGORIES, getCurrentPattern, initDebugFilter } from "../../src/utils/index.ts";
import { assertCleanLoad, openRow, useChrome } from "./browser.helpers.ts";
import { describe, test } from "node:test";
import type { BrowserRow } from "./browser.helpers.ts";
import assert from "node:assert/strict";

const chrome = useChrome();

// The debug filter the process held as the file loaded, which each row puts back once it has run.
const ORIGINAL_FILTER = getCurrentPattern();

// The registry's categories, and a namespaced group of more than one with the first of its categories and a standalone category, read from the registry so the
// rows follow it.
const CATEGORIES = DEBUG_CATEGORIES.map(({ category }) => category);
const [ GROUP = "", GROUP_CATEGORIES = [] ] = Array.from(Map.groupBy(CATEGORIES.filter((category) => category.includes(":")),
  (category) => category.slice(0, category.indexOf(":")))).find(([ , members ]) => members.length > 1) ?? [];
const [EXCLUDED = ""] = GROUP_CATEGORIES;
const STANDALONE = CATEGORIES.find((category) => !category.includes(":")) ?? "";

/**
 * Seeds the process's debug filter for one row, which the page renders from, and puts back the filter the file started with once the binding is disposed.
 * @param pattern - The filter the row's page renders.
 * @returns The seed, bound with `using` after the row's own binding so it is undone first.
 */
function seedFilter(pattern: string): Disposable {

  initDebugFilter(pattern);

  return {

    [Symbol.dispose]: (): void => {

      initDebugFilter(ORIGINAL_FILTER);
    }
  };
}

/**
 * Reads the debug page's field and the categories whose boxes are checked, in the page's order.
 * @param row - The row.
 * @returns The field's value and the checked categories.
 */
async function readPage(row: BrowserRow): Promise<{ checked: string[]; field: string | null }> {

  return row.page.evaluate(() => {

    const field = document.getElementById("raw-pattern");

    return {

      checked: Array.from(document.querySelectorAll("input[data-category]")).filter((box) => (box instanceof HTMLInputElement) && box.checked)
        .map((box) => box.getAttribute("data-category") ?? ""),
      field: (field instanceof HTMLInputElement) ? field.value : null
    };
  });
}

describe("the debug page in Chrome", () => {

  test("the page loads with no console error, no page error and no failed request of its own origin, in Chrome 157 or later", async () => {

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    await row.load("/debug");
    await assertCleanLoad(chrome(), row);
  });

  test("a pattern holding * and an exclusion shows unchanged in the field at load, with the excluded category's group toggle indeterminate", async () => {

    assert.ok(EXCLUDED.length > 0, "precondition: the registry holds a group of more than one category");

    const pattern = "*,-" + EXCLUDED;

    await using row = await openRow(chrome());
    using _seeded = seedFilter(pattern);

    await row.load("/debug");

    const toggle = await row.page.evaluate((id) => {

      const box = document.getElementById(id);

      return (box instanceof HTMLInputElement) ? { checked: box.checked, indeterminate: box.indeterminate } : null;
    }, "group-" + GROUP);
    const { checked, field } = await readPage(row);

    assert.equal(field, pattern, "the field shows the pattern as the server rendered it");
    assert.deepEqual(toggle, { checked: false, indeterminate: true }, "the group of the excluded category shows partly enabled");
    assert.deepEqual(checked.toSorted(), CATEGORIES.filter((category) => category !== EXCLUDED).toSorted(), "every category but the excluded one is checked");
  });

  test("Select All writes * into the field", async () => {

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    await row.load("/debug");
    await row.page.click("[data-debug-action=\"select-all\"]");

    assert.equal((await readPage(row)).field, "*", "the field reads *");
  });

  test("a typed pattern checks its categories", async () => {

    assert.ok((GROUP.length > 0) && (STANDALONE.length > 0), "precondition: the registry holds a group and a standalone category");

    const pattern = GROUP + "," + STANDALONE;

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    await row.load("/debug");
    await row.page.type("#raw-pattern", pattern);

    const expected = CATEGORIES.filter((category) => (category === STANDALONE) || category.startsWith(GROUP + ":")).toSorted();
    const { checked, field } = await readPage(row);

    assert.deepEqual({ checked: checked.toSorted(), field }, { checked: expected, field: pattern }, "the group's categories and the standalone are checked, and the " +
      "field is as typed");
  });

  test("Apply posts the field and the reloaded page shows the saved filter", async () => {

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    await row.load("/debug");
    await row.page.type("#raw-pattern", STANDALONE);

    const posted = row.page.waitForRequest((request) => (request.method() === "POST") && (request.url() === row.urlFor("/debug")));
    const reloaded = row.page.waitForNavigation({ waitUntil: "load" });

    await row.page.click("[data-debug-action=\"apply\"]");
    await posted;
    await reloaded;

    const status = await row.page.$eval(".debug-status", (banner) => banner.textContent);

    assert.equal(new URL(row.page.url()).pathname, "/debug", "the post leads back to the page");
    assert.ok(status.includes(STANDALONE), "the page's current filter names the saved pattern: " + status);
    assert.equal((await readPage(row)).field, STANDALONE, "the field shows the saved pattern");
  });
});
