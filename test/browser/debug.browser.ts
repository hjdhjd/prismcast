/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.browser.ts: The /debug page in the installed Google Chrome: a clean load, a seeded filter shown in the field as the server rendered it with its partly
 * enabled group indeterminate, Select All, a typed pattern checking its categories, and Apply's post with the reloaded page showing the saved filter. Each row
 * seeds the process's debug filter for itself and puts back the filter the file started with afterwards, as the route's unit suite does, and each asserts the
 * page as it stands, so the same rows judge the page whatever form its script takes.
 */

import { CATEGORIES, EXCLUDED, GROUP, STANDALONE } from "../helpers/debug.helpers.ts";
import { assertCleanLoad, openRow, useChrome } from "./browser.helpers.ts";
import { describe, test } from "node:test";
import { getCurrentPattern, initDebugFilter } from "../../src/utils/index.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { MINIMUM_CHROME_VERSION } from "../../src/routes/root/minimumBrowsers.ts";
import assert from "node:assert/strict";

const chrome = useChrome();

// The debug filter the process held as the file loaded, which each row puts back once it has run.
const ORIGINAL_FILTER = getCurrentPattern();

// The cache policy and the type every page module answers with.
const IMMUTABLE = "public, max-age=31536000, immutable";
const MODULE_TYPE = "text/javascript; charset=utf-8";

/**
 * What a page received for one of its modules: the module's path under the static route's token, its status and headers, and whether the browser took it from
 * its cache rather than the server.
 */
interface ModuleAnswer {

  readonly cache: string;
  readonly fromCache: boolean;
  readonly path: string;
  readonly status: number;
  readonly type: string;
}

/**
 * Records what a row's page receives for each module the static route serves it, from the call until the row ends.
 * @param row - The row.
 * @returns The answers, in the order they arrive, which the caller may empty between loads.
 */
function recordModules(row: BrowserRow): ModuleAnswer[] {

  const answers: ModuleAnswer[] = [];

  row.page.on("response", (response) => {

    const address = new URL(response.url());

    if((address.origin !== row.origin) || !address.pathname.startsWith("/static/")) {

      return;
    }

    answers.push({ cache: response.headers()["cache-control"] ?? "", fromCache: response.fromCache(), path: address.pathname.replace(/^\/static\/[^/]+\//, ""),
      status: response.status(), type: response.headers()["content-type"] ?? "" });
  });

  return answers;
}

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

  test("the page loads with no console error, no page error and no failed request of its own origin, in Chrome " + String(MINIMUM_CHROME_VERSION) + " or later",
    async () => {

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

  test("each module the page loads answers with the immutable policy and the module type", async () => {

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    const answers = recordModules(row);

    await row.load("/debug");

    const entry = await row.page.$eval("script[type=module][src]", (tag) => (tag.getAttribute("src") ?? "").replace(/^\/static\/[^/]+\//, ""));

    assert.ok(answers.some(({ path }) => path === entry), "the entry the page names is among the modules it loaded: " + JSON.stringify(answers));
    assert.deepEqual(answers.filter(({ cache, status, type }) => (cache !== IMMUTABLE) || (status !== 200) || (type !== MODULE_TYPE)), [],
      "every module answers 200 with the immutable policy and the module type");
  });

  test("a reload takes every module from the cache while the page itself revalidates", async () => {

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    const answers = recordModules(row);

    await row.load("/debug");

    const firstLoad = answers.splice(0);
    const page = row.page.waitForResponse((response) => response.url() === row.urlFor("/debug"));

    await row.load("/debug");

    const reloaded = await page;
    const byPath = (list: ModuleAnswer[]): { fromCache: boolean; path: string }[] => list.map(({ fromCache, path }) => ({ fromCache, path }))
      .toSorted((left, right) => left.path.localeCompare(right.path));

    assert.ok((firstLoad.length > 0) && firstLoad.every(({ fromCache }) => !fromCache), "precondition: the first load fetched its modules from the server");
    assert.deepEqual(byPath(answers), byPath(firstLoad).map(({ path }) => ({ fromCache: true, path })), "the reload took each module from the cache");
    assert.deepEqual({ cache: reloaded.headers()["cache-control"], fromCache: reloaded.fromCache() }, { cache: "no-cache", fromCache: false },
      "the page itself went to the server");
  });

  test("a module asked under another token answers 404", async () => {

    await using row = await openRow(chrome());
    using _seeded = seedFilter("");

    await row.load("/debug");

    const address = await row.page.$eval("script[type=module][src]", (tag) => tag.getAttribute("src") ?? "");
    const other = address.replace(/^\/static\/(.)/, (_match, digit: string) => "/static/" + ((digit === "0") ? "1" : "0"));
    const statuses = await row.page.evaluate(async (urls) => Promise.all(urls.map(async (url) => (await fetch(url)).status)), [ address, other ]);

    assert.notEqual(other, address, "precondition: the other address names another token");
    assert.deepEqual(statuses, [ 200, 404 ], "the module answers under the page's token alone");
  });
});
