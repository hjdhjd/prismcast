/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * full-catalog-smoke.test.ts: The one page test that runs the page's scripts over the whole builtin channel catalog. Every other page test renders the page-test
 * catalog, a few builtin channels with their service variants (test/helpers/catalog.helpers.ts), which keeps each page's parse cheap and leaves the scripts' walks
 * over every row - their initialization, the column sorts, the tag column filter and the logo pass - unexercised against the row markup only the
 * whole catalog renders. This file never calls usePageTestCatalog(), so it imports PrismCast statically, every module it loads reads the whole catalog, and the
 * row check createDomTestContext runs passes its page.
 *
 * One page at / on a fresh data directory serves every row, opened through its real entry as a first visit finds it, so the setup wizard opens over every service
 * the whole catalog offers as the page starts. The file pays for one parse of the whole catalog, and each row drives the page the row before it left. A recorder
 * of the Window's error and unhandledrejection events and of console.error calls is in place before the entry runs, and every row reads it empty, together with a
 * display row for every channel the server's listing holds, after the page settles.
 */
import { after, before, describe, test } from "node:test";
import { ACTIONS } from "../../../src/routes/clientActions.shared.ts";
import type { DisposableLandingPage } from "../../helpers/dom.helpers.ts";
import type { Element } from "happy-dom";
import { PAGE_TEST_CHANNEL_KEYS } from "../../helpers/catalog.helpers.ts";
import { SERVICE_BOX_SELECTOR } from "./config-runtime/config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { getChannelListing } from "../../../src/config/userChannels.ts";
import { openLandingPage } from "../../helpers/dom.helpers.ts";

// The recorder of everything the page reports as a failure, installed before any script runs.
const FAILURE_RECORDER = [

  "window.harnessFailures = [];",
  "window.addEventListener('error', (event) => { window.harnessFailures.push('error: ' + String(event.error ?? event.message)); });",
  "window.addEventListener('unhandledrejection', (event) => { window.harnessFailures.push('unhandledrejection: ' + String(event.reason)); });",
  "console.error = (...args) => { window.harnessFailures.push('console.error: ' + args.map(String).join(' ')); };"
].join("\n");

// The logo URL the logo pass renders for every row: a path on the page's own origin, so a logo the synthetic DOM loads sends no request off it.
const LOGO_URL = "/full-catalog-smoke-logo.png";

// The selector of a channel's display row.
const DISPLAY_ROWS = "tr[id^=\"display-row-\"]";

describe("the page's scripts over the whole builtin channel catalog", () => {

  let page: DisposableLandingPage | undefined;

  before(async () => {

    page = await openLandingPage({ beforeScripts: (ctx) => { ctx.evaluate(FAILURE_RECORDER); }, unseenWizard: true });
  });

  after(async () => {

    await page?.[Symbol.asyncDispose]();
  });

  /**
   * Answers the file's one page.
   * @returns The page every row drives.
   */
  function onePage(): DisposableLandingPage {

    assert.ok(page, "the file's page is created before its rows run");

    return page;
  }

  /**
   * Lets the page settle, then reads it whole: no failure recorded, and a display row for every channel the server's listing holds.
   * @param step - What the row just did, for the assertion messages.
   */
  async function settleWhole(step: string): Promise<void> {

    const ctx = onePage();

    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessFailures"), [], "the page reports no failure after " + step);
    assert.equal(ctx.document.querySelectorAll(DISPLAY_ROWS).length, getChannelListing().length, "every channel in the listing keeps its display row after " + step);
  }

  /**
   * Turns a checkbox off through its change and settles, then on again through its change and settles, as a user's clicks would.
   * @param selector - The checkbox's selector, the first match taken.
   * @param step - What the checkbox is, for the assertion messages.
   */
  async function toggleOffAndOn(selector: string, step: string): Promise<void> {

    const ctx = onePage();

    assert.ok(ctx.document.querySelector(selector), "the page renders " + step);

    for(const checked of [ false, true ]) {

      ctx.evaluate("(() => { const box = document.querySelector(" + JSON.stringify(selector) + "); box.checked = " + String(checked) + ";" +
        " box.dispatchEvent(new Event('change', { bubbles: true })); })();");

      // eslint-disable-next-line no-await-in-loop -- each change settles before the next one, as a user's clicks would.
      await settleWhole(step + (checked ? " checked again" : " unchecked"));
    }
  }

  test("the page's own start-up runs every script once, in the page's order, and initializes over every row", async () => {

    /* The file opened the page through its real entry, which runs each start-up once in the page's order, and each action id's handler is registered by the
     * start-up of the feature that owns it, so an id with no handler in the registry is a start-up that did not run.
     */
    const ctx = onePage();
    const unhandled = ctx.evaluateJson("(" + JSON.stringify(Object.values(ACTIONS)) + ").filter((id) => window.harnessExports.registeredHandler(id) === null)");

    assert.deepEqual(unhandled, [], "every action id has its handler once the page's start-ups have run");

    assert.ok(getChannelListing().length > PAGE_TEST_CHANNEL_KEYS.length, "the page renders the whole catalog rather than the page-test catalog");

    await settleWhole("the scripts ran");
  });

  test("every sortable column sorts both ways over every row", async () => {

    // Each header is clicked twice through its own action, as a user clicks it, so each column's sort runs in both directions.
    const ctx = onePage();
    const fields = Array.from(ctx.document.querySelectorAll(".channel-table th.sortable")).map((header) => header.getAttribute("data-field") ?? "");

    assert.ok(fields.length > 0, "the channel table renders sortable headers");

    for(const field of fields) {

      const directions = new Set<string>();

      for(const pass of [ "first", "second" ]) {

        ctx.evaluate("document.querySelector('.channel-table th.sortable[data-field=\"" + field + "\"]').click();");

        // eslint-disable-next-line no-await-in-loop -- each sort settles before the next click, as a user's clicks would.
        await settleWhole("the " + pass + " sort by " + field);

        directions.add(ctx.document.querySelector(".channel-table")?.getAttribute("data-sort-dir") ?? "");
      }

      assert.deepEqual(Array.from(directions).toSorted(), [ "asc", "desc" ], "the clicks on " + field + " sort it in both directions");
    }
  });

  test("Save My Order and then one service on and off again answer over every row", async () => {

    // The page is served with no list, so its first save is the press, and from there a box saves at once. The file's process ends with the page, so the list stays.
    const ctx = onePage();

    ctx.evaluate("document.querySelector('.services-save').click();");
    await settleWhole("the first save of the list");

    for(const checked of [ true, false ]) {

      ctx.evaluate("(() => { const box = document.querySelector(" + JSON.stringify(SERVICE_BOX_SELECTOR) + "); box.checked = " + String(checked) + ";" +
        " box.dispatchEvent(new Event('change', { bubbles: true })); })();");

      // eslint-disable-next-line no-await-in-loop -- each change settles before the next one, as a user's clicks would.
      await settleWhole("a service " + (checked ? "checked" : "unchecked"));
    }
  });

  test("the tag column filter turns one tag off and on again over every row", async () => {

    await toggleOffAndOn(".tag-filter-checkbox", "a tag column filter checkbox");
  });

  test("the logo pass renders a logo in every row's name cell", async () => {

    // A patch carrying a logo for every row's channel stamps each row's name cell, and the pass that follows renders each one.
    const ctx = onePage();
    const keys = Array.from(ctx.document.querySelectorAll(DISPLAY_ROWS)).map((row) => row.id.slice("display-row-".length));

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify({ logos: Object.fromEntries(keys.map((key) => [ key, LOGO_URL ])) }) + ");");

    await settleWhole("the logo pass");

    const rendered = (row: Element): boolean => row.querySelector(".channel-name-cell")?.parentElement?.hasAttribute("data-logo-processed") ?? false;
    const unrendered = Array.from(ctx.document.querySelectorAll(DISPLAY_ROWS)).filter((row) => !rendered(row)).map((row) => row.id);

    assert.deepEqual(unrendered, [], "every display row's name cell renders its logo");
  });
});
