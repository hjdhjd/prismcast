/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * full-catalog-smoke.test.ts: The one page test that runs the page's scripts over the whole builtin channel catalog. Every other page test renders the page-test
 * catalog, a few builtin channels with their service variants (test/helpers/catalog.helpers.ts), which keeps each page's parse cheap and leaves the scripts' walks
 * over every row - their initialization, the column sorts, the tag column filter and the logo pass - unexercised against the row markup only the
 * whole catalog renders. This file never calls usePageTestCatalog(), so it imports PrismCast statically, every module it loads reads the whole catalog, and the
 * row check createDomTestContext runs passes its page.
 *
 * One page at / on a fresh data directory serves every row, so the file pays for one parse of the whole catalog, and each row drives the page the row before it
 * left. A recorder of the Window's error and unhandledrejection events and of console.error calls is in place before any script runs, and every row reads it
 * empty, together with a display row for every channel the server's listing holds, after the page settles.
 */
import { EVENT_SOURCE_STUB, createDomTestContext } from "../../helpers/dom.helpers.ts";
import { after, before, describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import type { Element } from "happy-dom";
import { PAGE_TEST_CHANNEL_KEYS } from "../../helpers/catalog.helpers.ts";
import { SERVICE_BOX_SELECTOR } from "./config-runtime/config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { getChannelListing } from "../../../src/config/userChannels.ts";

// The page's scripts the file runs, each named by a marker exactly one script carries: the scripts behind the channel table and the data scripts their own
// suites run beside them.
const PAGE_SCRIPTS: readonly { readonly marker: string; readonly name: string }[] = [

  { marker: "window.channelTable = {", name: "shared" },
  { marker: "var channelSelectorsByDomain", name: "channel selector data" },
  { marker: "window.__wizardCategories = ", name: "wizard data" },
  { marker: "window.openTagManager", name: "channels" },
  { marker: "window.submitSettingsForm", name: "config" },
  { marker: "window.toggleStreamPopover", name: "status" }
];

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

  let page: DisposableDomTestContext | undefined;

  before(async () => {

    page = await createDomTestContext();
  });

  after(async () => {

    await page?.[Symbol.asyncDispose]();
  });

  /**
   * Answers the file's one page.
   * @returns The page every row drives.
   */
  function onePage(): DisposableDomTestContext {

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

  test("the shared, status, channels and config scripts run with their data scripts, in document order, and initialize over every row", async () => {

    /* status.ts opens its event stream as it runs, so the harness's EventSource stub stands in for the one class happy-dom lacks. It also arms its duration
     * ticker and its reconnect watchdog as intervals, and an interval never ends, so the settle would wait on them forever: setInterval is a no-op for the
     * page, as the login rows of the config suites make it, and every other timer the page arms runs as it would.
     */
    const ctx = onePage();

    ctx.evaluate(FAILURE_RECORDER);
    ctx.evaluate(EVENT_SOURCE_STUB);
    ctx.evaluate("window.setInterval = () => 0;");

    const indexes = PAGE_SCRIPTS.map(({ marker, name }) => {

      const matches = ctx.scripts.filter((script) => script.content.includes(marker));

      assert.equal(matches.length, 1, "exactly one script on the page is the " + name + " script");

      return matches[0]?.index ?? -1;
    });

    const wanted = new Set(indexes);

    assert.deepEqual(ctx.runScripts((script) => wanted.has(script.index)), indexes.toSorted((left, right) => left - right), "the scripts run in document order");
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

    ctx.evaluate("window.channelTable.applyPatch(" + JSON.stringify({ logos: Object.fromEntries(keys.map((key) => [ key, LOGO_URL ])) }) + ");");

    await settleWhole("the logo pass");

    const rendered = (row: Element): boolean => row.querySelector(".channel-name-cell")?.parentElement?.hasAttribute("data-logo-processed") ?? false;
    const unrendered = Array.from(ctx.document.querySelectorAll(DISPLAY_ROWS)).filter((row) => !rendered(row)).map((row) => row.id);

    assert.deepEqual(unrendered, [], "every display row's name cell renders its logo");
  });
});
