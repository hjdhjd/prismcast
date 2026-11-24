/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabs.test.ts: DOM-runtime coverage for the landing page's main tab bar (src/webui/tabs/tabs.ts), run through the page's real entry: a press of a tab's button
 * records the tab and keeps the choice, and the address a switch writes carries a subtab only while the switch stays on the tab the address names.
 */
import { describe, test } from "node:test";
import type { DisposableLandingPage } from "../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { MAIN_TAB_GROUP } = await import("../../../src/routes/root/tabGroups.shared.ts");
const { openLandingPage } = await import("../../helpers/dom.helpers.ts");

/**
 * Presses a main tab's button, as a person's click does, and lets the page settle.
 * @param ctx - The page.
 * @param tab - The tab's id.
 */
async function pressTab(ctx: DisposableLandingPage, tab: string): Promise<void> {

  ctx.evaluate("document.querySelector('.tab-btn[data-category=\"" + tab + "\"]').click();");
  await ctx.flushAsync();
}

describe("the main tab bar", () => {

  test("a press of a tab's button records the tab on the root element and saves the choice under the group's storage key", async () => {

    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("localStorage.getItem(" + JSON.stringify(MAIN_TAB_GROUP.storageKey) + ")"), "overview",
      "precondition: the load's switch saved the tab it opened on");

    await pressTab(ctx, "channels");

    assert.equal(ctx.document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute), "channels", "the root element records the tab");
    assert.equal(ctx.evaluate("localStorage.getItem(" + JSON.stringify(MAIN_TAB_GROUP.storageKey) + ")"), "channels", "and storage keeps the choice");
  });

  test("a switch to another tab drops the subtab from the address, and a switch that stays on its tab keeps it", async () => {

    await using ctx = await openLandingPage({ hash: "#config/backup" });

    await pressTab(ctx, "config");

    assert.equal(ctx.window.location.hash, "#config/backup", "a switch to the tab the address names keeps its subtab");

    await pressTab(ctx, "channels");

    assert.equal(ctx.window.location.hash, "#channels", "a switch to another tab writes that tab alone");
  });
});
