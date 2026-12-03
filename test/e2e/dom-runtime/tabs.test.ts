/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabs.test.ts: DOM-runtime coverage for the landing page's main tab bar (src/webui/tabs/tabs.ts), run through the page's real entry: a press of a tab's button
 * records the tab and keeps the choice, the address a switch writes names the tab's whole view, the subtab its bar shows beside it, and the arrow keys wrap at
 * the bar's ends.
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

  test("a switch to a tab writes its whole view, the subtab its bar shows beside the tab", async () => {

    await using ctx = await openLandingPage({ hash: "#config/backup" });

    await pressTab(ctx, "config");

    assert.equal(ctx.window.location.hash, "#config/backup", "a switch to the tab the address names keeps the subtab its bar shows");

    await pressTab(ctx, "channels");

    assert.equal(ctx.window.location.hash, "#channels/channels", "a switch to another tab names the subtab that tab's bar shows");
  });

  test("the Right arrow on the last tab's button selects the first tab, and the Left arrow on the first tab's button selects the last", async () => {

    // The step starts from the selection the root element records, so each key goes to the button of the tab selected, and it bubbles to the bar, whose action
    // runs the step.
    await using ctx = await openLandingPage();

    const tabs = ctx.evaluateJson("Array.from(document.querySelectorAll('.tab-btn'), (button) => button.getAttribute('data-category'))") as string[];
    const first = tabs.at(0) ?? "";
    const last = tabs.at(-1) ?? "";
    const pressKey = (tab: string, key: string): void => {

      ctx.evaluate("document.querySelector('.tab-btn[data-category=\"" + tab + "\"]').dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, key: " +
        JSON.stringify(key) + " }));");
    };

    assert.ok(tabs.length > 2, "precondition: the bar holds tabs between its ends");

    await pressTab(ctx, last);
    pressKey(last, "ArrowRight");

    assert.equal(ctx.document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute), first, "Right on the last tab wraps to the first");

    pressKey(first, "ArrowLeft");

    assert.equal(ctx.document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute), last, "and Left on the first wraps to the last");
  });
});
