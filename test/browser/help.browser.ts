/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * help.browser.ts: Help in the installed Google Chrome: a piece's address opens Help at that piece with its entry marked in Help's list, Help's tab returns to
 * the piece Help last showed while a load at Help opens its home, a piece's way back showing at a desktop's width and opening the home, a word typed into Help's
 * search narrows the list to the pieces that hold it, whichever apostrophe it is spelled with, and a hint's link elsewhere in the interface opens the piece it
 * names.
 */

import { HELP_PIECE_GROUP, MAIN_TAB_GROUP, panelIdOf } from "../../src/routes/root/tabGroups.shared.ts";
import { describe, test } from "node:test";
import { openRow, settleFrames, useChrome } from "./browser.helpers.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import type { Nullable } from "../../src/types/common.shared.ts";
import assert from "node:assert/strict";

const chrome = useChrome();

/**
 * What Help shows, as read after an act: the page's address, the main tab, Help's view, the title of the piece drawn, and the piece whose entry Help's list marks.
 */
interface HelpReading {

  readonly hash: string;
  readonly marked: string;
  readonly tab: Nullable<string>;
  readonly title: string;
  readonly view: Nullable<string>;
}

/**
 * Reads what Help shows once the page's frames have settled.
 * @param row - The row.
 * @returns The reading.
 */
async function readHelp(row: BrowserRow): Promise<HelpReading> {

  await settleFrames(row);

  return row.page.evaluate((tabAttribute, viewAttribute, prefix) => {

    const view = document.documentElement.getAttribute(viewAttribute);
    const shown = document.getElementById(prefix + (view ?? ""));

    return {

      hash: location.hash,
      marked: document.querySelector(".help-topic[aria-current=\"page\"]")?.getAttribute("data-help-piece") ?? "",
      tab: document.documentElement.getAttribute(tabAttribute),
      title: (shown?.checkVisibility() ?? false) ? (shown?.querySelector(".help-title")?.textContent ?? "") : "",
      view
    };
  }, MAIN_TAB_GROUP.attribute, HELP_PIECE_GROUP.attribute, HELP_PIECE_GROUP.panelPrefix);
}

/**
 * Reads the entries of Help's list the search leaves showing, and whether the line saying nothing matches shows.
 * @param row - The row.
 * @returns The pieces whose entries show, in the list's order, and whether the line shows.
 */
async function readSearch(row: BrowserRow): Promise<{ noMatch: boolean; shown: string[] }> {

  await settleFrames(row);

  return row.page.evaluate(() => ({ noMatch: document.querySelector<HTMLElement>(".help-no-match")?.hidden === false,
    shown: Array.from(document.querySelectorAll<HTMLElement>(".help-topic")).filter((entry) => entry.checkVisibility())
      .map((entry) => entry.getAttribute("data-help-piece") ?? "") }));
}

/**
 * Replaces Help's search with a query, as a paste does, and reads what the search leaves showing.
 * @param row - The row.
 * @param query - The query.
 * @returns The pieces whose entries show, in the list's order, and whether the line saying nothing matches shows.
 */
async function searchFor(row: BrowserRow, query: string): Promise<{ noMatch: boolean; shown: string[] }> {

  await row.page.$eval("#help-search", (input, value) => {

    (input as HTMLInputElement).value = value;
    input.dispatchEvent(new Event("input", { bubbles: true }));
  }, query);

  return readSearch(row);
}

describe("Help in Chrome", () => {

  test("a piece's address opens Help at that piece, its entry marked in Help's list", async () => {

    await using row = await openRow(chrome());

    await row.load("/#help/add-to-plex");

    assert.deepEqual(await readHelp(row), { hash: "#help/add-to-plex", marked: "add-to-plex", tab: "help", title: "Add PrismCast to Plex", view: "add-to-plex" },
      "the load shows Help at the piece the address names, with the piece's entry marked");
  });

  test("after a piece is read, Help's tab returns to that piece, a load at Help opens the home, a piece's address opens the piece, and its way back opens the home",
    async () => {

      await using row = await openRow(chrome());
      const back = "#" + panelIdOf(HELP_PIECE_GROUP, "add-to-plex") + " .help-back";
      const home = { hash: "#help/home", marked: "", tab: "help", title: "", view: "home" };
      const piece = { hash: "#help/add-to-plex", marked: "add-to-plex", tab: "help", title: "Add PrismCast to Plex", view: "add-to-plex" };

      // A home's lists show while the home does, which Start here and Having trouble? head.
      const homeShows = async (): Promise<boolean> => row.page.evaluate(() => [ "help-home-start", "help-home-trouble" ]
        .every((id) => document.getElementById(id)?.checkVisibility() ?? false));

      await row.load("/#help/home");
      await row.page.click(".help-topic[data-help-piece=\"add-to-plex\"]");

      assert.deepEqual(await readHelp(row), piece, "precondition: the list's entry opens the piece");
      assert.equal(await row.page.$eval(back, (link) => link.checkVisibility()), true, "the piece's way back shows at a desktop's width");

      await row.page.click(".tab-btn[data-category=\"overview\"]");
      await row.page.click(".tab-btn[data-category=\"help\"]");

      assert.deepEqual(await readHelp(row), piece, "a press on another tab and then on Help returns to the piece Help showed");

      // The load follows the piece shown, so a load that reopened the view Help last showed would show the piece here.
      await row.load("/#help");

      assert.deepEqual(await readHelp(row), home, "a load at Help opens its home");
      assert.equal(await homeShows(), true, "and the home shows Start here and Having trouble?");

      await row.load("/#help/add-to-plex");

      assert.deepEqual(await readHelp(row), piece, "a load at a piece's address opens that piece");

      await row.page.click(back);

      assert.deepEqual(await readHelp(row), home, "a press on the piece's way back opens Help's home");
      assert.equal(await homeShows(), true, "and the home shows its lists");
    });

  test("a word typed into Help's search leaves the entries whose piece holds it, a word no piece holds says so, and an empty search shows every entry", async () => {

    await using row = await openRow(chrome());

    await row.load("/#help/home");

    const entries = await row.page.$$eval(".help-topic", (each) => each.length);

    await row.page.type("#help-search", "dummy");

    assert.deepEqual(await readSearch(row), { noMatch: false, shown: [ "what-you-need", "windows-without-monitor" ] },
      "the search leaves the pieces that name an HDMI dummy plug, each section holding one opened");

    await row.page.type("#help-search", "zzz");

    assert.deepEqual(await readSearch(row), { noMatch: true, shown: [] }, "a word no piece holds leaves no entry and says nothing matches");

    const cleared = await searchFor(row, "");

    assert.deepEqual({ hidden: await row.page.$$eval(".help-topic", (each) => each.filter((entry) => (entry as HTMLElement).hidden).length),
      noMatch: cleared.noMatch }, { hidden: 0, noMatch: false }, "an empty search hides no entry of the " + String(entries));
  });

  test("a word typed with either curly apostrophe finds the pieces its straight spelling finds", async () => {

    await using row = await openRow(chrome());

    await row.load("/#help/home");

    const straight = await searchFor(row, "doesn't");

    assert.ok(straight.shown.length > 0, "the straight spelling finds a piece");
    assert.deepEqual(await searchFor(row, "doesn\u2018t"), straight, "a left single quote finds the pieces the straight apostrophe finds");
    assert.deepEqual(await searchFor(row, "doesn\u2019t"), straight, "a right single quote finds the pieces the straight apostrophe finds");
  });

  test("a hint's link elsewhere in the interface opens the piece it names", async () => {

    await using row = await openRow(chrome());

    await row.load("/");
    await row.page.click(".overview-connect a[href=\"#help/add-to-channels-dvr\"]");

    assert.deepEqual(await readHelp(row), { hash: "#help/add-to-channels-dvr", marked: "add-to-channels-dvr", tab: "help", title: "Add PrismCast to Channels DVR",
      view: "add-to-channels-dvr" }, "Connect a player's Show me how opens Help at the piece on adding PrismCast to Channels DVR");
  });
});
