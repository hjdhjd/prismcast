/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channels.browser.ts: The Channels tab's table and its editor in the installed Google Chrome, where the page's own stylesheet decides what shows. The rows hold
 * what the page does that turns on a row or a control the sheet hides: the focus a carry hands to the nearest shown row, by a kit call, a Disable, a tag save and
 * an editor save under the Tags filter, the tag menu closing beside a row the filter hides, the Actions column's width and its heading's fill over a heading
 * beneath it, the headings in view once the table scrolls, a cell Tab reaches standing clear of the column, the add form's Show Advanced Options labels, the
 * editor's Reset and Revert on their own tabs and a control Tab reaches standing above its foot, and the table at a phone's width.
 *
 * The page is served over the page-test catalog (test/helpers/catalog.helpers.ts), so the table holds the ae, abc, cnn and nbc rows in that order, and every
 * PrismCast value import is dynamic, after the swap. A row reaches a kit function the page calls from inside its own flows through pageModule, which imports the
 * module at the address the page's scripts import it from, so the call acts on the page's own instance.
 */
import type * as ChannelTableModule from "../../src/webui/kit/channelTable.ts";
import { describe, test } from "node:test";
import type { BrowserRow } from "./browser.helpers.ts";
import type { ChannelTablePatch } from "../../src/routes/config/channels/table.shared.ts";
import type { HTTPRequest } from "puppeteer-core";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { PHONE, openChannelEditor, openRow, pageModule, settleFrames, showEveryColumn, useChrome } = await import("./browser.helpers.ts");
const { ACTIONS } = await import("../../src/routes/clientActions.shared.ts");
const { buildChannelTablePatch } = await import("../../src/routes/config/channels/table.ts");
const { disablePredefinedChannels, mutateChannels } = await import("../../src/config/userChannels.ts");

const chrome = useChrome();

// A wide window, where the channel table's Actions column stands fixed at its card's end.
const WIDE = { height: 900, width: 1280 };

// The most Tabs a row takes through one of Edit Channel's tabs, past the number of controls a tab holds.
const MAX_EDITOR_STEPS = 60;

/**
 * The selector of a control in a channel's display row.
 * @param key - The channel's key.
 * @param control - The control's selector inside the row.
 * @returns The selector.
 */
function inRow(key: string, control: string): string {

  return "#display-row-" + key + " " + control;
}

/**
 * The selector of a channel row's tags button, which fills its cell.
 * @param key - The channel's key.
 * @returns The selector.
 */
function tagsButton(key: string): string {

  return inRow(key, ".col-tags .editable-cell-button");
}

/**
 * The selector of a channel row's Edit button.
 * @param key - The channel's key.
 * @returns The selector.
 */
function editButton(key: string): string {

  return inRow(key, "[data-click-action=\"" + ACTIONS.showEditForm + "\"]");
}

/**
 * The selector of a channel row's More button.
 * @param key - The channel's key.
 * @returns The selector.
 */
function moreOf(key: string): string {

  return inRow(key, "[data-click-action=\"" + ACTIONS.toggleMoreMenu + "\"]");
}

/**
 * Reads whether the element a selector names holds the focus.
 * @param row - The row.
 * @param selector - The element's selector.
 * @returns Whether it does, false where the selector names nothing.
 */
async function holdsFocus(row: BrowserRow, selector: string): Promise<boolean> {

  return row.page.evaluate((target) => (document.activeElement !== null) && (document.activeElement === document.querySelector(target)), selector);
}

/**
 * Reads whether a channel's display row carries the class the Tags filter hides a row by.
 * @param row - The row.
 * @param key - The channel's key.
 * @returns Whether it does.
 */
async function tagFiltered(row: BrowserRow, key: string): Promise<boolean> {

  return row.page.evaluate((id) => document.getElementById(id)?.classList.contains("tag-filtered") ?? false, "display-row-" + key);
}

/**
 * Runs an act that has the page rebuild an element, and waits for the element the act started from to leave the page, which the page's patch does as it lands.
 * @param row - The row.
 * @param selector - The element's selector, read before the act.
 * @param act - The act.
 */
async function untilRebuilt(row: BrowserRow, selector: string, act: () => Promise<void>): Promise<void> {

  await using old = await row.page.$(selector);

  assert.ok(old, "precondition: the page holds " + selector);

  await act();
  await row.page.waitForFunction((element) => !element.isConnected, {}, old);
  await settleFrames(row);
}

/**
 * Wraps every element's focus in the page, so a row reads each call the page makes from here on in window.harnessFocusCalls: the element's id and the preventScroll
 * it asked for, null when it asked none.
 * @param row - The row.
 */
async function recordFocusCalls(row: BrowserRow): Promise<void> {

  await row.page.evaluate(() => {

    const calls: { id: string; preventScroll: boolean | null }[] = [];

    // eslint-disable-next-line @typescript-eslint/unbound-method -- The browser's own focus is kept to be called with each element as its this.
    const focus = HTMLElement.prototype.focus;

    Object.assign(window, { harnessFocusCalls: calls });

    HTMLElement.prototype.focus = function(this: HTMLElement, options?: FocusOptions): void {

      calls.push({ id: this.id, preventScroll: options?.preventScroll ?? null });
      focus.call(this, options);
    };
  });
}

/**
 * Reads the focus calls recordFocusCalls has recorded since the last read, and clears them.
 * @param row - The row.
 * @returns Each call's element id and preventScroll.
 */
async function takeFocusCalls(row: BrowserRow): Promise<{ id: string; preventScroll: boolean | null }[]> {

  return row.page.evaluate(() => (window as unknown as { harnessFocusCalls: { id: string; preventScroll: boolean | null }[] }).harnessFocusCalls.splice(0));
}

/**
 * Shows the Tags column, as its column picker leaves it, since the page hides the column until a person shows it.
 * @param row - The row, showing the Channels tab.
 */
async function showTagsColumn(row: BrowserRow): Promise<void> {

  await row.page.evaluate(() => {

    document.querySelector(".channel-table")?.classList.remove("hide-col-tags");
  });
}

/**
 * Narrows the Tags filter to the Local rows, abc and nbc, with cnn's News row between them hidden, through the filter's boxes and the table's own filter pass.
 * @param row - The row, showing the Channels tab.
 */
async function filterToLocal(row: BrowserRow): Promise<void> {

  await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable.js");

  await row.page.evaluate((module) => {

    for(const box of document.querySelectorAll<HTMLInputElement>(".tag-filter-checkbox")) {

      box.checked = box.getAttribute("data-tag") === "Local";
    }

    module.channelTable.applyTagColumnFilter();
  }, kit);
}

/**
 * Applies a patch through the page's own channelTable.applyPatch, as a save's answer or a status update reaches it.
 * @param row - The row.
 * @param patch - The patch.
 */
async function applyPatch(row: BrowserRow, patch: ChannelTablePatch): Promise<void> {

  await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable.js");

  await row.page.evaluate((module, update) => {

    module.channelTable.applyPatch(update);
  }, kit, patch);
}

describe("kit/channelTable: a hidden row's focus in Chrome", () => {

  /**
   * Plants display rows in the page's channel table in place of its own, each named by a letter, a row the tag filter takes out carrying the class the page's
   * sheet hides by, and records every focus and scrollIntoView call from there on.
   * @param row - The row, showing the Channels tab.
   * @param rows - Each row's letter, whether the tag filter takes it out, and whether it holds the control.
   */
  const plantRows = async (row: BrowserRow, rows: readonly { readonly control: boolean; readonly filtered: boolean; readonly letter: string }[]): Promise<void> => {

    const html = rows.map(({ control, filtered, letter }) => "<tr id=\"display-row-fr-" + letter + "\"" + (filtered ? " class=\"tag-filtered\"" : "") + "><td>" +
      (control ? "<button class=\"fr-control\" id=\"fr-" + letter + "-control\">" + letter + "</button>" : letter) + "</td></tr>").join("");

    await row.page.evaluate((markup) => {

      const body = document.querySelector(".channel-table tbody");

      if(body) {

        body.innerHTML = markup;
      }

      const calls: { block: string | null; id: string }[] = [];

      // eslint-disable-next-line @typescript-eslint/unbound-method -- The browser's own scroll is kept to be called with each element as its this.
      const scroll = Element.prototype.scrollIntoView;

      Object.assign(window, { harnessScrollCalls: calls });

      Element.prototype.scrollIntoView = function(this: Element, options?: boolean | ScrollIntoViewOptions): void {

        calls.push({ block: ((typeof options === "object") ? options.block : undefined) ?? null, id: this.id });
        scroll.call(this, options);
      };
    }, html);
    await recordFocusCalls(row);
  };

  // Calls focusRowControl on a planted row through the page's own channelTable, and reads the focus and scrollIntoView calls it made.
  const focusRowControl = async (row: BrowserRow, letter: string): Promise<{ focus: { id: string; preventScroll: boolean | null }[];
    scroll: { block: string | null; id: string }[]; }> => {

    await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable.js");

    await row.page.evaluate((module, key) => {

      module.channelTable.focusRowControl(key, ".fr-control");
    }, kit, "fr-" + letter);

    return { focus: await takeFocusCalls(row), scroll: await row.page.evaluate(() => (window as unknown as { harnessScrollCalls: { block: string | null;
      id: string; }[]; }).harnessScrollCalls.splice(0)) };
  };

  test("focusRowControl hands a hidden row's focus to the nearest shown row after it holding the control, passing over a shown row with none", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await plantRows(row, [ { control: true, filtered: false, letter: "a" }, { control: true, filtered: true, letter: "b" },
      { control: false, filtered: false, letter: "c" }, { control: true, filtered: true, letter: "d" }, { control: true, filtered: false, letter: "e" } ]);

    assert.deepEqual(await focusRowControl(row, "b"), { focus: [{ id: "fr-e-control", preventScroll: true }], scroll: [{ block: "nearest", id: "fr-e-control" }] });
  });

  test("focusRowControl hands a hidden row's focus with no shown row after it holding the control to the nearest shown row before it holding one", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await plantRows(row, [ { control: true, filtered: false, letter: "a" }, { control: false, filtered: false, letter: "b" },
      { control: true, filtered: true, letter: "c" }, { control: false, filtered: false, letter: "d" }, { control: true, filtered: true, letter: "e" } ]);

    assert.deepEqual(await focusRowControl(row, "c"), { focus: [{ id: "fr-a-control", preventScroll: true }], scroll: [{ block: "nearest", id: "fr-a-control" }] });
  });

  test("focusRowControl moves nothing for a hidden row with no shown row holding the control around it, or for a row the page does not hold", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await plantRows(row, [ { control: true, filtered: true, letter: "a" }, { control: false, filtered: false, letter: "b" },
      { control: true, filtered: true, letter: "c" } ]);

    assert.deepEqual(await focusRowControl(row, "a"), { focus: [], scroll: [] }, "a hidden row with no shown row holding the control moves nothing");
    assert.deepEqual(await focusRowControl(row, "gone"), { focus: [], scroll: [] }, "and so does a row the page does not hold");
  });

  test("a rebuilt row the stylesheet hides hands the focus to the same cell's control of that action in the nearest shown row after it", async () => {

    // Show disabled stands off as the page loads, so the sheet hides abc's rebuilt row once the store holds it disabled.
    await using row = await openRow(chrome());

    await row.load("/#channels");
    await disablePredefinedChannels(["abc"]);
    await row.page.focus(editButton("abc"));
    await recordFocusCalls(row);
    await applyPatch(row, buildChannelTablePatch(["abc"]));

    assert.equal(await row.page.evaluate((id) => {

      const display = document.getElementById(id);

      return (display !== null) && (getComputedStyle(display).display !== "none");
    }, "display-row-abc"), false, "precondition: the disabled row hides");
    assert.equal(await holdsFocus(row, editButton("cnn")), true, "the next shown row's Edit button holds the focus");
    assert.equal((await takeFocusCalls(row)).length, 1, "with one focus call");
  });
});

describe("channels/actions: Disable in Chrome", () => {

  test("with disabled channels hidden, Disable pressed in the More menu lands the focus on the More button of the next shown row, and on the last row on the " +
    "previous row's", async () => {

    // Each press is a key's, as a keyboard makes it: Enter on the row's More button opens its menu on its first item, End reaches Disable, the menu's last item,
    // and Enter presses it. The booted server answers with the patch that rebuilds the row.
    const pressDisable = async (key: string): Promise<void> => {

      await row.page.focus(moreOf(key));
      await row.page.keyboard.press("Enter");
      await settleFrames(row);
      await row.page.keyboard.press("End");
      await row.page.keyboard.press("Enter");
    };

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await untilRebuilt(row, moreOf("abc"), async () => pressDisable("abc"));

    assert.equal(await row.page.evaluate(() => {

      const display = document.getElementById("display-row-abc");

      return display ? getComputedStyle(display).display : null;
    }), "none", "precondition: the disabled row hides");
    assert.equal(await holdsFocus(row, moreOf("cnn")), true, "the next shown row's More button holds the focus");

    await untilRebuilt(row, moreOf("nbc"), async () => pressDisable("nbc"));

    assert.equal(await holdsFocus(row, moreOf("cnn")), true, "with no shown row after it, the previous shown row's More button holds the focus");
  });
});

describe("channels/tagDropdown: the tags cell in Chrome", () => {

  test("a save that leaves its row out of the narrowed tag filter lands on the tags button of the next row the filter shows", async () => {

    // The filter shows the Local rows alone, abc and nbc, with cnn's News row between them hidden, and the save takes Local off abc. The menu closes with
    // Shift+Tab off its first box, a close that saves, since Escape cancels.
    await using row = await openRow(chrome());

    await row.load("/#channels");
    await showTagsColumn(row);
    await filterToLocal(row);
    await row.page.focus(tagsButton("abc"));
    await row.page.keyboard.press("Enter");
    await settleFrames(row);
    await row.page.evaluate(() => {

      const box = document.querySelector<HTMLInputElement>("#inline-tag-portal .inline-tag-checkbox[data-tag=\"Local\"]");

      if(box) {

        box.checked = false;
      }

      document.querySelector<HTMLInputElement>("#inline-tag-portal .inline-tag-checkbox")?.focus();
    });
    await untilRebuilt(row, tagsButton("abc"), async () => {

      await row.page.keyboard.down("Shift");
      await row.page.keyboard.press("Tab");
      await row.page.keyboard.up("Shift");
    });

    assert.equal(await tagFiltered(row, "abc"), true, "precondition: the filter hides the saved row");
    assert.equal(await holdsFocus(row, tagsButton("nbc")), true, "the next row the filter shows holds the focus");
  });

  test("an open tag menu follows its row through a patch that rebuilds it, and closes, its change sent, once the Tags filter hides the rebuilt row", async () => {

    // The filter shows the Local rows alone. A change arriving as a patch rebuilds abc's row twice: first as it stands, then with Local gone, after the menu's box
    // holds a change.
    await using row = await openRow(chrome());

    // The tag saves the page sends, and each one read as its channel's address and the tags it carries, sorted.
    const sent: HTTPRequest[] = [];
    const tagSaves = async (): Promise<{ tags: string[]; url: string }[]> => Promise.all(sent.map(async (request) => {

      const { tags } = JSON.parse(await request.fetchPostData() ?? "{}") as { tags: string[] };

      return { tags: tags.toSorted(), url: new URL(request.url()).pathname };
    }));

    row.page.on("request", (request) => {

      if(request.method() === "PATCH") {

        sent.push(request);
      }
    });

    await row.load("/#channels");
    await showTagsColumn(row);
    await filterToLocal(row);

    await using old = await row.page.$(tagsButton("abc"));

    await row.page.click(tagsButton("abc"));
    await settleFrames(row);
    await row.page.evaluate(() => {

      const box = document.querySelector<HTMLInputElement>("#inline-tag-portal .inline-tag-checkbox[data-tag=\"News\"]");

      if(box) {

        box.checked = true;
      }
    });
    await applyPatch(row, buildChannelTablePatch(["abc"]));

    const tagMenuOpen = async (): Promise<boolean> => row.page.evaluate(() => document.getElementById("inline-tag-portal")?.matches(":popover-open") ?? false);

    assert.equal(await old?.evaluate((button) => button.isConnected), false, "precondition: the patch rebuilt the row");
    assert.equal(await tagMenuOpen(), true, "the menu stays open");
    assert.equal(await row.page.$eval(tagsButton("abc"), (button) => button.getAttribute("popovertarget")), "inline-tag-portal", "named on the rebuilt row's button");
    assert.equal(await row.page.$eval(tagsButton("abc"), (button) => (button as HTMLElement).style.getPropertyValue("anchor-name")), "--inline-tag-portal",
      "which carries the anchor it stands against");
    assert.deepEqual(await tagSaves(), [], "its change waiting for its close");

    await mutateChannels((data) => {

      data.channels["abc"] = { tags: ["News"] };
    });

    // The save the close sends is answered with a render that shows the row again, so the row and the menu are read in the same turn the patch lands in.
    const saved = row.page.waitForRequest((request) => request.method() === "PATCH");
    const patch = buildChannelTablePatch(["abc"]);

    await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable.js");

    const landed = await row.page.evaluate((module, update) => {

      module.channelTable.applyPatch(update);

      return { filtered: document.getElementById("display-row-abc")?.classList.contains("tag-filtered") ?? false,
        open: document.getElementById("inline-tag-portal")?.matches(":popover-open") ?? false };
    }, kit, patch);

    await saved;

    assert.equal(landed.filtered, true, "precondition: the filter hides the rebuilt row");
    assert.equal(landed.open, false, "the menu closes");
    assert.deepEqual(await tagSaves(), [{ tags: [ "Local", "News" ], url: "/config/channels/abc" }], "its hook sending the change it held");
  });
});

describe("the channel table's Actions column in Chrome", () => {

  // Reads the width of the Actions column, by abc's actions cell, and the inline end of the card's scroll padding, which keeps that much clear at its end.
  const actionsRoom = async (row: BrowserRow): Promise<{ column: number; padding: number }> => row.page.evaluate(() => {

    const card = document.querySelector(".channel-table-wrapper");

    return { column: document.querySelector("#display-row-abc > td.col-actions")?.getBoundingClientRect().width ?? 0,
      padding: card ? parseFloat(getComputedStyle(card).scrollPaddingInlineEnd) : 0 };
  });

  test("on a wide window the Actions column keeps the width the card's scroll keeps clear, and with every column shown a cell reached with Tab " +
    "stands clear of it", async () => {

    /* With the columns a person first sees, the table fits its card and the column holds its content's width, the spare width going to the other columns.
     * Then abc takes a name that runs past its column's room and every column Table options has on shows, so the card scrolls the table sideways beneath the
     * column, which stands fixed at the card's end. The card is scrolled so abc's Tags button stands beneath the column, as a scroll by the pointer can leave
     * it, the focus is placed on the Station ID button before it with no scroll, and one Tab moves it to the Tags button, which the card's scroll brings out
     * from under the column.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(WIDE);
    await row.load("/#channels");

    const first = await actionsRoom(row);

    assert.ok(await row.page.$eval(".channel-table-wrapper", (card) => card.scrollWidth <= card.clientWidth), "precondition: the table fits its card");
    assert.ok((first.column > 0) && (Math.abs(first.column - first.padding) < 0.5), "with the first columns the Actions column keeps the width the card's " +
      "scroll keeps clear, " + JSON.stringify(first));

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "A Channel Whose Name Runs Past The Room Its Column Takes On A Wide Window" };
    });
    await row.load("/#channels");
    await showEveryColumn(row);
    await settleFrames(row);

    const every = await actionsRoom(row);

    assert.ok(await row.page.$eval(".channel-table-wrapper", (card) => card.scrollWidth > card.clientWidth), "precondition: the card scrolls the table sideways");
    assert.ok(Math.abs(every.column - every.padding) < 0.5, "with every column the Actions column keeps the width the card's scroll keeps clear, " +
      JSON.stringify(every));

    const beneath = await row.page.evaluate((tags, before, pinned) => {

      const card = document.querySelector(".channel-table-wrapper");
      const button = document.querySelector(tags);
      const column = document.querySelector(pinned);

      if(!card || !(button instanceof HTMLElement) || !column) {

        return 0;
      }

      card.scrollLeft += button.getBoundingClientRect().left - column.getBoundingClientRect().left - 20;
      document.querySelector<HTMLElement>(before)?.focus({ preventScroll: true });

      return button.getBoundingClientRect().right - column.getBoundingClientRect().left;
    }, tagsButton("abc"), inRow("abc", ".col-stationid .editable-cell-button"), "#display-row-abc > td.col-actions");

    assert.ok(beneath > 0, "precondition: abc's Tags button stands beneath the Actions column");

    await row.page.keyboard.press("Tab");
    await settleFrames(row);

    const reached = await row.page.evaluate((tags, pinned) => {

      const button = document.querySelector(tags);
      const column = document.querySelector(pinned);

      if(!(button instanceof HTMLElement) || !column || (document.activeElement !== button)) {

        return { covered: Number.NaN, seen: false };
      }

      const box = button.getBoundingClientRect();
      const hit = document.elementFromPoint(box.left + (box.width / 2), box.top + (box.height / 2));

      return { covered: Math.max(0, box.right - column.getBoundingClientRect().left), seen: (hit !== null) && button.contains(hit) };
    }, tagsButton("abc"), "#display-row-abc > td.col-actions");

    assert.ok((reached.covered < 0.5) && reached.seen, "the Tags button the Tab reached stands clear of the Actions column, " + JSON.stringify(reached));
  });

  test("at an upright tablet's width, with the table scrolled sideways beneath the fixed Actions column, the column's heading carries its cells' fill", async () => {

    /* Past a phone's width the Actions column stands fixed at the card's end, so the table's other headings pass beneath its heading as the card scrolls the
     * table sideways, as the other cells pass beneath its cells. Each cell of the column lays the card's surface over what passes beneath it, and so must the
     * heading, or the heading beneath shows through its words. The heading must carry the card's own surface, which is what hides the headings passing beneath
     * it, so its fill is read against the card's as well as a cell's, since a column with no fill at all leaves the heading's fill equal to a cell's. Every
     * column Table options has on shows, so the card scrolls, and the card is scrolled until the Tags heading stands beneath the Actions heading, as a scroll by
     * the pointer leaves it.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport({ height: 1180, width: 820 });
    await row.load("/#channels");
    await showEveryColumn(row);
    await settleFrames(row);

    const reading = await row.page.evaluate(() => {

      const card = document.querySelector(".channel-table-wrapper");
      const heading = document.querySelector(".channel-table th.col-actions");
      const tags = document.querySelector(".channel-table th.col-tags");
      const cell = document.querySelector("#display-row-abc > td.col-actions");

      if(!card || !heading || !tags || !cell) {

        return null;
      }

      card.scrollLeft += tags.getBoundingClientRect().left - heading.getBoundingClientRect().left;

      const over = heading.getBoundingClientRect();
      const under = tags.getBoundingClientRect();

      return { beneath: (Math.min(over.right, under.right) - Math.max(over.left, under.left)) > 0.5, card: getComputedStyle(card).backgroundColor,
        cell: getComputedStyle(cell).backgroundColor, fixed: getComputedStyle(heading).position === "sticky", heading: getComputedStyle(heading).backgroundColor };
    });

    assert.ok(reading?.fixed && reading.beneath, "precondition: the Tags heading stands beneath the fixed Actions heading, " + JSON.stringify(reading));
    assert.equal(reading.heading, reading.cell, "the Actions heading carries the fill its cells carry");
    assert.equal(reading.heading, reading.card, "the Actions heading carries the card's own surface, which hides the headings passing beneath it");
  });
});

describe("the channel table's headings in Chrome", () => {

  test("at an upright tablet's width, with the table scrolled to its last row and sideways, its headings stay in view", async () => {

    /* Channels of the user's own run the table past the room the window leaves it, and every column Table options has on shows, so the table is wider than the
     * window. The last row is scrolled into view, which scrolls whatever holds the table, and the card is scrolled sideways, as a finger or a wheel leaves it.
     * Each heading whose middle stands in the card's view, the Actions heading among them, must then be what the page draws at its middle, neither scrolled away
     * nor beneath the bar.
     */
    await using row = await openRow(chrome());

    await mutateChannels((data) => {

      for(let index = 1; index <= 40; index++) {

        data.channels["extra-" + String(index)] = { name: "Extra Channel " + String(index), url: "https://example.test/extra-" + String(index) };
      }
    });
    await row.page.setViewport({ height: 1180, width: 820 });
    await row.load("/#channels");
    await showEveryColumn(row);
    await settleFrames(row);

    await row.page.evaluate(() => {

      const card = document.querySelector(".channel-table-wrapper");

      document.querySelector(".channel-table tbody tr:last-child")?.scrollIntoView({ block: "end" });
      card?.scrollBy({ left: card.clientWidth / 2 });
    });
    await settleFrames(row);

    const reading = await row.page.evaluate(() => {

      const card = document.querySelector(".channel-table-wrapper")?.getBoundingClientRect();
      const actions = document.querySelector(".channel-table th.col-actions")?.getBoundingClientRect();

      if(!card || !actions) {

        return null;
      }

      // The headings whose middle stands in the card's view and clear of the Actions heading, which the others pass beneath, with the Actions heading itself.
      const headings = Array.from(document.querySelectorAll<HTMLElement>(".channel-table thead th")).filter((heading) => {

        const box = heading.getBoundingClientRect();
        const middle = box.left + (box.width / 2);

        return (box.width > 0) && (heading.classList.contains("col-actions") || ((middle > card.left) && (middle < actions.left)));
      });
      const hidden = headings.filter((heading) => {

        const box = heading.getBoundingClientRect();
        const hit = document.elementFromPoint(box.left + (box.width / 2), box.top + (box.height / 2));

        return (hit === null) || !heading.contains(hit);
      }).map((heading) => heading.className || heading.textContent);

      return { hidden, read: headings.length, scrolledSideways: (document.querySelector(".channel-table-wrapper")?.scrollLeft ?? 0) > 0 };
    });

    assert.ok(reading && (reading.read > 1) && reading.scrolledSideways, "precondition: the card scrolls the table sideways and shows headings, " +
      JSON.stringify(reading));
    assert.deepEqual(reading.hidden, [], "every heading in the card's view stays in view after the scroll");
  });
});

describe("channels/addForm: the Show Advanced Options toggle in Chrome", () => {

  /**
   * Opens the add form as a person does, through the Manage Channels menu's Add Channel.
   * @param row - The row, showing the Channels tab.
   */
  const openAddForm = async (row: BrowserRow): Promise<void> => {

    await row.page.click("#manage-channels-btn");
    await row.page.click("[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]");
    await row.page.waitForFunction(() => document.getElementById("add-advanced")?.checkVisibility() ?? false);
  };

  // Whether the add form's Show Advanced Options section is open, and the label its summary shows: the text of each label Chrome renders for the section's state.
  const readAdvanced = async (row: BrowserRow): Promise<[ boolean, string ]> => row.page.evaluate((): [ boolean, string ] => [
    (document.getElementById("add-advanced") as HTMLDetailsElement | null)?.open ?? false,
    Array.from(document.querySelectorAll("#add-advanced > summary > span")).filter((label) => getComputedStyle(label).display !== "none")
      .map((label) => label.textContent).join("")
  ]);

  test("the Show Advanced Options toggle opens and closes its section, its label following", async () => {

    /* The summary the server renders in the add form, pressed as a person presses it, so the section it opens and its labels are the server's markup. The service
     * pills above it run onto more lines while their icons load, and close up once each icon has drawn or the image fallback has hidden it, so the press waits
     * until every icon of the form has loaded or failed and the frames have settled, and lands where the summary stands.
     */
    await using row = await openRow(chrome());

    await row.load("/#channels");
    await openAddForm(row);
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll<HTMLImageElement>("#add-channel-form img"))
      .every((icon) => icon.hidden || (icon.complete && (icon.naturalWidth > 0))));
    await settleFrames(row);
    await row.page.click("#add-advanced > summary");

    assert.deepEqual(await readAdvanced(row), [ true, "Hide Advanced Options" ], "the first click should open the section, its label offering to hide it");

    await row.page.click("#add-advanced > summary");

    assert.deepEqual(await readAdvanced(row), [ false, "Show Advanced Options" ], "the second click should close the section, its label offering to show it");
  });

  test("a service pill opens the Show Advanced Options section, its label following, and keeps it open", async () => {

    await using row = await openRow(chrome());

    const pill = "#add-channel-form [data-click-action=\"" + ACTIONS.selectServicePill + "\"]";

    await row.load("/#channels");
    await openAddForm(row);
    await row.page.click(pill);

    assert.deepEqual(await readAdvanced(row), [ true, "Hide Advanced Options" ], "a pill opens the closed section");

    await row.page.click(pill);
    await row.page.click(pill);

    assert.deepEqual(await readAdvanced(row), [ true, "Hide Advanced Options" ], "and a pill chosen again leaves it open");
  });
});

describe("channels/editor: the channel editor in Chrome", () => {

  // The editor's open form, and the buttons of its foot Chrome renders, by their words.
  const FORM = "#edit-channel-form-abc";

  const shownButtons = async (row: BrowserRow): Promise<string[]> => row.page.$$eval(FORM + " .form-buttons button", (buttons) => buttons
    .filter((button) => getComputedStyle(button).display !== "none").map((button) => button.textContent));

  test("a save whose patch leaves its row out of the narrowed tag filter gives the focus to the Edit button of the next row the filter shows", async () => {

    // The filter shows the Local rows alone, abc and nbc, with cnn's News row between them hidden, and the save turns abc's tags from Local to News through the
    // form's own tag boxes, so its patch renders the row the filter hides.
    await using row = await openRow(chrome());

    await row.load("/#channels");
    await filterToLocal(row);
    await openChannelEditor(row, "#display-row-abc");
    await row.page.$$eval(FORM + " .tag-checkbox", (boxes) => {

      for(const box of boxes as HTMLInputElement[]) {

        box.checked = box.getAttribute("data-tag") === "News";
        box.dispatchEvent(new Event("change", { bubbles: true }));
      }
    });
    await recordFocusCalls(row);
    await untilRebuilt(row, editButton("abc"), async () => row.page.click(FORM + " button[type=\"submit\"]"));
    await row.page.waitForFunction(() => !((document.getElementById("channel-editor") as HTMLDialogElement | null)?.open ?? true));
    await settleFrames(row);

    // The editor's close carries the focus through channelTable.focusRowControl, whose walk every carry through a rebuild takes: the control holds the focus, and
    // the last focus call asked for no scroll of its own, as that walk's focus does.
    assert.equal(await tagFiltered(row, "abc"), true, "precondition: the filter hides the saved row");
    assert.deepEqual({ focused: await holdsFocus(row, editButton("nbc")), preventScroll: (await takeFocusCalls(row)).at(-1)?.preventScroll },
      { focused: true, preventScroll: true }, "the next row the filter shows holds the focus");
  });

  test("Reset shows on Sources alone and Revert on Details alone", async () => {

    // abc carries a change of its own, so its editor offers Revert to Defaults.
    await using row = await openRow(chrome());

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });
    await row.load("/#channels");
    await openChannelEditor(row, "#display-row-abc");

    assert.deepEqual(await shownButtons(row), [ "Revert to Defaults", "Cancel", "Save Changes" ]);

    await row.page.click("#edit-tab-sources");

    assert.deepEqual(await shownButtons(row), [ "Reset to Service Order", "Cancel", "Save Changes" ]);
  });

  test("at a phone's width a control reached with Tab on Details and on Sources stands above the editor's foot", async () => {

    /* abc carries a name and a station ID of its own, so Details holds a changed field's dot and reset among its controls. Each tab is walked by Tab from its own
     * tab button through the form's controls, which the editor's content scrolls into view as the focus reaches them, and each control the focus reaches outside
     * the foot is read against the foot's top, where the foot, wrapped in a narrow dialog, would otherwise cover it.
     */
    await using row = await openRow(chrome());

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "ABC Custom Name", stationId: "99999" };
    });
    await row.page.setViewport(PHONE);
    await row.load("/#channels");
    await openChannelEditor(row, "#display-row-abc");

    const covered: string[] = [];
    let scrolled = 0;

    for(const tab of [ "details", "sources" ]) {

      const button = "#channel-editor .channel-editor-tab[data-editor-tab=\"" + tab + "\"]";

      /* eslint-disable no-await-in-loop -- Each tab is walked in turn, each Tab moving from the control the Tab before it reached. */
      await row.page.click(button);
      await row.page.focus(button);

      for(let step = 0; step < MAX_EDITOR_STEPS; step++) {

        await row.page.keyboard.press("Tab");

        const reading = await row.page.evaluate((form) => {

          const active = document.activeElement;
          const foot = document.querySelector(form + " .form-buttons");

          if(!(active instanceof HTMLElement) || !document.querySelector(form)?.contains(active) || !foot || foot.contains(active)) {

            return null;
          }

          return { bottom: active.getBoundingClientRect().bottom, foot: foot.getBoundingClientRect().top, name: active.tagName.toLowerCase() + "." +
            Array.from(active.classList).join("."), scrolled: document.getElementById("channel-editor-content")?.scrollTop ?? 0 };
        }, FORM);

        if(reading) {

          scrolled = Math.max(scrolled, reading.scrolled);

          if(reading.bottom > (reading.foot + 0.5)) {

            covered.push(tab + ": " + reading.name + " stands " + (reading.bottom - reading.foot).toFixed(1) + "px under the foot.");
          }
        }
      }
      /* eslint-enable no-await-in-loop */
    }

    assert.ok(scrolled > 0, "precondition: the Tabs scroll the editor's content past its first screen");
    assert.deepEqual(covered, [], "every control the Tab reaches stands above the foot");
  });
});

describe("the channel table at a phone's width in Chrome", () => {

  // Where a phone-width row reads a computed property: the element a selector names.
  interface Reach {

    readonly selector: string;
  }

  /**
   * Reads one computed property of the element a reach names, as Chrome resolves it.
   * @param row - The row.
   * @param reach - The element.
   * @param property - The property, as the sheet names it.
   * @returns The value, or a sentence naming the missing element.
   */
  const read = async (row: BrowserRow, reach: Reach, property: string): Promise<string> => row.page.evaluate(({ selector }, name) => {

    const element = document.querySelector(selector);

    return element ? getComputedStyle(element).getPropertyValue(name) : "No element stands at " + selector + ".";
  }, reach, property);

  test("at phone width the editor's form shows while the key cell and the key header hide", async () => {

    // Table options has every optional column on, as the person may leave it, so each is read standing beside the name while the Key column alone steps aside.
    await using row = await openRow(chrome());

    await row.page.setViewport(PHONE);
    await row.load("/#channels");
    await showEveryColumn(row);

    assert.equal(await row.page.evaluate(() => matchMedia("(max-width: 760px)").matches), true, "precondition: the viewport is phone width");

    // Each header by its column's class, and whether Chrome renders it and the same cell of a row.
    const shown = await row.page.evaluate(() => Array.from(document.querySelectorAll<HTMLElement>(".channel-table thead th"), (header, index) => {

      const cell = document.querySelector<HTMLElement>("#display-row-ae > td:nth-child(" + String(index + 1) + ")");

      return { cell: cell?.checkVisibility() ?? false, column: Array.from(header.classList).find((name) => name.startsWith("col-")) ?? "",
        header: header.checkVisibility() };
    }));

    assert.equal(shown[0]?.column, "col-name", "the name stands first");
    assert.deepEqual(shown.filter(({ cell, header }) => !cell || !header).map(({ column }) => column), ["col-key"], "the Key column alone is not rendered");
    assert.equal(await read(row, { selector: "#display-row-ae .ch-key" }, "display"), "none", "a display row's key cell, found by its own class, should hide");

    await openChannelEditor(row, "#display-row-abc");

    assert.notEqual(await read(row, { selector: "#channel-editor .channel-form" }, "display"), "none", "the editor's form should show");
  });
});
