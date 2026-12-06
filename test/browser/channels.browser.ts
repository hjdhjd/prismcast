/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channels.browser.ts: The Channels tab's table and its editor in the installed Google Chrome, where the page's own stylesheet decides what shows. The rows hold
 * what the page does that turns on a row or a control the sheet hides: the focus a carry hands to the nearest shown row, by a kit call, a Disable, a tag save and
 * an editor save under the Tags filter, the tag menu closing beside a row the filter hides, the Actions column's width and its heading's fill over a heading
 * beneath it, a cell Tab reaches standing clear of the column and a Tab through the open add form leaving the page's pan where it stands, the headings stuck
 * under the bar once the page scrolls and pans the table, at an upright tablet's width and at a phone's, and following the bar as it grows, the bar and the
 * tab's other blocks holding their place on a pan, the add form's Show Advanced Options labels, the editor's Reset and Revert on their own tabs, a control
 * Tab reaches standing above its foot and the room its content keeps clear for the foot, and the table at a phone's width.
 *
 * The page is served over the page-test catalog (test/helpers/catalog.helpers.ts), so the table holds the ae, abc, cnn and nbc rows in that order, and every
 * PrismCast value import is dynamic, after the swap. A row reaches a kit function the page calls from inside its own flows through pageModule, which imports the
 * module at the address the page's scripts import it from, so the call acts on the page's own instance.
 */

import type * as ChannelTableModule from "../../src/webui/kit/channelTable/channelTable.ts";
import { describe, test } from "node:test";
import type { BrowserRow } from "./browser.helpers.ts";
import type { ChannelTablePatch } from "../../src/routes/config/channels/table.shared.ts";
import type { HTTPRequest } from "puppeteer-core";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { PHONE, openChannelEditor, openRow, pageModule, settleFrames, showEveryColumn, useChrome } = await import("./browser.helpers.ts");
const { ACTIONS } = await import("../../src/routes/kit/clientActions.shared.ts");
const { buildChannelTablePatch } = await import("../../src/routes/config/channels/table.ts");
const { disablePredefinedChannels } = await import("../../src/config/channels/pageState.ts");
const { mutateChannels } = await import("../../src/config/channels/store/loadedChannels.ts");
const { EDITOR_FOOT_RING_ROOM } = await import("../../src/routes/styles/pages/channelEditor.ts");

const chrome = useChrome();

// A wide window, where the channel table's Actions column stands fixed at the window's end.
const WIDE = { height: 900, width: 1280 };

// The height the bar-grown row grows the bar by.
const BAR_GROWTH = 47;

// The most Tabs a row takes through a form's controls, one of Edit Channel's tabs or the Add New Channel card, past the number of controls each holds.
const MAX_FORM_STEPS = 60;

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
 * Opens the add form as a person does, through the Manage Channels menu's Add Channel.
 * @param row - The row, showing the Channels tab.
 */
async function openAddForm(row: BrowserRow): Promise<void> {

  await row.page.click("#manage-channels-btn");
  await row.page.click("[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]");
  await row.page.waitForFunction(() => document.getElementById("add-advanced")?.checkVisibility() ?? false);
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

  await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable/channelTable.js");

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

  await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable/channelTable.js");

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

    await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable/channelTable.js");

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

    await using kit = await pageModule<typeof ChannelTableModule>(row, "webui/kit/channelTable/channelTable.js");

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

  /* Reads the width of the Actions column, by abc's actions cell, and the inline end of the page's scroll padding, which keeps that much clear at the window's
   * end: first with the focus where the page leaves it, then with the focus placed with no scroll on abc's Sources button, a control in a cell outside the
   * column that every row shows with the first columns. The padding's initial value, auto, keeps no room.
   */
  const actionsRoom = async (row: BrowserRow): Promise<{ column: number; held: number; idle: number }> => row.page.evaluate((control) => {

    const padding = (): number => {

      const value = getComputedStyle(document.documentElement).scrollPaddingInlineEnd;

      return (value === "auto") ? 0 : parseFloat(value);
    };
    const idle = padding();

    document.querySelector<HTMLElement>(control)?.focus({ preventScroll: true });

    return { column: document.querySelector("#display-row-abc > td.col-actions")?.getBoundingClientRect().width ?? 0, held: padding(), idle };
  }, inRow("abc", ".sources-cell"));

  // Reads whether the page pans the table sideways, its content wider than the window.
  const pans = async (row: BrowserRow): Promise<boolean> => row.page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth);

  test("on a wide window the Actions column keeps the width the page's scroll keeps clear, and with every column shown a cell reached with Tab " +
    "stands clear of it", async () => {

    /* With the columns a person first sees, the table fits the window and the column holds its content's width, the spare width going to the other columns.
     * Then abc takes a name that runs past its column's room and every column Table options has on shows, so the page pans the table sideways beneath the
     * column, which stands fixed at the window's end. The page is panned so abc's Tags button stands beneath the column, as a scroll by the pointer can leave
     * it, the focus is placed on the Station ID button before it with no scroll, and one Tab moves it to the Tags button, which the page's scroll brings out
     * from under the column.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(WIDE);
    await row.load("/#channels");

    const first = await actionsRoom(row);

    assert.equal(await pans(row), false, "precondition: the table fits the window");
    assert.ok((first.column > 0) && (Math.abs(first.column - first.held) < 0.5), "with the first columns the Actions column keeps the width the page's " +
      "scroll keeps clear, " + JSON.stringify(first));
    assert.equal(first.idle, 0, "before a control in the table's cells holds the focus the page keeps no room clear at the window's end");

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "A Channel Whose Name Runs Past The Room Its Column Takes On A Wide Window" };
    });
    await row.load("/#channels");
    await showEveryColumn(row);
    await settleFrames(row);

    const every = await actionsRoom(row);

    assert.equal(await pans(row), true, "precondition: the page pans the table sideways");
    assert.ok(Math.abs(every.column - every.held) < 0.5, "with every column the Actions column keeps the width the page's scroll keeps clear, " +
      JSON.stringify(every));

    const beneath = await row.page.evaluate((tags, before, pinned) => {

      const button = document.querySelector(tags);
      const column = document.querySelector(pinned);

      if(!(button instanceof HTMLElement) || !column) {

        return 0;
      }

      window.scrollBy({ behavior: "instant", left: button.getBoundingClientRect().left - column.getBoundingClientRect().left - 20, top: 0 });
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

  test("at an upright tablet's width with every column on and the Add New Channel card open, a Tab through the card's controls leaves the page's sideways " +
    "scroll where it stands", async () => {

    /* Every column Table options has on shows, so the page pans the table, and the add form is opened as a person opens it. The focus is placed on the card's
     * first control with no scroll, at the page's start, and Tab walks the card's controls until the focus leaves it. The card stands inside the window beside
     * the table, so a Tab inside it that pans the page slides the table away beneath a person filling in the form.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport({ height: 1180, width: 820 });
    await row.load("/#channels");
    await showEveryColumn(row);
    await openAddForm(row);

    const range = await row.page.evaluate(() => {

      window.scrollTo({ behavior: "instant", left: 0, top: 0 });
      document.querySelector<HTMLElement>("#add-channel-form .provider-pill")?.focus({ preventScroll: true });

      return document.documentElement.scrollWidth - document.documentElement.clientWidth;
    });
    const panned: string[] = [];
    let reached = 0;
    let left = false;

    for(let step = 0; step < MAX_FORM_STEPS; step++) {

      /* eslint-disable no-await-in-loop -- Each Tab moves from the control the Tab before it reached. */
      await row.page.keyboard.press("Tab");
      await settleFrames(row);

      const reading = await row.page.evaluate(() => {

        const active = document.activeElement;

        return { inCard: (active !== null) && (document.getElementById("add-channel-form")?.contains(active) ?? false),
          name: active ? active.tagName.toLowerCase() + (active.id ? "#" + active.id : "") : "", scrolled: window.scrollX };
      });
      /* eslint-enable no-await-in-loop */

      if(!reading.inCard) {

        left = true;

        break;
      }

      reached++;

      if(Math.abs(reading.scrolled) > 0.5) {

        panned.push(reading.name + " stands with the page panned " + String(reading.scrolled) + " pixels.");
      }
    }

    assert.ok((range > 100) && (reached > 1) && left, "precondition: the page pans the table, and the Tabs walk the card's controls and leave it, " +
      JSON.stringify({ range, reached }));
    assert.deepEqual(panned, [], "no Tab inside the card pans the page");
  });

  test("at an upright tablet's width, with the table scrolled sideways beneath the fixed Actions column, the column's heading carries its cells' fill", async () => {

    /* Past a phone's width the Actions column stands fixed at the window's end, so the table's other headings pass beneath its heading as the page pans the
     * table sideways, as the other cells pass beneath its cells. Each cell of the column lays the card's surface over what passes beneath it, and so must the
     * heading, or the heading beneath shows through its words. The heading must carry the card's own surface, which is what hides the headings passing beneath
     * it, so its fill is read against the card's as well as a cell's, since a column with no fill at all leaves the heading's fill equal to a cell's. Every
     * column Table options has on shows, so the page pans the table, and the page is panned until the Tags heading stands beneath the Actions heading, as a
     * scroll by the pointer leaves it.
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

      window.scrollBy({ behavior: "instant", left: tags.getBoundingClientRect().left - heading.getBoundingClientRect().left, top: 0 });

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

  // Channels of the user's own, which run the table past the room the window leaves it.
  const addChannels = async (): Promise<void> => mutateChannels((data) => {

    for(let index = 1; index <= 40; index++) {

      data.channels["extra-" + String(index)] = { name: "Extra Channel " + String(index), url: "https://example.test/extra-" + String(index) };
    }
  });

  /**
   * Scrolls the page to the table's last row and pans it sideways by half the window, as a finger or a wheel leaves it, and reads the headings it then shows:
   * each heading whose middle stands in the window, and where the Actions column stands fixed, its heading and the headings clear of it, since the others pass
   * beneath it. Each must stand at the bar's foot, in line with its column's cells, and be what the page draws at its middle.
   * @param row - The row, showing the Channels tab with every column on.
   * @returns What each heading read does wrong, how far the page panned, how many headings were read, and whether the card's top stands above the bar's foot.
   */
  const readHeadings = async (row: BrowserRow): Promise<{ findings: string[]; panned: number; read: number; scrolledPast: boolean }> => {

    await row.page.evaluate(() => {

      document.querySelector(".channel-table tbody tr:last-child")?.scrollIntoView({ block: "end" });
      window.scrollBy({ behavior: "instant", left: document.documentElement.clientWidth / 2, top: 0 });
    });
    await settleFrames(row);

    return row.page.evaluate(() => {

      const bar = document.querySelector(".header")?.getBoundingClientRect();
      const card = document.querySelector(".channel-table-wrapper")?.getBoundingClientRect();
      const actions = document.querySelector(".channel-table th.col-actions");
      const cells = document.querySelector<HTMLTableRowElement>(".channel-table tbody tr:last-child");
      const width = document.documentElement.clientWidth;

      if(!bar || !card || !actions || !cells) {

        return { findings: ["The bar, the card, the Actions heading or the last row is missing."], panned: 0, read: 0, scrolledPast: false };
      }

      const fixed = getComputedStyle(actions).right === "0px";
      const headings = Array.from(document.querySelectorAll<HTMLTableCellElement>(".channel-table thead th")).filter((heading) => {

        const box = heading.getBoundingClientRect();
        const middle = box.left + (box.width / 2);

        return (box.width > 0) && (middle > 0) && (middle < width) && ((heading === actions) || !fixed || (middle < actions.getBoundingClientRect().left));
      });
      const findings = headings.flatMap((heading) => {

        const box = heading.getBoundingClientRect();
        const cell = cells.cells[heading.cellIndex]?.getBoundingClientRect();
        const hit = document.elementFromPoint(box.left + (box.width / 2), box.top + (box.height / 2));
        const name = heading.className || heading.textContent;

        return [
          ...((Math.abs(box.top - bar.bottom) > 0.5) ? [name + " stands " + String(box.top - bar.bottom) + " pixels off the bar's foot."] : []),
          ...((!cell || (Math.abs(box.left - cell.left) > 0.5)) ? [name + " stands apart from its column."] : []),
          ...(((hit === null) || !heading.contains(hit)) ? [name + " is not what the page draws at its middle."] : [])
        ];
      });

      return { findings, panned: window.scrollX, read: headings.length, scrolledPast: card.top < bar.bottom };
    });
  };

  test("at an upright tablet's width with every column on, after the page scrolls down and pans sideways, every shown heading stands under the bar, in line " +
    "with its column, and is what the page draws at its middle", async () => {

    /* Channels of the user's own run the table past the room the window leaves it, and every column Table options has on shows, so the table is wider than the
     * window and the page pans it. The fixed Actions heading is read with the headings clear of it.
     */
    await using row = await openRow(chrome());

    await addChannels();
    await row.page.setViewport({ height: 1180, width: 820 });
    await row.load("/#channels");
    await showEveryColumn(row);
    await settleFrames(row);

    const reading = await readHeadings(row);

    assert.ok((reading.read > 1) && (reading.panned > 0) && reading.scrolledPast, "precondition: the page scrolls past the card's top and pans the table, " +
      JSON.stringify(reading));
    assert.deepEqual(reading.findings, [], "every heading in the window stands under the bar, in line with its column, and is drawn");
  });

  test("at a phone's width with every column on, after the page scrolls down and pans sideways, every shown heading stands under the bar, in line with its " +
    "column, and is what the page draws at its middle, the Actions column scrolling with its row", async () => {

    /* At a phone's width the Actions column scrolls with its row, so after a pan of half the window its cells stand past the window's end, and its heading,
     * stuck under the bar with the rest of the heading row, must stand over them rather than at the window's edge, where it would read as apart from its column.
     */
    await using row = await openRow(chrome());

    await addChannels();
    await row.page.setViewport(PHONE);
    await row.load("/#channels");
    await showEveryColumn(row);
    await settleFrames(row);

    const reading = await readHeadings(row);
    const actionsPast = await row.page.evaluate(() => (document.querySelector(".channel-table tbody tr:last-child > td.col-actions")?.getBoundingClientRect().left ??
      0) > document.documentElement.clientWidth);

    assert.ok((reading.read > 1) && (reading.panned > 0) && reading.scrolledPast && actionsPast, "precondition: the page scrolls past the card's top and pans the " +
      "table, its Actions cells past the window's end, " + JSON.stringify({ actionsPast, reading }));
    assert.deepEqual(reading.findings, [], "every heading in the window stands under the bar, in line with its column, and is drawn");
  });

  test("on a sideways pan the bar and every block the Channels tab shows beside the table's card and its cap, the Add New Channel card and the Profile " +
    "Reference panel open among them, hold their place and stand inside the window", async () => {

    /* Every column Table options has on shows, so the page pans the table, and the Add New Channel card and the Profile Reference panel are opened as a person
     * opens them. The blocks are read from the page as it is laid out rather than from a list: each shown child of the tab's panel, a child holding the card
     * giving way to its own shown children, but for the card and the cap, which pan with the table. The bar and each block must stand where they stood once the
     * page has panned as far as it pans, and inside the window before the pan and after it.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport({ height: 1180, width: 820 });
    await row.load("/#channels");
    await showEveryColumn(row);
    await openAddForm(row);
    await row.page.click("#add-channel-form [data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]");
    await row.page.waitForFunction(() => document.getElementById("profile-reference")?.checkVisibility() ?? false);

    // Reads the bar and each block, by its tag, its id and its classes, with its sides in the window, and how far the page pans.
    const read = async (): Promise<{ blocks: { left: number; name: string; right: number }[]; range: number; width: number }> => {

      await settleFrames(row);

      return row.page.evaluate(() => {

        const card = document.querySelector(".channel-table-wrapper");
        const panel = document.querySelector(".tab-panel:has(.channel-table-wrapper)");
        const width = document.documentElement.clientWidth;
        const laidOut = (parent: Element): Element[] => Array.from(parent.children).filter((child) => child.checkVisibility()).flatMap((child) => {

          if((card !== null) && (child !== card) && child.contains(card)) {

            return laidOut(child);
          }

          return ((child === card) || child.matches(".channel-table-cap")) ? [] : [child];
        });
        const named = (block: Element): string => block.tagName.toLowerCase() + (block.id ? "#" + block.id : "") + Array.from(block.classList, (name) => "." + name)
          .join("");
        const blocks = [ document.querySelector(".header"), ...(panel ? laidOut(panel) : []) ].filter((block) => block !== null);

        const sides = (block: Element): { left: number; name: string; right: number } => ({ left: block.getBoundingClientRect().left, name: named(block),
          right: block.getBoundingClientRect().right });

        return { blocks: blocks.map(sides), range: document.documentElement.scrollWidth - width, width };
      });
    };

    // The blocks of a reading that run past a side of the window.
    const runsPast = ({ blocks, width }: Awaited<ReturnType<typeof read>>): string[] => blocks.filter(({ left, right }) => (left < -0.5) || (right > (width + 0.5)))
      .map(({ name }) => name + " runs past the window.");

    await row.page.evaluate(() => { window.scrollTo({ behavior: "instant", left: 0, top: 0 }); });

    const before = await read();

    await row.page.evaluate((left) => { window.scrollTo({ behavior: "instant", left, top: 0 }); }, before.range);

    const after = await read();
    const moved = before.blocks.filter(({ left }, index) => !(Math.abs((after.blocks[index]?.left ?? Number.NaN) - left) <= 0.5))
      .map(({ name }) => name + " moved with the pan.");

    assert.ok((before.range > 100) && [ "div#add-channel-form", "div#profile-reference" ].every((block) => before.blocks.some(({ name }) => name.startsWith(block))),
      "precondition: the page pans the table, and the blocks read hold the open add form and Profile Reference panel, " + JSON.stringify(before));
    assert.deepEqual([ ...runsPast(before), ...moved, ...runsPast(after) ], [], "the bar and every block beside the table hold their place inside the window");
  });

  test("the bar grown taller moves the stuck headings down with it", async () => {

    /* The page is scrolled past the card's top, so the heading row stands stuck under the bar, and then the bar grows by a block appended to it, as chips that
     * wrap onto a line of their own grow it. The page measures the bar as it grows, so the heading row moves down to the bar's new foot rather than standing
     * under it.
     */
    await using row = await openRow(chrome());

    await addChannels();
    await row.page.setViewport(WIDE);
    await row.load("/#channels");

    // Reads the bar's foot and the first heading's top, and whether the page draws the heading row at the heading's middle.
    const stuck = async (): Promise<{ bar: number; drawn: boolean; heading: number }> => {

      await settleFrames(row);
      await settleFrames(row);

      return row.page.evaluate(() => {

        const heading = document.querySelector(".channel-table thead th")?.getBoundingClientRect();
        const hit = heading ? document.elementFromPoint(heading.left + (heading.width / 2), heading.top + (heading.height / 2)) : null;

        return { bar: document.querySelector(".header")?.getBoundingClientRect().bottom ?? 0, drawn: (hit?.closest("thead") ?? null) !== null,
          heading: heading?.top ?? 0 };
      });
    };

    await row.page.evaluate(() => { document.querySelector(".channel-table tbody tr:last-child")?.scrollIntoView({ block: "end" }); });

    const first = await stuck();

    assert.ok((Math.abs(first.heading - first.bar) < 0.5) && first.drawn, "precondition: the heading row stands stuck under the bar, " + JSON.stringify(first));

    await row.page.evaluate((height) => {

      const block = document.createElement("div");

      block.style.cssText = "flex: 0 0 100%; height: " + String(height) + "px;";
      document.querySelector(".header")?.append(block);
    }, BAR_GROWTH);

    const grown = await stuck();

    assert.ok(grown.bar >= (first.bar + BAR_GROWTH - 0.5), "precondition: the bar grew, " + JSON.stringify({ first, grown }));
    assert.ok((Math.abs(grown.heading - grown.bar) < 0.5) && grown.drawn, "the heading row moved down to the grown bar's foot, " + JSON.stringify({ first, grown }));
  });
});

describe("channels/addForm: the Show Advanced Options toggle in Chrome", () => {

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

      for(let step = 0; step < MAX_FORM_STEPS; step++) {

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

  test("at a phone's width Edit Channel's content keeps clear at its foot the foot's height past one line and the ring's room, and another dialog's content " +
    "keeps no room there", async () => {

    /* The editor's content scrolls the form, so the room a control the keys reach keeps above the foot is the content's own bottom scroll padding: the foot's
     * measured height and the ring's room. abc carries a change of its own, so Details' foot holds Revert to Defaults, and in a phone's narrow dialog the
     * closing pair takes a line beneath it, so the room is read against a foot taller than one line. Manage Tags is a wizard dialog of its own and holds no
     * editor, so its content keeps no room at its foot. The padding's initial value, auto, keeps no room.
     */
    await using row = await openRow(chrome());

    const padding = async (content: string): Promise<number> => row.page.evaluate((selector) => {

      const box = document.querySelector(selector);
      const value = box ? getComputedStyle(box).scrollPaddingBottom : "";

      return (value === "auto") ? 0 : parseFloat(value);
    }, content);

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "ABC Custom Name" };
    });
    await row.page.setViewport(PHONE);
    await row.load("/#channels");
    await openChannelEditor(row, "#display-row-abc");
    await settleFrames(row);

    const foot = await row.page.evaluate((form) => ({ height: document.querySelector(form + " .form-buttons")?.getBoundingClientRect().height ?? 0,
      lines: new Set(Array.from(document.querySelectorAll(form + " .form-buttons button"), (button) => button.getBoundingClientRect())
        .filter(({ height }) => height > 0).map(({ top }) => Math.round(top))).size }), FORM);
    const editor = await padding("#channel-editor-content");

    assert.ok(foot.lines > 1, "precondition: the foot stands past one line, " + JSON.stringify(foot));
    assert.ok(Math.abs(editor - (foot.height + parseFloat(EDITOR_FOOT_RING_ROOM))) < 0.5, "Edit Channel's content keeps the foot's height and the ring's room " +
      "clear at its foot, " + JSON.stringify({ editor, foot }));

    await row.load("/#channels");
    await row.page.click("#manage-channels-btn");
    await row.page.click("[data-click-action=\"" + ACTIONS.openTagManager + "\"]");
    await row.page.waitForFunction(() => (document.getElementById("tag-manager-modal") as HTMLDialogElement | null)?.open ?? false);

    assert.equal(await padding("#tag-manager-modal .wizard-content"), 0, "Manage Tags' content keeps no room at its foot");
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
