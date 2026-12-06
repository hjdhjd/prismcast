/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.browser.ts: The page's menus in the installed Google Chrome. The rows hold what the DOM tier's stand-in leaves to the browser: a press outside that closes
 * a menu and still lands, the anchor placement that keeps a menu beside its button through a scroll of the kit's distance and flips it for want of room, a row
 * menu moved to another row by one press and closed by a second, by a pointer and by a key, a menu opened and a sort pressed from a heading stuck under the bar, a
 * menu kept beside a row a patch rebuilt and closed by a page scroll past the distance after it, the first focus a key's open places, and a menu kept inside the
 * window, on the side of its button with more room, in a short window, in a wide one and at a phone's width, the bar's streams list among them with long names, a
 * menu on a phone held sideways that stops short of the tab bar under its button and takes the room above its button when it opens there, the shared rule's own
 * placement holding no menu the page holds when each tries it first, as Safari tries it, and what Chrome's accessibility tree tells a screen reader of the bar's
 * counts, of each menu's role and name and of a row menu's button's state. The scroll close is held by its own rows: a sideways pan of the page past the
 * distance closes the tag menu and saves its change, a page scroll past it closes a bar menu, and a menu a key opened as it closed another, while a scroll
 * inside a menu, the Logs viewer's scrolling, the browser's clamp as Show None hides the rows and the page's own scroll to a re-sorted row's carried focus each
 * leave a menu open. Every row reads the page as it stands, and opens its menus by presses through Chrome's own keyboard and pointer but the streams list's row
 * and the row of each menu's own placement, which press in the page.
 */

import type * as ComponentsModule from "../../src/routes/kit/components.shared.ts";
import type * as HandlersModule from "../../src/webui/status/handlers.ts";
import type * as RenderModule from "../../src/webui/kit/render.ts";
import type { AccessibleReading, BrowserRow } from "./browser.helpers.ts";
import { MENU_EDGE_ROOM, MENU_GAP } from "../../src/routes/styles/components/menus.ts";
import { PHONE, openRow, pageModule, plantStylesheet, readAccessible, settleFrames, showEveryColumn, useChrome } from "./browser.helpers.ts";
import { createInitialStreamStatus, emitChannelUpdate, emitStreamAdded, emitStreamRemoved, emitSystemStatusChanged, getStatusSnapshot } from
  "../../src/streaming/statusEmitter.ts";
import { describe, test } from "node:test";
import { ACTIONS } from "../../src/routes/kit/clientActions.shared.ts";
import { CHANNEL_MENU_IDS } from "../../src/routes/config/channels/menus.shared.ts";
import type { JSHandle } from "puppeteer-core";
import { LOGIN_ALERT_MENU } from "../../src/routes/root/loginAlert.shared.ts";
import { MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { MENU_SCROLL_CLOSE_DISTANCE } from "../../src/webui/kit/dropdowns.ts";
import { STREAM_MENU } from "../../src/routes/root/streamMenu.shared.ts";
import assert from "node:assert/strict";
import { buildChannelTablePatch } from "../../src/routes/config/channels/table.ts";
import { markSignInNeedsLogin } from "../../src/config/services/health/signInHealth.ts";
import { mutateChannels } from "../../src/config/channels/store/loadedChannels.ts";
import { renderLoginAlert } from "../../src/routes/root/loginAlert.ts";

const chrome = useChrome();

// The inline tag menu and the More menu, each one menu every row shares.
const TAG_MENU = "inline-tag-portal";
const MORE_MENU = CHANNEL_MENU_IDS.more;

// The Tags header's button that opens the tag filter's menu.
const TAG_FILTER = ".btn-tag-filter";

// A tablet's window held upright, just past a phone's width.
const TABLET = { height: 920, width: 768 };

// A small phone held sideways, a window short enough that the tab bar floating above its foot takes much of it.
const PHONE_SIDEWAYS = { height: 375, width: 667 };

/**
 * A menu's place against a control, read in the page: whether the menu is open, its box's offsets from the control's, each rounded to the pixel, and whether one
 * of its sides stands at the control's own, the left side where it opens rightward and the right side where it flips leftward for want of room.
 */
interface Placement {

  // Whether the menu is open.
  readonly open: boolean;

  // The control's top edge less the menu's bottom edge, positive while the menu stands above the control.
  readonly over: number;

  // Whether the menu's left side stands at the control's left side, or its right side at the control's right side.
  readonly sides: boolean;

  // The control's top edge in the window.
  readonly top: number;

  // The menu's top edge less the control's bottom edge, positive while the menu stands below the control.
  readonly under: number;
}

/**
 * A menu's box against the window, read in the page: the room between each of its sides and the window's edge on that side, negative where the menu runs past
 * the edge, and whether its content is taller than its box, so it scrolls inside itself.
 */
interface WindowBox {

  // The room under the menu's bottom side.
  readonly bottom: number;

  // The room beside the menu's left side.
  readonly left: number;

  // The room beside the menu's right side.
  readonly right: number;

  // Whether the menu's content is taller than its box.
  readonly scrolls: boolean;

  // The room above the menu's top side.
  readonly top: number;
}

/**
 * The selector of a channel row's tags button, which fills its cell, or of its More button.
 * @param key - The channel's key.
 * @param control - The control.
 * @returns The selector.
 */
function rowControl(key: string, control: "more" | "tags"): string {

  return "#display-row-" + key + ((control === "tags") ? " .col-tags .editable-cell-button" : " [data-click-action=\"" + ACTIONS.toggleMoreMenu + "\"]");
}

/**
 * Loads the Channels tab with the Tags column shown, as its column picker leaves it, since the page hides the column until a person shows it.
 * @param row - The row.
 */
async function loadChannels(row: BrowserRow): Promise<void> {

  await row.load("/#channels");
  await row.page.evaluate(() => {

    document.querySelector(".channel-table")?.classList.remove("hide-col-tags");
  });
}

/**
 * Reads the keys of the channel rows the table shows, in the order it shows them.
 * @param row - The row.
 * @returns The keys.
 */
async function shownKeys(row: BrowserRow): Promise<string[]> {

  return row.page.evaluate(() => Array.from(document.querySelectorAll<HTMLElement>(".channel-table tbody tr[id^=\"display-row-\"]"))
    .filter((tableRow) => tableRow.checkVisibility()).map((tableRow) => tableRow.id.replace(/^display-row-/, "")));
}

/**
 * Reads a menu's place against a control, once the browser has placed it.
 * @param row - The row.
 * @param menu - The menu's id.
 * @param control - The control's selector.
 * @returns The placement.
 */
async function placement(row: BrowserRow, menu: string, control: string): Promise<Placement> {

  await settleFrames(row);

  return row.page.evaluate((menuId, selector) => {

    const menuElement = document.getElementById(menuId);
    const menuBox = menuElement?.getBoundingClientRect();
    const controlBox = document.querySelector(selector)?.getBoundingClientRect();

    return { open: menuElement?.matches(":popover-open") ?? false, over: Math.round((controlBox?.top ?? 0) - (menuBox?.bottom ?? 0)),
      sides: (Math.round(menuBox?.left ?? 0) === Math.round(controlBox?.left ?? 0)) || (Math.round(menuBox?.right ?? 0) === Math.round(controlBox?.right ?? 0)),
      top: Math.round(controlBox?.top ?? 0), under: Math.round((menuBox?.top ?? 0) - (controlBox?.bottom ?? 0)) };
  }, menu, control);
}

/**
 * Reads whether a menu is open.
 * @param row - The row.
 * @param menu - The menu's id.
 * @returns Whether it is.
 */
async function menuOpen(row: BrowserRow, menu: string): Promise<boolean> {

  return row.page.evaluate((menuId) => document.getElementById(menuId)?.matches(":popover-open") ?? false, menu);
}

/**
 * Makes the page's reader of a menu's box against the window, each room rounded to the pixel, which a row calls in the page with the menu's id, so a row that
 * opens a menu and reads it in one turn of the page reads its box as every other row does.
 * @param row - The row, its page loaded.
 * @returns The reader, as a handle the caller disposes.
 */
async function boxReader(row: BrowserRow): Promise<JSHandle<(menuId: string) => WindowBox>> {

  return row.page.evaluateHandle(() => (menuId: string): WindowBox => {

    const menuElement = document.getElementById(menuId);
    const box = menuElement?.getBoundingClientRect();
    const width = document.documentElement.clientWidth;

    return { bottom: Math.round(window.innerHeight - (box?.bottom ?? 0)), left: Math.round(box?.left ?? 0), right: Math.round(width - (box?.right ?? 0)),
      scrolls: (menuElement?.scrollHeight ?? 0) > (menuElement?.clientHeight ?? 0), top: Math.round(box?.top ?? 0) };
  });
}

/**
 * Reads a menu's box against the window, once the browser has placed it, each room rounded to the pixel.
 * @param row - The row.
 * @param menu - The menu's id.
 * @returns The box.
 */
async function windowBox(row: BrowserRow, menu: string): Promise<WindowBox> {

  await settleFrames(row);

  await using read = await boxReader(row);

  return await row.page.evaluate((reader, menuId) => reader(menuId), read, menu);
}

/**
 * Brings a control into the window as a person's scroll would, its middle at a fraction of the window's height, and at the start, the middle or the end of a
 * sideways scroller holding it.
 * @param row - The row.
 * @param control - The control's selector.
 * @param options - Where the control stands.
 * @param options.height - The fraction of the window's height its middle stands at.
 * @param options.inline - Where it stands in a sideways scroller, as scrollIntoView takes it.
 */
async function standControl(row: BrowserRow, control: string, { height, inline }: { readonly height: number; readonly inline: ScrollLogicalPosition }):
Promise<void> {

  await row.page.$eval(control, (button, fraction, mode) => {

    button.scrollIntoView({ block: "center", inline: mode });

    const box = button.getBoundingClientRect();

    window.scrollBy(0, ((box.top + box.bottom) / 2) - (fraction * window.innerHeight));
  }, height, inline);
  await settleFrames(row);
}

/**
 * Scrolls the page at once, as a person's scroll lands, and reads how far it moved on each axis, once the browser has delivered the scroll's event.
 * @param row - The row.
 * @param by - The pixels to scroll on each axis.
 * @param by.left - Sideways, rightward when positive.
 * @param by.top - Down when positive.
 * @returns The pixels the page moved on each axis.
 */
async function scrollPage(row: BrowserRow, { left, top }: { readonly left: number; readonly top: number }): Promise<{ left: number; top: number }> {

  const moved = await row.page.evaluate((x, y) => {

    const [ fromLeft, fromTop ] = [ window.scrollX, window.scrollY ];

    window.scrollBy({ behavior: "instant", left: x, top: y });

    return { left: window.scrollX - fromLeft, top: window.scrollY - fromTop };
  }, left, top);

  await settleFrames(row);

  return moved;
}

/**
 * The least room between a menu's box and the window's edge, over every side of the box.
 * @param box - The box.
 * @returns The room.
 */
function edgeRoom(box: WindowBox): number {

  return Math.min(box.bottom, box.left, box.right, box.top);
}

describe("the page's menus in Chrome", () => {

  test("a menu opens on a press, closes on its second press, on Escape with the focus back on its button, and on a press outside that still lands", async () => {

    await using row = await openRow(chrome());

    const open = async (): Promise<boolean> => menuOpen(row, "manage-channels-menu");

    await row.load("/#channels");
    await row.page.click("#manage-channels-btn");

    assert.equal(await open(), true, "a press opens the menu");

    await row.page.click("#manage-channels-btn");

    assert.equal(await open(), false, "a second press closes it");

    await row.page.click("#manage-channels-btn");
    await row.page.keyboard.press("ArrowDown");

    assert.equal(await row.page.evaluate(() => document.getElementById("manage-channels-menu")?.contains(document.activeElement) ?? false), true,
      "precondition: the focus stands in the menu");

    await row.page.keyboard.press("Escape");

    assert.deepEqual({ focus: await row.page.evaluate(() => document.activeElement?.id), open: await open() }, { focus: "manage-channels-btn", open: false },
      "Escape closes it and gives the focus back to its button");

    await row.page.click("#manage-channels-btn");
    await row.page.click(".tab-btn[data-category=\"logs\"]");

    assert.deepEqual({ open: await open(), tab: await row.page.evaluate((attribute) => document.documentElement.getAttribute(attribute), MAIN_TAB_GROUP.attribute) },
      { open: false, tab: "logs" }, "a press outside closes it and still lands on the control it meets");
  });

  test("a menu follows its button through a scroll of the table by the kit's distance, closes at one pixel past it, and flips above a button near the " +
    "window's lower edge", async () => {

    /* The page scrolls the Channels subtab's table, so the scroll that moves a row's button is the page's, and the heading row stays stuck under the bar as it
     * does. A row a few down is scrolled to just under the heading row, well above the window's middle, so its menu has its room beneath it, and the page then
     * scrolls back by the distance, which moves the button down, clear of the heading row, and then by one pixel more.
     */
    await using row = await openRow(chrome());

    await loadChannels(row);

    const keys = await shownKeys(row);
    const more = rowControl(keys[6] ?? "", "more");

    const stood = await row.page.$eval(more, (button) => {

      const bar = (): number => document.querySelector(".header")?.getBoundingClientRect().bottom ?? 0;
      const heading = document.querySelector(".channel-table thead th");

      window.scrollBy({ behavior: "instant", left: 0, top: button.getBoundingClientRect().top - bar() - (heading?.getBoundingClientRect().height ?? 0) - 12 });

      return { bar: bar(), heading: heading?.getBoundingClientRect().top ?? 0, middle: window.innerHeight / 2, top: button.getBoundingClientRect().top };
    });

    assert.ok((Math.abs(stood.heading - stood.bar) < 0.5) && (stood.top < (stood.middle / 2)), "precondition: the button stands just under the heading row " +
      "stuck under the bar, well above the window's middle, " + JSON.stringify(stood));

    await row.page.click(more);

    const opened = await placement(row, MORE_MENU, more);

    assert.deepEqual({ open: opened.open, sides: opened.sides, under: opened.under }, { open: true, sides: true, under: MENU_GAP },
      "precondition: the menu opens under its button at the drawn distance");

    await scrollPage(row, { left: 0, top: -MENU_SCROLL_CLOSE_DISTANCE });

    const scrolled = await placement(row, MORE_MENU, more);

    assert.equal(scrolled.top - opened.top, MENU_SCROLL_CLOSE_DISTANCE, "precondition: the scroll moved the button by the distance");
    assert.deepEqual({ open: scrolled.open, sides: scrolled.sides, under: scrolled.under }, { open: true, sides: true, under: MENU_GAP },
      "the menu stays open and keeps its place under its button");

    const past = await scrollPage(row, { left: 0, top: -1 });

    assert.deepEqual({ moved: past.top, open: await menuOpen(row, MORE_MENU) }, { moved: -1, open: false }, "one pixel more closes it");

    // The window's lower edge is drawn just under the first row's button, with the page at its top, which leaves the menu no room below it.
    const first = rowControl(keys[0] ?? "", "more");
    const bottom = await row.page.$eval(first, (button) => {

      window.scrollTo(0, 0);

      return Math.ceil(button.getBoundingClientRect().bottom);
    });

    await row.page.setViewport({ height: bottom + 8, width: 1280 });
    await row.page.click(first);

    const flipped = await placement(row, MORE_MENU, first);

    assert.equal(flipped.open, true, "precondition: the press opens the menu");
    assert.ok(flipped.over >= 0, "near the window's lower edge the menu opens above its button, " + JSON.stringify(flipped));
  });

  test("the tag menu moves to another row in one press and saves the first row's change, and a second press on the cell it is open for closes it", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    /* The menu opens under the lower row, so the upper row's cell stands clear of it for the press that moves it. The page scrolls the lower row's button well
     * above the window's middle, so the whole menu, a row for each tag, has its room beneath it, and the upper row's button stands clear of the heading row.
     */
    const keys = await shownKeys(row);
    const [ upper, lower ] = [ keys[0] ?? "", keys[4] ?? "" ];

    await standControl(row, rowControl(lower, "tags"), { height: 0.35, inline: "nearest" });

    const stood = await row.page.evaluate((upperButton, lowerButton) => ({

      heading: document.querySelector(".channel-table thead th")?.getBoundingClientRect().bottom ?? 0,
      lower: document.querySelector(lowerButton)?.getBoundingClientRect().bottom ?? 0,
      middle: window.innerHeight / 2,
      upper: document.querySelector(upperButton)?.getBoundingClientRect().top ?? 0
    }), rowControl(upper, "tags"), rowControl(lower, "tags"));

    assert.ok((stood.upper > stood.heading) && (stood.lower < (stood.middle - 40)), "precondition: the upper button stands clear of the heading row and the " +
      "lower one well above the window's middle, " + JSON.stringify(stood));

    // A press at the cell's corner, away from the button's own box, which the button's press area covers.
    const corner = await row.page.$eval("#display-row-" + lower + " .col-tags", (cell) => {

      const box = cell.getBoundingClientRect();

      return { x: box.left + 3, y: box.top + 3 };
    });

    await row.page.mouse.click(corner.x, corner.y);

    assert.equal(await menuOpen(row, TAG_MENU), true, "a press at the tags cell's corner opens the menu");
    assert.equal((await placement(row, TAG_MENU, rowControl(lower, "tags"))).under, MENU_GAP, "precondition: the menu opens under the lower row");

    const box = await row.page.$("#" + TAG_MENU + " .inline-tag-checkbox:not(:checked)");
    const tag = await box?.evaluate((input) => input.getAttribute("data-tag")) ?? "";

    assert.notEqual(tag, "", "precondition: the menu offers a tag the lower row lacks");

    await box?.click();
    await row.page.click(rowControl(upper, "tags"));

    const moved = await placement(row, TAG_MENU, rowControl(upper, "tags"));

    assert.deepEqual({ open: moved.open, sides: moved.sides, under: moved.under }, { open: true, sides: true, under: MENU_GAP },
      "one press moves the menu under the upper row's button");
    const named = await row.page.evaluate((menuId) => Array.from(document.querySelectorAll("[popovertarget=\"" + menuId + "\"]"), (control) => control.closest("tr")?.id),
      TAG_MENU);

    assert.deepEqual(named, ["display-row-" + upper], "the upper row's button alone names the menu");

    await row.page.waitForFunction((selector, wanted) => (document.querySelector(selector)?.getAttribute("data-tags") ?? "").split(",").includes(wanted), {},
      "#display-row-" + lower + " .col-tags", tag);

    await row.page.click(rowControl(upper, "tags"));

    assert.equal(await menuOpen(row, TAG_MENU), false, "a second press on the button the menu is open for closes it");
  });

  test("a press on the tag filter's button and inside its menu leaves the table's sort as it was", async () => {

    await using row = await openRow(chrome());

    const sort = async (): Promise<(string | null)[]> => row.page.$eval(".channel-table", (table) => [ table.getAttribute("data-sort-field"),
      table.getAttribute("data-sort-dir") ]);

    await loadChannels(row);

    const before = await sort();

    await row.page.click(".btn-tag-filter");

    assert.equal(await menuOpen(row, "tag-filter-menu"), true, "precondition: the press opens the menu");
    assert.deepEqual(await sort(), before, "the press on the funnel leaves the sort");

    await row.page.click("#tag-filter-menu .tag-filter-checkbox");
    await row.page.click("#tag-filter-toggle");

    assert.deepEqual(await sort(), before, "and so do presses inside the menu");
  });

  test("a menu opened from a heading stuck under the bar opens at its button, and a sort pressed from one sorts", async () => {

    /* The page is scrolled past the card's top, so the heading row stands stuck under the bar. The Tags filter's button and Table options are each pressed
     * where the page draws them, and each menu opens under its button at the drawn distance; then the Name heading's label is pressed where the page draws it,
     * and the table sorts by it.
     */
    await using row = await openRow(chrome());

    await loadChannels(row);
    await row.page.evaluate(() => {

      const card = document.querySelector(".channel-table-wrapper")?.getBoundingClientRect();

      window.scrollBy({ behavior: "instant", left: 0, top: (card?.top ?? 0) - (document.querySelector(".header")?.getBoundingClientRect().bottom ?? 0) + 300 });
    });
    await settleFrames(row);

    // Reads where a control the heading row holds stands, whether the page draws it at its middle, and whether its heading stands stuck under the bar.
    const stuckControl = async (control: string): Promise<{ drawn: boolean; stuck: boolean; x: number; y: number }> => row.page.$eval(control, (element) => {

      const box = element.getBoundingClientRect();
      const heading = element.closest("th")?.getBoundingClientRect();
      const hit = document.elementFromPoint(box.left + (box.width / 2), box.top + (box.height / 2));

      return { drawn: (hit !== null) && element.contains(hit),
        stuck: Math.abs((heading?.top ?? 0) - (document.querySelector(".header")?.getBoundingClientRect().bottom ?? 0)) < 0.5, x: box.left + (box.width / 2),
        y: box.top + (box.height / 2) };
    });

    for(const [ menu, control ] of [ [ CHANNEL_MENU_IDS.tagFilter, TAG_FILTER ], [ "column-picker-menu", ".btn-col-picker" ] ] as const) {

      /* eslint-disable no-await-in-loop -- Each menu opens on the page the one before it left. */
      const at = await stuckControl(control);

      assert.ok(at.stuck && at.drawn, "precondition: " + control + " stands in the heading row stuck under the bar, " + JSON.stringify(at));

      await row.page.mouse.click(at.x, at.y);

      const opened = await placement(row, menu, control);

      assert.deepEqual({ open: opened.open, sides: opened.sides, under: opened.under }, { open: true, sides: true, under: MENU_GAP },
        "the " + menu + " menu opens under its button at the drawn distance");

      await row.page.keyboard.press("Escape");
      /* eslint-enable no-await-in-loop */
    }

    const sort = async (): Promise<(string | null)[]> => row.page.$eval(".channel-table", (table) => [ table.getAttribute("data-sort-field"),
      table.getAttribute("data-sort-dir"), table.querySelector("th.col-name")?.getAttribute("aria-sort") ?? null ]);
    const label = await stuckControl(".channel-table th.col-name .sort-label");
    const before = await sort();

    assert.ok(label.stuck && label.drawn, "precondition: the Name heading's label stands stuck under the bar, " + JSON.stringify(label));

    await row.page.mouse.click(label.x, label.y);
    await settleFrames(row);

    const after = await sort();

    assert.notDeepEqual(after, before, "the press sorts the table");
    assert.equal(after[0], "name", "by the Name column, " + JSON.stringify({ after, before }));
    assert.equal(after[2], (after[1] === "asc") ? "ascending" : "descending", "and the Name heading names the order");
  });

  test("a patch rebuilds the row under the open tag menu and under the open More menu, each stands open beside the rebuilt row's control, and a page scroll " +
    "past the kit's distance then closes it", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    // The status stream's snapshot has landed once the health panel's state line leaves Connecting, so the patch the server sends next reaches the page.
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    const [key] = await shownKeys(row);

    for(const [ menu, control ] of [ [ TAG_MENU, rowControl(key ?? "", "tags") ], [ MORE_MENU, rowControl(key ?? "", "more") ] ] as const) {

      // eslint-disable-next-line no-await-in-loop -- Each menu opens on the page the one before it left.
      await row.page.click(control);
      // eslint-disable-next-line no-await-in-loop -- The control is kept before the patch replaces it.
      await row.page.$eval(control, (button) => {

        (window as unknown as { harnessOld: Element }).harnessOld = button;
      });

      emitChannelUpdate(buildChannelTablePatch([key ?? ""]));

      // eslint-disable-next-line no-await-in-loop -- The menu is read once the patch has rebuilt the row.
      await row.page.waitForFunction(() => !(window as unknown as { harnessOld: Element }).harnessOld.isConnected);

      // eslint-disable-next-line no-await-in-loop -- The menu is read as the browser places it against the rebuilt control.
      const rebuilt = await placement(row, menu, control);

      assert.deepEqual({ open: rebuilt.open, sides: rebuilt.sides, under: rebuilt.under }, { open: true, sides: true, under: MENU_GAP },
        "the " + menu + " menu stands open under the rebuilt row's control at the drawn distance");

      // eslint-disable-next-line no-await-in-loop -- The menu closes before the next one opens.
      const moved = await scrollPage(row, { left: 0, top: MENU_SCROLL_CLOSE_DISTANCE + 1 });

      // eslint-disable-next-line no-await-in-loop -- The menu is read once the scroll has landed.
      assert.deepEqual({ moved: moved.top, open: await menuOpen(row, menu) }, { moved: MENU_SCROLL_CLOSE_DISTANCE + 1, open: false },
        "a page scroll past the distance closes the " + menu + " menu its rebuilt row's control holds");
    }
  });

  test("the tag menu opened by Enter on a row's tags button has its first box focused", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    const [key] = await shownKeys(row);

    await row.page.focus(rowControl(key ?? "", "tags"));
    await row.page.keyboard.press("Enter");
    await settleFrames(row);

    assert.equal(await menuOpen(row, TAG_MENU), true, "precondition: Enter opens the menu");
    assert.equal(await row.page.evaluate((menuId) => document.activeElement === document.querySelector("#" + menuId + " .inline-tag-checkbox"), TAG_MENU), true,
      "the menu's first box holds the focus");
  });

  test("with the tag menu open for one row and a change in it, Enter on another row's tags button moves the menu to that row in one press, saves the first " +
    "row's change and focuses the menu's first box", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    const keys = await shownKeys(row);
    const [ first, second ] = [ keys[0] ?? "", keys[1] ?? "" ];
    const firstBoxFocused = async (): Promise<boolean> => row.page.evaluate((menuId) => document.activeElement === document.querySelector("#" + menuId +
      " .inline-tag-checkbox"), TAG_MENU);

    await row.page.$eval(rowControl(second, "tags"), (button) => {

      button.scrollIntoView({ block: "center" });
    });

    // Every press is a key's, since a pointer's press on another row closes the menu before the row's handler runs, and the handler's own hide of the menu open
    // for another row is then the one path to the first row's save.
    await row.page.focus(rowControl(first, "tags"));
    await row.page.keyboard.press("Enter");
    await settleFrames(row);

    assert.equal(await firstBoxFocused(), true, "precondition: Enter opens the menu for the first row with its first box focused");

    await row.page.keyboard.press("Space");

    const change = await row.page.$eval("#" + TAG_MENU + " .inline-tag-checkbox", (input) => ({ checked: (input as HTMLInputElement).checked,
      tag: input.getAttribute("data-tag") ?? "" }));

    await row.page.focus(rowControl(second, "tags"));

    assert.equal(await menuOpen(row, TAG_MENU), true, "precondition: the menu stays open while the focus stands on the second row's button");

    await row.page.keyboard.press("Enter");

    const moved = await placement(row, TAG_MENU, rowControl(second, "tags"));

    assert.deepEqual({ open: moved.open, sides: moved.sides, under: moved.under }, { open: true, sides: true, under: MENU_GAP },
      "one press moves the menu under the second row's button");
    assert.deepEqual(await row.page.evaluate((menuId) => Array.from(document.querySelectorAll("[popovertarget=\"" + menuId + "\"]"),
      (control) => control.closest("tr")?.id), TAG_MENU), ["display-row-" + second], "the second row's button alone names the menu");
    assert.equal(await firstBoxFocused(), true, "the menu's first box holds the focus");

    await row.page.waitForFunction((selector, { checked, tag }) => (document.querySelector(selector)?.getAttribute("data-tags") ?? "").split(",")
      .includes(tag) === checked, {}, "#display-row-" + first + " .col-tags", change);
  });

  test("the Tags filter's menu and a row's tag menu, each taller than a short window's room, open on the side of their button with more room, end inside the " +
    "window, scroll inside themselves and stay open through a scroll inside them past the kit's distance", async () => {

    /* A short window leaves each menu, a row for each tag, less room above its button or below it than the menu's height. With the button below the window's
     * middle, the room above it is the larger, so the menu opens there at the drawn distance, stands at the height of that room less its gap and the edge room,
     * and scrolls the rest, which a scroll inside it past the distance moves while the menu stays open.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport({ height: 600, width: 1024 });
    await loadChannels(row);

    const keys = await shownKeys(row);
    const middle = keys[Math.floor(keys.length / 2)] ?? "";

    for(const [ menu, control ] of [ [ CHANNEL_MENU_IDS.tagFilter, TAG_FILTER ], [ TAG_MENU, rowControl(middle, "tags") ] ] as const) {

      /* eslint-disable no-await-in-loop -- Each menu opens on the page the one before it left. */
      await standControl(row, control, { height: 0.6, inline: "nearest" });
      await row.page.click(control);

      const opened = await placement(row, menu, control);
      const box = await windowBox(row, menu);
      /* eslint-enable no-await-in-loop */

      assert.deepEqual({ inside: edgeRoom(box) >= MENU_EDGE_ROOM, open: opened.open, over: opened.over, scrolls: box.scrolls }, { inside: true, open: true,
        over: MENU_GAP, scrolls: true }, "the " + menu + " menu opens above its button at the drawn distance, inside the window by the edge room, and scrolls " +
        "inside itself, " + JSON.stringify(box));

      /* eslint-disable no-await-in-loop -- The menu is scrolled and read open before it closes. */
      const inner = await row.page.evaluate((menuId, by) => {

        const menuElement = document.getElementById(menuId);

        menuElement?.scrollBy({ behavior: "instant", left: 0, top: by });

        return menuElement?.scrollTop ?? 0;
      }, menu, MENU_SCROLL_CLOSE_DISTANCE * 2);

      await settleFrames(row);

      assert.deepEqual({ moved: inner > MENU_SCROLL_CLOSE_DISTANCE, open: await menuOpen(row, menu) }, { moved: true, open: true },
        "the " + menu + " menu stays open through a scroll inside itself past the distance");

      await row.page.keyboard.press("Escape");
      /* eslint-enable no-await-in-loop */
    }
  });

  test("the playlist address panel, with every column shown, stands inside a wide window with its ring whole", async () => {

    /* With every column the table has shown, the Tags header stands near a wide window's end, so the panel's room toward the window's right edge is short of
     * its width, and the panel stops the edge room short of that edge, where its ring stays whole. A narrowed filter shows the panel's button.
     */
    await using row = await openRow(chrome());

    await loadChannels(row);
    await showEveryColumn(row);
    await row.page.evaluate(() => {

      document.getElementById("tag-filter-toggle")?.click();
    });
    await row.page.waitForFunction(() => document.getElementById("playlist-hint-btn")?.checkVisibility() ?? false);
    await row.page.click("#playlist-hint-btn");

    const box = await windowBox(row, CHANNEL_MENU_IDS.playlistHint);

    assert.deepEqual({ inside: edgeRoom(box) >= MENU_EDGE_ROOM, open: await menuOpen(row, CHANNEL_MENU_IDS.playlistHint) }, { inside: true, open: true },
      "the panel stands inside the window by the edge room, " + JSON.stringify(box));
  });

  test("at a phone's width, the Tags filter's menu and a row's Last tune panel open whole when their button stands mid-window, high in it or low in it", async () => {

    /* A phone's window leaves too little room for each menu between a button in its middle and the window's left or right edge, so each opens centered on its
     * button at its own width inside the edge room, under a button high in the window and above a button low in it, where the room holds the whole menu.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(PHONE);
    await loadChannels(row);

    const keys = await shownKeys(row);
    const middle = keys[Math.floor(keys.length / 2)] ?? "";
    const lastTune = "#display-row-" + middle + " [data-click-action=\"" + ACTIONS.toggleChannelHealthPanel + "\"]";

    for(const [ menu, control ] of [ [ CHANNEL_MENU_IDS.tagFilter, TAG_FILTER ], [ CHANNEL_MENU_IDS.sourcePanel, lastTune ] ] as const) {

      for(const height of [ 0.3, 0.9 ]) {

        /* eslint-disable no-await-in-loop -- Each menu opens on the page the one before it left. */
        await standControl(row, control, { height, inline: "center" });
        await row.page.click(control);

        const box = await windowBox(row, menu);
        const open = await menuOpen(row, menu);
        /* eslint-enable no-await-in-loop */

        assert.deepEqual({ inside: edgeRoom(box) >= MENU_EDGE_ROOM, open, scrolls: box.scrolls }, { inside: true, open: true, scrolls: false }, "the " + menu +
          " menu, its button at " + String(height) + " of the window's height, opens whole, inside the window by the edge room on every side, " +
          JSON.stringify(box));

        // eslint-disable-next-line no-await-in-loop -- The menu closes before the next one opens.
        await row.page.keyboard.press("Escape");
      }
    }
  });

  test("at a window " + String(TABLET.width) + " pixels wide, the bar's streams list holding long channel and show names opens inside the window by the " +
    "edge room", async () => {

    /* The streams list is as wide as its content, so long names leave the room from the stream count to the window's start short of the list, and the list takes
     * the full-width placement under its button. The count names the list as the status display names it while a stream runs, and the list is opened, drawn by
     * the status display's own writer and read in one turn of the page, so the status display's next tick, which closes the list while no stream of its own
     * runs, cannot land between them.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(TABLET);
    await row.load("/");

    await using handlers = await pageModule<typeof HandlersModule>(row, "webui/status/handlers.js");
    await using render = await pageModule<typeof RenderModule>(row, "webui/kit/render.js");
    await using components = await pageModule<typeof ComponentsModule>(row, "routes/kit/components.shared.js");
    await using reader = await boxReader(row);
    const stream = { ...createInitialStreamStatus({ channelName: "An Example Sports Network With A Long Regional Name East", numericStreamId: 1, serviceName: "",
      startTime: Date.now(), url: "https://example.test/long-names" }), heardAt: Date.now(),
    showName: "An Example Show Whose Title Runs Long Enough To Pass A Narrow Window's Width" };

    const { box, open } = await row.page.evaluate((module, kit, shared, read, view, menuId) => {

      const count = document.getElementById("stream-count");
      const menu = document.getElementById(menuId);
      const ctx = { document, externals: { channelDisplayHtml: shared.channelDisplayHtml, serviceIconHtml: kit.serviceIconHtml },
        state: { ...module.createInitialState(), streamData: { [String(view.id)]: view } } } as unknown as HandlersModule.HandlerContext;

      count?.setAttribute("popovertarget", menuId);
      count?.click();

      if(menu) {

        module.buildStreamPopoverContent(menu, ctx);
      }

      const reading = { box: read(menuId), open: menu?.matches(":popover-open") ?? false };

      menu?.hidePopover();
      count?.removeAttribute("popovertarget");

      return reading;
    }, handlers, render, components, reader, stream, STREAM_MENU);

    assert.deepEqual({ inside: edgeRoom(box) >= MENU_EDGE_ROOM, open }, { inside: true, open: true }, "the streams list opens inside the window by the edge room, " +
      JSON.stringify(box));
  });

  test("with each menu's own placement tried first, as Safari tries it, no menu the page holds stands in it, its button high in a tall window and in a short " +
    "one", async () => {

    /* Safari takes a rule's own placement whenever it holds the menu and turns to the fallbacks only when it does not, so the shared rule's own placement must
     * hold no menu in any window, and every browser then chooses among the listed placements alone. No row runs Safari, so this row stands in for it in Chrome:
     * a planted style has every menu try its own placement first, across the window's width so its width never refuses it, and lists after it one placement
     * that always holds the menu and stands apart from it. A menu standing its gap under its button took its own placement, which any rule of the page that
     * gives a menu back its bottom margin lets it take. The bar's controls are planted, pressed and read in one turn of the page, since the status display's
     * next tick redraws the bar, and the menus read are every menu the page holds.
     */
    await using row = await openRow(chrome());

    await loadChannels(row);
    await plantStylesheet(row, ".dropdown-menu { position-area: bottom span-all; position-try-order: normal; position-try-fallbacks: --own-placement-apart; } " +
      "@position-try --own-placement-apart { position-area: span-all; margin: 0; }");

    const keys = await shownKeys(row);
    const middle = keys[Math.floor(keys.length / 2)] ?? "";
    const loginMenu = renderLoginAlert([{ domain: "example.test", name: "Example Streaming Service" }]).menu;
    const tableMenus: [string, string][] = [ ...[ "quick-actions-menu", "import-export-menu", "manage-channels-menu", "column-picker-menu",
      CHANNEL_MENU_IDS.tagFilter ].map((menu): [string, string] => [ menu, "[popovertarget=\"" + menu + "\"]" ]), [ MORE_MENU, rowControl(middle, "more") ],
    [ TAG_MENU, rowControl(middle, "tags") ], [ CHANNEL_MENU_IDS.sourcePanel, "#display-row-" + middle + " [data-click-action=\"" +
      ACTIONS.toggleChannelHealthPanel + "\"]" ], [ CHANNEL_MENU_IDS.playlistHint, "#playlist-hint-btn" ] ];
    const barMenus: [string, string][] = [ [ "health-popover-menu", "#health-popover-toggle" ], [ LOGIN_ALERT_MENU, "#login-alert-badge" ],
      [ STREAM_MENU, "#stream-count" ] ];
    const readings: Record<string, boolean>[] = [];

    for(const height of [ 900, 500 ]) {

      const own: Record<string, boolean> = {};

      /* eslint-disable no-await-in-loop -- Each menu opens on the page the one before it left. */
      await row.page.setViewport({ height, width: 1280 });

      for(const [ menu, control ] of tableMenus) {

        // The playlist address's button shows while the Tags filter narrows the table, which it does for this menu alone, since a narrowing can hide every row.
        if(menu === CHANNEL_MENU_IDS.playlistHint) {

          await row.page.evaluate(() => { document.getElementById("tag-filter-toggle")?.click(); });
          await row.page.waitForFunction(() => document.getElementById("playlist-hint-btn")?.checkVisibility() ?? false);
        }

        await standControl(row, control, { height: 0.2, inline: "nearest" });
        await row.page.$eval(control, (button) => { (button as HTMLElement).click(); });
        await settleFrames(row);
        own[menu] = await row.page.evaluate((menuId, selector, gap) => {

          const menuBox = document.getElementById(menuId)?.getBoundingClientRect();
          const controlBox = document.querySelector(selector)?.getBoundingClientRect();

          document.getElementById(menuId)?.hidePopover();

          return (menuBox !== undefined) && (controlBox !== undefined) && (Math.round(menuBox.top) === Math.round(controlBox.bottom + gap));
        }, menu, control, MENU_GAP);
        await settleFrames(row);

        if(menu === CHANNEL_MENU_IDS.playlistHint) {

          await row.page.evaluate(() => { document.getElementById("tag-filter-toggle")?.click(); });
        }
      }

      for(const [ menu, control ] of barMenus) {

        own[menu] = await row.page.evaluate((menuId, selector, gap, login) => {

          const button = document.querySelector(selector);
          const menuElement = document.getElementById(menuId);

          if(menuElement && (menuId === "login-alert-menu")) {

            button?.replaceChildren("Services need login");
            menuElement.innerHTML = login;
          }

          button?.setAttribute("popovertarget", menuId);
          (button as HTMLElement | null)?.click();

          const menuBox = menuElement?.getBoundingClientRect();
          const controlBox = button?.getBoundingClientRect();

          menuElement?.hidePopover();

          return (menuBox !== undefined) && (controlBox !== undefined) && (Math.round(menuBox.top) === Math.round(controlBox.bottom + gap));
        }, menu, control, MENU_GAP, loginMenu);
      }
      /* eslint-enable no-await-in-loop */

      readings.push(own);
    }

    const held = await row.page.$$eval(".dropdown-menu", (menus) => menus.map((menu) => menu.id).toSorted());

    assert.deepEqual(readings.map((own) => Object.keys(own).toSorted()), [ held, held ], "precondition: the row reads every menu the page holds in each window");
    assert.deepEqual(readings.map((own) => Object.keys(own).filter((menu) => own[menu])), [ [], [] ], "no menu stands in its own placement, " +
      JSON.stringify(readings));
  });

  test("on a phone held sideways, the Tags filter's menu opens under its button high in the window short of the tab bar, and above it low in the window at the " +
    "height of the room above it", async () => {

    /* A phone held sideways leaves a short window with the tab bar floating above its foot. A menu under its button stops short of the tab bar, scrolling
     * inside itself, and a menu above its button has no tab bar on its side, so it stands at the height of the room above its button less its gap and the edge
     * room. The Tags filter's menu, a row for each tag, is taller than the room above its button or below it, so it fills the room it opens into.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(PHONE_SIDEWAYS);
    await loadChannels(row);

    const readings: Record<string, unknown>[] = [];

    for(const height of [ 0.3, 0.6 ]) {

      /* eslint-disable no-await-in-loop -- The menu opens on the page the one before it left. */
      await standControl(row, TAG_FILTER, { height, inline: "nearest" });
      await row.page.click(TAG_FILTER);

      const opened = await placement(row, CHANNEL_MENU_IDS.tagFilter, TAG_FILTER);
      const box = await windowBox(row, CHANNEL_MENU_IDS.tagFilter);
      const tabBar = await row.page.evaluate(() => Math.round(window.innerHeight - (document.querySelector(".tab-bar")?.getBoundingClientRect().top ?? 0)));

      readings.push((opened.under === MENU_GAP) ? { clearOfTabBar: box.bottom >= tabBar, open: opened.open, scrolls: box.scrolls, side: "under" } :
        { open: opened.open, over: opened.over, roomAbove: box.top, scrolls: box.scrolls, side: "above" });
      await row.page.keyboard.press("Escape");
      /* eslint-enable no-await-in-loop */
    }

    assert.deepEqual(readings, [ { clearOfTabBar: true, open: true, scrolls: true, side: "under" }, { open: true, over: MENU_GAP, roomAbove: MENU_EDGE_ROOM,
      scrolls: true, side: "above" } ], "the menu stops short of the tab bar under its button and fills the room above it, " + JSON.stringify(readings));
  });

  test("Chrome names the stream count and the login badge by their words, describes the health toggle by its panel's state, names each menu by its button as a " +
    "group or the source panel's dialog, and reads a row menu's button collapsed until the menu opens on it, and the rebuilt button alone expanded once a patch " +
    "rebuilds its row", async () => {

    /* Hulu needs a login, so the bar shows its login alert, and the bar's words are read once the status has landed, the stream count's while no stream runs.
     * The More menu opens on one row, then on the next, which a patch then rebuilds under it: the rebuilt row's button holds the menu as the press left the
     * row's button before the patch, and the first row's button, which the menu left, states collapsed again. Each menu then opens by a press on its button and
     * reads its role and its name against its button's, a row menu's being the label of the row button pressed. The streams list lists the streams that run,
     * which no stream of a row's app can run, so the server reports a stream and the status a running stream brings for that menu's reading, and their end once
     * read.
     */
    await using row = await openRow(chrome());

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    await loadChannels(row);
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    const shown = async (selector: string): Promise<string> => row.page.$eval(selector, (element) => element.textContent);
    const words = { badge: await shown("#login-alert-badge"), count: await shown("#stream-count"), state: await shown("#health-popover-state") };

    assert.ok((words.badge.length > 0) && (words.count !== "-"), "precondition: the bar shows the login alert and the stream count, " + JSON.stringify(words));

    const bar = { badge: (await readAccessible(row, "#login-alert-badge")).name, count: (await readAccessible(row, "#stream-count")).name,
      health: (await readAccessible(row, "#health-popover-toggle")).description };

    assert.deepEqual(bar, { badge: words.badge, count: words.count, health: words.state },
      "the stream count and the login badge are named by the words they show, and the health toggle is described by the state its panel names");

    /* A row's More button before any press and while its menu is open, then the menu moved to the next row and that row rebuilt under it. Each press is a
     * key's, since the menu open under one row's button covers the next row's, where a pointer's press would land on the menu.
     */
    const [ first = "", second = "" ] = await shownKeys(row);
    const more = async (key: string): Promise<AccessibleReading> => readAccessible(row, rowControl(key, "more"));
    const press = async (key: string): Promise<void> => {

      await row.page.focus(rowControl(key, "more"));
      await row.page.keyboard.press("Enter");
      await settleFrames(row);
    };

    const before = (await more(first)).expanded;

    await press(first);

    const open = (await more(first)).expanded;

    await press(second);
    await row.page.$eval(rowControl(second, "more"), (button) => {

      (window as unknown as { harnessOld: Element }).harnessOld = button;
    });
    emitChannelUpdate(buildChannelTablePatch([second]));
    await row.page.waitForFunction(() => !(window as unknown as { harnessOld: Element }).harnessOld.isConnected);

    const holders = await row.page.evaluate((selectors) => selectors.map((selector) => {

      const button = document.querySelector(selector);

      return { expanded: button?.getAttribute("aria-expanded") ?? null, target: button?.getAttribute("popovertarget") ?? null };
    }), [ rowControl(second, "more"), rowControl(first, "more") ]);

    assert.deepEqual({ before, holders, left: (await more(first)).expanded, menu: await menuOpen(row, MORE_MENU), open, rebuilt: (await more(second)).expanded },
      { before: false, holders: [ { expanded: null, target: MORE_MENU }, { expanded: "false", target: null } ], left: false, menu: true, open: true, rebuilt: true },
      "a row's More button reads collapsed before its press and expanded while its menu is open, and once its row rebuilds under the open menu the rebuilt " +
      "button names the menu with no state of its own and reads expanded, while the button the menu left states collapsed and names none");
    await row.page.keyboard.press("Escape");

    // Each menu the page holds, opened by a press on its button, and the role and the name its button gives it, which is the button's own name.
    const named: Record<string, { name: string; role: string }> = {};
    const naming: Record<string, { name: string; role: string }> = {};
    const readMenu = async (menu: string, control: string, role: string): Promise<void> => {

      await row.page.click(control);
      await row.page.waitForSelector("#" + menu + ":popover-open");

      const exposed = await readAccessible(row, "#" + menu);

      named[menu] = { name: exposed.name, role: exposed.role };
      naming[menu] = { name: (await readAccessible(row, control)).name, role };
      await row.page.keyboard.press("Escape");
    };

    const opener = (menu: string): string => "[popovertarget=\"" + menu + "\"]:not([popovertargetaction=\"hide\"])";

    for(const [ menu, control, role ] of [ ...[ LOGIN_ALERT_MENU, "health-popover-menu", "quick-actions-menu", "import-export-menu", "manage-channels-menu",
      "column-picker-menu", CHANNEL_MENU_IDS.tagFilter ].map((id) => [ id, opener(id), "group" ] as const), [ TAG_MENU, rowControl(first, "tags"), "group" ] as const,
    [ MORE_MENU, rowControl(first, "more"), "group" ] as const, [ CHANNEL_MENU_IDS.sourcePanel, "#display-row-" + first + " [data-click-action=\"" +
      ACTIONS.toggleChannelHealthPanel + "\"]", "dialog" ] as const ]) {

      // eslint-disable-next-line no-await-in-loop -- Each menu opens on the page the one before it left.
      await readMenu(menu, control, role);
    }

    // The playlist address's button shows while the Tags filter narrows the table, which it does for this menu's reading alone.
    await row.page.evaluate(() => { document.getElementById("tag-filter-toggle")?.click(); });
    await row.page.waitForFunction(() => document.getElementById("playlist-hint-btn")?.checkVisibility() ?? false);
    await readMenu(CHANNEL_MENU_IDS.playlistHint, opener(CHANNEL_MENU_IDS.playlistHint), "group");
    await row.page.evaluate(() => { document.getElementById("tag-filter-toggle")?.click(); });

    const system = getStatusSnapshot().system;
    const stream = createInitialStreamStatus({ channelName: "Example Channel", numericStreamId: 1, serviceName: "", startTime: Date.now(),
      url: "https://example.test/stream" });

    emitStreamAdded(stream);
    emitSystemStatusChanged({ ...system, streams: { ...system.streams, active: 1 } });

    try {

      await row.page.waitForSelector("#stream-count[popovertarget]");
      await readMenu(STREAM_MENU, "#stream-count", "group");
    } finally {

      emitStreamRemoved(stream.id);
      emitSystemStatusChanged(system);
    }

    const held = await row.page.$$eval(".dropdown-menu", (menus) => menus.map((menu) => menu.id).toSorted());

    assert.deepEqual(Object.keys(named).toSorted(), held, "precondition: the row reads every menu the page holds");
    assert.deepEqual(Object.keys(naming).filter((menu) => naming[menu]?.name === ""), [], "precondition: every menu's button carries a name");
    assert.deepEqual(named, naming, "each menu reads its role and the name its button gives it");
  });

  test("a sideways pan of the page past the kit's distance closes a row's tag menu, and the close saves the box checked in it", async () => {

    /* A tablet's window is narrower than the channel table with its Tags column shown, so the page itself pans the table sideways while its card scrolls nothing.
     * The tag menu opens on a row's tags button, a box the row lacks is checked, and the page pans past the distance toward the side with room for it.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(TABLET);
    await loadChannels(row);

    const [ , key = "" ] = await shownKeys(row);
    const tags = rowControl(key, "tags");

    await standControl(row, tags, { height: 0.3, inline: "center" });
    await row.page.click(tags);

    assert.equal(await menuOpen(row, TAG_MENU), true, "precondition: the press opens the tag menu");

    const box = await row.page.$("#" + TAG_MENU + " .inline-tag-checkbox:not(:checked)");
    const tag = await box?.evaluate((input) => input.getAttribute("data-tag")) ?? "";

    assert.notEqual(tag, "", "precondition: the menu offers a tag the row lacks");

    await box?.click();

    const roomRight = await row.page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth - window.scrollX);
    const pan = (roomRight > MENU_SCROLL_CLOSE_DISTANCE) ? (MENU_SCROLL_CLOSE_DISTANCE + 1) : -(MENU_SCROLL_CLOSE_DISTANCE + 1);
    const moved = await scrollPage(row, { left: pan, top: 0 });

    assert.deepEqual({ moved: moved.left, open: await menuOpen(row, TAG_MENU) }, { moved: pan, open: false }, "the pan past the distance closes the menu");

    await row.page.waitForFunction((selector, wanted) => (document.querySelector(selector)?.getAttribute("data-tags") ?? "").split(",").includes(wanted), {},
      "#display-row-" + key + " .col-tags", tag);
  });

  test("a page scroll past the kit's distance closes a menu of the bar, though the bar's button stands still", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await row.page.click("#health-popover-toggle");

    assert.equal(await menuOpen(row, "health-popover-menu"), true, "precondition: the press opens the health menu");

    const moved = await scrollPage(row, { left: 0, top: MENU_SCROLL_CLOSE_DISTANCE + 1 });

    assert.deepEqual({ moved: moved.top, open: await menuOpen(row, "health-popover-menu") }, { moved: MENU_SCROLL_CLOSE_DISTANCE + 1, open: false },
      "the page scroll past the distance closes the menu");
  });

  test("on the Logs tab a menu of the bar stays open while the log viewer scrolls past the kit's distance", async () => {

    /* The log viewer scrolls itself to its end as lines arrive, a scroll of nothing that holds the bar's button. The row fills the viewer with lines of its own,
     * so it has room to scroll, and scrolls it to its end as the viewer does.
     */
    await using row = await openRow(chrome());

    await row.load("/#logs");
    await row.page.click("#health-popover-toggle");

    assert.equal(await menuOpen(row, "health-popover-menu"), true, "precondition: the press opens the health menu");

    const moved = await row.page.evaluate(() => {

      const viewer = document.getElementById("log-container");
      const from = viewer?.scrollTop ?? 0;

      viewer?.append(...Array.from({ length: 200 }, () => Object.assign(document.createElement("div"), { textContent: "An example log line." })));

      if(viewer) {

        viewer.scrollTop = viewer.scrollHeight;
      }

      return (viewer?.scrollTop ?? 0) - from;
    });

    await settleFrames(row);

    assert.deepEqual({ moved: moved > MENU_SCROLL_CLOSE_DISTANCE, open: await menuOpen(row, "health-popover-menu") }, { moved: true, open: true },
      "the menu stays open while the viewer scrolls past the distance, the viewer moving " + String(moved));
  });

  test("with the page scrolled deep into the table, Show None in the Tags filter's menu opened from the stuck heading row hides the rows, and the menu stays " +
    "open through the page's clamp to its new end", async () => {

    /* Show None hides the rows at once, so the page grows shorter than its offset, and the browser moves the offset back to the page's new end, a scroll no
     * person made, which leaves the menu open.
     */
    await using row = await openRow(chrome());

    await loadChannels(row);
    await row.page.evaluate(() => {

      const card = document.querySelector(".channel-table-wrapper")?.getBoundingClientRect();

      window.scrollBy({ behavior: "instant", left: 0, top: (card?.top ?? 0) - (document.querySelector(".header")?.getBoundingClientRect().bottom ?? 0) + 1500 });
    });
    await settleFrames(row);

    const shownBefore = (await shownKeys(row)).length;
    const at = await row.page.$eval(TAG_FILTER, (element) => {

      const box = element.getBoundingClientRect();

      return { x: box.left + (box.width / 2), y: box.top + (box.height / 2) };
    });

    await row.page.mouse.click(at.x, at.y);

    assert.equal(await menuOpen(row, CHANNEL_MENU_IDS.tagFilter), true, "precondition: a press on the stuck heading row's button opens the menu");

    const before = await row.page.evaluate(() => window.scrollY);

    await row.page.click("#tag-filter-toggle");
    await settleFrames(row);

    const after = { offset: await row.page.evaluate(() => window.scrollY), shown: (await shownKeys(row)).length };

    assert.ok((after.shown < shownBefore) && ((before - after.offset) > MENU_SCROLL_CLOSE_DISTANCE), "precondition: Show None hides the rows and the page's " +
      "offset moves back past the distance, " + JSON.stringify({ after, before, shownBefore }));
    assert.equal(await menuOpen(row, CHANNEL_MENU_IDS.tagFilter), true, "the menu stays open");
  });

  test("with Manage Channels open, a key's open of Import / Export closes it and opens Import / Export, which a page scroll past the kit's distance then " +
    "closes", async () => {

    /* The browser fires the opening menu's beforetoggle before it hides the menu already open, so the record the second open writes must outlast the first
     * menu's close. Import / Export's button stands before Manage Channels' in the toolbar, so Shift+Tab reaches it from Manage Channels' button.
     */
    await using row = await openRow(chrome());

    await row.load("/#channels");
    await row.page.click("#manage-channels-btn");
    await row.page.keyboard.down("Shift");
    await row.page.keyboard.press("Tab");
    await row.page.keyboard.up("Shift");

    assert.deepEqual({ focus: await row.page.evaluate(() => document.activeElement?.id), open: await menuOpen(row, "manage-channels-menu") },
      { focus: "import-export-btn", open: true }, "precondition: the focus stands on Import / Export's button with Manage Channels open");

    await row.page.keyboard.press("Enter");
    await settleFrames(row);

    assert.deepEqual({ first: await menuOpen(row, "manage-channels-menu"), second: await menuOpen(row, "import-export-menu") }, { first: false, second: true },
      "precondition: the key's open shows Import / Export and closes Manage Channels");

    const moved = await scrollPage(row, { left: 0, top: MENU_SCROLL_CLOSE_DISTANCE + 1 });

    assert.deepEqual({ moved: moved.top, open: await menuOpen(row, "import-export-menu") }, { moved: MENU_SCROLL_CLOSE_DISTANCE + 1, open: false },
      "the page scroll past the distance closes Import / Export");
  });

  test("a patch that re-sorts the row of an open More menu out of view, its button holding the focus, has the page follow the row, and the menu stays open " +
    "beside the rebuilt button", async () => {

    /* The table sorts by name, and a row near its top has its More menu opened by Enter. A key's open gives the focus to the menu's first control, so the row
     * places it back on the button, where a pointer's press in Chrome leaves it. The channel then takes a name the sort places at the table's far end, built as
     * the server builds the patch, and the patch moves the row there, carrying the focus to the rebuilt button, which the page follows with a scroll of its own.
     */
    await using row = await openRow(chrome());

    await loadChannels(row);

    // The status stream's snapshot has landed once the health panel's state line leaves Connecting, so the patch the server sends next reaches the page.
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    const sort = async (): Promise<(string | null)[]> => row.page.$eval(".channel-table", (table) => [ table.getAttribute("data-sort-field"),
      table.getAttribute("data-sort-dir") ]);

    if((await sort())[0] !== "name") {

      await row.page.click(".channel-table th.col-name .sort-label");
      await settleFrames(row);
    }

    const [ field, direction ] = await sort();

    assert.equal(field, "name", "precondition: the table sorts by name");

    const [ , key = "" ] = await shownKeys(row);
    const more = rowControl(key, "more");

    await row.page.focus(more);
    await row.page.keyboard.press("Enter");
    await settleFrames(row);
    await row.page.focus(more);

    assert.deepEqual({ focused: await row.page.$eval(more, (button) => document.activeElement === button), open: await menuOpen(row, MORE_MENU) },
      { focused: true, open: true }, "precondition: the More menu stands open with the focus on its button");

    await mutateChannels((data) => {

      data.channels[key] = { name: (direction === "desc") ? "0 Example Renamed Channel" : "Zz Example Renamed Channel" };
    });

    const before = await row.page.$eval(more, (button) => {

      (window as unknown as { harnessOld: Element }).harnessOld = button;

      return window.scrollY;
    });

    emitChannelUpdate(buildChannelTablePatch([key]));
    await row.page.waitForFunction(() => !(window as unknown as { harnessOld: Element }).harnessOld.isConnected);

    const rebuilt = await placement(row, MORE_MENU, more);
    const offset = await row.page.evaluate(() => window.scrollY);

    assert.ok((offset - before) > MENU_SCROLL_CLOSE_DISTANCE, "precondition: the page follows the re-sorted row past the distance, " +
      JSON.stringify({ before, offset }));
    assert.deepEqual({ beside: (rebuilt.under === MENU_GAP) || (rebuilt.over === MENU_GAP), open: rebuilt.open, sides: rebuilt.sides },
      { beside: true, open: true, sides: true }, "the menu stays open beside the rebuilt button, " + JSON.stringify(rebuilt));
  });
});
