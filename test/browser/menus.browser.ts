/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.browser.ts: The page's menus in the installed Google Chrome. The rows hold what the DOM tier's stand-in leaves to the browser: a press outside that closes
 * a menu and still lands, the anchor placement that keeps a menu beside its button through a scroll and flips it for want of room, a row menu moved to another
 * row by one press and closed by a second, by a pointer and by a key, a menu kept beside a row a patch rebuilt, and the first focus a key's open places. Each row
 * presses through Chrome's own keyboard and pointer and reads the page as it stands.
 */
import { describe, test } from "node:test";
import { openRow, settleFrames, useChrome } from "./browser.helpers.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import assert from "node:assert/strict";
import { buildChannelTablePatch } from "../../src/routes/config/channels/table.ts";
import { emitChannelUpdate } from "../../src/streaming/statusEmitter.ts";

const chrome = useChrome();

// The inline tag menu and the copy menu, each one menu every row shares.
const TAG_MENU = "inline-tag-portal";
const COPY_MENU = "channel-copy-menu";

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
 * The selector of a channel row's tags button, which fills its cell, or of its copy button.
 * @param key - The channel's key.
 * @param control - The control.
 * @returns The selector.
 */
function rowControl(key: string, control: "copy" | "tags"): string {

  return "#display-row-" + key + ((control === "tags") ? " .col-tags .editable-cell-button" : " .btn-icon-copy");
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

  test("a menu follows its button as the page scrolls, and flips above a button near the window's lower edge", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    const [key] = await shownKeys(row);
    const copy = rowControl(key ?? "", "copy");

    await row.page.$eval(copy, (button) => {

      button.scrollIntoView({ block: "center" });
    });
    await row.page.click(copy);

    const opened = await placement(row, COPY_MENU, copy);

    assert.deepEqual({ open: opened.open, sides: opened.sides, under: opened.under }, { open: true, sides: true, under: 2 },
      "precondition: the menu opens flush under its button");

    await row.page.evaluate(() => {

      window.scrollBy(0, 60);
    });

    const scrolled = await placement(row, COPY_MENU, copy);

    assert.notEqual(scrolled.top, opened.top, "precondition: the scroll moved the button");
    assert.deepEqual({ open: scrolled.open, sides: scrolled.sides, under: scrolled.under }, { open: true, sides: true, under: 2 },
      "the menu stays open and keeps its place under its button");

    await row.page.keyboard.press("Escape");

    // The window's lower edge is drawn just under the button, which leaves the menu no room below it.
    const bottom = await row.page.$eval(copy, (button) => {

      window.scrollTo(0, 0);

      return Math.ceil(button.getBoundingClientRect().bottom);
    });

    await row.page.setViewport({ height: bottom + 8, width: 1280 });
    await row.page.click(copy);

    const flipped = await placement(row, COPY_MENU, copy);

    assert.equal(flipped.open, true, "precondition: the press opens the menu");
    assert.ok(flipped.over >= 0, "near the window's lower edge the menu opens above its button, " + JSON.stringify(flipped));
  });

  test("the tag menu moves to another row in one press and saves the first row's change, and a second press on the cell it is open for closes it", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    // The menu opens under the lower row, so the upper row's cell stands clear of it for the press that moves it.
    const keys = await shownKeys(row);
    const [ upper, lower ] = [ keys[0] ?? "", keys[4] ?? "" ];

    await row.page.$eval(rowControl(lower, "tags"), (button) => {

      button.scrollIntoView({ block: "center" });
    });

    // A press at the cell's corner, away from the button's own box, which the button's press area covers.
    const corner = await row.page.$eval("#display-row-" + lower + " .col-tags", (cell) => {

      const box = cell.getBoundingClientRect();

      return { x: box.left + 3, y: box.top + 3 };
    });

    await row.page.mouse.click(corner.x, corner.y);

    assert.equal(await menuOpen(row, TAG_MENU), true, "a press at the tags cell's corner opens the menu");

    const box = await row.page.$("#" + TAG_MENU + " .inline-tag-checkbox:not(:checked)");
    const tag = await box?.evaluate((input) => input.getAttribute("data-tag")) ?? "";

    assert.notEqual(tag, "", "precondition: the menu offers a tag the lower row lacks");

    await box?.click();
    await row.page.click(rowControl(upper, "tags"));

    const moved = await placement(row, TAG_MENU, rowControl(upper, "tags"));

    assert.deepEqual({ open: moved.open, sides: moved.sides, under: moved.under }, { open: true, sides: true, under: 2 },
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

  test("a patch rebuilds the row under the open tag menu and under the open copy menu, and each stands open beside the rebuilt row's control", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    // The status stream's snapshot has landed once the health panel's state line leaves Connecting, so the patch the server sends next reaches the page.
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    const [key] = await shownKeys(row);

    for(const [ menu, control ] of [ [ TAG_MENU, rowControl(key ?? "", "tags") ], [ COPY_MENU, rowControl(key ?? "", "copy") ] ] as const) {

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

      assert.deepEqual({ open: rebuilt.open, sides: rebuilt.sides, under: rebuilt.under }, { open: true, sides: true, under: 2 },
        "the " + menu + " menu stands open, flush under the rebuilt row's control");

      // eslint-disable-next-line no-await-in-loop -- The menu closes before the next one opens.
      await row.page.keyboard.press("Escape");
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

    assert.deepEqual({ open: moved.open, sides: moved.sides, under: moved.under }, { open: true, sides: true, under: 2 },
      "one press moves the menu under the second row's button");
    assert.deepEqual(await row.page.evaluate((menuId) => Array.from(document.querySelectorAll("[popovertarget=\"" + menuId + "\"]"),
      (control) => control.closest("tr")?.id), TAG_MENU), ["display-row-" + second], "the second row's button alone names the menu");
    assert.equal(await firstBoxFocused(), true, "the menu's first box holds the focus");

    await row.page.waitForFunction((selector, { checked, tag }) => (document.querySelector(selector)?.getAttribute("data-tags") ?? "").split(",")
      .includes(tag) === checked, {}, "#display-row-" + first + " .col-tags", change);
  });
});
