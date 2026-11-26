/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.browser.ts: The page's menus in the installed Google Chrome. The rows hold what the DOM tier's stand-in leaves to the browser: a press outside that closes
 * a menu and still lands, the anchor placement that keeps a menu beside its button through a scroll and flips it for want of room, a row menu moved to another
 * row by one press and closed by a second, by a pointer and by a key, a menu kept beside a row a patch rebuilt, the first focus a key's open places, and a menu
 * kept inside the window, on the side of its button with more room, in a short window, in a wide one and at a phone's width, the bar's streams list among them
 * with long names, and the shared rule's own placement refused by a margin no window holds. Each row presses through Chrome's own keyboard and pointer and
 * reads the page as it stands.
 */
import type * as HandlersModule from "../../src/webui/status/handlers.ts";
import type * as RenderModule from "../../src/webui/kit/render.ts";
import { MENU_EDGE_ROOM, MENU_GAP } from "../../src/routes/styles/menus.ts";
import { PHONE, openRow, pageModule, settleFrames, showEveryColumn, useChrome } from "./browser.helpers.ts";
import { createInitialStreamStatus, emitChannelUpdate } from "../../src/streaming/statusEmitter.ts";
import { describe, test } from "node:test";
import { ACTIONS } from "../../src/routes/clientActions.shared.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { CHANNEL_MENU_IDS } from "../../src/routes/config/channels/menus.shared.ts";
import type { JSHandle } from "puppeteer-core";
import { MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { STREAM_MENU } from "../../src/routes/root/streamMenu.shared.ts";
import assert from "node:assert/strict";
import { buildChannelTablePatch } from "../../src/routes/config/channels/table.ts";

const chrome = useChrome();

// The inline tag menu and the More menu, each one menu every row shares.
const TAG_MENU = "inline-tag-portal";
const MORE_MENU = CHANNEL_MENU_IDS.more;

// The Tags header's button that opens the tag filter's menu.
const TAG_FILTER = ".btn-tag-filter";

// A tablet's window held upright, just past a phone's width.
const TABLET = { height: 920, width: 768 };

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

  test("a menu follows its button as the page scrolls, and flips above a button near the window's lower edge", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    const [key] = await shownKeys(row);
    const more = rowControl(key ?? "", "more");

    await row.page.$eval(more, (button) => {

      button.scrollIntoView({ block: "center" });
    });
    await row.page.click(more);

    const opened = await placement(row, MORE_MENU, more);

    assert.deepEqual({ open: opened.open, sides: opened.sides, under: opened.under }, { open: true, sides: true, under: MENU_GAP },
      "precondition: the menu opens under its button at the drawn distance");

    await row.page.evaluate(() => {

      window.scrollBy(0, 60);
    });

    const scrolled = await placement(row, MORE_MENU, more);

    assert.notEqual(scrolled.top, opened.top, "precondition: the scroll moved the button");
    assert.deepEqual({ open: scrolled.open, sides: scrolled.sides, under: scrolled.under }, { open: true, sides: true, under: MENU_GAP },
      "the menu stays open and keeps its place under its button");

    await row.page.keyboard.press("Escape");

    // The window's lower edge is drawn just under the button, which leaves the menu no room below it.
    const bottom = await row.page.$eval(more, (button) => {

      window.scrollTo(0, 0);

      return Math.ceil(button.getBoundingClientRect().bottom);
    });

    await row.page.setViewport({ height: bottom + 8, width: 1280 });
    await row.page.click(more);

    const flipped = await placement(row, MORE_MENU, more);

    assert.equal(flipped.open, true, "precondition: the press opens the menu");
    assert.ok(flipped.over >= 0, "near the window's lower edge the menu opens above its button, " + JSON.stringify(flipped));
  });

  test("the tag menu moves to another row in one press and saves the first row's change, and a second press on the cell it is open for closes it", async () => {

    await using row = await openRow(chrome());

    await loadChannels(row);

    // The menu opens under the lower row, so the upper row's cell stands clear of it for the press that moves it. The lower row stands a little above the window's
    // middle, so the whole menu, a row for each tag, has its room beneath it.
    const keys = await shownKeys(row);
    const [ upper, lower ] = [ keys[0] ?? "", keys[4] ?? "" ];

    await row.page.$eval(rowControl(lower, "tags"), (button) => {

      button.scrollIntoView({ block: "center" });
      window.scrollBy(0, 120);
    });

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

  test("a patch rebuilds the row under the open tag menu and under the open More menu, and each stands open beside the rebuilt row's control", async () => {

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

    assert.deepEqual({ open: moved.open, sides: moved.sides, under: moved.under }, { open: true, sides: true, under: MENU_GAP },
      "one press moves the menu under the second row's button");
    assert.deepEqual(await row.page.evaluate((menuId) => Array.from(document.querySelectorAll("[popovertarget=\"" + menuId + "\"]"),
      (control) => control.closest("tr")?.id), TAG_MENU), ["display-row-" + second], "the second row's button alone names the menu");
    assert.equal(await firstBoxFocused(), true, "the menu's first box holds the focus");

    await row.page.waitForFunction((selector, { checked, tag }) => (document.querySelector(selector)?.getAttribute("data-tags") ?? "").split(",")
      .includes(tag) === checked, {}, "#display-row-" + first + " .col-tags", change);
  });

  test("the Tags filter's menu and a row's tag menu, each taller than a short window's room, open on the side of their button with more room, end inside the " +
    "window and scroll inside themselves", async () => {

    /* A short window leaves each menu, a row for each tag, less room above its button or below it than the menu's height. With the button below the window's
     * middle, the room above it is the larger, so the menu opens there at the drawn distance, stands at the height of that room less its gap and the edge room,
     * and scrolls the rest.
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

      // eslint-disable-next-line no-await-in-loop -- The menu closes before the next one opens.
      await row.page.keyboard.press("Escape");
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

    /* A phone's window leaves too little room for each menu between a button in its middle and the window's left or right edge, so each spans the window inside
     * the edge room, opening under a button high in the window and above a button low in it, where the room holds the whole menu.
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
    await using reader = await boxReader(row);
    const stream = { ...createInitialStreamStatus({ channelName: "An Example Sports Network With A Long Regional Name East", numericStreamId: 1, serviceName: "",
      startTime: Date.now(), url: "https://example.test/long-names" }), showName: "An Example Show Whose Title Runs Long Enough To Pass A Narrow Window's Width" };

    const { box, open } = await row.page.evaluate((module, kit, read, view, menuId) => {

      const count = document.getElementById("stream-count");
      const menu = document.getElementById(menuId);
      const ctx = { document, externals: { channelDisplayHtml: kit.channelDisplayHtml, serviceIconHtml: kit.serviceIconHtml },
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
    }, handlers, render, reader, stream, STREAM_MENU);

    assert.deepEqual({ inside: edgeRoom(box) >= MENU_EDGE_ROOM, open }, { inside: true, open: true }, "the streams list opens inside the window by the edge room, " +
      JSON.stringify(box));
  });

  test("with its fallbacks taken away, an open menu stands in the shared rule's own placement, whose bottom margin is at least the window's height, in a tall " +
    "window and in a short one", async () => {

    /* Safari takes a rule's own placement whenever it holds the menu and turns to the fallbacks only when it does not, so the shared rule's own placement holds
     * no menu in any window, and every browser chooses among the listed placements alone. No row runs Safari, so this row holds the margin that refuses the
     * own placement. A planted style takes the fallbacks away, so the menu stands in its own placement and computes the rule's own margin.
     */
    await using row = await openRow(chrome());

    await row.load("/#channels");
    await row.page.evaluate(() => {

      document.head.insertAdjacentHTML("beforeend", "<style>.dropdown-menu { position-try-fallbacks: none; }</style>");
    });

    const readings: { bottom: number; height: number; open: boolean }[] = [];

    for(const height of [ 900, 500 ]) {

      /* eslint-disable no-await-in-loop -- Each window opens the menu on the page the one before it left. */
      await row.page.setViewport({ height, width: 1280 });
      await row.page.click("#manage-channels-btn");
      await settleFrames(row);
      readings.push(await row.page.evaluate(() => {

        const menu = document.getElementById("manage-channels-menu");

        return { bottom: Number.parseFloat((menu === null) ? "0" : getComputedStyle(menu).marginBottom), height: window.innerHeight,
          open: menu?.matches(":popover-open") ?? false };
      }));
      await row.page.keyboard.press("Escape");
      /* eslint-enable no-await-in-loop */
    }

    assert.deepEqual(readings.map(({ bottom, height, open }) => ({ open, refused: bottom >= height })), [ { open: true, refused: true }, { open: true, refused: true } ],
      "the menu's own placement keeps a bottom margin of at least the window's height in each window, " + JSON.stringify(readings));
  });
});
