/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * landing.browser.ts: The landing page in the installed Google Chrome. The rows hold what the page does as a user meets it: a clean load, every tab and subtab
 * opening by click, by key and by address, the addressed tab in every frame of a load, the Manage Channels menu's keys and the tag manager it opens, a user
 * channel's tint on a table no rule stripes, a column Table options turns off, the dimmed rows told apart, the marks a focused tag pill, a changed field and a
 * customized row draw, a ranked row's grip alone holding a touch, a Services row located from a login line under reduced motion, a setting saved through the
 * page, the Advanced sections' open state, the log viewer's stream and its height in the window, the login alert hidden while it names no service, the save
 * bar on each Settings subtab and the room the page keeps clear for it, the glass the bars, the save bar, a menu and a toast draw and the opaque surface each
 * draws under a preference for more contrast or for less transparency, the bars, a menu and a toast drawn opaque while Logs shows whatever the preferences,
 * a disabled button drawn under the pointer as with the pointer away and an enabled one taking its hover, every element carrying the hidden attribute left
 * unrendered, the focus ring on every control Tab reaches, each health state's color on the status display's dots and rows, the health indicator's dot and
 * words centered in its pill, and the theme control's choice with the mode it resolves the page to and the theme-color tag that applies in that mode.
 * Each row asserts the page as it stands and reads no script's text, so the same rows judge the page whatever form its scripts take.
 */

import type * as ComponentsModule from "../../src/routes/kit/components.shared.ts";
import type * as HandlersModule from "../../src/webui/status/handlers.ts";
import type * as RenderModule from "../../src/webui/kit/render.ts";
import type * as ToastModule from "../../src/webui/kit/toast.ts";
import { CHANNELS_SUBTABS, CHANNELS_SUBTAB_GROUP, CONFIG_SUBTABS, CONFIG_SUBTAB_GROUP, MAIN_TABS, MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { PHONE, assertCleanLoad, emulateTouch, openChannelEditor, openRow, pageModule, reachableControls, resolveInPage, settleFrames, useChrome } from
  "./browser.helpers.ts";
import { ROW_LOCATED_CLASS, ROW_LOCATED_MS } from "../../src/routes/styles/components/rankedRows.shared.ts";
import { describe, test } from "node:test";
import { markSignInNeedsLogin, markSignInVerified } from "../../src/config/services/health/signInHealth.ts";
import { ACTIONS } from "../../src/routes/kit/clientActions.shared.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { CHANNEL_MENU_IDS } from "../../src/routes/config/channels/menus.shared.ts";
import type { KeyInput } from "puppeteer-core";
import { MINIMUM_CHROME_VERSION } from "../../src/routes/root/minimumBrowsers.ts";
import { SAVE_BAR_RING_ROOM } from "../../src/routes/styles/pages/configuration.ts";
import { STREAM_HEALTH_COLORS } from "../../src/routes/kit/theme.shared.ts";
import assert from "node:assert/strict";
import { createInitialStreamStatus } from "../../src/streaming/statusEmitter.ts";
import { mutateChannels } from "../../src/config/channels/store/loadedChannels.ts";
import { noteChromeLaunchVersion } from "../../src/config/services/health/health.ts";
import path from "node:path";
import { postJson } from "../helpers/integration.helpers.ts";
import { readFile } from "node:fs/promises";

const chrome = useChrome();

// The most Tabs a row takes from a form's logo address to a tag box the channel does not carry, past the number of tags a vocabulary holds.
const MAX_TAG_STEPS = 40;

/**
 * One tab group as a row drives it: the root attribute recording its selection, the tab its address opens under for a subtab group, its tab ids in the bar's
 * order, the selector of a tab's button, and the class and id of its panels.
 */
interface DrivenGroup {

  readonly attribute: string;
  readonly button: (id: string) => string;
  readonly ids: readonly string[];
  readonly panel: (id: string) => string;
  readonly panels: string;
  readonly parent?: string;
}

const MAIN: DrivenGroup = {

  attribute: MAIN_TAB_GROUP.attribute,
  button: (id) => ".tab-btn[data-category=\"" + id + "\"]",
  ids: MAIN_TABS.map(({ id }) => id),
  panel: (id) => "panel-" + id,
  panels: ".tab-panel"
};

const SUBTAB_GROUPS: readonly DrivenGroup[] = [
  {

    attribute: CHANNELS_SUBTAB_GROUP.attribute,
    button: (id) => ".channels-subtab-btn[data-channels-subtab=\"" + id + "\"]",
    ids: CHANNELS_SUBTABS.map(({ id }) => id),
    panel: (id) => "channels-subtab-" + id,
    panels: ".channels-subtab-panel",
    parent: CHANNELS_SUBTAB_GROUP.parent
  },
  {

    attribute: CONFIG_SUBTAB_GROUP.attribute,
    button: (id) => ".subtab-btn[data-subtab=\"" + id + "\"]",
    ids: CONFIG_SUBTABS.map(({ id }) => id),
    panel: (id) => "subtab-" + id,
    panels: ".subtab-panel",
    parent: CONFIG_SUBTAB_GROUP.parent
  }
];

/**
 * Reads a tab group as the page shows it: the tab its root attribute selects, the ids of its panels Chrome renders, and the tab whose button holds the focus.
 * @param row - The row.
 * @param group - The group.
 * @returns The group's selection, its rendered panels and its focused tab, null where none.
 */
async function readGroup(row: BrowserRow, group: DrivenGroup): Promise<{ focused: string | null; panels: string[]; selected: string | null }> {

  const buttons = group.ids.map((id) => ({ id, selector: group.button(id) }));

  return row.page.evaluate(({ attribute, panels, tabs }) => ({

    focused: tabs.find(({ selector }) => document.activeElement === document.querySelector(selector))?.id ?? null,
    panels: Array.from(document.querySelectorAll(panels)).filter((panel) => panel.checkVisibility()).map((panel) => panel.id),
    selected: document.documentElement.getAttribute(attribute)
  }), { attribute: group.attribute, panels: group.panels, tabs: buttons });
}

/**
 * Reads every element carrying the hidden attribute that Chrome renders, on the page as it stands and, where asked, with each dialog it holds opened in turn, a
 * dialog whose container the page renders, as a person's own press would open it there. Each dialog is shown modal for the read and closed after it.
 * @param row - The row.
 * @param options - Where the page stands and what the read opens.
 * @param options.dialogs - Whether the read opens each dialog in turn.
 * @param options.where - Where the page stands, for the reading's lines.
 * @returns How many elements carry the attribute, and a line for each one rendered, naming where and the element.
 */
async function renderedHidden(row: BrowserRow, { dialogs, where }: { readonly dialogs: boolean; readonly where: string }): Promise<{ carrying: number;
  rendered: string[]; }> {

  return row.page.evaluate((place, opens) => {

    const rendered: string[] = [];
    const name = (element: Element): string => element.tagName.toLowerCase() + ((element.id === "") ? "" : "#" + element.id) +
      Array.from(element.classList, (token) => "." + token).join("");
    const read = (at: string): void => {

      rendered.push(...Array.from(document.querySelectorAll("[hidden]")).filter((element) => element.checkVisibility()).map((element) => at + ": " + name(element)));
    };

    read(place);

    for(const dialog of opens ? Array.from(document.querySelectorAll("dialog")) : []) {

      if(dialog.open || !(dialog.parentElement?.checkVisibility() ?? false)) {

        continue;
      }

      dialog.showModal();
      read(place + " with " + name(dialog) + " open");
      dialog.close();
    }

    return { carrying: document.querySelectorAll("[hidden]").length, rendered };
  }, where, dialogs);
}

/**
 * Tab steps the focus past the page's last control and out of the document within this many presses on any tab.
 */
const TAB_WALK_LIMIT = 4000;

/**
 * Reads the control the focus has just reached, judged against the focus ring: whether the focus left the document, came back to a control already reached or
 * stepped outside the element the walk keeps to, and otherwise the control's name with what keeps its ring from showing whole - no outline, a color other than
 * the ring token's, or a box that clips its overflow cutting it - none when the ring shows.
 * @param row - The row.
 * @param options - The ring and the walk's bounds.
 * @param options.ring - The ring token's color, as the page resolves it for the mode it shows.
 * @param options.within - The selector of the element the walk keeps to, none for the whole page.
 * @returns The reading.
 */
async function readFocusRing(row: BrowserRow, { ring, within = null }: { readonly ring: string; readonly within?: string | null }): Promise<{ control: string;
  done: boolean; misses: string[]; }> {

  return row.page.evaluate((token, bound) => {

    const harness = window as unknown as { harnessRingReached?: WeakSet<Element> };
    const reached = harness.harnessRingReached ??= new WeakSet<Element>();
    const control = document.activeElement;

    if(!control || (control === document.body) || reached.has(control) || ((bound !== null) && !control.closest(bound))) {

      return { control: "", done: true, misses: [] };
    }

    reached.add(control);

    const style = getComputedStyle(control);
    const width = Number.parseFloat(style.outlineWidth);
    const reach = Number.parseFloat(style.outlineOffset) + width;
    const box = control.getBoundingClientRect();
    const misses: string[] = [];

    if(!control.matches(":focus-visible")) {

      misses.push("the focus is not visible");
    }

    if((style.outlineStyle === "none") || !(width > 0)) {

      misses.push("no outline");
    }

    if(style.outlineColor !== token) {

      misses.push("an outline in " + style.outlineColor + " where the ring token is " + token);
    }

    /* Each ancestor that clips its overflow cuts what falls outside its padding box, so the ring's outer edge must stand inside that box. An open popover or a
     * modal dialog stands in the top layer, where no box of the page around it clips it, so the walk up ends with it.
     */
    for(let ancestor = control.parentElement; ancestor && (ancestor !== document.body); ancestor = ancestor.parentElement) {

      const clip = getComputedStyle(ancestor);

      if((clip.overflowX !== "visible") || (clip.overflowY !== "visible")) {

        const frame = ancestor.getBoundingClientRect();
        const left = frame.left + ancestor.clientLeft;
        const top = frame.top + ancestor.clientTop;

        if(((box.left - reach) < (left - 0.5)) || ((box.top - reach) < (top - 0.5)) || ((box.right + reach) > (left + ancestor.clientWidth + 0.5)) ||
          ((box.bottom + reach) > (top + ancestor.clientHeight + 0.5))) {

          misses.push("a ring cut by " + ancestor.tagName.toLowerCase() + Array.from(ancestor.classList, (name) => "." + name).join(""));
        }
      }

      if(ancestor.matches(":popover-open, :modal")) {

        break;
      }
    }

    const label = control.getAttribute("aria-label") ?? control.getAttribute("title") ?? control.textContent.trim().slice(0, 40);

    return { control: control.tagName.toLowerCase() + ((control.id === "") ? "" : "#" + control.id) + Array.from(control.classList, (name) => "." + name).join("") +
      " \"" + label + "\"", done: false, misses };
  }, ring, within);
}

/**
 * Walks the focus ring through the controls Tab reaches, reading each as the focus lands on it, until Tab steps out of the document, back to a control already
 * read or outside the element the walk keeps to. A walk that starts on the control a key's open has just focused reads that control first.
 * @param row - The row.
 * @param options - Where the walk runs.
 * @param options.first - Whether the focus already stands on the walk's first control. Defaults to false, the walk's first Tab reaching it.
 * @param options.ring - The ring token's color, as the page resolves it.
 * @param options.where - Where the walk runs, for its lines.
 * @param options.within - The selector of the element the walk keeps to, none for the whole page.
 * @returns How many controls the walk read, and a line for each ring that does not show whole.
 */
async function walkRing(row: BrowserRow, { first = false, ring, where, within = null }: { readonly first?: boolean; readonly ring: string; readonly where: string;
  readonly within?: string | null; }): Promise<{ controls: number; misses: string[] }> {

  const misses: string[] = [];
  let controls = 0;

  for(let press = 0; press < TAB_WALK_LIMIT; press++) {

    if(!first || (press > 0)) {

      // eslint-disable-next-line no-await-in-loop -- Each Tab moves from the control the Tab before it reached.
      await row.page.keyboard.press("Tab");
    }

    // eslint-disable-next-line no-await-in-loop -- The control is read once its Tab has landed.
    const reading = await readFocusRing(row, { ring, within });

    if(reading.done) {

      break;
    }

    controls++;
    misses.push(...reading.misses.map((miss) => where + ": " + reading.control + " shows " + miss));
  }

  return { controls, misses };
}

/**
 * Asserts a group shows one tab: selected on the root element, its panel the group's one rendered panel.
 * @param row - The row.
 * @param group - The group.
 * @param id - The tab.
 * @param how - How the tab was opened, for the message.
 */
async function assertOpen(row: BrowserRow, group: DrivenGroup, id: string, how: string): Promise<void> {

  const { panels, selected } = await readGroup(row, group);

  assert.deepEqual({ panels, selected }, { panels: [group.panel(id)], selected: id }, id + " opens " + how);
}

/**
 * Reads where Tab takes the focus into a group's bar and on out of it: one Tab from the last control Tab reaches before the bar, and a second. Where no control
 * stands before the bar the caller has just loaded the page, so the first Tab starts from the page's top.
 * @param row - The row.
 * @param group - The group.
 * @returns The group's tab the first Tab focuses, null where it focuses none, and whether the second Tab takes the focus out of the bar.
 */
async function tabThroughBar(row: BrowserRow, group: DrivenGroup): Promise<{ entered: string | null; left: boolean }> {

  const tab = group.button(group.ids[0] ?? "");

  await row.page.evaluate((selector) => {

    const bar = document.querySelector(selector)?.closest("[role=\"tablist\"]");

    if(!bar) {

      return;
    }

    const before = (control: HTMLElement): boolean => !control.matches("[tabindex=\"-1\"], :disabled") && control.checkVisibility() && !control.contains(bar) &&
      ((bar.compareDocumentPosition(control) & Node.DOCUMENT_POSITION_PRECEDING) !== 0);

    Array.from(document.querySelectorAll<HTMLElement>("a[href], button, input, select, textarea, [tabindex]")).filter(before).at(-1)?.focus();
  }, tab);
  await row.page.keyboard.press("Tab");

  const { focused } = await readGroup(row, group);

  await row.page.keyboard.press("Tab");

  const left = await row.page.evaluate((selector) => !(document.querySelector(selector)?.closest("[role=\"tablist\"]")?.contains(document.activeElement) ?? false),
    tab);

  return { entered: focused, left };
}

describe("the landing page in Chrome", () => {

  test("the page loads with no console error, no page error and no failed request of its own origin, in Chrome " + String(MINIMUM_CHROME_VERSION) + " or later",
    async () => {

      await using row = await openRow(chrome());

      await row.load("/");
      await assertCleanLoad(chrome(), row);
    });

  test("every main tab opens by click, by the Left and Right arrows with the focus on the tab reached, and by address", async () => {

    await using row = await openRow(chrome());

    const count = MAIN.ids.length;

    await row.load("/");

    for(const id of MAIN.ids) {

      // eslint-disable-next-line no-await-in-loop -- Each tab opens from the one the click before it left open.
      await row.page.click(MAIN.button(id));
      // eslint-disable-next-line no-await-in-loop -- The tab is read once its click has landed.
      await assertOpen(row, MAIN, id, "by click");
    }

    // The arrows step from the first tab through every tab and back to it, each way, wrapping at the ends.
    const [first = ""] = MAIN.ids;

    await row.page.click(MAIN.button(first));

    for(const [ key, at ] of [ [ "ArrowRight", (step: number): number => step % count ], [ "ArrowLeft", (step: number): number => (count - step) % count ] ] as const) {

      for(let step = 1; step <= count; step++) {

        const id = MAIN.ids[at(step)] ?? "";

        // eslint-disable-next-line no-await-in-loop -- Each key moves from the tab the key before it reached.
        await row.page.keyboard.press(key);

        // eslint-disable-next-line no-await-in-loop -- The tab is read once its key has landed.
        assert.deepEqual(await readGroup(row, MAIN), { focused: id, panels: [MAIN.panel(id)], selected: id }, id + " opens by " + key + " with the focus on it");
      }
    }

    // End and Home reach the last tab and the first, from the first tab the arrows left open.
    for(const [ key, id ] of [ [ "End", MAIN.ids.at(-1) ?? "" ], [ "Home", first ] ] as const) {

      // eslint-disable-next-line no-await-in-loop -- Each key moves from the tab the key before it reached.
      await row.page.keyboard.press(key);

      // eslint-disable-next-line no-await-in-loop -- The tab is read once its key has landed.
      assert.deepEqual(await readGroup(row, MAIN), { focused: id, panels: [MAIN.panel(id)], selected: id }, id + " opens by " + key + " with the focus on it");
    }

    // No control stands before the bar, so the first Tab on a page just loaded enters it, at the tab the address selects alone, and the next leaves it.
    for(const id of MAIN.ids) {

      // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
      await row.load("/#" + id);
      // eslint-disable-next-line no-await-in-loop -- The tab is read once its address has loaded.
      await assertOpen(row, MAIN, id, "by address");
      // eslint-disable-next-line no-await-in-loop -- Tab moves once the address has loaded.
      assert.deepEqual(await tabThroughBar(row, MAIN), { entered: id, left: true }, "Tab enters the bar at " + id + " alone");
    }
  });

  test("every subtab opens by click, by the Left and Right arrows with the focus on the subtab reached, and by address", async () => {

    await using row = await openRow(chrome());

    for(const group of SUBTAB_GROUPS) {

      // eslint-disable-next-line no-await-in-loop -- Each group's subtabs are driven on their own tab's page in turn.
      await row.load("/#" + String(group.parent));

      for(const id of group.ids) {

        // eslint-disable-next-line no-await-in-loop -- Each subtab opens from the one the click before it left open.
        await row.page.click(group.button(id));
        // eslint-disable-next-line no-await-in-loop -- The subtab is read once its click has landed.
        await assertOpen(row, group, id, "by click");
      }

      // The arrows step from the first subtab through every subtab and back to it, each way, wrapping at the ends.
      const [ first = "", second = "" ] = group.ids;
      const count = group.ids.length;

      // eslint-disable-next-line no-await-in-loop -- The arrows start from the group's first subtab once its clicks have landed.
      await row.page.click(group.button(first));

      for(const [ key, at ] of [ [ "ArrowRight", (step: number): number => step % count ], [ "ArrowLeft", (step: number): number => (count - step) % count ] ] as const) {

        for(let step = 1; step <= count; step++) {

          const id = group.ids[at(step)] ?? "";

          // eslint-disable-next-line no-await-in-loop -- Each key moves from the subtab the key before it reached.
          await row.page.keyboard.press(key);

          // eslint-disable-next-line no-await-in-loop -- The subtab is read once its key has landed.
          assert.deepEqual(await readGroup(row, group), { focused: id, panels: [group.panel(id)], selected: id },
            id + " opens by " + key + " with the focus on it");
        }
      }

      // End and Home reach the last subtab and the first, from the first subtab the arrows left open.
      for(const [ key, id ] of [ [ "End", group.ids.at(-1) ?? "" ], [ "Home", first ] ] as const) {

        // eslint-disable-next-line no-await-in-loop -- Each key moves from the subtab the key before it reached.
        await row.page.keyboard.press(key);

        // eslint-disable-next-line no-await-in-loop -- The subtab is read once its key has landed.
        assert.deepEqual(await readGroup(row, group), { focused: id, panels: [group.panel(id)], selected: id },
          id + " opens by " + key + " with the focus on it");
      }

      /* A script can focus a subtab's button without a switch, which Tab cannot, the selected subtab being the bar's one Tab stop, so a step starts from the
       * subtab the bar selects and never from the focused button: with the first subtab selected and the focus on the last, Right reaches the second.
       */
      // eslint-disable-next-line no-await-in-loop -- The focus moves once the keys above have landed.
      await row.page.focus(group.button(group.ids.at(-1) ?? ""));
      // eslint-disable-next-line no-await-in-loop -- The key moves once the focus has.
      await row.page.keyboard.press("ArrowRight");

      // eslint-disable-next-line no-await-in-loop -- The subtab is read once its key has landed.
      assert.deepEqual(await readGroup(row, group), { focused: second, panels: [group.panel(second)], selected: second },
        "Right steps from the selected subtab");

      // An address naming the subtab outranks the choice the clicks saved, so each load opens the subtab it names, and Tab from the control before the bar
      // enters it at that subtab alone, the next Tab leaving the bar.
      for(const id of group.ids) {

        // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
        await row.load("/#" + String(group.parent) + "/" + id);
        // eslint-disable-next-line no-await-in-loop -- The subtab is read once its address has loaded.
        await assertOpen(row, group, id, "by address");
        // eslint-disable-next-line no-await-in-loop -- Tab moves once the address has loaded.
        assert.deepEqual(await tabThroughBar(row, group), { entered: id, left: true }, "Tab enters the bar at " + id + " alone");
      }
    }
  });

  test("a load at a tab's address shows that tab's panel in every frame until its load that shows a panel, its first paint among them", async () => {

    await using row = await openRow(chrome());

    /* The recorder runs in every document the page loads, ahead of the document's own scripts, and records the panels Chrome renders at each animation frame,
     * asking for the next frame until the document's load event. A page this quick often draws its first frame only after its load event, so the frame already
     * asked for when the load fires is recorded too, as the first paint, and the recording is settled once a frame has run after the load.
     */
    await row.page.evaluateOnNewDocument(() => {

      const recording = { frames: [] as string[][], settled: false };
      let loaded = false;

      Object.defineProperty(window, "harnessPanelFrames", { value: recording });
      window.addEventListener("load", () => { loaded = true; });

      const record = (): void => {

        recording.frames.push(Array.from(document.querySelectorAll(".tab-panel")).filter((panel) => panel.checkVisibility()).map((panel) => panel.id));
        recording.settled = loaded;

        if(!loaded) {

          requestAnimationFrame(record);
        }
      };

      requestAnimationFrame(record);
    });

    for(const id of MAIN.ids) {

      // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
      await row.load("/#" + id);

      // eslint-disable-next-line no-await-in-loop -- The frames are read once the recording has settled.
      const frames = await (await row.page.waitForFunction(() => {

        const recording = (window as unknown as { harnessPanelFrames: { frames: string[][]; settled: boolean } }).harnessPanelFrames;

        return recording.settled ? recording.frames : null;
      })).jsonValue();
      const showing = (frames ?? []).filter((panels) => panels.length > 0);

      assert.ok(showing.length > 0, "a frame of the load at #" + id + " shows a panel");
      assert.deepEqual(showing.filter((panels) => (panels.length !== 1) || (panels[0] !== MAIN.panel(id))), [], "every such frame shows " + MAIN.panel(id) + " alone");
    }
  });

  test("the Manage Channels menu takes Escape, the arrows, Home and End, and the tag manager it opens keeps Tab off the page behind it, closes on Escape and " +
    "gives the focus back to the menu's opener", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");

    // The shown menu, the index of its item holding the focus, and whether the focus is on the menu's button.
    const readMenu = async (): Promise<{ focus: number; items: number; onOpener: boolean; shown: boolean }> => row.page.evaluate((action) => {

      const menu = document.querySelector(".dropdown-menu:popover-open");
      const items = menu ? Array.from(menu.querySelectorAll("button")) : [];

      return {

        focus: items.findIndex((item) => item === document.activeElement),
        items: items.length,
        onOpener: document.activeElement?.id === "manage-channels-btn",
        shown: (menu?.querySelector("[data-click-action=\"" + action + "\"]") ?? null) !== null
      };
    }, ACTIONS.openTagManager);

    await row.page.click("#manage-channels-btn");

    const opened = await readMenu();
    const last = opened.items - 1;

    assert.deepEqual(opened, { focus: -1, items: opened.items, onOpener: true, shown: true }, "a click opens the menu with the focus on its button");
    assert.ok(opened.items > 2, "precondition: the menu holds more than two items");

    const steps: readonly (readonly [ KeyInput, number ])[] = [ [ "ArrowDown", 0 ], [ "ArrowDown", 1 ], [ "End", last ], [ "ArrowDown", last ], [ "ArrowUp", last - 1 ],
      [ "Home", 0 ], [ "ArrowUp", 0 ] ];

    for(const [ key, focus ] of steps) {

      // eslint-disable-next-line no-await-in-loop -- Each key moves from the item the key before it reached.
      await row.page.keyboard.press(key);
      // eslint-disable-next-line no-await-in-loop -- The menu is read once its key has landed.
      assert.equal((await readMenu()).focus, focus, key + " moves the focus to item " + String(focus));
    }

    await row.page.keyboard.press("Escape");

    assert.deepEqual(await readMenu(), { focus: -1, items: 0, onOpener: true, shown: false }, "Escape closes the menu and gives the focus back to its button");

    // Manage Tags is reached by the arrows and pressed by Enter, as a keyboard reaches it.
    await row.page.click("#manage-channels-btn");

    const manageTags = await row.page.evaluate((action) => Array.from(document.querySelectorAll(".dropdown-menu:popover-open button"))
      .findIndex((item) => item.getAttribute("data-click-action") === action), ACTIONS.openTagManager);

    for(let step = 0; step <= manageTags; step++) {

      // eslint-disable-next-line no-await-in-loop -- Each key moves from the item the key before it reached.
      await row.page.keyboard.press("ArrowDown");
    }

    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => (document.getElementById("tag-manager-modal") as HTMLDialogElement | null)?.open ?? false);

    // Whether the tag manager is open, whether it holds the focus, whether a control of the page behind it does, and whether the focus is on the menu's button.
    const readDialog = async (): Promise<{ behind: boolean; inside: boolean; onOpener: boolean; open: boolean }> => row.page.evaluate(() => {

      const modal = document.getElementById("tag-manager-modal") as HTMLDialogElement | null;
      const active = document.activeElement;

      return {

        behind: (active !== null) && (active !== document.body) && !(modal?.contains(active) ?? false),
        inside: modal?.contains(active) ?? false,
        onOpener: active?.id === "manage-channels-btn",
        open: modal?.open ?? false
      };
    });

    assert.deepEqual(await readDialog(), { behind: false, inside: true, onOpener: false, open: true }, "the tag manager opens holding the focus");

    // Tab from the dialog's last control leaves the page behind it alone, since the browser holds that page inert, wherever else the focus goes.
    await using controls = await reachableControls(row.page, "#tag-manager-modal");

    await row.page.evaluate((stops) => { stops.at(-1)?.focus(); }, controls);

    assert.equal((await readDialog()).inside, true, "precondition: the tag manager's last control holds the focus");

    await row.page.keyboard.press("Tab");

    assert.equal((await readDialog()).behind, false, "Tab from the tag manager's last control lands on no control of the page behind it");

    await row.page.keyboard.press("Escape");

    const { behind: _behind, ...closed } = await readDialog();

    assert.deepEqual(closed, { inside: false, onOpener: true, open: false }, "Escape closes the tag manager and gives the focus back to the menu's button");
  });

  test("a user channel created through the page's own route shows a row whose computed background is its tint, and a builtin channel's even row none", async () => {

    await using row = await openRow(chrome());

    const created = await postJson(row, "/config/channels", { channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: "look-user",
      logoUrl: "", name: "Look User", profile: "", stationId: "", tags: "", url: "https://example.test/look-user" });

    assert.equal(created.body["success"], true, "precondition: the create route answers success");

    await row.load("/#channels");

    // No rule stripes the table's rows, so a builtin channel's even row computes no background, and the user channel's row computes its tint.
    const backgrounds = await row.page.evaluate(() => {

      const builtin = document.querySelector(".channel-table-wrapper .channel-table tbody tr:nth-child(even):not(.user-channel)");
      const user = document.getElementById("display-row-look-user");

      return { builtin: builtin ? getComputedStyle(builtin).backgroundColor : null, user: user ? getComputedStyle(user).backgroundColor : null };
    });

    assert.equal(backgrounds.builtin, "rgba(0, 0, 0, 0)", "precondition: a builtin channel's even row draws no fill");
    assert.ok((backgrounds.user !== null) && (backgrounds.user !== "rgba(0, 0, 0, 0)"), "the user channel's row draws its tint; it computes " +
      String(backgrounds.user));
  });

  test("a column turned off in Table options is not rendered, its header and its cells, and turned on again is", async () => {

    // The column is turned on first where the served preferences have it off, so each press reads the change it makes. A press on a box is a person's own.
    await using row = await openRow(chrome());

    await row.load("/#channels");

    const box = "#column-picker-menu input[data-col-class=\"col-profile\"]";
    const rendered = async (): Promise<{ cell: boolean; header: boolean }> => row.page.evaluate(() => {

      const cell = document.querySelector(".channel-table tbody tr:not(.channel-disabled) td.col-profile");

      return { cell: cell?.checkVisibility() ?? false, header: document.querySelector(".channel-table th.col-profile")?.checkVisibility() ?? false };
    });
    const press = async (): Promise<void> => {

      await row.page.click(".btn-col-picker");
      await row.page.waitForSelector("#column-picker-menu:popover-open");
      await row.page.click(box);
      await row.page.keyboard.press("Escape");
      await settleFrames(row);
    };

    if(!await row.page.$eval(box, (input) => input.checked)) {

      await press();
    }

    assert.deepEqual(await rendered(), { cell: true, header: true }, "precondition: the Profile column is drawn while it is on");

    await press();

    assert.deepEqual(await rendered(), { cell: false, header: false }, "the column turned off draws neither its header nor its cells");

    await press();

    assert.deepEqual(await rendered(), { cell: true, header: true }, "and turned on again draws its header and its cells");
  });

  test("a disabled row, a row the service list leaves out and a row whose every source is off each compute apart from a plain row and from each other", async () => {

    /* The server names each state by a class of the row, which rows of the table carry here with Show disabled on, so the sheet's rules for each are read as
     * Chrome computes them, by the name cell's opacity and its font's style.
     */
    await using row = await openRow(chrome());

    await row.load("/#channels");

    const looks = await row.page.evaluate(() => {

      document.querySelector(".channel-table")?.classList.remove("hide-disabled");

      const rows = Array.from(document.querySelectorAll(".channel-table tbody tr")).filter((tableRow) => !tableRow.className);
      const states = [ "", "channel-disabled", "channel-unavailable", "channel-sources-off" ];

      return states.map((state, index) => {

        const tableRow = rows[index];

        if(state && tableRow) {

          tableRow.classList.add(state);
        }

        const cell = tableRow?.firstElementChild;
        const style = cell ? getComputedStyle(cell) : null;

        return { fontStyle: style?.fontStyle ?? "", opacity: style?.opacity ?? "", shown: cell?.checkVisibility() ?? false, state: state || "plain" };
      });
    });

    assert.deepEqual(looks.map(({ shown }) => shown), [ true, true, true, true ], "precondition: each row shows");
    assert.equal(new Set(looks.map(({ fontStyle, opacity }) => opacity + " " + fontStyle)).size, looks.length, "each state computes apart: " +
      JSON.stringify(looks));
  });

  test("a channel's opened Login panel draws Verified in the success color and Needs login in the failed state's", async () => {

    /* The panel is opened once to learn the site its row logs in to, then the site is marked verified, as a login check marks it, and then needing a login, as a
     * tune that meets its login page marks it, the panel opened again after each mark, since each open reads the state anew from the server.
     */
    await using row = await openRow(chrome());

    await row.load("/#channels");

    const login = "#display-row-abc [data-click-action=\"" + ACTIONS.toggleChannelLoginPanel + "\"]";
    const panel = "#" + CHANNEL_MENU_IDS.sourcePanel;
    const read = async (): Promise<{ color: string; words: string }> => {

      await row.page.click(login);
      await row.page.waitForSelector(panel + ":popover-open .login-alert-row");

      const state = await row.page.$eval(panel + " .login-alert-words", (span) => ({ color: getComputedStyle(span).color, words: span.textContent }));

      await row.page.keyboard.press("Escape");

      return state;
    };

    assert.equal((await read()).words, "Not yet verified", "precondition: the site's login is not yet verified");

    const domain = await row.page.$eval(panel + " .login-alert-row [data-domain]", (display) => display.getAttribute("data-domain") ?? "");

    markSignInVerified({ domain, kind: "site" });

    const verified = await read();

    markSignInNeedsLogin({ domain, kind: "site" });

    const needsLogin = await read();
    const failed = await resolveInPage(row, "color", "var(--status-error-text)");
    const success = await resolveInPage(row, "color", "var(--status-success-text)");

    assert.deepEqual({ needsLogin, verified }, { needsLogin: { color: failed, words: "Needs login" }, verified: { color: success, words: "Verified" } },
      "each state's words compute its meaning's color");
  });

  test("Tab reaches a tag pill's box in the add form and in Edit Channel's Details, Space toggles it, and the form's tags field gains the tag", async () => {

    /* Each form's tags follow its logo address in the keys' order, so Tab from that field reaches the first tag's box, which its pill is drawn over, and each Tab
     * after it the next tag's, until one the channel does not carry, whose Space the row reads.
     */
    await using row = await openRow(chrome());

    await row.load("/#channels");

    const tagByKeys = async (from: string, field: string): Promise<{ checked: boolean; gained: boolean; reached: boolean }> => {

      await row.page.focus(from);

      for(let step = 0; step < MAX_TAG_STEPS; step++) {

        // eslint-disable-next-line no-await-in-loop -- Each Tab moves from the box the Tab before it reached.
        await row.page.keyboard.press("Tab");

        // eslint-disable-next-line no-await-in-loop -- The focus is read once its Tab has landed.
        if(await row.page.evaluate(() => (document.activeElement instanceof HTMLInputElement) && document.activeElement.classList.contains("tag-checkbox") &&
          !document.activeElement.checked)) {

          break;
        }
      }

      const tag = await row.page.evaluate(() => (document.activeElement?.classList.contains("tag-checkbox") ?? false) ?
        document.activeElement?.getAttribute("data-tag") ?? "" : "");

      await row.page.keyboard.press("Space");

      return row.page.evaluate((id, name) => ({ checked: (document.activeElement as HTMLInputElement | null)?.checked ?? false,
        gained: (name !== "") && ((document.getElementById(id) as HTMLInputElement | null)?.value.split(", ").includes(name) ?? false), reached: name !== "" }),
      field, tag);
    };

    // The add form, opened as a person opens it, with its advanced section open.
    await row.page.click("#manage-channels-btn");
    await row.page.click("#manage-channels-menu [data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]");
    await row.page.click("#add-advanced > summary");

    assert.deepEqual(await tagByKeys("#add-logoUrl", "add-tags-hidden"), { checked: true, gained: true, reached: true }, "the add form's tag");

    await openChannelEditor(row, "#display-row-abc");

    assert.deepEqual(await tagByKeys("#edit-abc-logoUrl", "edit-abc-tags-hidden"), { checked: true, gained: true, reached: true }, "Edit Channel's tag");
  });

  test("a tag pill reached with Tab draws the focus ring, a changed field shows its dot, and a customized row's first shown cell draws its bar", async () => {

    /* abc carries a name of its own, so its row is a customized one and its editor's name field a changed one. The pill draws the ring for its box, which is
     * clipped to nothing; the dot before the changed field's label is the one mark the field keeps; and the bar sets the customized row apart in the table. Each
     * reads as the page computes it against the token it is drawn from.
     */
    await using row = await openRow(chrome());

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "ABC Custom Name" };
    });
    await row.load("/#channels");

    const bar = await row.page.$eval("#display-row-abc", (tableRow) => [ tableRow.classList.contains("channel-override"),
      getComputedStyle(Array.from(tableRow.children).find((cell) => cell.checkVisibility()) ?? tableRow).boxShadow ]);

    assert.deepEqual(bar, [ true, await resolveInPage(row, "box-shadow", "inset 3px 0 0 var(--interactive-primary)") ],
      "the customized row's first shown cell draws the accent bar");

    await openChannelEditor(row, "#display-row-abc");

    const dot = await row.page.$eval("#channel-editor .modified-dot", (mark) => {

      const { height, width } = mark.getBoundingClientRect();

      return { color: getComputedStyle(mark).backgroundColor, height, shown: mark.checkVisibility(), width };
    });

    assert.deepEqual(dot, { color: await resolveInPage(row, "background-color", "var(--interactive-primary)"), height: 8, shown: true, width: 8 },
      "the changed field shows its dot in the accent");

    await row.page.focus("#edit-abc-logoUrl");

    for(let step = 0; step < MAX_TAG_STEPS; step++) {

      // eslint-disable-next-line no-await-in-loop -- Each Tab moves from the control the Tab before it reached.
      await row.page.keyboard.press("Tab");

      // eslint-disable-next-line no-await-in-loop -- The focus is read once its Tab has landed.
      if(await row.page.evaluate(() => document.activeElement?.classList.contains("tag-checkbox") ?? false)) {

        break;
      }
    }

    const ring = await row.page.evaluate(() => {

      const pill = document.activeElement?.classList.contains("tag-checkbox") ? document.activeElement.nextElementSibling : null;
      const style = pill ? getComputedStyle(pill) : null;

      return style ? [ style.outlineStyle, style.outlineWidth, style.outlineColor ] : [];
    });

    assert.deepEqual(ring, [ "solid", "2px", await resolveInPage(row, "outline-color", "var(--focus-ring)") ], "the pill of the tag box Tab reached draws the ring");
  });

  test("the Profile Reference panel renders only once its link expands it", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await row.page.click("#manage-channels-btn");
    await row.page.click("#manage-channels-menu [data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]");

    const rendered = async (): Promise<boolean> => row.page.evaluate(() => document.getElementById("profile-reference")?.checkVisibility() ?? false);

    assert.equal(await rendered(), false, "the panel stays unrendered beside the open add form");

    await row.page.click("#add-channel-form [data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]");

    assert.equal(await rendered(), true, "its link expands it");

    await row.page.click("#profile-reference .profile-reference-close");

    assert.equal(await rendered(), false, "and its X closes it");
  });

  test("on a touch screen a ranked row's grip alone computes touch-action: none, so a touch on any other part of the row scrolls the page", async () => {

    // A saved list with Hulu's automatic login on gives its row every part a ranked row draws: grip, rank, box, name, count, login, anchor and switch.
    await using row = await openRow(chrome());

    await emulateTouch(row);
    await postJson(row, "/config/service-order", { services: [ "hulu", "direct" ] });
    await postJson(row, "/config/automatic-login", { enabled: true, service: "hulu" });
    await row.load("/#channels/services");

    assert.equal(await row.page.evaluate(() => matchMedia("(hover: none)").matches), true, "precondition: the page reads a touch screen");

    const parts = await row.page.$eval("#channels-subtab-services .service-list-ranked .service-row[data-tag=\"hulu\"]", (each) => [ each,
      ...Array.from(each.querySelectorAll("*")) ].filter((part) => part.checkVisibility()).map((part) => ({ grip: part.classList.contains("service-grip"),
      none: getComputedStyle(part).touchAction === "none", part: part.tagName.toLowerCase() + "." + Array.from(part.classList).join(".") })));

    assert.ok([ ".anchor-toggle", ".service-count", ".service-login", ".service-login-icon" ].every((name) => parts.some(({ part }) => part.includes(name))),
      "precondition: the row shows every part a ranked row draws");
    assert.deepEqual(parts.filter(({ none }) => none).map(({ grip }) => grip), [true], "the grip alone computes none, " +
      JSON.stringify(parts.filter(({ none }) => none).map(({ part }) => part)));
  });

  test("under a reduced-motion preference a Services row located from a login line keeps its outline for most of its highlight's time, then loses its " +
    "located mark", async () => {

    /* Hulu needs a login with its automatic login off, so its Overview line links to its switch's row on the Services tab. The page is sampled at each frame
     * from before the press: how long after the row takes its located mark its outline still stands, and when the mark leaves, which ends the row's one
     * animation, held still under reduced motion. A row that never takes or never loses the mark ends the sampling at its limit.
     */
    await using row = await openRow(chrome());

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "reduce" }]);
    await row.load("/#overview");

    const link = "#panel-overview a.login-alert-setup[href=\"#channels/services/hulu\"]";

    assert.ok(await row.page.$(link), "precondition: Hulu's login line links to its switch's row");

    const sampled = row.page.evaluate((target, name, limit) => {

      const { promise, resolve } = Promise.withResolvers<{ held: number; left: number; outline: string }>();
      const began = performance.now();
      let marked: number | undefined;
      let held = 0;
      const sample = (now: number): void => {

        const each = document.querySelector(target);
        const located = each?.classList.contains(name) ?? false;

        marked ??= located ? now : undefined;

        if(located && (marked !== undefined) && each && (getComputedStyle(each).outlineStyle === "solid")) {

          held = now - marked;
        }

        if(((marked !== undefined) && !located) || ((now - (marked ?? began)) > limit)) {

          resolve({ held, left: located ? -1 : now - (marked ?? now), outline: each ? getComputedStyle(each).outlineStyle : "" });

          return;
        }

        requestAnimationFrame(sample);
      };

      requestAnimationFrame(sample);

      return promise;
    }, "#channels-subtab-services .service-row[data-tag=\"hulu\"]", ROW_LOCATED_CLASS, ROW_LOCATED_MS * 2);

    await row.page.click(link);

    const { held, left, outline } = await sampled;

    assert.ok(held >= (ROW_LOCATED_MS * 0.75), "the outline stands for most of the highlight's time, " + String(held) + "ms of " + String(ROW_LOCATED_MS));
    assert.ok((left >= held) && (left <= (ROW_LOCATED_MS * 1.5)), "then the row loses its located mark, " + String(left) + "ms after it took it");
    assert.equal(outline, "none", "and its outline with it");
  });

  test("under a reduced-motion preference a Services row located from a login line computes no transition while the rows around it slide aside for a held " +
    "row", async () => {

    /* Hulu's login line locates its row, and Chrome's own pointer then holds the row beside it by its grip, so the list carries the class its other rows slide
     * aside under. The reading is taken at once, while the located row still carries its mark, whose exemption from the guard keeps to the highlight's
     * animation, so the row jumps as every other row does. Escape ends the hold before the button lifts, so the list stays as it stood.
     */
    await using row = await openRow(chrome());

    const list = "#channels-subtab-services .service-list-ranked";

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    await postJson(row, "/config/service-order", { services: [ "hulu", "direct" ] });
    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "reduce" }]);
    await row.load("/#overview");
    await row.page.click("#panel-overview a.login-alert-setup[href=\"#channels/services/hulu\"]");
    await row.page.waitForSelector(list + " .service-row[data-tag=\"hulu\"]." + ROW_LOCATED_CLASS);

    const grip = await row.page.$eval(list + " .service-row[data-tag=\"direct\"] .service-grip", (each) => {

      const { height, left, top, width } = each.getBoundingClientRect();
      const at = { x: left + (width / 2), y: top + (height / 2) };

      return { ...at, hit: each.contains(document.elementFromPoint(at.x, at.y)) };
    });

    assert.ok(grip.hit, "precondition: a press at the middle of the row's grip lands on it");

    await row.page.mouse.move(grip.x, grip.y);
    await row.page.mouse.down();

    const reading = await row.page.$eval(list, (each, name) => ({ located: Array.from(each.querySelectorAll("." + name), (located) => getComputedStyle(located)
      .transitionDuration), sliding: each.classList.contains("service-list-sliding") }), ROW_LOCATED_CLASS);

    await row.page.keyboard.press("Escape");
    await row.page.mouse.up();

    assert.deepEqual(reading, { located: ["0s"], sliding: true }, "the located row computes no transition in the list its rows slide in");
  });

  test("the HTTP log level saves through the page to the data directory, scheduling no restart, and shows its saved value after a reload", async () => {

    await using row = await openRow(chrome());

    const field = "#logging-httpLogLevel";
    const readLevel = async (): Promise<string> => row.page.$eval(field, (select) => (select as HTMLSelectElement).value);

    await row.load("/#config/advanced");

    assert.notEqual(await readLevel(), "all", "precondition: the level starts at another value");

    // The field sits in one of the Advanced subtab's collapsed sections, which a person opens by its header before choosing a value.
    const section = await row.page.$eval(field, (select) => select.closest(".advanced-section")?.getAttribute("data-section") ?? "");

    await row.page.click(".advanced-section[data-section=\"" + section + "\"] .section-header");
    await row.page.waitForFunction((selector) => document.querySelector(selector)?.checkVisibility() ?? false, {}, field);
    await row.page.select(field, "all");

    const answered = row.page.waitForResponse((response) => (response.url() === row.urlFor("/config")) && (response.request().method() === "POST"));

    await row.page.click("#save-btn");

    const answer = await (await answered).json() as { success?: boolean; willRestart?: boolean };
    const persisted = JSON.parse(await readFile(path.join(row.dataDir, "config.json"), "utf8")) as { logging?: { httpLogLevel?: string } };

    assert.deepEqual({ success: answer.success, willRestart: answer.willRestart }, { success: true, willRestart: false }, "the save succeeds and schedules no restart");
    assert.equal(persisted.logging?.httpLogLevel, "all", "the data directory holds the saved level");

    await row.load("/#config/advanced");

    assert.equal(await readLevel(), "all", "the reloaded page shows the saved level");
  });

  test("an Advanced section opens by its summary and stays open across a reload, and a section the server opened for a pending setting is not in storage " +
    "after the load", async () => {

    await using row = await openRow(chrome());

    const section = (id: string): string => ".advanced-section[data-section=\"" + id + "\"]";

    // The sections as the page shows them, read once the toggles Chrome fires after a load or a press have arrived, and the open state the page stored by section id.
    const read = async (): Promise<{ hls: boolean; logging: boolean; stored: Record<string, boolean> }> => {

      await settleFrames(row);

      return row.page.evaluate((selectors) => {

        const open = (selector: string): boolean => document.querySelector<HTMLDetailsElement>(selector)?.open ?? false;

        return { hls: open(selectors.hls), logging: open(selectors.logging),
          stored: JSON.parse(localStorage.getItem("prismcast-advanced-sections") ?? "{}") as Record<string, boolean> };
      }, { hls: section("hls-output"), logging: section("logging") });
    };

    // A restart-class setting saved while no restart runs is held for one, so the server renders its section open for the pending setting.
    const held = await postJson(row, "/config", { paths: { logFile: path.join(row.dataDir, "held.log") } });

    assert.equal(held.status, 200, "precondition: the save is held");

    await row.load("/#config/advanced");

    assert.deepEqual(await read(), { hls: false, logging: true, stored: {} }, "the server's section opens and nothing is stored for it");

    await row.page.click(section("hls-output") + " > summary");

    assert.deepEqual(await read(), { hls: true, logging: true, stored: { "hls-output": true } }, "a press on a summary opens its section and stores it");

    await row.load("/#config/advanced");

    assert.deepEqual(await read(), { hls: true, logging: true, stored: { "hls-output": true } }, "and each stands open across a reload, the server's still unstored");
  });

  test("the log viewer opens its stream when the page loads at the Logs address", async () => {

    await using row = await openRow(chrome());

    const streamed = row.page.waitForRequest((request) => request.url() === row.urlFor("/logs/stream"));

    await row.load("/#logs");
    await streamed;

    // The viewer writes Live into its status once the stream has opened.
    await row.page.waitForFunction(() => document.getElementById("sse-status")?.textContent.includes("Live") ?? false);

    assert.match(await row.page.$eval("#sse-status", (status) => status.textContent), /Live/, "the log viewer's stream is open");
  });

  test("on Logs the log viewer runs down to the footer at the window's foot, and keeps its least height at a short window", async () => {

    /* The viewer is read at a tall window, where it takes the room the bar, the tab's title and the controls leave down to the footer, which ends at the panel's
     * foot room, and the page does not scroll, and at a window too short for its least height, where it keeps that height and the page scrolls instead. Each
     * reading is taken with the page at its top.
     */
    await using row = await openRow(chrome());
    interface Reading { bottom: number; footer: number; footerTop: number; height: number; least: number; margin: number; page: number; window: number }

    const read = async (height: number): Promise<Reading> => {

      await row.page.setViewport({ height, width: 1280 });
      await settleFrames(row);

      return row.page.evaluate(() => {

        const viewer = document.getElementById("log-container");
        const panel = document.getElementById("panel-logs");
        const footer = panel?.querySelector(".page-footer");

        if(!viewer || !panel || !footer) {

          throw new Error("The log viewer or its panel is missing.");
        }

        const style = getComputedStyle(viewer);

        return { bottom: viewer.getBoundingClientRect().bottom, footer: footer.getBoundingClientRect().bottom,
          footerTop: footer.getBoundingClientRect().top - parseFloat(getComputedStyle(footer).marginTop), height: parseFloat(style.height),
          least: parseFloat(style.minHeight), margin: parseFloat(getComputedStyle(panel).paddingBottom), page: document.documentElement.scrollHeight,
          window: window.innerHeight };
      });
    };

    await row.load("/#logs");

    const tall = await read(900);

    assert.ok(Math.abs(tall.bottom - tall.footerTop) < 0.5, "at a tall window the viewer ends at the footer, " + JSON.stringify(tall));
    assert.ok(Math.abs(tall.footer - (tall.window - tall.margin)) < 0.5, "which ends at the window's foot less the sheet's margin, " + JSON.stringify(tall));
    assert.equal(tall.page, tall.window, "and the page does not scroll");

    const short = await read(480);

    assert.ok(short.least > 0, "precondition: the sheet gives the viewer a least height");
    assert.ok(Math.abs(short.height - short.least) < 0.5, "at a short window the viewer keeps its least height, " + JSON.stringify(short));
    assert.ok(short.page > short.window, "and the page scrolls instead");
  });

  test("the served page hides the login alert while its badge is empty", async () => {

    // The alert hides by the stylesheet's rule while its badge is empty, so no handler toggles its visibility. A fresh data directory names no service that needs a
    // login, so the alert is read once the status stream's first view has landed, the health panel's state line leaving Connecting.
    await using row = await openRow(chrome());

    await row.load("/");
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    const alert = await row.page.evaluate(() => {

      const element = document.getElementById("login-alert");

      return element ? { badge: document.getElementById("login-alert-badge")?.textContent ?? null, display: getComputedStyle(element).display } : null;
    });

    assert.ok(alert, "precondition: the served page renders the login alert");
    assert.equal(alert.badge, "", "precondition: the badge is empty");
    assert.equal(alert.display, "none", "the alert computes hidden");
  });

  test("each System fact's name stands on one line beside a Chrome version carrying its upgrade note, in a narrow card at a desktop's width and at a phone's",
    async () => {

      /* A launch on a version other than the kept one leaves the upgrade the System card notes under Chrome's version. The note asks for more width than a
       * narrow card has, so the row wraps the note under the version and leaves the fact's name whole. A name's lines are counted from the boxes the browser
       * laid its text in, one top edge to a line.
       */
      await using row = await openRow(chrome());

      noteChromeLaunchVersion("Chrome/150.0.1000.100");
      noteChromeLaunchVersion("Chrome/150.0.1000.200");

      for(const viewport of [ { height: 900, width: 1180 }, PHONE ]) {

        /* eslint-disable no-await-in-loop -- Each width is laid out and read after the one before it. */
        await row.page.setViewport(viewport);
        await row.load("/#overview");

        const facts = await row.page.$$eval("#panel-overview .overview-system .overview-fact", (each) => each.map((fact) => {

          const name = fact.querySelector("dt");
          const text = document.createRange();

          if(name) {

            text.selectNodeContents(name);
          }

          return { lines: new Set(Array.from(text.getClientRects(), ({ top }) => Math.round(top))).size, name: name?.textContent ?? "",
            noted: fact.querySelector(".overview-fact-note")?.checkVisibility() ?? false };
        }));
        /* eslint-enable no-await-in-loop */

        assert.deepEqual(facts.filter(({ noted }) => noted).map(({ name }) => name), ["Chrome version"], "precondition at " + String(viewport.width) +
          ": Chrome's version shows its upgrade note");
        assert.deepEqual(facts.filter(({ lines }) => lines !== 1), [], "at " + String(viewport.width) + " every fact's name stands on one line");
      }
    });

  test("hides #settings-buttons when switching to the backup subtab; shows it on every other subtab", async () => {

    // The stylesheet hides the row from the config subtab's root attribute: the Backup subtab saves through its own buttons, so the save bar hides there, and
    // every other subtab shows it, whatever display its own rule gives it.
    await using row = await openRow(chrome());

    const shown = async (): Promise<boolean> => row.page.$eval("#settings-buttons", (buttons) => getComputedStyle(buttons).display !== "none");
    const press = async (subtab: string): Promise<void> => row.page.click(".subtab-btn[data-subtab=\"" + subtab + "\"]");

    await row.load("/#config");

    assert.equal(await shown(), true, "settings-buttons should start visible");

    await press("advanced");
    assert.equal(await shown(), true, "the Advanced subtab shows the settings-buttons row");

    await press("backup");
    assert.equal(await shown(), false, "backup subtab must hide the settings-buttons row");

    await press("settings");
    assert.equal(await shown(), true, "non-backup subtab must restore the settings-buttons row");
  });

  test("with Settings' General showing the page keeps clear at the window's foot the save bar's height, its offset and the ring's room, and keeps no room " +
    "there on Backup or on another tab", async () => {

    /* The page scrolls the form, so the room a control the keys reach keeps above the save bar is the page's own bottom scroll padding: the bar's measured
     * height, its distance above the window's foot and the ring's room, while the bar shows. Backup hides the bar and another tab holds no form, so the page
     * keeps no room at the window's foot on Backup or on another tab. The padding's initial value, auto, keeps no room. Another tab is read straight from
     * General, so the root still names General as Settings' subtab and the rule's main-tab condition alone clears the room there, and Backup is read from
     * Settings after it.
     */
    await using row = await openRow(chrome());

    const room = async (): Promise<{ bar: number; offset: number; padding: number }> => row.page.evaluate(() => {

      const bar = document.getElementById("settings-buttons");
      const padding = getComputedStyle(document.documentElement).scrollPaddingBottom;

      return { bar: bar?.getBoundingClientRect().height ?? 0, offset: bar ? parseFloat(getComputedStyle(bar).bottom) : Number.NaN,
        padding: (padding === "auto") ? 0 : parseFloat(padding) };
    });

    await row.load("/#config/settings");
    await settleFrames(row);

    const general = await room();

    assert.ok(general.bar > 0, "precondition: General shows the save bar, " + JSON.stringify(general));
    assert.ok(Math.abs(general.padding - (general.bar + general.offset + parseFloat(SAVE_BAR_RING_ROOM))) < 0.5, "with General showing the page keeps the " +
      "save bar's height, its offset and the ring's room clear at the window's foot, " + JSON.stringify(general));

    await row.page.click(".tab-btn[data-category=\"overview\"]");
    assert.equal((await room()).padding, 0, "on another tab opened from General the page keeps no room at the window's foot");

    await row.page.click(".tab-btn[data-category=\"config\"]");
    await row.page.click(".subtab-btn[data-subtab=\"backup\"]");
    assert.equal((await room()).padding, 0, "on Backup the page keeps no room at the window's foot");
  });

  test("with no preference the top bar, the save bar, a menu, a toast and the phone's tab bar draw their glass, and under a preference for more contrast or for " +
    "less transparency each draws opaque with no blur, the phone's top bar opaque in every state", async () => {

    /* Chrome takes the machine's own preferences, so each state sets each preference before its load: neither held, then each held alone. On Settings' General
     * past a phone's width the top bar, the save bar, the open health menu and a toast are read, then at a phone's width the tab bar and the top bar. With no
     * preference held each draws its glass's fill over a blur, but for the phone's top bar, which keeps the sunken surface with no blur in every state, since a
     * blur would make it the containing block of the tab bar it holds. Under each preference each floating surface draws the dialog's floating surface and the
     * wide top bar the sunken one, each with no blur.
     */
    interface Drawn {

      readonly background: string;
      readonly blurred: boolean;
    }

    const states = [ { contrast: "no-preference", glass: true, transparency: "no-preference" }, { contrast: "more", glass: false, transparency: "no-preference" },
      { contrast: "no-preference", glass: false, transparency: "reduce" } ] as const;

    // Each surface by the width it is read at and its selector, with the fill its glass draws, none for the phone's top bar, and the surface it draws opaque.
    const surfaces = [
      { at: "wide", fill: "--glass-fill-bar", opaque: "--surface-sunken", selector: ".header" },
      { at: "wide", fill: "--glass-fill", opaque: "--surface-overlay", selector: "#settings-buttons" },
      { at: "wide", fill: "--glass-fill-dense", opaque: "--surface-overlay", selector: "#health-popover-menu" },
      { at: "wide", fill: "--glass-fill-dense", opaque: "--surface-overlay", selector: "#toast-container .toast" },
      { at: "phone", fill: "--glass-fill", opaque: "--surface-overlay", selector: ".tab-bar" },
      { at: "phone", fill: null, opaque: "--surface-sunken", selector: ".header" }
    ] as const;

    for(const { contrast, glass, transparency } of states) {

      /* eslint-disable no-await-in-loop -- Each state is read on a row of its own in turn. */
      await using row = await openRow(chrome());

      await row.page.emulateMediaFeatures([ { name: "prefers-contrast", value: contrast }, { name: "prefers-reduced-transparency", value: transparency } ]);
      await row.load("/#config/settings");

      await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");
      const state = "with prefers-contrast " + contrast + " and prefers-reduced-transparency " + transparency;
      const readAt = async (width: "phone" | "wide"): Promise<[ string, Drawn ][]> => Promise.all(surfaces.filter(({ at }) => at === width)
        .map(async ({ at, selector }): Promise<[ string, Drawn ]> => [ at + " " + selector, await row.page.$eval(selector, (surface) => {

          const style = getComputedStyle(surface);

          return { background: style.backgroundColor, blurred: style.backdropFilter !== "none" };
        }) ]));

      assert.deepEqual(await row.page.evaluate(() => [ matchMedia("(prefers-contrast: more)").matches, matchMedia("(prefers-reduced-transparency: reduce)").matches ]),
        [ contrast === "more", transparency === "reduce" ], "precondition " + state + ": the page reads the preferences");

      await row.page.click("#health-popover-toggle");
      await row.page.waitForSelector("#health-popover-menu:popover-open");
      await row.page.evaluate((module) => { module.showToast("A toast on the glass.", { duration: 0 }); }, toasts);

      const readings = await readAt("wide");

      await row.page.setViewport(PHONE);
      await settleFrames(row);
      readings.push(...await readAt("phone"));

      const expected = await Promise.all(surfaces.map(async ({ at, fill, opaque, selector }): Promise<[ string, Drawn ]> => [ at + " " + selector,
        ((fill !== null) && glass) ? { background: await resolveInPage(row, "background-color", "var(" + fill + ")"), blurred: true } :
          { background: await resolveInPage(row, "background-color", "var(" + opaque + ")"), blurred: false } ]));
      /* eslint-enable no-await-in-loop */

      assert.deepEqual(Object.fromEntries(readings), Object.fromEntries(expected), state + ", each surface draws " + (glass ? "its glass's fill over a blur" :
        "opaque with no blur") + ", and the phone's top bar the sunken surface with no blur");
    }
  });

  test("with no preference held, on Logs the top bar past a phone's width, a menu, a toast and the phone's tab bar draw opaque with no blur, and on another " +
    "tab the bars draw their glass", async () => {

    /* The log viewer, dark in every mode, scrolls under each of these surfaces while Logs shows, so each draws opaque there whatever the preferences. With
     * neither preference held, Logs is read past a phone's width with the health menu open and a toast raised, as the glass row opens and raises them: the top
     * bar against the sunken surface and the menu and the toast against the dialog's floating surface, then the tab bar at a phone's width against the floating
     * surface, each with no blur. A press on another tab then reads the tab bar at a phone's width and the top bar past it on their glass's fill over a blur. The
     * glass row holds the menu and the toast on their glass on another tab.
     */
    interface Drawn {

      readonly background: string;
      readonly blurred: boolean;
    }

    await using row = await openRow(chrome());

    await row.page.emulateMediaFeatures([ { name: "prefers-contrast", value: "no-preference" }, { name: "prefers-reduced-transparency", value: "no-preference" } ]);
    await row.load("/#logs");

    await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");
    const wide = { height: 900, width: 1280 };
    const read = async (selector: string): Promise<Drawn> => row.page.$eval(selector, (surface) => {

      const style = getComputedStyle(surface);

      return { background: style.backgroundColor, blurred: style.backdropFilter !== "none" };
    });
    const drawn = async (token: string, blurred: boolean): Promise<Drawn> => ({ background: await resolveInPage(row, "background-color", "var(" + token + ")"),
      blurred });
    const shows = async (): Promise<string | null> => row.page.evaluate((attribute) => document.documentElement.getAttribute(attribute), MAIN_TAB_GROUP.attribute);

    assert.deepEqual(await row.page.evaluate(() => [ matchMedia("(prefers-contrast: more)").matches, matchMedia("(prefers-reduced-transparency: reduce)").matches ]),
      [ false, false ], "precondition: the page holds neither preference");
    assert.equal(await shows(), "logs", "precondition: the page shows Logs");

    await row.page.setViewport(wide);
    await row.page.click("#health-popover-toggle");
    await row.page.waitForSelector("#health-popover-menu:popover-open");
    await row.page.evaluate((module) => { module.showToast("A toast over the log viewer.", { duration: 0 }); }, toasts);

    const onLogs = { header: await read(".header"), menu: await read("#health-popover-menu"), toast: await read("#toast-container .toast") };

    await row.page.keyboard.press("Escape");
    await row.page.setViewport(PHONE);
    await settleFrames(row);

    const tabBarOnLogs = await read(".tab-bar");

    assert.deepEqual({ ...onLogs, tabBar: tabBarOnLogs }, { header: await drawn("--surface-sunken", false), menu: await drawn("--surface-overlay", false),
      tabBar: await drawn("--surface-overlay", false), toast: await drawn("--surface-overlay", false) }, "on Logs the top bar past a phone's width draws the " +
      "sunken surface, and the menu, the toast and the phone's tab bar the dialog's floating surface, each with no blur");

    await row.page.click(".tab-bar .tab-btn[data-category=\"overview\"]");
    await settleFrames(row);

    assert.equal(await shows(), "overview", "precondition: the press opens another tab");

    const tabBar = await read(".tab-bar");

    await row.page.setViewport(wide);
    await settleFrames(row);

    assert.deepEqual({ header: await read(".header"), tabBar }, { header: await drawn("--glass-fill-bar", true), tabBar: await drawn("--glass-fill", true) },
      "on another tab the top bar past a phone's width and the phone's tab bar draw their glass's fill over a blur");
  });

  test("a disabled button draws under the pointer as it does with the pointer away, its fill and its wash alike, and an enabled one takes its hover", async () => {

    /* A button's look takes its hover on an enabled button alone. Under a reduced-motion preference each transition jumps to its end, so a reading taken once
     * the pointer has moved is the look the button settles on. Save Settings while nothing waits to be saved and Reset to Service Order on a channel with no
     * order of its own, which Edit Channel's Sources tab shows, are disabled, and each reads the same with the pointer away and over it. Save Settings once a
     * field is edited takes the primary look's hover fill, and Reset All to Defaults the hover wash.
     */
    interface Look {

      readonly background: string;
      readonly disabled: boolean;
      readonly image: string;
    }

    await using row = await openRow(chrome());

    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "reduce" }]);
    await row.load("/#config/settings");

    const save = "#save-btn";
    const resetAll = "#settings-buttons [data-click-action=\"" + ACTIONS.resetAllToDefaults + "\"]";
    const read = async (selector: string): Promise<Look> => row.page.$eval(selector, (button) => {

      const style = getComputedStyle(button);

      return { background: style.backgroundColor, disabled: (button as HTMLButtonElement).disabled, image: style.backgroundImage };
    });
    const pointed = async (selector: string): Promise<{ away: Look; over: Look }> => {

      await row.page.mouse.move(0, 0);
      await settleFrames(row);

      const away = await read(selector);

      await row.page.hover(selector);
      await settleFrames(row);

      return { away, over: await read(selector) };
    };
    const saveWaiting = await pointed(save);
    const reset = await pointed(resetAll);

    await row.page.$eval("#hdhr-friendlyName", (field) => {

      (field as HTMLInputElement).value = "An Edited Tuner";
      field.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await settleFrames(row);

    const saveEdited = await pointed(save);
    const hoverFill = await resolveInPage(row, "background-color", "var(--interactive-primary-hover)");
    const wash = await resolveInPage(row, "background-image", "linear-gradient(var(--surface-quiet), var(--surface-quiet))");

    await row.load("/#channels");
    await openChannelEditor(row);
    await row.page.click("#channel-editor .channel-editor-tab[data-editor-tab=\"sources\"]");
    await settleFrames(row);

    const order = await pointed("#channel-editor [data-click-action=\"" + ACTIONS.resetSourceRows + "\"]");

    assert.deepEqual([ saveWaiting.away.disabled, order.away.disabled, saveEdited.away.disabled, reset.away.disabled ], [ true, true, false, false ],
      "precondition: Save Settings with nothing waiting and Reset to Service Order are disabled, and Save Settings after an edit and Reset All to Defaults enabled");
    assert.deepEqual({ order: order.over, save: saveWaiting.over }, { order: order.away, save: saveWaiting.away }, "a disabled button draws under the pointer " +
      "as it does with the pointer away");
    assert.deepEqual({ reset: reset.over.image, save: saveEdited.over.background }, { reset: wash, save: hoverFill }, "an enabled button takes its hover");
  });

  test("every element carrying the hidden attribute stays unrendered on each tab and subtab, with Edit Channel, the source panel and each dialog open, and on the " +
    "debug page", async () => {

    /* An element's own display, written by any rule, would show it over the browser's rule for the attribute, so the sheet's last layer holds that rule over every
     * other. The walk reads the page at each main tab and subtab with each dialog that tab can open, Edit Channel and the source panel's login view opened as a
     * person opens them, and the debug page.
     */
    await using row = await openRow(chrome());

    const readings: { carrying: number; rendered: string[] }[] = [];

    for(const address of [ ...MAIN.ids, ...SUBTAB_GROUPS.flatMap((group) => group.ids.map((id) => String(group.parent) + "/" + id)) ]) {

      // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
      await row.load("/#" + address);
      // eslint-disable-next-line no-await-in-loop -- The page is read once its address has loaded.
      readings.push(await renderedHidden(row, { dialogs: true, where: "#" + address }));
    }

    await row.load("/#channels");
    await openChannelEditor(row);
    readings.push(await renderedHidden(row, { dialogs: false, where: "Edit Channel" }));
    await row.page.keyboard.press("Escape");
    await row.page.waitForFunction(() => !((document.getElementById("channel-editor") as HTMLDialogElement | null)?.open ?? true));

    // The source panel's login view hides its health view, and opens once the server's panel for the channel has landed in it.
    await row.page.click("[data-click-action=\"" + ACTIONS.toggleChannelLoginPanel + "\"]");
    await row.page.waitForFunction((id) => {

      const panel = document.getElementById(id);

      return (panel?.matches(":popover-open") ?? false) && ((panel?.querySelector(".source-panel-login")?.childElementCount ?? 0) > 0);
    }, {}, CHANNEL_MENU_IDS.sourcePanel);
    readings.push(await renderedHidden(row, { dialogs: false, where: "the source panel" }));

    assert.ok(readings.every(({ carrying }) => carrying > 0), "precondition: each read of the landing page holds elements carrying the hidden attribute");

    await row.load("/debug");
    readings.push(await renderedHidden(row, { dialogs: false, where: "/debug" }));

    assert.deepEqual(readings.flatMap(({ rendered }) => rendered), [], "no element carrying the hidden attribute renders");
  });

  test("Tab reaches every control of each tab and subtab, of Advanced with its sections open, of Edit Channel's tabs and of each menu, drawing the focus ring: " +
    "an outline in the ring token's color, inside every box that clips its overflow", async () => {

    /* A keyboard user follows the ring alone, so each control Tab reaches is read as the focus lands on it: on each main tab and each subtab, the header's
     * controls and the Services list among them, on Advanced with every section open, in Edit Channel on each of its tabs, and in each menu the header and the
     * channel table open, each opened by a key as a keyboard user opens it. The login alert's menu and the streams list open only once a login lapses or a stream
     * runs, which this page holds neither of. The channel table shows its Tags column, as Table options shows it, so the walk meets the Tags filter and a row's
     * tags menu, and a tag of the user's gives the filter a choice to narrow by, so the playlist address's menu opens too.
     */
    await using row = await openRow(chrome());

    assert.equal((await postJson(row, "/config/tags", { tag: "ringwalk" })).status, 200, "precondition: the tag is created");

    const showColumns = async (): Promise<void> => row.page.evaluate(() => {

      document.querySelector(".channel-table")?.classList.remove("hide-col-tags");
    });
    const misses: string[] = [];
    const reached = new Map<string, number>();
    const walk = async (where: string, options: { readonly first?: boolean; readonly within?: string } = {}): Promise<void> => {

      const walked = await walkRing(row, { ...options, ring: await resolveInPage(row, "color", "var(--focus-ring)"), where });

      reached.set(where, walked.controls);
      misses.push(...walked.misses);
    };

    // Each menu its button opens, the button focused and pressed with Enter, read from the first control the key's open focuses until Tab leaves the menu.
    const walkMenu = async (opener: string): Promise<void> => {

      await row.page.focus(opener);
      await row.page.keyboard.press("Enter");

      const menu = await (await row.page.waitForFunction(() => document.querySelector(".dropdown-menu:popover-open")?.id ?? false)).jsonValue();

      await settleFrames(row);
      await walk("the " + String(menu) + " menu", { first: true, within: "#" + String(menu) });

      if(await row.page.evaluate(() => document.querySelector(".dropdown-menu:popover-open") !== null)) {

        await row.page.keyboard.press("Escape");
      }

      await row.page.waitForFunction(() => document.querySelector(".dropdown-menu:popover-open") === null);
    };

    for(const address of [ ...MAIN.ids.filter((id) => !SUBTAB_GROUPS.some((group) => group.parent === id)),
      ...SUBTAB_GROUPS.flatMap((group) => group.ids.map((id) => String(group.parent) + "/" + id)) ]) {

      // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
      await row.load("/#" + address);

      // eslint-disable-next-line no-await-in-loop -- The columns show before the walk.
      await showColumns();

      // eslint-disable-next-line no-await-in-loop -- The page is walked once its address has loaded.
      await walk("#" + address);
    }

    await row.load("/#" + CONFIG_SUBTAB_GROUP.parent + "/advanced");
    await row.page.evaluate(() => {

      for(const section of document.querySelectorAll<HTMLDetailsElement>("#subtab-advanced details")) {

        section.open = true;
      }
    });
    await settleFrames(row);
    await walk("Advanced with its sections open");

    // Edit Channel opens by Enter on a row's Edit, and its Sources tab by Enter on that tab once its Details tab has been walked.
    await row.load("/#" + CHANNELS_SUBTAB_GROUP.parent + "/channels");
    await showColumns();
    await row.page.focus(".channel-table [data-click-action=\"" + ACTIONS.showEditForm + "\"]");
    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => {

      const editor = document.getElementById("channel-editor") as HTMLDialogElement | null;

      return (editor?.open ?? false) && ((editor?.querySelector("form input[id^=\"edit-name-\"]") ?? null) !== null) && editor?.contains(document.activeElement);
    });
    await walk("Edit Channel's Details", { first: true, within: "#channel-editor" });
    await row.page.focus("#channel-editor .channel-editor-tab[data-editor-tab=\"sources\"]");
    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => document.querySelector("#channel-editor .channel-editor-tab[data-editor-tab=\"sources\"]")?.getAttribute("aria-selected") ===
      "true");
    await walk("Edit Channel's Sources", { within: "#channel-editor" });
    await row.page.keyboard.press("Escape");
    await row.page.waitForFunction(() => !((document.getElementById("channel-editor") as HTMLDialogElement | null)?.open ?? true));

    // Each menu whose button the page shows, a row menu by the first row's button for it, and then the playlist address's, whose button shows once the Tags
    // filter narrows the table.
    const openers = await row.page.evaluate((rowActions) => {

      const buttons = [ ...Array.from(document.querySelectorAll<HTMLElement>("[popovertarget]")),
        ...rowActions.flatMap((action) => Array.from(document.querySelectorAll<HTMLElement>("[data-click-action=\"" + action + "\"]")).slice(0, 1)) ];

      return buttons.filter((button) => button.checkVisibility()).map((button, index) => {

        button.setAttribute("data-harness-opener", String(index));

        return "[data-harness-opener=\"" + String(index) + "\"]";
      });
    }, [ ACTIONS.toggleMoreMenu, ACTIONS.toggleInlineTagDropdown, ACTIONS.toggleChannelLoginPanel, ACTIONS.toggleChannelHealthPanel ]);

    for(const opener of openers) {

      // eslint-disable-next-line no-await-in-loop -- Each menu opens once the one before it has closed.
      await walkMenu(opener);
    }

    await row.page.evaluate(() => { document.getElementById("tag-filter-toggle")?.click(); });
    await row.page.waitForFunction(() => document.getElementById("playlist-hint-btn")?.checkVisibility() ?? false);
    await walkMenu("#playlist-hint-btn");

    const empty = Array.from(reached).filter(([ where, count ]) => (count === 0) && !where.startsWith("the health-popover-menu"));

    assert.deepEqual(empty, [], "precondition: every walk reaches a control, the health panel's text aside; the walks read " +
      JSON.stringify(Object.fromEntries(reached)));
    assert.deepEqual(misses, [], "every control Tab reaches draws the whole ring");
  });

  test("the health indicator's dot, a stream row and a streams-list dot in each health state compute their state's color token, and a healthy row in an even " +
    "place of the table computes no tint", async () => {

    /* The status display names the health state on each dot and each stream row, and the stylesheet colors each from it, so the display's own writers run here
     * in the page through its module, over the page's own document, and each element's computed color is read against its state's token as the page resolves it
     * for the mode it shows, the health panel's line dot among them. Paused live updates take the offline color, so the indicator's Updates paused takes it. The
     * healthy stream stands second, in an even place of the table, which the table's stripe would reach.
     */
    await using row = await openRow(chrome());

    await row.load("/");
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    await using handlers = await pageModule<typeof HandlersModule>(row, "webui/status/handlers.js");
    await using render = await pageModule<typeof RenderModule>(row, "webui/kit/render.js");
    await using components = await pageModule<typeof ComponentsModule>(row, "routes/kit/components.shared.js");

    // A stream in each health state the status stream sends, as the server's status names it, the healthy one second. The map's keys are those states, which
    // Object.keys reads as strings.
    const others = (Object.keys(STREAM_HEALTH_COLORS) as (keyof typeof STREAM_HEALTH_COLORS)[]).filter((health) => health !== "healthy");
    const states = [ ...others.slice(0, 1), "healthy" as const, ...others.slice(1) ];
    const streams = states.map((health, index) => ({ ...createInitialStreamStatus({ channelName: "Health " + health, numericStreamId: index + 1, serviceName: "",
      startTime: Date.now(), url: "https://example.test/" + health }), health, heardAt: Date.now() }));

    // Each color a dot or a row is held to, by the value its token names, a healthy row's being no tint at all.
    const resolveEach = async (property: string, values: readonly string[]): Promise<Record<string, string>> => Object.fromEntries(await Promise.all(values.map(
      async (value): Promise<[ string, string ]> => [ value, await resolveInPage(row, property, value) ])));
    const resolved = {

      backgroundColor: await resolveEach("background-color", states.map((health) => (health === "healthy") ? "transparent" : "var(--stream-tint-" + health + ")")),
      color: await resolveEach("color", [ "var(--text-muted)", ...states.map((health) => "var(--stream-" + health + ")") ])
    };

    const readings = await row.page.evaluate((module, kit, shared, views, wanted) => {

      const misses: string[] = [];

      // Reads an element's color against the color its token resolves to.
      const expect = (what: string, element: Element | null, property: "backgroundColor" | "color", token: string): void => {

        const actual = element ? getComputedStyle(element)[property] : "nothing";
        const tokenColor = wanted[property][token] ?? token + " unresolved";

        if(actual !== tokenColor) {

          misses.push(what + " computes " + actual + " where " + token + " is " + tokenColor);
        }
      };

      // The display's context over the page's document, holding the drawing collaborators these writers call, which no other collaborator here is.
      const ctx = { document, externals: { channelDisplayHtml: shared.channelDisplayHtml, serviceIconHtml: kit.serviceIconHtml },
        state: module.createInitialState() } as unknown as HandlersModule.HandlerContext;
      const indicator = (): Element | null => document.querySelector("#system-health .status-dot");

      for(const panelDot of document.querySelectorAll("#health-popover-menu .status-dot")) {

        const health = panelDot.getAttribute("data-health") ?? "";

        expect("the health panel's " + health + " dot", panelDot, "color", (health === "connecting") ? "var(--text-muted)" : "var(--stream-" + health + ")");
      }

      for(const { browser, token } of [ { browser: { captureImpaired: false, connected: true }, token: "var(--stream-healthy)" },
        { browser: { captureImpaired: false, connected: false }, token: "var(--stream-error)" },
        { browser: { captureImpaired: true, connected: true }, token: "var(--stream-recovering)" } ]) {

        ctx.state.systemData = { browser, memory: 0, streams: { active: 0, limit: 5 } };
        module.updateSystemStatus(ctx);
        expect("the indicator's dot for " + JSON.stringify(browser), indicator(), "color", token);
      }

      module.handleSseError(ctx);
      expect("the indicator's Updates paused dot", indicator(), "color", "var(--stream-error)");

      const menu = document.getElementById("stream-popover-menu");

      ctx.state.streamData = Object.fromEntries(views.map((view) => [ String(view.id), view ]));
      module.renderStreamsTable(ctx);

      if(menu) {

        module.buildStreamPopoverContent(menu, ctx);
      }

      const listDots = Array.from(document.querySelectorAll("#stream-popover-menu .stream-popover-row .status-dot"));

      for(const [ index, view ] of views.entries()) {

        const streamRow = document.querySelector(".stream-row[data-stream-id=\"" + String(view.id) + "\"]");
        const tint = (view.health === "healthy") ? "transparent" : "var(--stream-tint-" + view.health + ")";

        expect("the " + view.health + " stream row", streamRow, "backgroundColor", tint);
        expect("the " + view.health + " stream row's dot", streamRow?.querySelector(".stream-health .status-dot") ?? null, "color", "var(--stream-" + view.health + ")");
        expect("the " + view.health + " streams-list dot", listDots[index] ?? null, "color", "var(--stream-" + view.health + ")");
      }

      const healthy = document.querySelector(".stream-row[data-health=\"healthy\"]");

      return { healthyEven: healthy?.matches(":nth-child(even)") ?? false, listDots: listDots.length, misses, rows: document.querySelectorAll(".stream-row").length };
    }, handlers, render, components, streams, resolved);

    assert.deepEqual({ healthyEven: readings.healthyEven, listDots: readings.listDots, rows: readings.rows }, { healthyEven: true, listDots: streams.length,
      rows: streams.length }, "precondition: a stream row and a streams-list row stand for each health state, the healthy row in an even place");
    assert.deepEqual(readings.misses, [], "each dot and row computes its state's color");
  });

  test("the health indicator's dot alone stands at its pill's center, and each state with words keeps its words where the dot's margin and a space set them, " +
    "beside the dot and centered with it in the pill, in a wide window and at a phone's width", async () => {

    /* The status display's own writers draw the healthy dot alone and each state with words into the indicator, through its module over the page's own document,
     * and Connecting is the server's own markup, read from the page it serves. Each state is read by its boxes: a dot alone against the pill's center, the room
     * before the dot against the room after the words, the words' line against the dot's, and the words' start against the dot's end, which stand apart by the
     * margin every other surface's dot keeps, read off the health panel's dot, and the label's leading space, measured in the pill's font.
     */
    await using row = await openRow(chrome());

    for(const viewport of [ { height: 900, width: 1280 }, PHONE ]) {

      /* eslint-disable no-await-in-loop -- Each width loads the page in the one row in turn. */
      await row.page.setViewport(viewport);
      await row.load("/");
      await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

      await using handlers = await pageModule<typeof HandlersModule>(row, "webui/status/handlers.js");

      const readings = await row.page.evaluate(async (module) => {

        const pill = document.getElementById("health-popover-toggle");
        const indicator = document.getElementById("system-health");
        const panelDot = document.querySelector("#health-popover-menu .status-dot");
        const ctx = { document, state: module.createInitialState() } as unknown as HandlersModule.HandlerContext;
        const served = new DOMParser().parseFromString(await (await fetch("/")).text(), "text/html").getElementById("system-health")?.innerHTML ?? "";

        if(!pill || !indicator || !panelDot) {

          return { misses: ["the page holds no health indicator"], words: [] };
        }

        // A space in the pill's font, measured in a scratch element that keeps it and is removed once read.
        const probe = document.body.appendChild(document.createElement("span"));

        probe.style.font = getComputedStyle(indicator).font;
        probe.style.whiteSpace = "pre";
        probe.textContent = " ";

        const spaced = Number.parseFloat(getComputedStyle(panelDot).marginRight) + probe.getBoundingClientRect().width;

        probe.remove();

        const misses: string[] = [];
        const words: string[] = [];

        // Reads the state the indicator shows: the dot's glyph and the words after it, from their first letter to the indicator's end, against the pill.
        const read = (state: string): void => {

          const dot = indicator.querySelector(".status-dot");
          const text = Array.from(indicator.childNodes).filter((node) => node !== dot).map((node) => node.textContent).join("").trim();
          const box = pill.getBoundingClientRect();
          const glyph = document.createRange();

          words.push(text);

          if(!dot) {

            misses.push(state + " draws no dot");

            return;
          }

          glyph.selectNodeContents(dot);

          const dotBox = dot.getBoundingClientRect();
          const glyphBox = glyph.getBoundingClientRect();
          const walker = document.createTreeWalker(indicator, NodeFilter.SHOW_TEXT, { acceptNode: (node) => (!dot.contains(node) && /\S/.test(node.textContent ?? "")) ?
            NodeFilter.FILTER_ACCEPT : NodeFilter.FILTER_SKIP });
          const first = walker.nextNode();

          if(!first) {

            const off = ((dotBox.left + dotBox.right) / 2) - ((box.left + box.right) / 2);

            if(Math.abs(off) > 0.5) {

              misses.push(state + ": the dot alone stands " + off.toFixed(2) + " pixels from the pill's center");
            }

            return;
          }

          const range = document.createRange();

          range.setStart(first, (first.textContent ?? "").search(/\S/));
          range.setEnd(indicator, indicator.childNodes.length);

          const wordsBox = range.getBoundingClientRect();
          const room = { after: box.right - wordsBox.right, before: dotBox.left - box.left };

          if(Math.abs(room.before - room.after) > 0.5) {

            misses.push(state + ": the pill keeps " + room.before.toFixed(2) + " pixels before the dot and " + room.after.toFixed(2) + " after the words");
          }

          if(Math.abs((wordsBox.left - dotBox.right) - spaced) > 0.5) {

            misses.push(state + ": the words start " + (wordsBox.left - dotBox.right).toFixed(2) + " pixels after the dot, where the margin and a space set " +
              spaced.toFixed(2));
          }

          if(Math.abs(glyphBox.top - wordsBox.top) > 0.5) {

            misses.push(state + ": the dot's line stands " + (glyphBox.top - wordsBox.top).toFixed(2) + " pixels from the words'");
          }
        };

        indicator.innerHTML = served;
        read("Connecting");

        for(const [ state, browser ] of [ [ "healthy", { captureImpaired: false, connected: true } ], [ "offline", { captureImpaired: false, connected: false } ],
          [ "relaunch pending", { captureImpaired: true, connected: true } ] ] as const) {

          ctx.state.systemData = { browser, memory: 0, streams: { active: 0, limit: 5 } };
          module.updateSystemStatus(ctx);
          read(state);
        }

        module.handleSseError(ctx);
        read("Updates paused");

        return { misses, words };
      }, handlers);
      /* eslint-enable no-await-in-loop */

      assert.deepEqual(readings.words, [ "Connecting...", "", "Chrome offline", "Chrome relaunch pending", "Updates paused" ], "precondition: at " +
        String(viewport.width) + " the indicator draws each state");
      assert.deepEqual(readings.misses, [], "at " + String(viewport.width) + " each state sits centered in its pill with its words where the margin and a space " +
        "set them");
    }
  });
});

describe("the theme control in Chrome", () => {

  /**
   * Reads the theme choice the page is on: the root's attribute, the labels of the theme control's icons Chrome renders, and the stored choice.
   * @param row - The row.
   * @returns The attribute, the shown icons' labels and the stored choice.
   */
  const readTheme = async (row: BrowserRow): Promise<{ attribute: string | null; shown: (string | null)[]; stored: string | null }> => row.page.evaluate(() => ({

    attribute: document.documentElement.getAttribute("data-theme"),
    shown: Array.from(document.querySelectorAll("#theme-toggle .theme-choice")).filter((icon) => getComputedStyle(icon).display !== "none")
      .map((icon) => icon.getAttribute("aria-label")),
    stored: localStorage.getItem("prismcast-theme")
  }));

  test("a click on the theme control steps from Auto through Light and Dark and back to Auto, writing the root's attribute and the stored choice together", async () => {

    // Auto is the absence of the attribute and the stored choice, so the page follows the operating system, and the control shows the icon of each choice.
    await using row = await openRow(chrome());

    await row.load("/");

    assert.deepEqual(await readTheme(row), { attribute: null, shown: ["Theme: Auto"], stored: null }, "the page opens on Auto");
    await row.page.click("#theme-toggle");
    assert.deepEqual(await readTheme(row), { attribute: "light", shown: ["Theme: Light"], stored: "light" }, "a click forces light mode");
    await row.page.click("#theme-toggle");
    assert.deepEqual(await readTheme(row), { attribute: "dark", shown: ["Theme: Dark"], stored: "dark" }, "the next forces dark mode");
    await row.page.click("#theme-toggle");
    assert.deepEqual(await readTheme(row), { attribute: null, shown: ["Theme: Auto"], stored: null },
      "and the next returns to Auto, removing the attribute and the stored choice");
  });

  test("a choice another tab stores applies on its storage event, as what storage holds once the event lands, and a cleared storage reads as Auto", async () => {

    /* A browser fires the storage event in every other tab of the origin, never in the tab that wrote, so the row writes the storage and dispatches the event as
     * another tab's write would arrive. The page applies what storage holds rather than the value the event carries, so tabs that change the choice at once each
     * settle on the last one stored.
     */
    await using row = await openRow(chrome());

    // Writes the storage as another tab does, a null value clearing it and an absent key writing nothing, then dispatches the event that tab's write sends.
    const arrive = async (write: { key: string | null; value: string }, event: { key: string | null; newValue?: string }): Promise<void> => row.page.evaluate(
      (stored, sent) => {

        if(stored.key === null) {

          localStorage.clear();
        } else {

          localStorage.setItem(stored.key, stored.value);
        }

        window.dispatchEvent(new StorageEvent("storage", sent));
      }, write, event);

    await row.load("/");

    await arrive({ key: "prismcast-theme", value: "dark" }, { key: "prismcast-theme", newValue: "dark" });
    assert.deepEqual(await readTheme(row), { attribute: "dark", shown: ["Theme: Dark"], stored: "dark" }, "another tab's Dark applies");
    await arrive({ key: "prismcast-theme", value: "light" }, { key: "prismcast-theme", newValue: "dark" });
    assert.deepEqual(await readTheme(row), { attribute: "light", shown: ["Theme: Light"], stored: "light" }, "the stored choice wins over the event's own value");
    await arrive({ key: "harness-other-key", value: "dark" }, { key: "harness-other-key", newValue: "dark" });
    assert.equal((await readTheme(row)).attribute, "light", "another key's event leaves the choice alone");
    await arrive({ key: null, value: "" }, { key: null });
    assert.deepEqual(await readTheme(row), { attribute: null, shown: ["Theme: Auto"], stored: null }, "a cleared storage reads as Auto");
  });

  test("Light and Dark chosen through the theme control each resolve the page's surface and text to that mode's side of their tokens, the two differ, and " +
    "the one theme-color tag that applies in each carries the color Chrome paints the page's background in", async () => {

    /* The page's surface and text are read as the choice resolves them, then again with the root's color scheme set to the mode in its own style, which resolves
     * every token to that mode's side as Chrome does whatever the stylesheet's layers say, so the readings agree only when the choice reaches the page through
     * the theme's layer. In each mode the theme-color tag whose media query matches is read against the body's background as Chrome paints it, drawn into a
     * canvas of one pixel and read back in sRGB, each channel within one step of the tag's.
     */
    await using row = await openRow(chrome());

    const read = async (mode: string): Promise<{ chosen: { surface: string; text: string }; side: { surface: string; text: string } }> => row.page.evaluate(
      (forced) => {

        const root = document.documentElement;
        const take = (): { surface: string; text: string } => {

          const style = getComputedStyle(document.body);

          return { surface: style.backgroundColor, text: style.color };
        };
        const chosen = take();

        root.style.colorScheme = forced;

        const side = take();

        root.style.removeProperty("color-scheme");

        return { chosen, side };
      }, mode);
    const readTag = async (): Promise<{ applying: number; painted: number[]; tag: number[] }> => row.page.evaluate(() => {

      const applying = Array.from(document.querySelectorAll<HTMLMetaElement>("meta[name=\"theme-color\"]")).filter((tag) => window.matchMedia(tag.media).matches);
      const canvas = Object.assign(document.createElement("canvas"), { height: 1, width: 1 });
      const context = canvas.getContext("2d");
      const hex = applying[0]?.content ?? "";

      if(context) {

        context.fillStyle = getComputedStyle(document.body).backgroundColor;
        context.fillRect(0, 0, 1, 1);
      }

      return { applying: applying.length, painted: Array.from(context?.getImageData(0, 0, 1, 1).data.slice(0, 3) ?? []),
        tag: [ 1, 3, 5 ].map((at) => Number.parseInt(hex.slice(at, at + 2), 16)) };
    });

    await row.load("/");
    await row.page.click("#theme-toggle");
    assert.equal((await readTheme(row)).attribute, "light", "precondition: a click chooses Light");

    const light = await read("light");
    const lightTag = await readTag();

    await row.page.click("#theme-toggle");
    assert.equal((await readTheme(row)).attribute, "dark", "precondition: the next chooses Dark");

    const dark = await read("dark");
    const darkTag = await readTag();

    assert.deepEqual(light.chosen, light.side, "Light resolves the page's surface and text to the light side of their tokens");
    assert.deepEqual(dark.chosen, dark.side, "Dark resolves them to the dark side");
    assert.notEqual(light.chosen.surface, dark.chosen.surface, "the page's surface differs between the modes");
    assert.notEqual(light.chosen.text, dark.chosen.text, "and so does its text");

    for(const [ mode, reading ] of [ [ "light", lightTag ], [ "dark", darkTag ] ] as const) {

      assert.deepEqual({ applying: reading.applying, matches: (reading.painted.length === 3) && reading.painted.every((channel, at) => Math.abs(channel -
        (reading.tag[at] ?? Number.NaN)) <= 1) }, { applying: 1, matches: true }, "in " + mode + " mode one theme-color tag applies, its color the one Chrome " +
        "paints the page's background in, " + JSON.stringify(reading));
    }
  });
});
