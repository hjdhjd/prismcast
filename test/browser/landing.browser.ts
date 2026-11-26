/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * landing.browser.ts: The landing page in the installed Google Chrome. The rows hold what the page does as a user meets it: a clean load, every tab and subtab
 * opening by click, by key and by address, the addressed tab in every frame of a load, the Manage Channels menu's keys and the tag manager it opens, a user
 * channel's tint over the table's reset, a setting saved through the page, the Advanced sections' open state, and the log viewer's stream. Each row asserts the
 * page as it stands and reads no script's text, so the same rows judge the page whatever form its scripts take.
 */
import { CHANNELS_SUBTABS, CHANNELS_SUBTAB_GROUP, CONFIG_SUBTABS, CONFIG_SUBTAB_GROUP, MAIN_TABS, MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { assertCleanLoad, openRow, reachableControls, settleFrames, useChrome } from "./browser.helpers.ts";
import { describe, test } from "node:test";
import { ACTIONS } from "../../src/routes/clientActions.shared.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import type { KeyInput } from "puppeteer-core";
import assert from "node:assert/strict";
import path from "node:path";
import { postJson } from "../helpers/integration.helpers.ts";
import { readFile } from "node:fs/promises";

const chrome = useChrome();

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

describe("the landing page in Chrome", () => {

  test("the page loads with no console error, no page error and no failed request of its own origin, in Chrome 157 or later", async () => {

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

    for(const id of MAIN.ids) {

      // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
      await row.load("/#" + id);
      // eslint-disable-next-line no-await-in-loop -- The tab is read once its address has loaded.
      await assertOpen(row, MAIN, id, "by address");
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

      /* Tab gives a subtab's button the focus without a switch, so a step starts from the subtab the root element selects and never from the focused button:
       * with the first subtab selected and the focus on the last, Right reaches the second.
       */
      // eslint-disable-next-line no-await-in-loop -- The focus moves once the arrows above have landed.
      await row.page.focus(group.button(group.ids.at(-1) ?? ""));
      // eslint-disable-next-line no-await-in-loop -- The key moves once the focus has.
      await row.page.keyboard.press("ArrowRight");

      // eslint-disable-next-line no-await-in-loop -- The subtab is read once its key has landed.
      assert.deepEqual(await readGroup(row, group), { focused: second, panels: [group.panel(second)], selected: second },
        "Right steps from the selected subtab");

      // An address naming the subtab outranks the choice the clicks saved, so each load opens the subtab it names.
      for(const id of group.ids) {

        // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
        await row.load("/#" + String(group.parent) + "/" + id);
        // eslint-disable-next-line no-await-in-loop -- The subtab is read once its address has loaded.
        await assertOpen(row, group, id, "by address");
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

  test("a user channel created through the page's own route shows a row whose computed background is its tint over the table's reset", async () => {

    await using row = await openRow(chrome());

    const created = await postJson(row, "/config/channels", { channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: "look-user",
      logoUrl: "", name: "Look User", profile: "", stationId: "", tags: "", url: "https://example.test/look-user" });

    assert.equal(created.body["success"], true, "precondition: the create route answers success");

    await row.load("/#channels");

    // The reset clears every row of the table's wrapper, an even row's stripe among them, so a builtin channel's even row computes no background, and the user
    // channel's row computes one only if its tint outranks the reset.
    const backgrounds = await row.page.evaluate(() => {

      const builtin = document.querySelector(".channel-table-wrapper .channel-table tbody tr:nth-child(even):not(.user-channel)");
      const user = document.getElementById("display-row-look-user");

      return { builtin: builtin ? getComputedStyle(builtin).backgroundColor : null, user: user ? getComputedStyle(user).backgroundColor : null };
    });

    assert.equal(backgrounds.builtin, "rgba(0, 0, 0, 0)", "precondition: the reset reaches a builtin channel's even row");
    assert.ok((backgrounds.user !== null) && (backgrounds.user !== "rgba(0, 0, 0, 0)"), "the user channel's row draws its tint; it computes " +
      String(backgrounds.user));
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
    const read = async (): Promise<{ logging: boolean; paths: boolean; stored: Record<string, boolean> }> => {

      await settleFrames(row);

      return row.page.evaluate((selectors) => {

        const open = (selector: string): boolean => document.querySelector<HTMLDetailsElement>(selector)?.open ?? false;

        return { logging: open(selectors.logging), paths: open(selectors.paths),
          stored: JSON.parse(localStorage.getItem("prismcast-advanced-sections") ?? "{}") as Record<string, boolean> };
      }, { logging: section("logging"), paths: section("paths") });
    };

    // A restart-class setting saved while no restart runs is held for one, so the server renders its section open for the pending setting.
    const held = await postJson(row, "/config", { paths: { logFile: path.join(row.dataDir, "held.log") } });

    assert.equal(held.status, 200, "precondition: the save is held");

    await row.load("/#config/advanced");

    assert.deepEqual(await read(), { logging: false, paths: true, stored: {} }, "the server's section opens and nothing is stored for it");

    await row.page.click(section("logging") + " > summary");

    assert.deepEqual(await read(), { logging: true, paths: true, stored: { logging: true } }, "a press on a summary opens its section and stores it");

    await row.load("/#config/advanced");

    assert.deepEqual(await read(), { logging: true, paths: true, stored: { logging: true } }, "and each stands open across a reload, the server's still unstored");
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
});
