/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.browser.ts: The Services tab's rows in the installed Google Chrome, where the page's own stylesheet decides which part of a row shows. The rows hold what
 * a row in Other Services keeps out of sight, its anchor toggle and its automatic login switch, which come back as the service returns to the list, and How it
 * works, whose full note takes its short line's place and stays open through the panel a switch's save places.
 *
 * The page is served over the page-test catalog (test/helpers/catalog.helpers.ts), and every PrismCast value import is dynamic, after the swap. A box or a switch
 * is set as a click on a real box leaves it, through the page's delegated dispatcher with the focus on it, and every other press is Chrome's own.
 */

import { describe, test } from "node:test";
import type { BrowserRow } from "./browser.helpers.ts";
import type { HTTPRequest } from "puppeteer-core";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { openRow, settleFrames, useChrome } = await import("./browser.helpers.ts");
const { ACTIONS } = await import("../../src/routes/kit/clientActions.shared.ts");
// The configuration module is held whole, because each row's boot assigns its configuration anew and a name taken from it at import would keep the first.
const configModule = await import("../../src/config/settings/configuration.ts");
const { generateServiceList, offeredServiceOrder } = await import("../../src/routes/config/channels/servicesPanel.ts");
const { postJson } = await import("../helpers/integration.helpers.ts");

const chrome = useChrome();

// The Services tab's section, which every selector here reads under, so a row never reads a list another surface renders.
const TAB = "#channels-subtab-services .section";

/**
 * The selector of a control of a service's row on the Services tab.
 * @param tag - The row's service tag.
 * @param control - The control, by the name the row gives it.
 * @returns The selector.
 */
function control(tag: string, control: "anchor" | "box" | "login"): string {

  return TAB + " .service-row[data-tag=\"" + tag + "\"] [data-service-control=\"" + control + "\"]";
}

/**
 * Reads the tags a part of the list holds, in its order.
 * @param row - The row.
 * @param part - Which part of the list.
 * @returns The tags.
 */
async function rowsIn(row: BrowserRow, part: "other" | "ranked"): Promise<string[]> {

  return row.page.$$eval(TAB + " .service-list-" + part + " .service-row", (rows) => rows.map((each) => each.getAttribute("data-tag") ?? ""));
}

/**
 * Checks or unchecks a row's control through the page's delegated dispatcher, with the focus on it, as a click on a real box leaves it.
 * @param row - The row.
 * @param selector - The control's selector.
 * @param checked - Whether the control ends checked.
 */
async function setChecked(row: BrowserRow, selector: string, checked: boolean): Promise<void> {

  await row.page.$eval(selector, (box, state) => {

    const input = box as HTMLInputElement;

    input.focus();
    input.checked = state;
    input.dispatchEvent(new Event("change", { bubbles: true }));
  }, checked);
}

/**
 * Reads whether each of a set of a row's controls reads checked.
 * @param row - The row.
 * @param selectors - The controls' selectors.
 * @returns Each control's state, in the order given.
 */
async function checkedOnPage(row: BrowserRow, selectors: readonly string[]): Promise<boolean[]> {

  return row.page.evaluate((targets) => targets.map((target) => document.querySelector<HTMLInputElement>(target)?.checked ?? false), selectors);
}

/**
 * Reads whether the part of a row holding a control shows, by the display the stylesheet gives it.
 * @param row - The row.
 * @param selector - The control's selector.
 * @param part - The selector of the part of the row holding the control.
 * @returns Whether the part shows.
 */
async function partShows(row: BrowserRow, selector: string, part: string): Promise<boolean> {

  return row.page.$eval(selector, (box, holder) => {

    const shown = box.closest(holder);

    return (shown !== null) && (getComputedStyle(shown).display !== "none");
  }, part);
}

/**
 * Reads the services a page with no list saved offers beside Channel Website, for a row needing real tags to rank.
 * @param row - The row, showing the Services tab with no list saved.
 * @returns The tags, at least three.
 */
async function offeredTags(row: BrowserRow): Promise<[ string, string, string, ...string[] ]> {

  const tags = await rowsIn(row, "other");

  assert.ok(tags.length > 2, "precondition: the catalog offers several services");

  return tags as [ string, string, string, ...string[] ];
}

/**
 * Runs an act that has the page place a new Services panel, and waits for the row the act started from to leave the page, which the panel's placing does.
 * @param row - The row.
 * @param tag - The service whose row the act starts from.
 * @param act - The act.
 */
async function untilPlaced(row: BrowserRow, tag: string, act: () => Promise<void>): Promise<void> {

  await using old = await row.page.$(TAB + " .service-row[data-tag=\"" + tag + "\"]");

  assert.ok(old, "precondition: the tab holds " + tag + "'s row");

  await act();
  await row.page.waitForFunction((element) => !element.isConnected, {}, old);
  await settleFrames(row);
}

describe("the service anchors in Chrome", () => {

  /**
   * Runs a row on a page served with a list saved and services anchored, and releases each anchor, turns automatic ranking off and clears the list at its end,
   * since the configuration outlives the row's page.
   * @param row - The row.
   * @param body - The row's work.
   */
  const withAnchors = async (row: BrowserRow, body: () => Promise<void>): Promise<void> => {

    try {

      await body();
    } finally {

      for(const service of [...configModule.CONFIG.channels.anchoredServices]) {

        // eslint-disable-next-line no-await-in-loop -- Each release lands before the next, so the list the store keeps reads every one of them.
        await postJson(row, "/config/service-anchors", { anchored: false, service });
      }

      await postJson(row, "/config/automatic-ranking", { enabled: false });
      await postJson(row, "/config/service-order", { services: [] });
    }
  };

  test("with a list saved each row carries its toggle, anchored as the server holds it and out of sight in Other Services, and other lists carry none", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels/services");

    assert.equal(await row.page.$(TAB + " .anchor-toggle"), null, "a tab with no list saved carries no anchor");
    assert.equal(await row.page.$("#setup-service-list .anchor-toggle"), null, "the setup wizard's list carries none");
    assert.ok(!generateServiceList({ idPrefix: "prompt", order: offeredServiceOrder() }).includes("anchor-toggle"), "nor does the list the upgrade prompt renders");

    const [ first, second, third ] = await offeredTags(row);

    await withAnchors(row, async () => {

      await postJson(row, "/config/service-order", { services: [ "direct", first, second ] });
      await postJson(row, "/config/service-anchors", { anchored: true, service: second });
      await row.load("/#channels/services");

      const actions = await row.page.$$eval(TAB + " .service-row", (rows) => rows.map((each) => each.querySelector("[data-service-control=\"anchor\"]")
        ?.getAttribute("data-change-action") ?? null));

      assert.deepEqual(actions, actions.map(() => ACTIONS.saveServiceAnchor), "every row carries a toggle that saves through its action");
      assert.deepEqual(await checkedOnPage(row, [ first, second, third ].map((tag) => control(tag, "anchor"))), [ false, true, false ],
        "each toggle reads its service's anchor");
      assert.deepEqual([ await partShows(row, control(first, "anchor"), ".anchor-toggle"), await partShows(row, control(third, "anchor"), ".anchor-toggle") ],
        [ true, false ], "a ranked row shows its toggle, and a row in Other Services does not");
    });
  });

  test("a service taken off the list keeps its anchor out of sight, and brings it back when it returns", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels/services");

    const [first] = await offeredTags(row);

    await withAnchors(row, async () => {

      await postJson(row, "/config/service-order", { services: [ "direct", first ] });
      await row.load("/#channels/services");
      await untilPlaced(row, first, async () => setChecked(row, control(first, "anchor"), true));

      // A change of the list settles before it saves, so its panel is placed once the settling delay has run and the save has landed.
      await untilPlaced(row, first, async () => setChecked(row, control(first, "box"), false));

      assert.ok((await rowsIn(row, "other")).includes(first), "precondition: the service sits in Other Services");
      assert.deepEqual(configModule.CONFIG.channels.anchoredServices, [first], "the server keeps its anchor");
      assert.deepEqual(await checkedOnPage(row, [control(first, "anchor")]), [true], "its row keeps the toggle anchored");
      assert.equal(await partShows(row, control(first, "anchor"), ".anchor-toggle"), false, "where the stylesheet hides it");

      await untilPlaced(row, first, async () => setChecked(row, control(first, "box"), true));

      assert.deepEqual(await rowsIn(row, "ranked"), [ "direct", first ], "precondition: the service is back on the list");
      assert.deepEqual(await checkedOnPage(row, [control(first, "anchor")]), [true], "it comes back anchored");
      assert.equal(await partShows(row, control(first, "anchor"), ".anchor-toggle"), true, "and its toggle shows");
    });
  });
});

describe("the automatic login switches in Chrome", () => {

  // A row's How it works button, found by the note it controls.
  const noteButton = (tag: string): string => TAB + " .service-row[data-tag=\"" + tag + "\"] .service-login [aria-controls]";

  // A row's note as the page shows it: its button's aria-expanded, and whether its full note and its short line show, by the display the stylesheet gives each.
  interface NoteReading {

    readonly expanded: null | string;
    readonly note: boolean;
    readonly summary: boolean;
  }

  const noteOf = async (row: BrowserRow, tag: string): Promise<NoteReading> => row.page.$eval(noteButton(tag), (button) => {

    const login = button.closest(".service-login");
    const shows = (part: string): boolean => {

      const element = login?.querySelector(part);

      return (element !== null) && (element !== undefined) && (getComputedStyle(element).display !== "none");
    };

    return { expanded: button.getAttribute("aria-expanded"), note: shows(".service-login-details"), summary: shows(".service-login-summary") };
  });

  // How a closed note and an open one read.
  const CLOSED_NOTE: NoteReading = { expanded: "false", note: false, summary: true };
  const OPEN_NOTE: NoteReading = { expanded: "true", note: true, summary: false };

  /**
   * Runs a row and turns off at its end every switch the server holds on, since the configuration outlives the row's page.
   * @param row - The row.
   * @param body - The row's work.
   */
  const withSwitches = async (row: BrowserRow, body: () => Promise<void>): Promise<void> => {

    try {

      await body();
    } finally {

      for(const service of [...configModule.CONFIG.channels.automaticLoginServices]) {

        // eslint-disable-next-line no-await-in-loop -- Each switch lands before the next, so the list the store keeps reads every one of them off.
        await postJson(row, "/config/automatic-login", { enabled: false, service });
      }
    }
  };

  test("with no list saved, a ranked row shows its switch and a row in Other Services holds its own out of sight, each off and saving through its action",
    async () => {

      await using row = await openRow(chrome());

      await row.load("/#channels/services");

      assert.ok((await rowsIn(row, "other")).includes("hulu"), "precondition: Hulu sits in Other Services");
      assert.deepEqual(await checkedOnPage(row, [ control("direct", "login"), control("hulu", "login") ]), [ false, false ], "each switch is off by default");
      assert.equal(await row.page.$eval(control("hulu", "login"), (box) => box.getAttribute("data-change-action")), ACTIONS.saveAutomaticLogin,
        "a switch saves through its action");
      assert.deepEqual([ await partShows(row, control("direct", "login"), ".service-login"), await partShows(row, control("hulu", "login"), ".service-login") ],
        [ true, false ], "Channel Website's ranked switch shows, and Hulu's does not");

      await setChecked(row, control("hulu", "box"), true);

      assert.equal(await partShows(row, control("hulu", "login"), ".service-login"), true, "a service checked onto the list shows its switch");
    });

  test("a ranked row's How it works opens its full note in its short line's place and closes it again, aria-expanded following, and no other row's note moves",
    async () => {

      await using row = await openRow(chrome());

      await row.load("/#channels/services");
      await setChecked(row, control("hulu", "box"), true);

      assert.deepEqual([ await noteOf(row, "direct"), await noteOf(row, "hulu") ], [ CLOSED_NOTE, CLOSED_NOTE ], "each note starts closed, its short line showing");

      await row.page.click(noteButton("hulu"));

      assert.deepEqual([ await noteOf(row, "direct"), await noteOf(row, "hulu") ], [ CLOSED_NOTE, OPEN_NOTE ],
        "a click shows Hulu's note in its short line's place, and Channel Website's stays closed");

      await row.page.click(noteButton("hulu"));

      assert.deepEqual([ await noteOf(row, "direct"), await noteOf(row, "hulu") ], [ CLOSED_NOTE, CLOSED_NOTE ],
        "a second click closes it, its short line showing again");
    });

  test("a note open with its button focused stays open through the panel its switch's save places, the focus on its button and every other note closed",
    async () => {

      // The switch's save is held in Chrome until the row has moved the focus to the note's button, so the answer's panel lands on a page holding it there.
      await using row = await openRow(chrome());

      const { promise: held, resolve: hold } = Promise.withResolvers<HTTPRequest>();
      let holding = true;

      await row.load("/#channels/services");
      await row.page.setRequestInterception(true);

      row.page.on("request", (request) => {

        if(holding && (request.method() === "POST") && (new URL(request.url()).pathname === "/config/automatic-login")) {

          holding = false;
          hold(request);

          return;
        }

        void request.continue();
      });

      await withSwitches(row, async () => {

        await setChecked(row, control("hulu", "box"), true);
        await row.page.click(noteButton("hulu"));
        await setChecked(row, control("hulu", "login"), true);

        const request = await held;

        await row.page.focus(noteButton("hulu"));

        await using marked = await row.page.$(TAB + " .service-row[data-tag=\"direct\"]");

        assert.ok(marked, "precondition: the tab holds Channel Website's row");

        await request.continue();
        await row.page.waitForFunction((element) => !element.isConnected, {}, marked);
        await settleFrames(row);

        assert.deepEqual(await checkedOnPage(row, [control("hulu", "login")]), [true], "precondition: the switch's answer places a new panel, whose switch reads on");
        assert.deepEqual(await noteOf(row, "hulu"), OPEN_NOTE, "Hulu's note stays open on the new row, its button reading expanded");
        assert.deepEqual(await row.page.$$eval(TAB + " .service-login-expanded", (notes) => notes.map((note) => note.closest(".service-row")?.getAttribute("data-tag"))),
          ["hulu"], "and every other note stays closed");
        assert.deepEqual(await row.page.$$eval(TAB + " .service-login [aria-controls][aria-expanded=\"true\"]",
          (buttons) => buttons.map((button) => button.closest(".service-row")?.getAttribute("data-tag"))), ["hulu"], "with every other button reading collapsed");
        assert.equal(await row.page.evaluate((selector) => document.activeElement === document.querySelector(selector), noteButton("hulu")), true,
          "the focus stays on Hulu's button");
      });
    });
});
