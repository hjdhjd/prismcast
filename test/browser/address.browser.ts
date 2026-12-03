/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * address.browser.ts: The landing page's address in the installed Google Chrome. Safari on iPadOS and iOS loads the whole document again for every navigation
 * of the address and for no history write, so the rows hold that the page writes its address through the history alone: a tab press, a subtab press and a
 * followed link within the page each add the address of the whole view they open as a history entry with no navigation, a second press on the tab shown adds
 * none, Back and Forward move between those entries with no new document, each showing the view its entry names, a fresh load writes its tab in place of its
 * own entry, a load at a section of the API Reference opens Help at the section's piece, a followed link to a section moves the page and the keyboard to it,
 * and a
 * press with a modifier key held is left to the browser. A navigation of the address fires popstate and hashchange, and a history write fires neither, so each
 * row hears every popstate and hashchange through a script the page runs ahead of every document's own, and counts the documents the page loads.
 */
import { CHANNELS_SUBTAB_GROUP, HELP_PIECE_GROUP, MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { describe, test } from "node:test";
import { openRow, settleFrames, useChrome } from "./browser.helpers.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import type { Nullable } from "../../src/types/common.shared.ts";
import assert from "node:assert/strict";

const chrome = useChrome();

/**
 * Where the page stands, as read after an act: its address, the popstate and hashchange events its window heard since the last reading, each with the address
 * it fired at, the history's length, the documents the page has loaded, and the main tab and the Channels subtab its root attributes select.
 */
interface AddressReading {

  readonly hash: string;
  readonly heard: readonly string[];
  readonly length: number;
  readonly loads: number;
  readonly subtab: Nullable<string>;
  readonly tab: Nullable<string>;
}

/**
 * A row's page that hears its address events: the row, and the reader of where the page stands.
 */
interface AddressRow {

  readonly read: () => Promise<AddressReading>;
  readonly row: BrowserRow;
}

/**
 * Takes a row's page before its first load: a script ahead of every document's own records each popstate and hashchange the window hears, and the page's
 * loads are counted.
 * @param row - The row, its page loaded with nothing.
 * @returns The page's reader.
 */
async function hearAddress(row: BrowserRow): Promise<AddressRow> {

  let loads = 0;

  row.page.on("load", () => {

    loads++;
  });

  await row.page.evaluateOnNewDocument(() => {

    const page = window as unknown as { harnessHeard: string[]; harnessStartLength: number };

    page.harnessHeard = [];
    page.harnessStartLength = history.length;

    for(const type of [ "popstate", "hashchange" ]) {

      window.addEventListener(type, () => {

        page.harnessHeard.push(type + " " + location.hash);
      });
    }
  });

  // An event a navigation queues lands within the frames a reading waits for, and a short wait past them stands for any task queued behind those frames.
  const read = async (): Promise<AddressReading> => {

    await settleFrames(row);

    const reading = await row.page.evaluate(async (tabAttribute, subtabAttribute) => {

      await new Promise((resolve) => {

        setTimeout(resolve, 100);
      });

      return { hash: location.hash, heard: (window as unknown as { harnessHeard: string[] }).harnessHeard.splice(0), length: history.length,
        subtab: document.documentElement.getAttribute(subtabAttribute), tab: document.documentElement.getAttribute(tabAttribute) };
    }, MAIN_TAB_GROUP.attribute, CHANNELS_SUBTAB_GROUP.attribute);

    return { ...reading, loads };
  };

  return { read, row };
}

/**
 * Presses a main tab's button through Chrome's own pointer.
 * @param row - The row.
 * @param tab - The tab's id.
 */
async function pressTab(row: BrowserRow, tab: string): Promise<void> {

  await row.page.click(".tab-btn[data-category=\"" + tab + "\"]");
}

/**
 * Presses a Channels subtab's button through Chrome's own pointer.
 * @param row - The row.
 * @param subtab - The subtab's id.
 */
async function pressChannelsSubtab(row: BrowserRow, subtab: string): Promise<void> {

  await row.page.click(".channels-subtab-btn[data-channels-subtab=\"" + subtab + "\"]");
}

/**
 * Reads the view Help shows, as its root attribute records it.
 * @param row - The row.
 * @returns The view's id, or null before the page's selection.
 */
async function readHelpPiece(row: BrowserRow): Promise<Nullable<string>> {

  return row.page.evaluate((attribute) => document.documentElement.getAttribute(attribute), HELP_PIECE_GROUP.attribute);
}

// The API Reference index's link to its Services section, and that section's heading, which heads its piece of Help's API section.
const SERVICES_INDEX_LINK = "#help-piece-api .api-index a[href=\"#api-services\"]";
const SERVICES_HEADING = "api-services";

describe("the landing page's address in Chrome", () => {

  test("a press on a tab and a press on a subtab each add the address they open to the history with no navigation, and a reload opens on the tab and subtab " +
    "the last address names", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/");

    const loaded = await read();

    await pressTab(row, "channels");

    assert.deepEqual(await read(), { hash: "#channels/channels", heard: [], length: loaded.length + 1, loads: 1, subtab: "channels", tab: "channels" },
      "the press on Channels adds #channels/channels, the tab and the subtab its bar shows, to the history and is heard as no navigation");

    // A second press on the tab already shown adds no entry, so the next Back leaves the tab rather than seeming to do nothing.
    await pressTab(row, "channels");

    assert.deepEqual(await read(), { hash: "#channels/channels", heard: [], length: loaded.length + 1, loads: 1, subtab: "channels", tab: "channels" },
      "a second press on Channels, the tab already shown, leaves the history's length as it was");

    await pressChannelsSubtab(row, "services");

    assert.deepEqual(await read(), { hash: "#channels/services", heard: [], length: loaded.length + 2, loads: 1, subtab: "services", tab: "channels" },
      "the press on the Services subtab adds #channels/services to the history and is heard as no navigation");

    // The saved choices go, so the reload's tab and subtab come from the address alone.
    await row.page.evaluate(() => {

      localStorage.clear();
    });
    await row.page.reload({ waitUntil: "load" });

    const reloaded = await read();

    assert.deepEqual({ hash: reloaded.hash, subtab: reloaded.subtab, tab: reloaded.tab }, { hash: "#channels/services", subtab: "services", tab: "channels" },
      "a reload opens on the tab and subtab the address names");
  });

  test("Back and Forward move between the tabs and the subtab the presses opened, with no new document", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/");
    await pressTab(row, "channels");
    await pressChannelsSubtab(row, "services");
    await pressTab(row, "help");

    assert.equal((await read()).tab, "help", "precondition: the presses end on Help");

    await row.page.goBack();

    const back = await read();

    assert.deepEqual({ hash: back.hash, loads: back.loads, subtab: back.subtab, tab: back.tab }, { hash: "#channels/services", loads: 1, subtab: "services",
      tab: "channels" }, "Back shows Channels with its Services subtab");

    await row.page.goForward();

    const forward = await read();

    assert.deepEqual({ hash: forward.hash, loads: forward.loads, tab: forward.tab }, { hash: "#help/home", loads: 1, tab: "help" },
      "Forward shows Help again");
  });

  test("Back after a press on Channels and then on its Services subtab shows the Channels subtab, the view the first press opened", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/");
    await pressTab(row, "channels");
    await pressChannelsSubtab(row, "services");

    assert.equal((await read()).subtab, "services", "precondition: the presses end on the Services subtab");

    await row.page.goBack();

    const back = await read();

    assert.deepEqual({ hash: back.hash, loads: back.loads, subtab: back.subtab, tab: back.tab }, { hash: "#channels/channels", loads: 1, subtab: "channels",
      tab: "channels" }, "Back shows Channels with its Channels subtab");
  });

  test("a followed link to another tab opens it as a history entry with no navigation, and Back returns to the tab it was followed from", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);
    const link = "#panel-overview .overview-system a[href=\"#channels\"]";

    await row.load("/");

    const overview = await read();

    await row.page.click(link);

    assert.deepEqual(await read(), { hash: "#channels/channels", heard: [], length: overview.length + 1, loads: 1, subtab: "channels", tab: "channels" },
      "the link opens Channels' whole view as one history entry and is heard as no navigation");

    await row.page.goBack();

    const back = await read();

    assert.deepEqual({ hash: back.hash, loads: back.loads, tab: back.tab }, { hash: "#overview", loads: 1, tab: "overview" },
      "Back shows the Overview, where the link was followed");

    // A press with the platform's modifier held is the browser's, which opens the link in a page of its own and leaves this one as it stood. That page's own
    // load writes its whole view in place of the link's address, so the target is found by the tab its address names, whichever it reads when found.
    const opened = row.page.browserContext().waitForTarget((target) => URL.parse(target.url())?.hash.startsWith("#channels") ?? false);
    const modifier = (process.platform === "darwin") ? "Meta" : "Control";

    await row.page.keyboard.down(modifier);
    await row.page.click(link);
    await row.page.keyboard.up(modifier);
    await opened;

    assert.deepEqual(await read(), { ...back, heard: [] }, "the press with the modifier held leaves the page as it stood");
  });

  test("a followed link in the API Reference's index opens its section's piece as a history entry with no navigation", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/#help/api");

    const api = await read();

    await row.page.click(SERVICES_INDEX_LINK);

    // The heading is read once the page's scroll to it has come to rest.
    await row.page.waitForFunction((id) => {

      const box = document.getElementById(id)?.getBoundingClientRect();

      return (box !== undefined) && (box.top >= 0) && (box.bottom <= window.innerHeight);
    }, {}, SERVICES_HEADING);

    assert.deepEqual({ ...await read(), piece: await readHelpPiece(row) }, { hash: "#api-services", heard: [], length: api.length + 1, loads: 1,
      piece: "api-services", subtab: "channels", tab: "help" }, "the link writes #api-services as one history entry, is heard as no navigation and shows " +
      "Help at the section's piece");

    // The first control a Tab can reach after the section's heading, in the document's order, kept on the window for the reading after the Tab.
    const expected = await row.page.evaluate((id) => {

      const heading = document.getElementById(id);
      const page = window as unknown as { harnessExpected?: HTMLElement };

      page.harnessExpected = Array.from(document.querySelectorAll<HTMLElement>("a[href], button, input, select, textarea, [tabindex]"))
        .find((control) => !control.matches("[tabindex=\"-1\"], :disabled") && control.checkVisibility() && (heading !== null) &&
          ((heading.compareDocumentPosition(control) & Node.DOCUMENT_POSITION_FOLLOWING) !== 0));

      return page.harnessExpected?.outerHTML ?? "";
    }, SERVICES_HEADING);

    assert.notEqual(expected, "", "precondition: a control follows the section's heading");

    await row.page.keyboard.press("Tab");

    const focused = await row.page.evaluate(() => ({ expected: document.activeElement === (window as unknown as { harnessExpected?: HTMLElement }).harnessExpected,
      inIndex: document.activeElement?.closest(".api-index") !== null }));

    assert.deepEqual(focused, { expected: true, inIndex: false }, "the next Tab lands on the first control after the section's heading, " + expected);
  });

  test("a load at the address of a section of the API Reference opens Help at that section's piece", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/#" + SERVICES_HEADING);

    const { hash, tab } = await read();
    const inView = await row.page.evaluate((id) => {

      const box = document.getElementById(id)?.getBoundingClientRect();

      return (box !== undefined) && (box.height > 0) && (box.top >= 0) && (box.bottom <= window.innerHeight);
    }, SERVICES_HEADING);

    assert.deepEqual({ hash, inView, piece: await readHelpPiece(row), tab }, { hash: "#" + SERVICES_HEADING, inView: true, piece: SERVICES_HEADING, tab: "help" },
      "the load shows Help at the section's piece, its address as it stands, with the section's heading in view");
  });

  test("Back to a section of the API Reference shows Help at that section's piece again", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/#help/api");
    await row.page.click(SERVICES_INDEX_LINK);
    await pressTab(row, "overview");

    assert.equal((await read()).tab, "overview", "precondition: the press on the Overview shows the Overview");

    await row.page.goBack();

    const back = await read();

    assert.deepEqual({ hash: back.hash, loads: back.loads, piece: await readHelpPiece(row), tab: back.tab }, { hash: "#api-services", loads: 1,
      piece: "api-services", tab: "help" }, "Back to the section's entry shows Help at the section's piece");
  });

  test("a fresh load at an address naming no tab writes its tab in place of its own entry, so one Back leaves the page", async () => {

    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);

    await row.load("/");

    const loaded = await read();
    const start = await row.page.evaluate(() => (window as unknown as { harnessStartLength: number }).harnessStartLength);

    assert.deepEqual({ hash: loaded.hash, heard: loaded.heard, length: loaded.length }, { hash: "#overview", heard: [], length: start },
      "the load writes #overview in place of its own entry, heard as no navigation");

    await row.page.goBack();

    assert.notEqual(URL.parse(row.page.url())?.origin, row.origin, "one Back leaves the page for the blank page it was opened from");
  });

  test("a press on a Help link with Shift, Alt, Control or Meta held is left to the browser, each key read on its own", async () => {

    /* A press with a modifier key held asks the browser to open the link elsewhere or to save it, so the page leaves the press as it stands. Chrome on macOS
     * answers a press with Control held as a press for the context menu and delivers no click, so each key's click is dispatched to the link carrying that key
     * alone, as the browser delivers a press with the key held. A listener on the window hears each click after the document's own, records whether the page
     * prevented it and then prevents the browser's own act itself, so no other page or download opens. Each key's click starts from Help, so a key the page
     * takes in place leaves the next key's reading its own.
     */
    await using row = await openRow(chrome());

    const { read } = await hearAddress(row);
    const link = "#help-piece-home a[href=\"#help/what-you-need\"]";

    await row.load("/");
    await row.page.evaluate((selector) => {

      const page = window as unknown as { harnessPrevented: boolean[] };

      page.harnessPrevented = [];
      window.addEventListener("click", (event) => {

        if((event.target instanceof Element) && (event.target.closest(selector) !== null)) {

          page.harnessPrevented.push(event.defaultPrevented);
          event.preventDefault();
        }
      });
    }, link);

    const pressed: Record<string, { hash: string; prevented: boolean[]; tab: Nullable<string> }> = {};

    for(const key of [ "altKey", "ctrlKey", "metaKey", "shiftKey" ] as const) {

      /* eslint-disable no-await-in-loop -- Each key's click starts from the page the one before it left. */
      await pressTab(row, "help");
      await row.page.$eval(link, (anchor, held) => {

        anchor.dispatchEvent(new MouseEvent("click", { altKey: held === "altKey", bubbles: true, cancelable: true, ctrlKey: held === "ctrlKey",
          metaKey: held === "metaKey", shiftKey: held === "shiftKey" }));
      }, key);

      const { hash, tab } = await read();

      pressed[key] = { hash, prevented: await row.page.evaluate(() => (window as unknown as { harnessPrevented: boolean[] }).harnessPrevented.splice(0)), tab };
      /* eslint-enable no-await-in-loop */
    }

    const left = { hash: "#help/home", prevented: [false], tab: "help" };

    assert.deepEqual(pressed, { altKey: left, ctrlKey: left, metaKey: left, shiftKey: left }, "each click carrying a modifier key is heard once, is not " +
      "prevented by the page and leaves Help shown");
  });
});
