/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dialogs.browser.ts: The page's modal dialogs in the installed Google Chrome. The rows hold what the DOM tier's stand-in leaves to the browser: what Chrome
 * renders of a closed and an open dialog and of a closed popover, the Escape a dialog takes or keeps, the first focus the page places over the browser's own,
 * the page behind a dialog held still and out of reach, a first visit's wizard waiting in its tab, the toast host's box, a toast drawn above a menu opened before
 * it, the touch tooltip above a dialog, and the Undo a toast offers taking a trusted press, above a dialog and on the page.
 * Each row presses through Chrome's own keyboard and pointer and reads the page as it stands.
 */
import { describe, test } from "node:test";
import { openRow, reachableControls, useChrome } from "./browser.helpers.ts";
import { ACTIONS } from "../../src/routes/clientActions.shared.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { CONFIG } from "../../src/config/index.ts";
import { MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { QUESTION_IDS } from "../../src/routes/root/question.shared.ts";
import assert from "node:assert/strict";
import { postJson } from "../helpers/integration.helpers.ts";
import { setServiceOrder } from "../../src/config/services.ts";

const chrome = useChrome();

// A custom profile, so the Custom Profiles subtab renders its export dialog beside the import one.
const PROFILE = { domains: { "dialogs.example.test": { profile: "dialogs-test", service: "DialogsService", serviceTag: "dialogsservice" } }, key: "dialogs-test",
  profile: { description: "A profile.", extends: "standard", summary: "A profile." } };

// The changelog What's new shows, answered in place of the server's, whose own reads the published changelog from the network.
const CHANGELOG = { displayVersion: "1.0.0", items: ["A change the dialog lists."], updateAvailable: false };

// The header's version link, which opens What's new.
const VERSION_LINK = ".version-container a.version";

/**
 * Has the row's page read as a touch device, whose primary input cannot hover, as an iPad's is. The page reads (hover: none) as its scripts start, so the
 * emulation is set before the row loads an address. Its session stays attached for the row's life, because a detach ends the emulation, and closes with the
 * row's browser context.
 * @param row - The row.
 */
async function emulateTouch(row: BrowserRow): Promise<void> {

  const session = await row.page.createCDPSession();

  await session.send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 1 });
}

/**
 * Answers the page's changelog request with CHANGELOG, letting every other request through.
 * @param row - The row.
 */
async function answerChangelog(row: BrowserRow): Promise<void> {

  await row.page.setRequestInterception(true);

  row.page.on("request", (request) => {

    if(request.url() === row.urlFor("/version/changelog")) {

      void request.respond({ body: JSON.stringify(CHANGELOG), contentType: "application/json", status: 200 });

      return;
    }

    void request.continue();
  });
}

/**
 * Waits for a dialog to be open or closed.
 * @param row - The row.
 * @param id - The dialog.
 * @param open - The state waited for. Defaults to open.
 */
async function waitForDialog(row: BrowserRow, id: string, open = true): Promise<void> {

  await row.page.waitForFunction((dialogId, wanted) => (document.getElementById(dialogId) as HTMLDialogElement | null)?.open === wanted, {}, id, open);
}

/**
 * Opens Manage Tags as a person does, through a press on the Manage Channels menu and a press on its item.
 * @param row - The row, showing the Channels tab.
 */
async function openManageTags(row: BrowserRow): Promise<void> {

  await row.page.click("#manage-channels-btn");
  await row.page.click("[data-click-action=\"" + ACTIONS.openTagManager + "\"]");
  await waitForDialog(row, "tag-manager-modal");
}

/**
 * Opens the editor of the channel table's first row through a press on its Edit button, and waits for the server's form to land in it.
 * @param row - The row, showing the Channels tab.
 */
async function openFirstEditor(row: BrowserRow): Promise<void> {

  await row.page.click(".channel-table [data-click-action=\"" + ACTIONS.showEditForm + "\"]");
  await row.page.waitForFunction(() => {

    const editor = document.getElementById("channel-editor") as HTMLDialogElement | null;

    return (editor?.open ?? false) && ((editor?.querySelector("form input[id^=\"edit-name-\"]") ?? null) !== null);
  });
}

/**
 * Reads whether Chrome draws an element on top at its center: the topmost node there, pointer events aside, is the element or inside it. The read sets pointer
 * events aside because the page's hit test passes over an element that takes no press, and over every element a modal dialog leaves inert, as it does a popover
 * standing outside it, which still draws above it from the top layer.
 * @param row - The row.
 * @param selector - The element.
 * @returns Whether it draws on top.
 */
async function paintsOnTop(row: BrowserRow, selector: string): Promise<boolean> {

  const session = await row.page.createCDPSession();

  try {

    await session.send("DOM.getDocument", { depth: 0 });

    const { result: element } = await session.send("Runtime.evaluate", { expression: "document.querySelector(" + JSON.stringify(selector) + ")" });
    const box = await row.page.$eval(selector, (found) => found.getBoundingClientRect().toJSON() as DOMRect);
    const { backendNodeId } = await session.send("DOM.getNodeForLocation", { ignorePointerEventsNone: true, x: Math.round(box.left + (box.width / 2)),
      y: Math.round(box.top + (box.height / 2)) });
    const { object: hit } = await session.send("DOM.resolveNode", { backendNodeId });
    const { result } = await session.send("Runtime.callFunctionOn", { arguments: [{ objectId: element.objectId }],
      functionDeclaration: "function(element) { return (this === element) || element.contains(this); }", objectId: hit.objectId, returnByValue: true });

    return result.value === true;
  } finally {

    await session.detach();
  }
}

/**
 * Reads the main tab the root element selects.
 * @param row - The row.
 * @returns The tab, or null with none.
 */
async function selectedTab(row: BrowserRow): Promise<string | null> {

  return row.page.evaluate((attribute) => document.documentElement.getAttribute(attribute), MAIN_TAB_GROUP.attribute);
}

/**
 * Reads a dialog and the focus: whether the dialog is open and modal, and where the focus stands against its controls.
 * @param row - The row.
 * @param id - The dialog.
 * @returns The reading.
 */
async function readDialog(row: BrowserRow, id: string): Promise<{ firstControl: boolean; firstInContent: boolean; inside: boolean; modal: boolean; onX: boolean;
  open: boolean; }> {

  await using controls = await reachableControls(row.page, "#" + id);
  await using contentControls = await reachableControls(row.page, "#" + id + " .wizard-content");

  return await row.page.evaluate((dialogId, dialogStops, contentStops) => {

    const dialog = document.getElementById(dialogId) as HTMLDialogElement | null;
    const active = document.activeElement;

    return {

      firstControl: (active !== null) && (dialogStops[0] === active),
      firstInContent: (active !== null) && (contentStops[0] === active),
      inside: dialog?.contains(active) ?? false,
      modal: dialog?.matches(":modal") ?? false,
      onX: active?.classList.contains("wizard-close") ?? false,
      open: dialog?.open ?? false
    };
  }, id, controls, contentControls);
}

describe("the page's dialogs in Chrome", () => {

  test("no dialog renders at load, each renders inside the window when shown modal, and no menu, toast host or tooltip renders while closed", async () => {

    await using row = await openRow(chrome());

    const created = await postJson(row, "/config/profiles", PROFILE);

    assert.equal(created.status, 200, "precondition: the custom profile is created");

    // The touch tooltip exists only on a page whose primary input cannot hover, so the row reads the page as a touch device.
    await emulateTouch(row);
    await row.load("/");

    // Each dialog with the address of the tab and subtab that hold it, the page level's at the root.
    const dialogs = await row.page.evaluate(() => Array.from(document.querySelectorAll("dialog"), (dialog) => {

      const tab = dialog.closest(".tab-panel")?.id.replace(/^panel-/, "");
      const subtab = dialog.closest(".channels-subtab-panel")?.id.replace(/^channels-subtab-/, "") ?? dialog.closest(".subtab-panel")?.id.replace(/^subtab-/, "");

      return { address: "/" + ((tab === undefined) ? "" : ("#" + tab + ((subtab === undefined) ? "" : ("/" + subtab)))), id: dialog.id, open: dialog.open,
        rendered: dialog.checkVisibility() };
    }));

    assert.ok(dialogs.some(({ id }) => id === "export-modal") && dialogs.some(({ id }) => id === "changelog-modal"),
      "precondition: the page holds the dialogs of every level, the export dialog among them");
    assert.deepEqual(dialogs.filter(({ open, rendered }) => open || rendered), [], "no dialog is open or renders at load");

    for(const address of new Set(dialogs.map((dialog) => dialog.address))) {

      // eslint-disable-next-line no-await-in-loop -- Each address loads in the one page in turn.
      await row.load(address);

      // eslint-disable-next-line no-await-in-loop -- The dialogs are read once their address has loaded.
      const shown = await row.page.evaluate((ids) => ids.map((id) => {

        const dialog = document.getElementById(id) as HTMLDialogElement;

        dialog.showModal();

        const box = dialog.getBoundingClientRect();
        const reading = { id, inside: (box.width > 0) && (box.height > 0) && (box.left >= 0) && (box.top >= 0) && (box.right <= innerWidth) &&
          (box.bottom <= innerHeight), modal: dialog.matches(":modal"), rendered: dialog.checkVisibility() };

        dialog.close();

        return reading;
      }), dialogs.filter((dialog) => dialog.address === address).map(({ id }) => id));

      assert.deepEqual(shown.filter(({ inside, modal, rendered }) => !inside || !modal || !rendered), [], "each dialog at " + address +
        " renders inside the window when shown modal");
    }

    // A popover the page shows is closed for the read and shown again, so each one is read closed.
    const popovers = await row.page.evaluate(() => Array.from(document.querySelectorAll<HTMLElement>("[popover]"), (popover) => {

      const open = popover.matches(":popover-open");

      if(open) {

        popover.hidePopover();
      }

      const reading = { name: (popover.id === "") ? popover.className : popover.id, rendered: popover.checkVisibility() };

      if(open) {

        popover.showPopover();
      }

      return reading;
    }));

    assert.deepEqual(popovers.map(({ name }) => name).toSorted(), [ "btn-icon-tooltip", "channel-copy-menu", "channel-source-panel", "column-picker-menu",
      "health-popover-menu", "import-export-menu", "inline-tag-portal", "login-alert-menu", "manage-channels-menu", "playlist-hint-menu", "quick-actions-menu",
      "stream-popover-menu", "tag-filter-menu", "toast-container" ], "precondition: the page holds every menu, the toast host and the touch tooltip as popovers");
    assert.deepEqual(popovers.filter(({ rendered }) => rendered), [], "no popover renders while closed");

    // The Services prompt opens as the page loads by design, so it is read at a load that owes it: the one dialog open, rendered inside the window.
    CONFIG.channels.serviceOrder = [ "direct", "hulu", "cox" ];
    CONFIG.channels.servicesUpgrade = "prompt";

    try {

      await row.load("/");
      await waitForDialog(row, "services-prompt");

      const opened = await row.page.evaluate(() => Array.from(document.querySelectorAll("dialog")).filter((dialog) => dialog.open).map((dialog) => {

        const box = dialog.getBoundingClientRect();

        return { id: dialog.id, inside: (box.width > 0) && (box.height > 0) && (box.left >= 0) && (box.top >= 0) && (box.right <= innerWidth) &&
          (box.bottom <= innerHeight), rendered: dialog.checkVisibility() };
      }));

      assert.deepEqual(opened, [{ id: "services-prompt", inside: true, rendered: true }], "the Services prompt alone opens at its load, rendered inside the window");
    } finally {

      CONFIG.channels.serviceOrder = [];
      CONFIG.channels.servicesUpgrade = "done";
      setServiceOrder([]);
    }
  });

  test("Escape three times on Edit Channel with a changed field asks each time, and the typing stands", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await openFirstEditor(row);

    const field = "#channel-editor input[id^=\"edit-name-\"]";
    const typed = await row.page.$eval(field, (input) => input.value + " Typed");

    await row.page.click(field);
    await row.page.keyboard.press("End");
    await row.page.keyboard.type(" Typed");

    for(let ask = 1; ask <= 3; ask++) {

      // eslint-disable-next-line no-await-in-loop -- Each Escape presses on the editor the one before it left open.
      await row.page.keyboard.press("Escape");

      // eslint-disable-next-line no-await-in-loop -- The dialogs are read once the key has landed.
      const asked = { editor: (await readDialog(row, "channel-editor")).open, question: await readDialog(row, QUESTION_IDS.dialog) };

      assert.deepEqual({ editor: asked.editor, inside: asked.question.inside, modal: asked.question.modal }, { editor: true, inside: true, modal: true },
        "Escape " + String(ask) + " on the changed editor asks, the question modal over the open editor and holding the focus");

      // eslint-disable-next-line no-await-in-loop -- The question's own Escape closes it before the next Escape reaches the editor.
      await row.page.keyboard.press("Escape");

      // eslint-disable-next-line no-await-in-loop -- The dialogs are read once the key has landed.
      const kept = { editor: await readDialog(row, "channel-editor"), question: (await readDialog(row, QUESTION_IDS.dialog)).open };

      assert.deepEqual({ editor: kept.editor.open, inside: kept.editor.inside, question: kept.question }, { editor: true, inside: true, question: false },
        "Escape on the question closes it alone, the editor open and holding the focus");
    }

    assert.equal(await row.page.$eval(field, (input) => input.value), typed, "the typing stands");
  });

  test("Escape closes Manage Tags and What's new, each giving the focus back to the control that opened it", async () => {

    await using row = await openRow(chrome());

    await answerChangelog(row);
    await row.load("/#channels");
    await openManageTags(row);
    await row.page.keyboard.press("Escape");

    assert.deepEqual({ open: (await readDialog(row, "tag-manager-modal")).open, opener: await row.page.evaluate(() => document.activeElement?.id) },
      { open: false, opener: "manage-channels-btn" }, "Escape closes Manage Tags and gives the focus back to the menu's button");

    await row.page.click(VERSION_LINK);
    await waitForDialog(row, "changelog-modal");
    await row.page.keyboard.press("Escape");

    assert.deepEqual({ open: (await readDialog(row, "changelog-modal")).open, opener: await row.page.evaluate((link) => document.activeElement ===
      document.querySelector(link), VERSION_LINK) }, { open: false, opener: true }, "Escape closes What's new and gives the focus back to the version link");
  });

  test("the Services prompt, which names no Escape control, stays open and modal through three Escapes", async () => {

    await using row = await openRow(chrome());

    // The prompt is owed under a saved list, as upgrade-prompt.test.ts seeds it.
    CONFIG.channels.serviceOrder = [ "direct", "hulu", "cox" ];
    CONFIG.channels.servicesUpgrade = "prompt";

    try {

      await row.load("/");
      await waitForDialog(row, "services-prompt");

      for(let press = 1; press <= 3; press++) {

        // eslint-disable-next-line no-await-in-loop -- Each Escape presses on the prompt the one before it left open.
        await row.page.keyboard.press("Escape");

        // eslint-disable-next-line no-await-in-loop -- The prompt is read once the key has landed.
        const { modal, open } = await readDialog(row, "services-prompt");

        assert.deepEqual({ modal, open }, { modal: true, open: true }, "Escape " + String(press) + " leaves the prompt open and modal");
      }
    } finally {

      CONFIG.channels.serviceOrder = [];
      CONFIG.channels.servicesUpgrade = "done";
      setServiceOrder([]);
    }
  });

  test("a first visit's page takes a press on a tab while the wizard waits in the Channels tab, and the wizard is modal once that tab shows", async () => {

    await using row = await openRow(chrome(), { unseenWizard: true });

    await row.load("/");

    // The press comes first, so a wizard shown in its hidden tab, which leaves the whole page inert, reads as the dead press a person meets.
    await row.page.click(".tab-btn[data-category=\"logs\"]");

    assert.deepEqual({ tab: await selectedTab(row), wizard: (await readDialog(row, "setup-modal")).open }, { tab: "logs", wizard: false },
      "a press on a tab lands while the wizard waits closed in its hidden tab");

    await row.page.click(".tab-btn[data-category=\"channels\"]");
    await waitForDialog(row, "setup-modal");

    const { modal, open } = await readDialog(row, "setup-modal");

    assert.deepEqual({ modal, open, rendered: await row.page.$eval("#setup-modal", (dialog) => dialog.checkVisibility()) }, { modal: true, open: true,
      rendered: true }, "the wizard is modal and renders once the Channels tab shows");
  });

  test("behind Manage Tags a press on a page button lands nowhere, and the root's computed overflow is hidden", async () => {

    await using row = await openRow(chrome());

    const overflow = async (): Promise<string> => row.page.evaluate(() => getComputedStyle(document.documentElement).overflow);

    await row.load("/#channels");

    assert.notEqual(await overflow(), "hidden", "precondition: the page scrolls with no dialog open");

    await openManageTags(row);

    assert.equal(await overflow(), "hidden", "the root's computed overflow is hidden behind the open dialog");

    // The Logs tab's button stands outside the dialog's box, so a press there meets only the page behind it.
    const point = await row.page.evaluate(() => {

      const box = document.querySelector(".tab-btn[data-category=\"logs\"]")?.getBoundingClientRect();
      const dialog = document.getElementById("tag-manager-modal")?.getBoundingClientRect();
      const x = (box?.left ?? 0) + ((box?.width ?? 0) / 2);
      const y = (box?.top ?? 0) + ((box?.height ?? 0) / 2);

      return { outside: (dialog !== undefined) && ((x < dialog.left) || (x > dialog.right) || (y < dialog.top) || (y > dialog.bottom)), x, y };
    });

    assert.equal(point.outside, true, "precondition: the Logs tab's button stands outside the dialog's box");

    await row.page.mouse.click(point.x, point.y);

    assert.deepEqual({ open: (await readDialog(row, "tag-manager-modal")).open, tab: await selectedTab(row) }, { open: true, tab: "channels" },
      "the press reaches no tab, and the dialog stays open");
  });

  test("Manage Tags' first focus is its content's first control and What's new's is its first control, never the X", async () => {

    await using row = await openRow(chrome());

    await answerChangelog(row);
    await row.load("/#channels");
    await openManageTags(row);

    const { firstInContent, onX } = await readDialog(row, "tag-manager-modal");

    assert.deepEqual({ firstInContent, onX }, { firstInContent: true, onX: false }, "Manage Tags' first focus is its content's first control, never the X");

    await row.page.keyboard.press("Escape");
    await row.page.click(VERSION_LINK);
    await waitForDialog(row, "changelog-modal");

    assert.equal((await readDialog(row, "changelog-modal")).firstControl, true, "What's new's first focus is its first control");
  });

  test("the toast host's box stands at the window's upper right with a dialog open and with none, with no border of the browser's", async () => {

    await using row = await openRow(chrome());

    // The host's place: its parent, its distance from the window's upper right, and its border, each side's width.
    const readHost = async (): Promise<{ borders: string[]; parent: string; right: number; top: number }> => row.page.$eval("#toast-container", (host) => {

      const box = host.getBoundingClientRect();
      const style = getComputedStyle(host);

      return { borders: [ style.borderTopWidth, style.borderRightWidth, style.borderBottomWidth, style.borderLeftWidth ],
        parent: (host.parentElement instanceof HTMLDialogElement) ? host.parentElement.id : String(host.parentElement?.tagName),
        right: Math.round(document.documentElement.clientWidth - box.right), top: Math.round(box.top) };
    });

    await row.load("/#channels");
    await openManageTags(row);

    // A tag added through the dialog shows its toast while the dialog stands open.
    await row.page.type("#tag-manager-input", "hostplace");
    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast")).some((toast) => toast.textContent.includes("hostplace")));

    assert.deepEqual(await readHost(), { borders: [ "0px", "0px", "0px", "0px" ], parent: "tag-manager-modal", right: 20, top: 20 },
      "with the dialog open, the host stands in it at the window's upper right with no border");
    assert.equal(await paintsOnTop(row, "#toast-container"), true, "and draws above the dialog");

    await row.page.keyboard.press("Escape");
    await waitForDialog(row, "tag-manager-modal", false);

    assert.deepEqual(await readHost(), { borders: [ "0px", "0px", "0px", "0px" ], parent: "BODY", right: 20, top: 20 },
      "with none, the host stands on the body at the window's upper right with no border");
  });

  test("a toast that arrives while a menu is open shows above that menu, the menu still open, and takes a trusted press", async () => {

    await using row = await openRow(chrome());

    await row.load("/#channels");
    await row.page.click("[popovertarget=\"quick-actions-menu\"]");

    // The All Predefined box runs its act at once, so its toast arrives while the menu holding the box stays open. The toast is read once its entrance ends.
    await row.page.click("#quick-actions-menu .scope-toggle[data-scope=\"all\"]");
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast")).some((toast) => toast.getAnimations().length === 0));

    assert.deepEqual(await row.page.evaluate(() => ({ menu: document.getElementById("quick-actions-menu")?.matches(":popover-open") ?? false,
      toast: document.querySelector("#toast-container .toast:not(.toast-exit)") !== null })), { menu: true, toast: true }, "the menu is still open as the toast shows");

    // The menu is drawn across the whole window, which moves nothing in the top layer, so the toast draws above it only where the layer stands the toast above it.
    const menuBox = await row.page.$eval("#quick-actions-menu", (menu) => {

      (menu as HTMLElement).style.cssText += "height: auto; inset: 0; margin: 0; max-height: none; max-width: none; position-area: none; width: auto;";

      const box = menu.getBoundingClientRect();

      return [ box.left, box.top, box.right - document.documentElement.clientWidth, box.bottom - document.documentElement.clientHeight ].map(Math.round);
    });

    assert.deepEqual(menuBox, [ 0, 0, 0, 0 ], "precondition: the menu covers the window");
    assert.equal(await paintsOnTop(row, "#toast-container .toast"), true, "the toast draws above the menu");

    await row.page.click("#toast-container .toast .toast-close");

    assert.equal(await row.page.evaluate(() => document.querySelector("#toast-container .toast:not(.toast-exit)") === null), true,
      "a trusted press on its close button dismisses it");
  });

  test("the touch tooltip shows above an open dialog, the row emulating a touch device", async () => {

    await using row = await openRow(chrome());

    await emulateTouch(row);
    await row.load("/#channels");
    await openFirstEditor(row);

    const settings = "#channel-editor .source-settings-toggle";

    // A source row's Settings stands in the editor's Sources tab.
    await row.page.click("#channel-editor .channel-editor-tab[data-editor-tab=\"sources\"]");
    await row.page.waitForFunction((selector) => document.querySelector(selector)?.checkVisibility() ?? false, {}, settings);
    await row.page.hover(settings);

    const tip = await row.page.evaluate((selector) => {

      const tooltip = document.querySelector(".btn-icon-tooltip");

      return { open: tooltip?.matches(":popover-open") ?? false, text: tooltip?.textContent === document.querySelector(selector)?.getAttribute("title"),
        visible: tooltip?.classList.contains("visible") ?? false };
    }, settings);

    assert.deepEqual(tip, { open: true, text: true, visible: true }, "the hover shows the tooltip naming the button");
    assert.equal(await paintsOnTop(row, ".btn-icon-tooltip"), true, "the tooltip draws above the editor");
  });
});

describe("the Undo a toast offers, in Chrome", () => {

  test("with Manage Tags open, a deleted tag's Undo takes a trusted press and the tag returns", async () => {

    await using row = await openRow(chrome());

    const listed = async (): Promise<boolean> => row.page.evaluate(() => document.querySelector("#tag-manager-modal-content [data-tag=\"undotag\"]") !== null);

    await row.load("/#channels");
    await openManageTags(row);
    await row.page.type("#tag-manager-input", "undotag");
    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => document.querySelector("#tag-manager-modal-content [data-tag=\"undotag\"]") !== null);
    await row.page.click("#tag-manager-modal-content [data-click-action=\"" + ACTIONS.deleteTag + "\"][data-tag-name=\"undotag\"]");
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast-action"), (button) => button.closest(".toast"))
      .some((toast) => toast?.textContent.includes("undotag") && (toast.getAnimations().length === 0)));

    assert.equal(await listed(), false, "precondition: the delete takes the tag out of Manage Tags");

    await row.page.click("#toast-container .toast-action");
    await row.page.waitForFunction(() => document.querySelector("#tag-manager-modal-content [data-tag=\"undotag\"]") !== null);

    assert.deepEqual({ listed: await listed(), open: (await readDialog(row, "tag-manager-modal")).open }, { listed: true, open: true },
      "the press reaches the Undo above the dialog, and the tag returns with Manage Tags still open");
  });

  test("a user channel deleted by a press and brought back by its Undo", async () => {

    await using row = await openRow(chrome());

    const shown = async (): Promise<boolean> => row.page.evaluate(() => document.getElementById("display-row-undo-channel") !== null);

    await postJson(row, "/config/channels", { channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: "undo-channel", logoUrl: "",
      name: "Undo Channel", profile: "", stationId: "", tags: "", url: "https://example.test/undo-channel" });
    await row.load("/#channels");
    await row.page.click("#display-row-undo-channel [data-click-action=\"" + ACTIONS.deleteChannel + "\"]");
    await row.page.waitForFunction(() => (document.getElementById("display-row-undo-channel") === null) &&
      Array.from(document.querySelectorAll("#toast-container .toast-action")).some((button) => button.closest(".toast")?.getAnimations().length === 0));

    assert.equal(await shown(), false, "precondition: the delete takes the row away at once");

    await row.page.click("#toast-container .toast-action");
    await row.page.waitForFunction(() => document.getElementById("display-row-undo-channel") !== null);

    assert.equal(await shown(), true, "the Undo brings the channel's row back");
  });
});
