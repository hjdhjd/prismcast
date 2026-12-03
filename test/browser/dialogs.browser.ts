/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dialogs.browser.ts: The page's modal dialogs in the installed Google Chrome. The rows hold what the DOM tier's stand-in leaves to the browser: what Chrome
 * renders of a closed and an open dialog and of a closed popover, the Escape a dialog takes or keeps, the first focus the page places over the browser's own,
 * the page behind a dialog held still and out of reach, a first visit's wizard waiting in its tab, the toast host's box, a toast drawn above a menu opened before
 * it, the glyph each kind of toast draws on the one surface and the spinner a toast for work under way draws, a dismissed toast leaving under a reduced-motion
 * preference, the touch tooltip above a dialog, a ranked row laid out for the narrow Services prompt on a wide window, and the Undo a toast offers taking a
 * trusted press, above a dialog and on the page.
 * Each row presses through Chrome's own keyboard and pointer and reads the page as it stands.
 */
import type * as ProfileTestModule from "../../src/webui/profiles/test.ts";
import type * as ToastModule from "../../src/webui/kit/toast.ts";
import { PHONE, emulateTouch, openChannelEditor, openRow, pageModule, reachableControls, resolveInPage, settleFrames, useChrome } from "./browser.helpers.ts";
import { describe, test } from "node:test";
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

// The System card's version link, which opens What's new.
const VERSION_LINK = ".version-container a.version";

// The Overview's tab, whose System card holds the version link.
const OVERVIEW_TAB = ".tab-btn[data-category=\"overview\"]";

// How long the toast that expires stands, and how long a row waits for a toast to leave the page, well past that time and past an exit shortened to an instant.
const TOAST_EXPIRES_MS = 1000;
const TOAST_LEAVE_MS = 3000;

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

    assert.deepEqual(popovers.map(({ name }) => name).toSorted(), [ "btn-icon-tooltip", "channel-more-menu", "channel-source-panel", "column-picker-menu",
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
    await openChannelEditor(row);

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

    await row.page.click(OVERVIEW_TAB);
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

  test("in Set Your Service Order, a narrow dialog on a wide window, a ranked row's count stands under its name, as the same row's does on the Services tab at a " +
    "phone's width", async () => {

    /* The prompt opens over the Services tab, so one page holds the row on each surface. On the wide window the tab's list is wide, its row's count standing
     * beside the name, and the prompt's list is narrow; at a phone's width the tab's list is narrow too. A count stands under its name where its top is at or
     * below the foot of the name's words and its start is where they start, whether a logo leads the name or the room a logo would take.
     */
    await using row = await openRow(chrome());

    const place = async (list: string): Promise<{ beside: boolean; under: boolean }> => {

      await settleFrames(row);

      const { count, name } = await row.page.$eval(list + " .service-row[data-tag=\"hulu\"]", (each) => {

        const walker = document.createTreeWalker(each.querySelector(".service-name") ?? each, NodeFilter.SHOW_TEXT);
        const range = document.createRange();

        for(let text = walker.nextNode(); text; text = walker.nextNode()) {

          if(text.textContent?.trim() === each.getAttribute("data-name")) {

            range.selectNodeContents(text);

            break;
          }
        }

        return { count: each.querySelector(".service-count")?.getBoundingClientRect().toJSON() as DOMRect, name: range.getBoundingClientRect().toJSON() as DOMRect };
      });

      assert.ok(name.width > 0, "precondition: " + list + " holds the row's name");

      return { beside: (count.left >= name.right) && (count.top < name.bottom), under: (count.top >= (name.bottom - 0.5)) && (Math.abs(count.left - name.left) <= 1) };
    };

    CONFIG.channels.servicesUpgrade = "prompt";

    try {

      await postJson(row, "/config/service-order", { services: [ "hulu", "direct", "yttv" ] });
      await row.load("/#channels/services");
      await waitForDialog(row, "services-prompt");

      assert.deepEqual(await place("#channels-subtab-services"), { beside: true, under: false }, "precondition: on the wide window the tab's count stands beside");
      assert.deepEqual(await place("#services-prompt"), { beside: false, under: true }, "the prompt's count stands under its name on the wide window");

      await row.page.setViewport(PHONE);

      assert.deepEqual(await place("#channels-subtab-services"), { beside: false, under: true }, "as the tab's does at a phone's width");
    } finally {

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
    await row.page.click(OVERVIEW_TAB);
    await row.page.click(VERSION_LINK);
    await waitForDialog(row, "changelog-modal");

    assert.equal((await readDialog(row, "changelog-modal")).firstControl, true, "What's new's first focus is its first control");
  });

  test("after a failed selector check, Profile Test's sentence saying so computes the error text's color, as it does when the check's request fails", async () => {

    /* The test's start and its check are answered here as the server's routes answer them, since the server's own open a Chrome window for the profile: the start
     * succeeds, the first check answers that it failed, and the second is refused before any answer, each drawing its sentence in place of the counts.
     */
    await using row = await openRow(chrome());

    let checks = 0;

    await row.page.setRequestInterception(true);
    row.page.on("request", (request) => {

      if(request.url() === row.urlFor("/config/profiles/test")) {

        void request.respond({ body: JSON.stringify({ success: true }), contentType: "application/json", status: 200 });

        return;
      }

      if(request.url() === row.urlFor("/config/profiles/test/check")) {

        void (((++checks) === 1) ? request.respond({ body: JSON.stringify({ error: "No page.", success: false }), contentType: "application/json", status: 200 }) :
          request.abort());

        return;
      }

      void request.continue();
    });

    await row.load("/#channels/custom-profiles");

    await using profileTest = await pageModule<typeof ProfileTestModule>(row, "webui/profiles/test.js");

    const errorText = await resolveInPage(row, "color", "var(--status-error-text)");
    const check = async (): Promise<{ color: string | null; open: boolean; sentence: string | null }> => row.page.evaluate(async (module) => {

      await module.checkSelectors();

      const sentence = document.querySelector("#test-selector-results p.selector-check-error");

      return { color: sentence ? getComputedStyle(sentence).color : null, open: (document.getElementById("test-modal") as HTMLDialogElement | null)?.open ?? false,
        sentence: sentence?.textContent ?? null };
    }, profileTest);

    await row.page.evaluate(async (module) => module.runProfileTest("dialogs.example.test", { matchSelector: ".tile" }), profileTest);

    assert.deepEqual(await check(), { color: errorText, open: true, sentence: "Check failed: No page." },
      "a check the server answers as failed says so and why in the error text's color");
    assert.deepEqual(await check(), { color: errorText, open: true, sentence: "Check request failed: Failed to fetch" },
      "and so does a check whose request fails, with Chrome's own reason");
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

    // A tag's delete through the dialog shows its toast while the dialog stands open. The tag is added there first, a create showing no toast of its own.
    const deleteButton = "#tag-manager-modal [data-click-action=\"" + ACTIONS.deleteTag + "\"][data-tag-name=\"hostplace\"]";

    await row.page.type("#tag-manager-input", "hostplace");
    await row.page.keyboard.press("Enter");
    await row.page.waitForSelector(deleteButton);
    await row.page.click(deleteButton);
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast")).some((toast) => toast.textContent.includes("hostplace")));

    assert.deepEqual(await readHost(), { borders: [ "0px", "0px", "0px", "0px" ], parent: "tag-manager-modal", right: 20, top: 72 },
      "with the dialog open, the host stands in it at the window's upper right with no border");
    assert.equal(await paintsOnTop(row, "#toast-container"), true, "and draws above the dialog");

    await row.page.keyboard.press("Escape");
    await waitForDialog(row, "tag-manager-modal", false);

    assert.deepEqual(await readHost(), { borders: [ "0px", "0px", "0px", "0px" ], parent: "BODY", right: 20, top: 72 },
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

  test("a toast of each kind draws its kind's glyph on the one surface every kind shares, no status box's rule reaching it, and a toast standing for work " +
    "under way draws the spinner in the glyph's place", async () => {

    await using row = await openRow(chrome());

    await row.load("/");

    await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");

    // Each kind's glyph as a person sees it: the tint of its disc and the color of its mark, each a token of the theme.
    const glyphs = { error: [ "--glyph-danger", "--interactive-danger" ], info: [ "--surface-quiet", "--text-secondary" ],
      success: [ "--glyph-success", "--stream-healthy" ], warning: [ "--status-warning-bg", "--status-warning-text" ] } as const;
    const kinds = Object.keys(glyphs) as (keyof typeof glyphs)[];

    // A toast of each kind, then one standing for work under way of the default kind, each staying until the row ends, read once every entrance has ended.
    await row.page.evaluate((module, types) => {

      for(const type of types) {

        module.showToast("A toast of the " + type + " kind.", { duration: 0, type });
      }

      module.showToast("A toast for work under way.", { busy: true, duration: 0 });
    }, toasts, kinds);
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast")).every((toast) => toast.getAnimations().length === 0));

    // Each toast's message node, its surface, and its glyph's disc and mark as Chrome draws them.
    const read = await row.page.evaluate(() => Array.from(document.querySelectorAll("#toast-container .toast"), (toast) => {

      const surface = getComputedStyle(toast);
      const disc = getComputedStyle(toast, "::before");
      const mark = getComputedStyle(toast, "::after");

      return {

        disc: { animation: disc.animationName, background: disc.backgroundColor, ring: disc.borderTopColor },
        mark: { color: mark.color, content: mark.content, shape: [ mark.width, mark.height, mark.backgroundImage, mark.borderBottomWidth, mark.rotate ].join(" ") },
        message: (toast.firstChild?.nodeType === Node.TEXT_NODE) ? toast.firstChild.nodeValue : null,
        surface: { background: surface.backgroundColor, border: surface.borderTopWidth, color: surface.color, shadow: surface.boxShadow }
      };
    }));
    const [first] = read;
    const resolve = async (property: string, token: string): Promise<string> => resolveInPage(row, property, "var(" + token + ")");

    assert.deepEqual(read.map(({ message }) => message), [ ...kinds.map((kind) => "A toast of the " + kind + " kind."), "A toast for work under way." ],
      "precondition: every toast shows, its message its first node");
    assert.deepEqual({ ...first?.surface, shadow: first?.surface.shadow !== "none" }, { background: await resolve("background-color", "--surface-overlay"),
      border: "0px", color: await resolve("color", "--text-primary"), shadow: true }, "a toast draws on the floating surface in the primary text, lifted by its " +
      "shadow with no border");
    assert.deepEqual(read.map(({ surface }) => surface), read.map(() => first?.surface), "and every kind draws on that one surface, no status box's rule reaching it");

    assert.deepEqual(read.slice(0, kinds.length).map(({ disc, mark }) => [ disc.background, mark.color, mark.content ]), await Promise.all(kinds.map(
      async (kind) => [ await resolve("background-color", glyphs[kind][0]), await resolve("color", glyphs[kind][1]), "\"\"" ])),
    "each kind's toast draws its kind's disc and mark");
    assert.equal(new Set(read.slice(0, kinds.length).map(({ disc, mark }) => disc.background + " " + mark.color + " " + mark.shape)).size, kinds.length,
      "and each kind draws a glyph of its own");
    assert.deepEqual([ read[kinds.length]?.disc, read[kinds.length]?.mark.content ], [ { animation: "spin", background: "rgba(0, 0, 0, 0)",
      ring: await resolve("border-top-color", "--interactive-primary") }, "none" ], "the toast for work under way draws the spinner in the glyph's place, and no mark");
  });

  test("under a reduced-motion preference a toast closed by its X and one that expires each leave the page", async () => {

    await using row = await openRow(chrome());

    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "reduce" }]);
    await row.load("/");

    await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");

    // A toast that stays until it is closed, and one that expires a moment after it shows, its close pressed once every entrance has ended.
    await row.page.evaluate((module, expires) => {

      module.showToast("Closed by its X.", { duration: 0 });
      module.showToast("Expires.", { duration: expires });
    }, toasts, TOAST_EXPIRES_MS);
    await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast")).every((toast) => toast.getAnimations().length === 0));

    assert.deepEqual(await row.page.evaluate(() => ({ reduced: matchMedia("(prefers-reduced-motion: reduce)").matches,
      shown: Array.from(document.querySelectorAll("#toast-container .toast"), (toast) => toast.firstChild?.nodeValue) })),
    { reduced: true, shown: [ "Closed by its X.", "Expires." ] }, "precondition: the page reads the preference, and the toasts show");

    await row.page.click("#toast-container .toast .toast-close");

    // Whether a toast leaves the page within the wait, which its exit, shortened to an instant, and the other's timer each take well inside.
    const left = async (message: string): Promise<boolean> => row.page.waitForFunction((text) => !Array.from(document.querySelectorAll("#toast-container .toast"),
      (toast) => toast.firstChild?.nodeValue).includes(text), { timeout: TOAST_LEAVE_MS }, message).then(() => true, () => false);

    assert.deepEqual({ closed: await left("Closed by its X."), expired: await left("Expires.") }, { closed: true, expired: true },
      "each toast leaves the page, the one its X closed and the one whose time ran out");
  });

  test("the touch tooltip shows above an open dialog, the row emulating a touch device", async () => {

    await using row = await openRow(chrome());

    await emulateTouch(row);
    await row.load("/#channels");
    await openChannelEditor(row);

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
    await row.page.click("#display-row-undo-channel [data-click-action=\"" + ACTIONS.toggleMoreMenu + "\"]");
    await row.page.click("#channel-more-menu [data-click-action=\"" + ACTIONS.deleteChannel + "\"]");
    await row.page.waitForFunction(() => (document.getElementById("display-row-undo-channel") === null) &&
      Array.from(document.querySelectorAll("#toast-container .toast-action")).some((button) => button.closest(".toast")?.getAnimations().length === 0));

    assert.equal(await shown(), false, "precondition: the delete takes the row away at once");

    await row.page.click("#toast-container .toast-action");
    await row.page.waitForFunction(() => document.getElementById("display-row-undo-channel") !== null);

    assert.equal(await shown(), true, "the Undo brings the channel's row back");
  });
});
