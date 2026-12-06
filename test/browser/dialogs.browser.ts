/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dialogs.browser.ts: The page's modal dialogs in the installed Google Chrome. The rows hold what the DOM tier's stand-in leaves to the browser: what Chrome
 * renders of a closed and an open dialog and of a closed popover, the Escape a dialog takes or keeps, the first focus the page places over the browser's own,
 * the page behind a dialog held still and out of reach, a dialog's entrance fade and the stillness of a dialog the stack shows again only to keep its order, a
 * first visit's wizard waiting in its tab, the toast host's box, a toast drawn above a menu opened before it, the glyph each kind of toast draws on the one
 * surface and the spinner a toast for work under way draws, a toast showing and leaving with no motion under a reduced-motion preference, the one its X closes
 * gone within its dismissal, a toast's slide in and out and its leave once that ends, one the host carries into a dialog entering once, the touch tooltip above a
 * dialog, the touch tooltip on a tablet standing under its button inside the window, taking no pointer, adding nothing to the page's scrollable size and leaving
 * at the next touch elsewhere, a ranked row laid out for the narrow Services prompt on a wide window, and the Undo a toast offers taking a trusted press, above a
 * dialog and on the page.
 * Each row presses through Chrome's own keyboard and pointer and reads the page as it stands.
 */

import type * as ModalModule from "../../src/webui/kit/dialogs/modal.ts";
import type * as ProfileTestModule from "../../src/webui/profiles/test.ts";
import type * as ToastModule from "../../src/webui/kit/toast.ts";
import { PHONE, emulateTouch, openChannelEditor, openRow, pageModule, reachableControls, readAccessible, resolveInPage, settleFrames, useChrome } from
  "./browser.helpers.ts";
import { describe, test } from "node:test";
import { ACTIONS } from "../../src/routes/kit/clientActions.shared.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { CONFIG } from "../../src/config/settings/configuration.ts";
import { DIALOG_FADE_MS } from "../../src/routes/styles/components/dialogs.ts";
import type { JSHandle } from "puppeteer-core";
import { MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { MENU_GAP } from "../../src/routes/styles/components/menus.ts";
import type { Nullable } from "../../src/types/common.shared.ts";
import { QUESTION_IDS } from "../../src/routes/root/question.shared.ts";
import { ROW_SLIDE_EASING } from "../../src/routes/styles/components/rankedRows.shared.ts";
import { TOAST_EXIT_CLASS } from "../../src/routes/kit/components.shared.ts";
import { TOAST_SLIDE_MS } from "../../src/routes/styles/components/toasts.ts";
import assert from "node:assert/strict";
import { postJson } from "../helpers/integration.helpers.ts";
import { setServiceOrder } from "../../src/config/services/services.ts";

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

// How long the toast that expires stands, and how long a row waits for a toast to leave the page, well past that time and past a toast's slide out.
const TOAST_EXPIRES_MS = 1000;
const TOAST_LEAVE_MS = 3000;

// The touch tooltip, the one popover the page appends where its primary input cannot hover.
const TOOLTIP = ".btn-icon-tooltip";

// A tablet's window held upright.
const TABLET = { height: 1180, width: 820 };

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
 * Reads whether Chrome draws an element on top at its center, whatever takes a press there: the topmost node there, pointer events aside, is the element or
 * inside it. The read sets pointer events aside because the page's hit test passes over an element that takes no press, and over every element a modal dialog
 * leaves inert, as it does a popover standing outside it, which still draws above it from the top layer. It reads no dialog's own place: the stack places the
 * toast host, a popover whose backdrop covers the window and draws nothing, in the served dialog and above it in the top layer, so the topmost node at a served
 * dialog's center is that backdrop, and a row reads where a dialog stands through the page's own hit test, where a press lands.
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

/**
 * One CSS transition Chrome ran, as the recorder keeps it: the pseudo-element it ran on, null for the element itself, the property it moved, its length in
 * milliseconds and its curve as the target's computed transition-timing-function reads it.
 */
interface RecordedTransition {

  readonly curve: string;
  readonly length: number;
  readonly property: string;
  readonly pseudo: Nullable<string>;
}

/**
 * The recorder's state on the page: the transitions it kept, each with its target element, and the number of the recording that runs, which a newer recording
 * moves so the one before it stops.
 */
interface TransitionRecorder {

  harnessRecording?: number;
  harnessTransitions: (RecordedTransition & { readonly target: Nullable<Element> })[];
}

// The entrance a dialog the stack shows makes: an opacity fade of the sheet's length on the row slide's curve, the dialog's own and its backdrop's.
const ENTRANCE_FADE: readonly RecordedTransition[] = [ { curve: ROW_SLIDE_EASING, length: DIALOG_FADE_MS, property: "opacity", pseudo: null },
  { curve: ROW_SLIDE_EASING, length: DIALOG_FADE_MS, property: "opacity", pseudo: "::backdrop" } ];

/**
 * Starts recording the CSS transitions Chrome runs on the row's page, from before the act a row reads, replacing any recording before it. At each animation
 * frame the recorder reads the document's animations and keeps each transition it meets once, with its target element itself, so a row compares the element it
 * means with each entry's, as a toast carries no id. The curve is read off the target's computed style while the transition runs, at the place its property
 * holds in the target's list of transitions. The record keeps no geometry, so it holds neither the edge a toast slides from nor how far it slides.
 * @param row - The row, its page loaded.
 */
async function recordTransitions(row: BrowserRow): Promise<void> {

  await row.page.evaluate(() => {

    const recorder = window as unknown as TransitionRecorder;
    const recording = (recorder.harnessRecording ?? 0) + 1;
    const kept = new Set<Animation>();

    recorder.harnessRecording = recording;
    recorder.harnessTransitions = [];

    const sample = (): void => {

      if(recorder.harnessRecording !== recording) {

        return;
      }

      for(const animation of document.getAnimations()) {

        if(!(animation instanceof CSSTransition) || !(animation.effect instanceof KeyframeEffect) || kept.has(animation)) {

          continue;
        }

        kept.add(animation);

        const { pseudoElement, target } = animation.effect;
        const style = target ? getComputedStyle(target, pseudoElement) : null;
        const properties = style?.transitionProperty.split(", ") ?? [];
        const curves = style?.transitionTimingFunction.match(/[a-z-]+(?:\([^)]*\))?/g) ?? [];
        const place = properties.includes(animation.transitionProperty) ? properties.indexOf(animation.transitionProperty) : properties.indexOf("all");

        recorder.harnessTransitions.push({ curve: (place === -1) ? "" : (curves[place % curves.length] ?? ""), length: Number(animation.effect.getTiming().duration),
          property: animation.transitionProperty, pseudo: pseudoElement, target });
      }

      requestAnimationFrame(sample);
    };

    sample();
  });
}

/**
 * Reads the transitions the recording kept for one element, its pseudo-elements' among them, ordered by the pseudo-element and the property.
 * @param row - The row.
 * @param target - The element, by its selector or its handle.
 * @returns The transitions.
 */
async function transitionsOf(row: BrowserRow, target: JSHandle<Nullable<HTMLElement>> | string): Promise<RecordedTransition[]> {

  return row.page.evaluate((element) => {

    const meant = (typeof element === "string") ? document.querySelector(element) : element;

    return (window as unknown as TransitionRecorder).harnessTransitions.filter((entry) => entry.target === meant)
      .map(({ curve, length, property, pseudo }) => ({ curve, length, property, pseudo }))
      .toSorted((left, right) => ((left.pseudo ?? "") + " " + left.property).localeCompare((right.pseudo ?? "") + " " + right.property));
  }, target);
}

/**
 * Waits until no transition runs on an element or its pseudo-elements, so a row reads the record once the motion has ended.
 * @param row - The row.
 * @param target - The element, by its selector or its handle.
 */
async function waitForStill(row: BrowserRow, target: JSHandle<Nullable<HTMLElement>> | string): Promise<void> {

  await row.page.waitForFunction((element) => {

    const meant = (typeof element === "string") ? document.querySelector(element) : element;

    return !document.getAnimations().some((animation) => (animation instanceof CSSTransition) && (animation.effect instanceof KeyframeEffect) &&
      (animation.effect.target === meant));
  }, {}, target);
}

/**
 * Reads whether a toast stands on the page and runs a motion of its own, read at once after an act.
 * @param row - The row.
 * @param toast - The toast.
 * @returns The reading.
 */
async function readToast(row: BrowserRow, toast: JSHandle<Nullable<HTMLElement>>): Promise<{ connected: boolean; moving: boolean }> {

  return row.page.evaluate((each) => ({ connected: each?.isConnected ?? false, moving: (each?.getAnimations().length ?? 0) > 0 }), toast);
}

/**
 * Waits for a toast to leave the page, for as long as TOAST_LEAVE_MS.
 * @param row - The row.
 * @param toast - The toast.
 * @returns Whether it left within the wait.
 */
async function toastLeaves(row: BrowserRow, toast: JSHandle<Nullable<HTMLElement>>): Promise<boolean> {

  return row.page.waitForFunction((each) => !(each?.isConnected ?? false), { timeout: TOAST_LEAVE_MS }, toast).then(() => true, () => false);
}

/**
 * Presses a toast's close through Chrome's own pointer.
 * @param toast - The toast.
 */
async function pressToastClose(toast: JSHandle<Nullable<HTMLElement>>): Promise<void> {

  await using close = await toast.evaluateHandle((each) => {

    const button = each?.querySelector<HTMLElement>(".toast-close");

    if(!button) {

      throw new Error("The toast holds no close button.");
    }

    return button;
  });

  await close.click();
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

  test("a dialog the stack shows fades in on its opacity alone for the sheet's length, its backdrop with it, and fades the same under a reduced-motion preference",
    async () => {

      await using row = await openRow(chrome());

      // Opens Manage Tags by its presses under a motion preference and reads what moved on the dialog and its backdrop once the motion has ended, then closes it.
      const openUnder = async (preference: string): Promise<RecordedTransition[]> => {

        await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: preference }]);
        await recordTransitions(row);
        await openManageTags(row);
        await waitForStill(row, "#tag-manager-modal");

        const moved = await transitionsOf(row, "#tag-manager-modal");

        await row.page.keyboard.press("Escape");
        await waitForDialog(row, "tag-manager-modal", false);

        return moved;
      };

      await row.load("/#channels");

      const unset = await openUnder("no-preference");
      const reduced = await openUnder("reduce");

      assert.deepEqual({ reduced, unset }, { reduced: ENTRANCE_FADE, unset: ENTRANCE_FADE }, "the dialog and its backdrop each fade in on their opacity alone, " +
        "for the sheet's length on the row slide's curve, with no preference and under a reduced-motion one");
    });

  test("a dialog shown again beneath one that stayed open fades in, and the dialog above it, closed and shown again to keep their order, does not", async () => {

    await using row = await openRow(chrome());

    // The dialogs the page shows modal, in the page's order, whether the Channels subtab shows, and the dialog holding the element the page's own hit test answers
    // at the login box's center, where a press there lands.
    const read = async (): Promise<{ channels: boolean; open: string[]; top: Nullable<string> }> => row.page.evaluate(() => {

      const box = document.getElementById("login-modal")?.getBoundingClientRect();

      return { channels: document.getElementById("channels-subtab-channels")?.checkVisibility() ?? false,
        open: Array.from(document.querySelectorAll("dialog:modal"), (dialog) => dialog.id),
        top: box ? (document.elementFromPoint(box.left + (box.width / 2), box.top + (box.height / 2))?.closest("dialog")?.id ?? null) : null };
    });

    await row.load("/#channels/services");
    await row.page.click(".channels-subtab-btn[data-channels-subtab=\"channels\"]");
    await row.page.click("#manage-channels-btn");
    await row.page.click("[data-click-action=\"" + ACTIONS.openBrowseModal + "\"]");
    await waitForDialog(row, "browse-modal");

    await using modal = await pageModule<typeof ModalModule>(row, "webui/kit/dialogs/modal.js");

    // The Service Login box opens above Browse through the page's own stack, standing for the press on Browse's login card.
    await row.page.evaluate((module) => {

      module.modalDialog.open(document.getElementById("login-modal") as HTMLDialogElement);
    }, modal);
    await waitForDialog(row, "login-modal");
    await waitForStill(row, "#login-modal");

    assert.deepEqual(await read(), { channels: true, open: [ "browse-modal", "login-modal" ], top: "login-modal" }, "precondition: the login box stands over Browse");

    await row.page.goBack();
    await waitForDialog(row, "browse-modal", false);

    assert.deepEqual(await read(), { channels: false, open: ["login-modal"], top: "login-modal" }, "precondition: Back shows the Services subtab, Browse closing " +
      "with its subtab and the page-level box staying open");

    await recordTransitions(row);
    await row.page.goForward();
    await waitForDialog(row, "browse-modal");
    await waitForStill(row, "#browse-modal");
    await waitForStill(row, "#login-modal");

    assert.deepEqual({ ...await read(), box: await transitionsOf(row, "#login-modal"), browse: await transitionsOf(row, "#browse-modal") },
      { box: [], browse: ENTRANCE_FADE, channels: true, open: [ "browse-modal", "login-modal" ], top: "login-modal" },
      "Forward shows Browse again beneath the box with its fade and its backdrop's, and the box, closed and shown again to keep the order, stays still and " +
      "modal on top");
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

    assert.deepEqual(await row.page.evaluate((exit) => ({ menu: document.getElementById("quick-actions-menu")?.matches(":popover-open") ?? false,
      toast: document.querySelector("#toast-container .toast:not(." + exit + ")") !== null }), TOAST_EXIT_CLASS), { menu: true, toast: true },
    "the menu is still open as the toast shows");

    // The menu is drawn across the whole window, which moves nothing in the top layer, so the toast draws above it only where the layer stands the toast above it.
    const menuBox = await row.page.$eval("#quick-actions-menu", (menu) => {

      (menu as HTMLElement).style.cssText += "height: auto; inset: 0; margin: 0; max-height: none; max-width: none; position-area: none; width: auto;";

      const box = menu.getBoundingClientRect();

      return [ box.left, box.top, box.right - document.documentElement.clientWidth, box.bottom - document.documentElement.clientHeight ].map(Math.round);
    });

    assert.deepEqual(menuBox, [ 0, 0, 0, 0 ], "precondition: the menu covers the window");
    assert.equal(await paintsOnTop(row, "#toast-container .toast"), true, "the toast draws above the menu");

    await row.page.click("#toast-container .toast .toast-close");

    assert.equal(await row.page.evaluate((exit) => document.querySelector("#toast-container .toast:not(." + exit + ")") === null, TOAST_EXIT_CLASS), true,
      "a trusted press on its close button dismisses it");
  });

  test("a toast of each kind draws its kind's glyph on the one surface every kind shares, no status box's rule reaching it, and a toast standing for work " +
    "under way draws the spinner in the glyph's place", async () => {

    await using row = await openRow(chrome());

    // Chrome takes the machine's own preferences, so the page is told it holds neither preference that draws a toast opaque, and the toast draws its glass.
    await row.page.emulateMediaFeatures([ { name: "prefers-contrast", value: "no-preference" }, { name: "prefers-reduced-transparency", value: "no-preference" } ]);
    await row.load("/");

    await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");

    // Each kind's glyph as a person sees it: the tint of its disc and the color of its mark, each a token of the theme.
    const glyphs = { error: [ "--glyph-danger", "--status-error-text" ], info: [ "--surface-quiet", "--text-secondary" ],
      success: [ "--glyph-success", "--status-success-text" ], warning: [ "--status-warning-bg", "--status-warning-text" ] } as const;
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
    assert.deepEqual({ ...first?.surface, shadow: first?.surface.shadow !== "none" }, { background: await resolve("background-color", "--glass-fill-dense"),
      border: "0px", color: await resolve("color", "--text-primary"), shadow: true }, "a toast draws on the dense glass fill in the primary text, lifted by its " +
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

  test("under a reduced-motion preference a toast closed by its X and one that expires each show and leave with no motion, the closed one gone within its " +
    "dismissal", async () => {

    await using row = await openRow(chrome());

    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "reduce" }]);
    await row.load("/");

    await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");

    // Under the preference a toast draws no motion as it shows or as it leaves, so the record, running from before the toasts show, holds no transition for any
    // toast. One toast stays until it is closed and the other expires a moment after it shows, each read once nothing moves on it.
    await recordTransitions(row);

    await using closed = await row.page.evaluateHandle((module) => module.showToast("Closed by its X.", { duration: 0 }), toasts);
    await using expiring = await row.page.evaluateHandle((module, expires) => module.showToast("Expires.", { duration: expires }), toasts, TOAST_EXPIRES_MS);

    await waitForStill(row, closed);
    await waitForStill(row, expiring);

    assert.deepEqual(await row.page.evaluate(() => ({ reduced: matchMedia("(prefers-reduced-motion: reduce)").matches,
      shown: Array.from(document.querySelectorAll("#toast-container .toast"), (toast) => toast.firstChild?.nodeValue) })),
    { reduced: true, shown: [ "Closed by its X.", "Expires." ] }, "precondition: the page reads the preference, and the toasts show");
    assert.deepEqual({ closed: await transitionsOf(row, closed), expiring: await transitionsOf(row, expiring) }, { closed: [], expiring: [] },
      "each toast shows with no motion");

    // A toast drawing no motion leaves the page within its dismissal, so the one its X closes is gone at once after the press, and the other goes as its time runs
    // out, well inside the wait.
    await pressToastClose(closed);

    const pressed = await readToast(row, closed);
    const expired = await toastLeaves(row, expiring);

    assert.deepEqual({ expired, moved: { closed: await transitionsOf(row, closed), expiring: await transitionsOf(row, expiring) }, pressed },
      { expired: true, moved: { closed: [], expiring: [] }, pressed: { connected: false, moving: false } },
      "the toast its X closed is gone at once after the press and the one whose time ran out leaves within the wait, each with no motion");
  });

  test("a toast slides in and out on transitions of the sheet's length and leaves the page once they end, a toast for work under way among them, and a toast " +
    "standing as the host moves into a dialog enters once", async () => {

    await using row = await openRow(chrome());

    // A toast's slide as the record holds it, its opacity and its transform, each of the sheet's length on the curve named.
    const slide = (curve: string): RecordedTransition[] => [ "opacity", "transform" ].map((property) => ({ curve, length: TOAST_SLIDE_MS, property, pseudo: null }));

    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "no-preference" }]);
    await row.load("/#channels");

    await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");

    await recordTransitions(row);

    await using plain = await row.page.evaluateHandle((module) => module.showToast("A toast.", { duration: 0 }), toasts);
    await using busy = await row.page.evaluateHandle((module) => module.showToast("Checking...", { busy: true, duration: 0 }), toasts);

    await waitForStill(row, plain);
    await waitForStill(row, busy);

    assert.deepEqual({ busy: await transitionsOf(row, busy), plain: await transitionsOf(row, plain) }, { busy: slide("ease-out"), plain: slide("ease-out") },
      "each toast slides in on its opacity and its transform for the sheet's length, easing out, the busy one among them");

    // The plain toast leaves by a trusted press on its close and the busy one by its caller's dismissal, each read at once and once its slide has ended.
    await recordTransitions(row);
    await pressToastClose(plain);

    const pressed = await readToast(row, plain);

    await row.page.evaluate((module, toast) => {

      if(toast) {

        module.dismissToast(toast);
      }
    }, toasts, busy);

    const dismissed = await readToast(row, busy);
    const left = { busy: await toastLeaves(row, busy), plain: await toastLeaves(row, plain) };

    assert.deepEqual({ dismissed, exits: { busy: await transitionsOf(row, busy), plain: await transitionsOf(row, plain) }, left, pressed }, {

      dismissed: { connected: true, moving: true },
      exits: { busy: slide("ease-in"), plain: slide("ease-in") },
      left: { busy: true, plain: true },
      pressed: { connected: true, moving: true }
    }, "each toast slides out easing in for the sheet's length, on the page while it slides and gone once that ends, the busy one among them");

    // A toast standing as Manage Tags opens is carried into it with the host, then closed by a trusted press on its close inside the dialog.
    await using standing = await row.page.evaluateHandle((module) => module.showToast("Standing.", { duration: 0 }), toasts);

    await waitForStill(row, standing);
    await recordTransitions(row);
    await openManageTags(row);
    await waitForStill(row, "#tag-manager-modal");
    await waitForStill(row, standing);

    assert.deepEqual({ held: await row.page.evaluate((toast) => toast?.closest("dialog")?.id ?? null, standing), moved: await transitionsOf(row, standing) },
      { held: "tag-manager-modal", moved: [] }, "the toast the host carries into Manage Tags enters no second time");

    await recordTransitions(row);
    await pressToastClose(standing);

    const carriedPressed = await readToast(row, standing);

    assert.deepEqual({ left: await toastLeaves(row, standing), moved: await transitionsOf(row, standing), pressed: carriedPressed }, { left: true,
      moved: slide("ease-in"), pressed: { connected: true, moving: true } }, "the carried toast still slides out easing in for the sheet's length, on the page while " +
      "it slides and gone once that ends");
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

    const tip = await row.page.evaluate((selector, tooltipSelector) => {

      const tooltip = document.querySelector(tooltipSelector);

      return { open: tooltip?.matches(":popover-open") ?? false, text: tooltip?.textContent === document.querySelector(selector)?.getAttribute("title") };
    }, settings, TOOLTIP);

    assert.deepEqual(tip, { open: true, text: true }, "the hover shows the tooltip naming the button");
    assert.equal(await paintsOnTop(row, TOOLTIP), true, "the tooltip draws above the editor");
  });

  test("on a tablet's touch screen an icon button's tooltip stands under its button inside the window, takes no pointer, adds nothing to the page's " +
    "scrollable size and leaves at the next touch elsewhere, and the Overview reached with it shown scrolls no further than a fresh one", async () => {

    /* Each touch is a tap, after which Chrome sends the compatibility mouse events a hover starts at. The row reads a fresh Overview's scroll size, then on the
     * Channels tab taps an icon button near the window's right edge, whose tooltip has too little room there to center on it, and an icon button of the
     * table's last row, scrolled to the window's middle far down the page. A tap on a place no icon button holds ends the hover. Shown again, the tooltip stays
     * open as the page reaches the Overview by a key, which ends no hover, so the Overview's scroll size is read while it shows. A tap presses its button too,
     * which opens what the button opens, so last, back on the Channels tab, a button's accessible reading is held against the tooltip alone through a hover
     * with no press, the mouse's move over an Edit button. Chrome moves the compatibility mouse back to where the mouse last stood once a tap ends, so the
     * mouse's move comes after every tap.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(TABLET);
    await emulateTouch(row);
    await row.load("/");

    const scrollSize = async (): Promise<{ height: number; width: number; window: number }> => row.page.evaluate(() => ({

      height: document.documentElement.scrollHeight,
      width: document.documentElement.scrollWidth,
      window: document.documentElement.clientWidth
    }));
    const tap = async (selector: string): Promise<void> => {

      const at = await row.page.$eval(selector, (element) => {

        const box = element.getBoundingClientRect();

        return { x: box.left + (box.width / 2), y: box.top + (box.height / 2) };
      });

      await row.page.touchscreen.tap(at.x, at.y);
      await settleFrames(row);
    };

    // The tooltip against a button, each read in the page: its place under the button, its center against the button's, the window's edges, the element a
    // press at its center meets, and its text against the button's title, else its label.
    const readTooltip = async (button: string): Promise<Record<string, boolean | number>> => row.page.evaluate((buttonSelector, tooltipSelector) => {

      const tooltip = document.querySelector(tooltipSelector);
      const control = document.querySelector(buttonSelector);
      const tip = tooltip?.getBoundingClientRect() ?? new DOMRect();
      const box = control?.getBoundingClientRect() ?? new DOMRect();
      const width = document.documentElement.clientWidth;
      const hit = document.elementFromPoint(tip.left + (tip.width / 2), tip.top + (tip.height / 2));

      return { centered: Math.abs((tip.left + tip.right - box.left - box.right) / 2) <= 1, gap: Math.round(tip.top - box.bottom),
        inside: (tip.left >= 0) && (tip.right <= width), open: tooltip?.matches(":popover-open") ?? false, overflowsCentered: (((box.left + box.right) / 2) +
          (tip.width / 2)) > width, takesNoPointer: (hit !== null) && !(tooltip?.contains(hit) ?? true),
        text: tooltip?.textContent === (control?.getAttribute("title") ?? control?.getAttribute("aria-label")) };
    }, button, TOOLTIP);

    const fresh = await scrollSize();

    assert.equal(fresh.width, fresh.window, "precondition: a fresh Overview is as wide as the window");

    await tap(".tab-btn[data-category=\"channels\"]");
    await row.page.waitForFunction(() => document.querySelector(".channel-table")?.checkVisibility() ?? false);

    /* A row's login button in the window's upper half stands near the window's right edge, among the row's acts, and its title runs long enough that its tooltip
     * centered on it would run past that edge. The More and Edit buttons of the table's last row stand far down the page, their short titles leaving a tooltip
     * room to center on them. Each is marked for the row.
     */
    await row.page.evaluate(() => {

      Array.from(document.querySelectorAll<HTMLElement>(".channel-table .btn-icon-login[aria-label]")).find((button) => {

        const box = button.getBoundingClientRect();

        return button.checkVisibility() && (box.top > (window.innerHeight / 5)) && (box.bottom < (window.innerHeight / 2));
      })?.setAttribute("data-harness-tooltip", "edge");

      const last = Array.from(document.querySelectorAll(".channel-table tbody tr")).filter((tableRow) => tableRow.checkVisibility()).at(-1);

      last?.querySelector(".btn-icon-more[aria-label]")?.setAttribute("data-harness-tooltip", "far");
      last?.querySelector(".btn-icon-edit[aria-label]")?.setAttribute("data-harness-tooltip", "far-edit");
    });

    const edge = "[data-harness-tooltip=\"edge\"]";
    const far = "[data-harness-tooltip=\"far\"]";
    const farEdit = "[data-harness-tooltip=\"far-edit\"]";

    await tap(edge);

    const atEdge = await readTooltip(edge);

    assert.deepEqual({ gap: atEdge["gap"], inside: atEdge["inside"], open: atEdge["open"], overflowsCentered: atEdge["overflowsCentered"], text: atEdge["text"] },
      { gap: MENU_GAP, inside: true, open: true, overflowsCentered: true, text: true }, "at the window's right edge, where centering would run past the edge, " +
      "the tooltip names its button under it inside the window, " + JSON.stringify(atEdge));

    await row.page.$eval(far, (button) => {

      button.scrollIntoView({ block: "center" });
    });
    await settleFrames(row);

    const channels = await scrollSize();

    await tap(far);

    const atFar = await readTooltip(far);

    assert.deepEqual(atFar, { centered: true, gap: MENU_GAP, inside: true, open: true, overflowsCentered: false, takesNoPointer: true, text: true },
      "far down the page the tooltip names its button under it, centered on it, inside the window, and takes no pointer, " + JSON.stringify(atFar));
    assert.deepEqual(await scrollSize(), channels, "the shown tooltip adds nothing to the page's scrollable size");

    // A place in the window's left gutter, which no control holds.
    const blank = await row.page.evaluate(() => {

      const [ x, y ] = [ 4, Math.round(window.innerHeight / 2) ];
      const hit = document.elementFromPoint(x, y);

      return { held: hit?.closest("a, button, input, label, select, summary, textarea, [data-click-action], [tabindex]") !== null, x, y };
    });

    assert.equal(blank.held, false, "precondition: the place the row taps holds no control");

    await row.page.touchscreen.tap(blank.x, blank.y);
    await settleFrames(row);

    assert.equal(await row.page.$eval(TOOLTIP, (tooltip) => tooltip.matches(":popover-open")), false, "a tap elsewhere ends the hover and closes the tooltip");

    await tap(far);
    await row.page.focus(".tab-btn[data-category=\"overview\"]");
    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => document.getElementById("panel-overview")?.checkVisibility() ?? false);
    await settleFrames(row);

    assert.deepEqual({ open: await row.page.$eval(TOOLTIP, (tooltip) => tooltip.matches(":popover-open")), size: await scrollSize() }, { open: true, size: fresh },
      "on the Overview, reached with the tooltip shown, the page scrolls no further and no wider than a fresh Overview");

    await row.page.focus(".tab-btn[data-category=\"channels\"]");
    await row.page.keyboard.press("Enter");
    await row.page.waitForFunction(() => document.querySelector(".channel-table")?.checkVisibility() ?? false);

    const unread = await readAccessible(row, farEdit);

    await row.page.hover(farEdit);
    await settleFrames(row);

    const read = await readAccessible(row, farEdit);
    const hovered = await readTooltip(farEdit);

    assert.deepEqual({ description: read.description, expanded: read.expanded, open: hovered["open"], text: hovered["text"] },
      { description: unread.description, expanded: unread.expanded, open: true, text: true }, "the tooltip a hover shows leaves its button's description and " +
      "state as they read before it");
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
