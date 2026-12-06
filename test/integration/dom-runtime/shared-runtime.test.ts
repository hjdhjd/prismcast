/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * shared-runtime.test.ts: DOM-runtime coverage for the page's kit, the modules under src/webui/kit/ every feature of the landing page builds on: the action
 * dispatcher, the toasts, the menus, the touch tooltip, the modal dialogs, the wizard controller, the channel table and the rest. This suite asserts the kit's
 * RUNTIME BEHAVIOR against a real DOM ("when channelTable.removeRow runs against a real DOM, the row is gone").
 *
 * The bug class this tier catches is the one most likely to bite the operator-facing UI: a typo in a DOM operation, a wrong fetch shape, a stale closure in an
 * event handler, an off-by-one in row insertion, a missed branch in a switch over patch fields. These regressions ship past the compiler (the types still line
 * up) and past the rendering suite (the static HTML is still right) but blow up the moment a user clicks the affected control. Asserting runtime behavior is the
 * only way to catch them before release.
 *
 * Each row opens the full landing page through the landing loader (test/helpers/dom.helpers.ts § openLandingPage), which runs the page's real entry and every
 * start-up it holds, as a browser loads it. Rows reach the kit through the page's exports, window.harnessExports, once the page has started.
 *
 * Pattern guidance for adding tests:
 *
 *   - Assert the guarantee, not historical incidents. "applyPatch handles every patch field" is the contract; "the channel-number rendering bug doesn't recur" is a
 *     symptom to derive coverage from but not the test name.
 *   - Use evaluate(...) for one-shot expressions and DOM seeding; for complex setup, set ctx.document.body.innerHTML or insertAdjacentHTML in a single block.
 *   - For fetch-shape verification (persistDisplayPrefs, etc.), override window.fetch with a spy before triggering the operation. Asserting on persisted state
 *     is also acceptable but flushes timing concerns into the test - the spy is preferred.
 *   - When a test reveals a real bug in the production module's runtime behavior, assert current (buggy) behavior with a FIX-PENDING comment showing exactly
 *     which assertion to flip post-fix. Do NOT fix the production module in this suite - fixes are a separate authorized arc.
 */

import { describe, test } from "node:test";
import type { ChannelTablePatch } from "../../../src/routes/config/channels/table.shared.ts";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { ACTIONS } = await import("../../../src/routes/kit/clientActions.shared.ts");
const { DIALOG_ENTRANCE_CLASS, DIALOG_ESCAPE_ATTRIBUTE, TOAST_EXIT_CLASS, TOAST_SHOWN_CLASS, TOUCH_TOOLTIP_CLASS } =
  await import("../../../src/routes/kit/components.shared.ts");
const { dialogOpen, hiddenOf } = await import("./config-runtime/config-runtime.helpers.ts");
const { QUESTION_IDS } = await import("../../../src/routes/root/question.shared.ts");
const { readTopLayer } = await import("../../../src/testing.helpers.ts");
const { UNKNOWN_SORT_FIELD_MESSAGE } = await import("../../../src/config/channels/channelSort.ts");
const { UNKNOWN_COLUMN_MESSAGE } = await import("../../../src/routes/config/channels/endpoints/prefs.ts");
const { UNSAVED_CHANGE_WARNING } = await import("../../../src/routes/config/http/envelope.ts");
const { checkThrowingSetupClosesPage, openLandingPage } = await import("../../helpers/dom.helpers.ts");
const { patchJson } = await import("../../helpers/integration.helpers.ts");
const { buildChannelTablePatch } = await import("../../../src/routes/config/channels/table.ts");
const { buildSnapshotChannelPatch } = await import("../../../src/routes/config/channels/healthBridge.ts");
const { disablePredefinedChannels, enablePredefinedChannels } = await import("../../../src/config/channels/pageState.ts");
const { mutateChannels } = await import("../../../src/config/channels/store/loadedChannels.ts");
const { getSourceDomain } = await import("../../../src/config/services/services.ts");
const { markSignInVerified } = await import("../../../src/config/services/health/signInHealth.ts");
const { CONFIG } = await import("../../../src/config/settings/configuration.ts");

/**
 * Answers the patch the booted server builds for one channel after an inline edit, the response a cell editor's save receives: each row entry is the server's own
 * render of the channel and the counts are its listing's. The editor rows apply it through channelTable.applyPatch the way a save response or an SSE update
 * arrives, so what they hold and release is the markup production sends.
 * @param ctx - The DOM test context whose booted server builds the patch.
 * @param key - The channel key to edit.
 * @param body - The inline edit's one field, as the cell editor sends it.
 * @returns The patch the server answered.
 */
async function fetchChannelPatch(ctx: DisposableDomTestContext, key: string, body: Record<string, unknown>): Promise<ChannelTablePatch> {

  const { patch } = (await patchJson(ctx, "/config/channels/" + key, body)).body as { patch?: ChannelTablePatch };

  assert.ok(patch, "the inline edit of " + key + " should answer a patch");

  return patch;
}

/**
 * Applies a patch through channelTable.applyPatch inside the page.
 * @param ctx - The DOM test context.
 * @param patch - The patch to apply.
 */
function applyPatch(ctx: DisposableDomTestContext, patch: Partial<ChannelTablePatch>): void {

  ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
}

/**
 * Opens a channel's edit form as the channel editor's showEditForm does in every part the hold reads: the form the booted server builds for the channel, fetched from
 * the route the opener fetches it from, placed in the one shell through channelTable.placeEditForm, and the form's serialization recorded through
 * channelTable.recordEditForm. The channel editor's opener, which applyPatch asks to load an untouched form again, fetches the form from its route, so that
 * request is doubled: each reload's channel lands in window.harnessReloads, and its answer never comes, so the open form stays as it is.
 * @param ctx - The DOM test context.
 * @param key - The channel key whose editor opens.
 */
async function openEditForm(ctx: DisposableDomTestContext, key: string): Promise<void> {

  const response = await fetch(ctx.urlFor("/config/channels/" + key + "/edit-form"));
  const { editor } = await response.json() as { editor?: string };

  assert.ok(editor, "the route should answer " + key + "'s edit form");

  ctx.evaluate(
    "window.harnessReloads ??= [];" +
    "if(!window.harnessReloadFetch) { const fetchPage = window.fetch; window.harnessReloadFetch = true; window.fetch = (url, options) => { " +
    "const reload = /^\\/config\\/channels\\/([^/]+)\\/edit-form$/.exec(url); if(!reload) return fetchPage(url, options); " +
    "window.harnessReloads.push([decodeURIComponent(reload[1])]); return new Promise(() => {}); }; }" +
    "window.harnessExports.channelTable.placeEditForm('" + key + "', " + JSON.stringify(editor) + ");" +
    "window.harnessExports.channelTable.recordEditForm('" + key + "');"
  );
}

/**
 * Closes a channel's edit form as the channel editor's hideEditForm does: the edit form removed from the shell, and the row's held update released.
 * @param ctx - The DOM test context.
 * @param key - The channel key whose editor closes.
 */
function closeEditForm(ctx: DisposableDomTestContext, key: string): void {

  ctx.evaluate(
    "window.harnessExports.channelTable.removeEditForm('" + key + "');" +
    "window.harnessExports.channelTable.releaseRow('" + key + "');"
  );
}

/**
 * Reads the station ID a channel's display row renders, from the cell's data-value.
 * @param ctx - The DOM test context.
 * @param key - The channel key.
 * @returns The rendered station ID, or null when the row or cell is missing.
 */
function renderedStationId(ctx: DisposableDomTestContext, key: string): string | null {

  return ctx.document.querySelector("#display-row-" + key + " .col-stationid")?.getAttribute("data-value") ?? null;
}

/**
 * Reads the value of a form control by id.
 * @param ctx - The DOM test context.
 * @param id - The control's id.
 * @returns The control's value.
 */
function valueOf(ctx: DisposableDomTestContext, id: string): string {

  return ctx.evaluate("document.getElementById('" + id + "').value") as string;
}

/**
 * Plants a display row whose name cell holds the bare name, as the server renders a channel with no logo, in a table of its own at the body's end, because
 * happy-dom's parser drops a bare row inserted into the page's own table body. The patch finds the row by its id, so where it stands does not matter.
 * @param ctx - The DOM test context.
 * @param key - The row's channel key.
 * @param name - The channel's name.
 */
function plantNameCell(ctx: DisposableDomTestContext, key: string, name: string): void {

  ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<table><tbody><tr id=\"display-row-" + key + "\"><td><span class=\"channel-name-cell\">" + name +
    "</span></td></tr></tbody></table>');");
}

/**
 * A channel row's name cell as a reading finds it: the address of the logo its image shows, null for a cell holding no image, and its text, null with no cell.
 */
interface NameCellReading {

  readonly logo: string | null;
  readonly text: string | null;
}

/**
 * Reads a channel row's name cell.
 * @param ctx - The DOM test context.
 * @param key - The channel key.
 * @returns The cell's logo and text.
 */
function readNameCell(ctx: DisposableDomTestContext, key: string): NameCellReading {

  return ctx.evaluateJson("(() => { const cell = document.querySelector('#display-row-" + key + " .channel-name-cell'); " +
    "return { logo: cell?.querySelector('img')?.getAttribute('src') ?? null, text: cell?.textContent ?? null }; })()") as NameCellReading;
}

/**
 * Dispatches a cancelable keydown from an element, or from the focused element, as a key press reaches the document.
 * @param ctx - The DOM test context.
 * @param init - The key event's fields, as a source text object literal's body.
 * @param from - The expression naming the element the event starts at.
 * @returns Whether a listener prevented the default.
 */
function press(ctx: DisposableDomTestContext, init: string, from = "(document.activeElement || document.body)"): boolean {

  return ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, " + init + " }); " + from + ".dispatchEvent(event); " +
    "return event.defaultPrevented; })()") as boolean;
}

/**
 * Wraps every element's focus so a row reads each call the page makes, its element's id and the preventScroll it asked for, null when it asked none, in
 * window.harnessFocusCalls.
 * @param ctx - The DOM test context.
 */
function recordFocusCalls(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; HTMLElement.prototype.focus = function(options) { " +
    "window.harnessFocusCalls.push({ id: this.id, preventScroll: options?.preventScroll ?? null }); return focus.call(this, options); }; })();");
}

/**
 * Reads the focus calls recorded since the last reset, then resets them.
 * @param ctx - The DOM test context.
 * @returns Each call's element id and preventScroll.
 */
function takeFocusCalls(ctx: DisposableDomTestContext): { id: string; preventScroll: boolean | null }[] {

  return ctx.evaluateJson("(() => { const calls = window.harnessFocusCalls; window.harnessFocusCalls = []; return calls; })()") as
    { id: string; preventScroll: boolean | null }[];
}

describe("kit/toast: showToast", () => {

  test("appends a toast element to #toast-container with the message text and the type class", async () => {

    /* showToast is the canonical client-side notification entry point. The minimal contract: when called, it appends a .toast element under #toast-container,
     * the element's textContent contains the message, and its className includes the supplied type. This asserts the basic DOM-mutation behavior - regressions
     * where the function silently no-ops (wrong selector, missing container handling) surface as zero children post-call.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.showToast('Hello world', { duration: 0, type: 'info' })");

    const container = ctx.document.getElementById("toast-container");

    assert.ok(container, "toast-container should exist on the rendered page");
    assert.equal(container.children.length, 1, "showToast should append exactly one toast");

    const toast = container.children[0];

    assert.match(toast?.textContent ?? "", /Hello world/, "toast textContent should include the supplied message");
    assert.match(toast?.getAttribute("class") ?? "", /\btoast\b/);
    assert.match(toast?.getAttribute("class") ?? "", /\binfo\b/);
  });

  test("each toast is announced once on itself, its message and a button's label with available, an error and a warning at high priority, and carries no role",
    async () => {

      /* A toast is heard through ariaNotify on the toast alone, which the stand-in records, and is no live region, so a role would have a screen reader speak it
       * a second time. An error and a warning speak at high priority and an info and a success at normal, and a toast offering a button names it after its
       * message, so a person hears that its Undo stands ready.
       */
      await using ctx = await openLandingPage();

      ctx.evaluate("window.harnessExports.showToast('Bad.', { duration: 0, type: 'error' }); window.harnessExports.showToast('Heads up.', { duration: 0, " +
        "type: 'warning' }); window.harnessExports.showToast('Done.', { action: { label: 'Undo' }, duration: 0, type: 'success' }); " +
        "window.harnessExports.showToast('Noted.', { duration: 0 });");

      const toasts = Array.from(ctx.document.querySelectorAll("#toast-container .toast"));

      assert.deepEqual(readTopLayer(ctx.document).announcements.map(({ message, priority, target }) => ({ message, priority,
        toast: toasts.findIndex((toast) => toast === target) })), [ { message: "Bad.", priority: "high", toast: 0 }, { message: "Heads up.", priority: "high", toast: 1 },
        { message: "Done. Undo available.", priority: "normal", toast: 2 }, { message: "Noted.", priority: "normal", toast: 3 } ],
      "each toast is announced once, in the order shown, on the toast itself");
      assert.deepEqual(toasts.map((toast) => toast.getAttribute("role")), [ null, null, null, null ], "and no toast carries a role");
    });

  test("a toast arriving after a menu opened raises the host above it, while one with no menu opened since or with the focus inside the host leaves it in place",
    async () => {

      await using ctx = await openLandingPage();

      // Whether the host is the top of the layer and the menu still shows, how often the host left and entered the layer since the last read, and each toast's
      // message with whether it shows with no second entrance.
      const read = (): { menu: boolean; moves: number; toasts: [ string, boolean ][]; top: boolean } => {

        const host = ctx.document.getElementById("toast-container");

        return { menu: ctx.evaluate("document.getElementById('rt-menu').matches(':popover-open')") as boolean,
          moves: ctx.evaluate("(() => { const moves = window.harnessHostMoves; window.harnessHostMoves = 0; return moves; })()") as number,
          toasts: ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => [ toast.firstChild.textContent, " +
            "toast.classList.contains('" + TOAST_SHOWN_CLASS + "') ])") as [ string, boolean ][], top: readTopLayer(ctx.document).elements.at(-1) === host };
      };
      const show = (message: string): void => {

        ctx.evaluate("window.harnessExports.showToast('" + message + "', { duration: 0 });");
      };

      ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"rt-btn\" popovertarget=\"rt-menu\">Menu</button>" +
        "<div class=\"dropdown-menu\" id=\"rt-menu\" popover><button id=\"rt-item\">Item</button></div></div>'); window.harnessHostMoves = 0; " +
        "document.getElementById('toast-container').addEventListener('beforetoggle', () => { window.harnessHostMoves++; });");
      show("First.");
      ctx.evaluate("document.getElementById('rt-btn').click();");

      assert.deepEqual(read(), { menu: true, moves: 0, toasts: [[ "First.", false ]], top: false }, "precondition: the menu opened above the host, which " +
        "showed as the page loaded");

      show("Second.");

      assert.deepEqual(read(), { menu: true, moves: 2, toasts: [ [ "First.", true ], [ "Second.", false ] ], top: true },
        "the host leaves the layer and enters it on top, the menu still open, the standing toast with no second entrance");

      show("Third.");

      assert.deepEqual(read(), { menu: true, moves: 0, toasts: [ [ "First.", true ], [ "Second.", false ], [ "Third.", false ] ], top: true },
        "with no menu opened since, the host stays as it stands");

      ctx.evaluate("document.getElementById('rt-btn').click(); document.getElementById('rt-btn').click(); " +
        "document.querySelector('#toast-container .toast-close').focus();");
      show("Fourth.");

      const { toasts: _held, ...held } = read();

      assert.deepEqual(held, { menu: true, moves: 0, top: false }, "with the focus inside the host, the host stays beneath the menu opened since");

      ctx.evaluate("document.getElementById('rt-btn').focus();");
      show("Fifth.");

      const { toasts: _raised, ...raised } = read();

      assert.deepEqual(raised, { menu: true, moves: 2, top: true }, "and the next toast, the focus outside it, raises the host");
    });

  test("action option appends a toast-action button before the close button", async () => {

    /* Optional action pattern: when caller passes { label, onclick }, the toast gets an extra inline button. The button text is the supplied label and clicking
     * it both fires the supplied onclick AND dismisses the toast. We assert structural shape here; click-to-dismiss is hard to verify without forcing a
     * synthetic click, which we cover separately.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.showToast('Saved', { action: { label: 'Undo', onclick: () => { window.harnessUndoFired = true; } }, duration: 0, " +
      "type: 'success' })");

    const container = ctx.document.getElementById("toast-container");
    const actionBtn = container?.querySelector(".toast-action");

    assert.ok(actionBtn, "toast should carry a .toast-action button when action option is supplied");
    assert.equal(actionBtn.textContent, "Undo");
    assert.equal(actionBtn.className, "toast-action btn btn-tinted btn-sm", "the action draws as a small tinted button");
  });

  test("a toast's action runs on its first press alone, a press on the toast already leaving running nothing, for a toast that is no Undo", async () => {

    // The Services tab's Add warning offers its action through showToast as it stands, so the row presses a plain action toast. The tier holds the exit the
    // first press starts, so the toast stays on the page, leaving, for the second press to meet.
    await using ctx = await openLandingPage();

    const action = "document.querySelector('#toast-container .toast:last-child .toast-action')";

    ctx.evaluate("window.harnessAdds = 0; window.harnessExports.showToast('Not on your list.', { action: { label: 'Add', onclick: () => { window.harnessAdds++; } }, " +
      "type: 'warning' }); " + action + ".click(); " + action + ".click();");

    assert.equal(ctx.evaluate("window.harnessAdds"), 1, "the action runs once");
  });

  test("an Undo runs its restore on its first press alone, a press on its toast already leaving running nothing, and takes the focus only from the pressed " +
    "control or from nothing", async () => {

    await using ctx = await openLandingPage();

    const undo = "document.querySelector('#toast-container .toast:last-child .toast-action')";

    ctx.evaluate("window.harnessRestores = 0; window.harnessExports.offerUndo('Deleted.', { focus: true, restore: () => { window.harnessRestores++; }, " +
      "type: 'success' })");

    assert.equal(ctx.evaluate("document.activeElement === " + undo), true, "an offer allowed the focus gives it to Undo");

    // The tier holds the exit the first press starts, so its toast stays on the page, leaving, for the second press to meet.
    ctx.evaluate(undo + ".click(); " + undo + ".click();");

    assert.equal(ctx.evaluate("window.harnessRestores"), 1, "the restore runs once");

    ctx.evaluate("document.activeElement.blur(); document.body.insertAdjacentHTML('beforeend', '<button id=\"harness-pressed\"></button>" +
      "<button id=\"harness-other\"></button>');");

    const mayFocus = (id: string): boolean => ctx.evaluate("(document.getElementById('" + id + "')?.focus(), window.harnessExports.undoMayFocus(" +
      "(element) => element.id === 'harness-pressed'))") as boolean;

    assert.deepEqual({ nothing: mayFocus("none"), other: mayFocus("harness-other"), pressed: mayFocus("harness-pressed") },
      { nothing: true, other: false, pressed: true }, "the focus is free on the pressed control and on nothing alone");

    ctx.evaluate("window.harnessExports.offerUndo('Again.', { focus: false, restore: () => undefined, type: 'success' })");

    assert.equal(ctx.evaluate("document.activeElement?.id"), "harness-pressed", "an offer allowed no focus leaves it where it stands");
  });

  test("an Undo's pressed control is the one carrying the act's action and each of the act's arguments, a quote in a value included", async () => {

    // A late answer must not take the focus from the same act's control for another item, so the row reads a second tag's Delete as not pressed.
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button data-click-action=\"" + ACTIONS.deleteTag + "\" data-tag-name=\"a&quot;b\" " +
      "id=\"harness-pressed\"></button><button data-click-action=\"" + ACTIONS.deleteTag + "\" data-tag-name=\"c\" id=\"harness-item\"></button>" +
      "<button data-click-action=\"" + ACTIONS.restoreTag + "\" data-tag-name=\"a&quot;b\" id=\"harness-action\"></button>');");

    const pressed = (id: string): boolean => ctx.evaluate("window.harnessExports.pressedAction('" + ACTIONS.deleteTag + "', { 'data-tag-name': 'a\"b' })" +
      "(document.getElementById('" + id + "'))") as boolean;

    assert.deepEqual({ action: pressed("harness-action"), item: pressed("harness-item"), pressed: pressed("harness-pressed") },
      { action: false, item: false, pressed: true }, "the pressed control carries the action and every argument's value");
  });

  test("returns the toast it shows, and null with no toast container", async () => {

    // A caller that holds a toast open, as the status display holds a login check's Checking pop-up, needs the element showToast made to dismiss it later.
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("window.harnessExports.showToast('Held', { duration: 0, type: 'info' }) === document.querySelector('#toast-container .toast')"), true,
      "the answer is the toast the container holds");

    ctx.evaluate("document.getElementById('toast-container').remove()");

    assert.equal(ctx.evaluate("window.harnessExports.showToast('Nowhere', { duration: 0, " +
      "type: 'info' }) === null"), true, "with no container there is no toast to answer");
  });

  test("window.dismissToast dismisses the toast it is handed, which leaves the page once its motion settles", async () => {

    // dismissToast marks a toast leaving and removes it once its own motion settles, which the tier holds until the row settles it, so the row reads the toast
    // leaving on the page and then gone.
    await using ctx = await openLandingPage();

    const held = (): { connected: boolean; leaving: boolean } => ctx.evaluateJson("({ connected: window.harnessHeld.isConnected, " +
      "leaving: window.harnessHeld.classList.contains('" + TOAST_EXIT_CLASS + "') })") as { connected: boolean; leaving: boolean };

    ctx.evaluate("window.harnessHeld = window.harnessExports.showToast('Held', { duration: 0, type: 'info' }); window.harnessExports.dismissToast(window.harnessHeld);");

    assert.deepEqual(held(), { connected: true, leaving: true }, "the handed toast is marked leaving, on the page while its motion runs");

    ctx.evaluate("window.harnessSettleToastMotion(window.harnessHeld, 'finish');");
    await ctx.flushAsync();

    assert.equal(held().connected, false, "and it leaves the page once its motion settles");
  });

  test("a dismissed toast leaves the page once its own motion has finished or been canceled, and at once when none runs", async () => {

    /* The tier holds a dismissed toast's motion until the row settles it, so the toast whose motion the row finishes and the one whose motion it cancels are
     * each read on the page, leaving, before the settle, and gone once the page settles after it. A canceled motion rejects its finish, as a browser's does, and
     * strands no toast. The last is dismissed with the hold off, as a page drawing no motion dismisses it, and is gone right after its dismissal, within the call.
     */
    await using ctx = await openLandingPage();

    // Whether each toast the row holds stands on the page and carries the leaving mark.
    const read = (): Record<string, { connected: boolean; leaving: boolean }> => ctx.evaluateJson("Object.fromEntries(Object.entries(window.harnessToasts)" +
      ".map(([ name, toast ]) => [ name, { connected: toast.isConnected, leaving: toast.classList.contains('" + TOAST_EXIT_CLASS + "') } ]))") as
      Record<string, { connected: boolean; leaving: boolean }>;

    ctx.evaluate("window.harnessToasts = Object.fromEntries([ 'canceled', 'finished', 'still' ].map((name) => [ name, window.harnessExports.showToast(name, " +
      "{ duration: 0 }) ])); window.harnessExports.dismissToast(window.harnessToasts.finished); window.harnessExports.dismissToast(window.harnessToasts.canceled);");

    const leaving = read();

    ctx.evaluate("window.harnessSettleToastMotion(window.harnessToasts.finished, 'finish'); window.harnessSettleToastMotion(window.harnessToasts.canceled, 'cancel');");
    await ctx.flushAsync();

    const settled = read();

    ctx.evaluate("window.harnessToastMotionHeld = false; window.harnessExports.dismissToast(window.harnessToasts.still); window.harnessStillAfter = " +
      "window.harnessToasts.still.isConnected;");

    assert.deepEqual({ leaving, settled, still: ctx.evaluate("window.harnessStillAfter") }, {

      leaving: { canceled: { connected: true, leaving: true }, finished: { connected: true, leaving: true }, still: { connected: true, leaving: false } },
      settled: { canceled: { connected: false, leaving: true }, finished: { connected: false, leaving: true }, still: { connected: true, leaving: false } },
      still: false
    }, "a dismissed toast stays while its motion runs and leaves once it finishes or is canceled, and a toast with no motion leaves within its dismissal");
  });
});

describe("kit/answers: extractErrorMessage", () => {

  test("joins a field-error response's messages alone, a space between the sentences", async () => {

    /* The form-error envelope shape is { errors: { fieldA: "message", fieldB: "..." } }, each message a complete sentence naming its own field, so
     * extractErrorMessage joins the messages alone. The exact join matters because a field-errors toast shows this string as it is - a key joined onto its
     * message would name the field twice, and a separator other than one space would run the sentences together or punctuate them twice.
     */
    await using ctx = await openLandingPage();

    const out = ctx.evaluate(
      "window.harnessExports.extractErrorMessage({ errors: { channelNumber: 'Channel number must be between 1 and 99999.', " +
      "url: 'URL must use http or https protocol.' } }, " +
      "'fallback')"
    );

    assert.equal(out, "Channel number must be between 1 and 99999. URL must use http or https protocol.");
  });

  test("falls back to response.error or response.message for top-level envelope shapes", async () => {

    /* The non-form envelope is { error: "..." } or { message: "..." }. Both are observed in the codebase. extractErrorMessage tries error first, then message,
     * then the supplied fallback.
     */
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("window.harnessExports.extractErrorMessage({ error: 'Conflict' }, 'fb')"), "Conflict");
    assert.equal(ctx.evaluate("window.harnessExports.extractErrorMessage({ message: 'Down' }, 'fb')"), "Down");
    assert.equal(ctx.evaluate("window.harnessExports.extractErrorMessage({}, 'last resort')"), "last resort");
    assert.equal(ctx.evaluate("window.harnessExports.extractErrorMessage(null, 'last resort')"), "last resort");
  });
});

describe("kit/answers: landedMessage", () => {

  test("reads a landed answer's message, and the act's own words for an absent or an empty one", async () => {

    // A route that sends an empty message has said nothing, so the act's own words show as they do for an answer that carries none.
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("window.harnessExports.landedMessage({ message: 'Saved.', success: true }, 'fb')"), "Saved.");
    assert.equal(ctx.evaluate("window.harnessExports.landedMessage({ message: '', success: true }, 'fb')"), "fb");
    assert.equal(ctx.evaluate("window.harnessExports.landedMessage({ success: true }, 'fb')"), "fb");
  });
});

describe("kit/dropdowns: the dropdowns object", () => {

  test("a menu's hooks register once under its id, so a second registration is refused and its hook runs once at each close", async () => {

    /* A menu's hooks are registered by its id, and a second registration under the same id throws, as the action registry does, so a feature that registered
     * twice would fail at its start-up rather than run its flush twice at each close. We register one menu's hook, try a second, and assert a close runs it once.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown-menu\" id=\"hk-menu\" popover></div>'); window.harnessHookCalls = 0;");
    ctx.evaluate("window.harnessExports.dropdowns.register('hk-menu', { beforeHide: () => { window.harnessHookCalls += 1; } });");

    assert.throws(() => ctx.evaluate("window.harnessExports.dropdowns.register('hk-menu', { beforeHide: () => { window.harnessHookCalls += 1; } });"),
      /already registered/, "a second registration under the menu's id is refused");

    ctx.evaluate("document.getElementById('hk-menu').showPopover(); window.harnessExports.dropdowns.close();");

    assert.equal(ctx.evaluate("window.harnessHookCalls"), 1, "the menu's hook runs once at its close");
  });

  test("a menu's hook runs before it hides, as another menu's show closes it and as the page's close does", async () => {

    /* Each menu registers its own hook, the inline tag editor's save among them, which runs before the menu hides. The menus open in turn, so each but the last
     * closes as the next one's show closes the open one, as an auto popover's show does, and the page's close closes the last. Each hook pushes its menu into an
     * array the row reads at once, and the row asserts each pushed in that order.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessHookOrder = []; for(const id of [ 'a', 'b', 'c' ]) { document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"dropdown-menu\" id=\"hk-' + id + '\" popover></div>'); window.harnessExports.dropdowns.register('hk-' + id, " +
      "{ beforeHide: () => window.harnessHookOrder.push(id) }); }");
    ctx.evaluate("for(const id of [ 'a', 'b', 'c' ]) { document.getElementById('hk-' + id).showPopover(); } window.harnessExports.dropdowns.close();");

    assert.deepEqual(ctx.evaluateJson("window.harnessHookOrder"), [ "a", "b", "c" ]);
  });
});

describe("kit/storage: safe localStorage wrappers", () => {

  test("set then get round-trips a string value", async () => {

    /* Round-trip is the basic contract. happy-dom provides a per-Window localStorage that's empty at construction time, so the set-then-get sequence is
     * deterministic.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.safeStorageSet('harness-key', 'harness-value')");

    assert.equal(ctx.evaluate("window.harnessExports.safeStorageGet('harness-key')"), "harness-value");
  });

  test("get of a missing key returns null", async () => {

    /* localStorage.getItem returns null for missing keys; the wrapper preserves this. Returning undefined or empty string would be a contract change that
     * breaks every call site that uses ?? for defaults.
     */
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("window.harnessExports.safeStorageGet('nonexistent-key')"), null);
  });

  test("remove deletes a previously-set key", async () => {

    /* Lifecycle: set, verify, remove, verify-gone. Asserts all three operations in one test so a regression in any of them surfaces here.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.safeStorageSet('to-remove', 'present')");

    assert.equal(ctx.evaluate("window.harnessExports.safeStorageGet('to-remove')"), "present");
    ctx.evaluate("window.harnessExports.safeStorageRemove('to-remove')");
    assert.equal(ctx.evaluate("window.harnessExports.safeStorageGet('to-remove')"), null);
  });

  test("a kept JSON value that does not parse reads as the fallback, and a read that takes it removes it all the same", async () => {

    /* The page writes every JSON value it keeps, so one that does not parse was changed by something else, and each reader goes on with its fallback rather than
     * throwing out of its start-up. A value left for the next page is read once, so the take removes even one that does not parse. Nothing on the page shows the
     * failure, so each read says so on the console with the key it could not read.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessWarnings = []; console.warn = (message, context) => { window.harnessWarnings.push([message, context]); }; " +
      "localStorage.setItem('harness-json', '{not json'); sessionStorage.setItem('harness-take', '{not json');");

    assert.deepEqual(ctx.evaluateJson("window.harnessExports.safeStorageGetJson('harness-json', { fallback: true })"), { fallback: true },
      "a read answers the fallback");
    assert.equal(ctx.evaluate("window.harnessExports.safeStorageTakeJson('harness-take', null, window.harnessExports.SESSION_STORAGE)"), null,
      "a take answers the fallback");
    assert.equal(ctx.evaluate("sessionStorage.getItem('harness-take')"), null, "and removes the value");
    assert.deepEqual(ctx.evaluateJson("window.harnessWarnings"), [
      [ "A value the page kept in storage failed to parse.", { key: "harness-json" } ],
      [ "A value the page kept in storage failed to parse.", { key: "harness-take" } ]
    ], "each read logs one warning naming its key");
  });
});

describe("kit/displayPrefs: persistDisplayPrefs", () => {

  test("POSTs the supplied body as JSON to /config/channels/display-prefs", async () => {

    /* The fetch shape is the contract: POST verb, JSON body, Content-Type header. We override window.fetch with a spy that captures the call shape, trigger the
     * operation, and assert all three pieces. Spy-based verification is preferred over checking persisted state because it's deterministic - no debounce or
     * flush timing concerns.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessFetchCalls = []; " +
      "window.fetch = (url, opts) => { " +
      "  const ct = opts && opts.headers && opts.headers['Content-Type']; " +
      "  window.harnessFetchCalls.push({ url, method: opts && opts.method, body: opts && opts.body, contentType: ct }); " +
      "  return Promise.resolve({ json: () => Promise.resolve({ success: true }) }); " +
      "};"
    );

    ctx.evaluate("window.harnessExports.persistDisplayPrefs({ sortDirection: 'asc', sortField: 'name' })");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { body: string; contentType: string; method: string; url: string }[];

    assert.equal(calls.length, 1, "persistDisplayPrefs should issue exactly one fetch");

    const call = calls[0]!;

    assert.equal(call.url, "/config/channels/display-prefs", "endpoint URL should be /config/channels/display-prefs");
    assert.equal(call.method, "POST");
    assert.equal(call.contentType, "application/json");
    assert.equal(call.body, JSON.stringify({ sortDirection: "asc", sortField: "name" }));
  });

  /* The answer each row stubs is the envelope the route sends: a refusal carries UNKNOWN_COLUMN_MESSAGE, the validator's sentence for a column it does not know,
   * and a success carries nothing the page shows, while a request that fails never answers and says why with the sentence it rejected with. The promise the call
   * returns is read back through the page, as the column toggle awaits it.
   */
  for(const { answer, name, outcome, toasts } of [
    { answer: "Promise.resolve({ json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_COLUMN_MESSAGE, success: false }) + "), ok: false })",
      name: "the server refuses", outcome: "refused", toasts: [{ error: true, text: "Failed to save the display preferences: " + UNKNOWN_COLUMN_MESSAGE }] },
    { answer: "Promise.resolve({ json: () => Promise.resolve({ success: true }), ok: true })", name: "the server accepts", outcome: "saved", toasts: [] },
    { answer: "Promise.reject(new Error('The request failed.'))", name: "whose request fails", outcome: "failed",
      toasts: [{ error: true, text: "Failed to save the display preferences: The request failed." }] }
  ]) {

    test("a save " + name + " shows " + ((toasts.length > 0) ? "why as an error toast" : "nothing") + " and resolves to '" + outcome + "'",
      async () => {

        await using ctx = await openLandingPage();

        ctx.evaluate("window.fetch = () => " + answer + ";");
        ctx.evaluate("window.harnessExports.persistDisplayPrefs({ visibleColumns: ['channelNumber'] }).then((outcome) => { window.harnessOutcome = outcome; });");
        await ctx.flushAsync();

        const shown = ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => ({ error: toast.classList.contains('error'), " +
          "text: toast.firstChild.textContent }))") as { error: boolean; text: string }[];

        assert.deepEqual(shown, toasts, (toasts.length > 0) ? "the sentence saying why should show as an error toast" : "no toast should show");
        assert.equal(ctx.evaluate("window.harnessOutcome"), outcome, "the call should resolve to the save's outcome");
      });
  }

  test("a save the server takes while the settings file does not shows the unsaved-change warning as a warning toast and resolves to 'saved'", async () => {

    // The route answers a save the settings file refused with the envelope's unsaved-change sentence, so a change that reverts at a restart says so.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.fetch = () => Promise.resolve({ json: () => Promise.resolve(" + JSON.stringify({ persistenceWarning: UNSAVED_CHANGE_WARNING, success: true }) +
      "), ok: true });");
    ctx.evaluate("window.harnessExports.persistDisplayPrefs({ visibleColumns: ['channelNumber'] }).then((outcome) => { window.harnessOutcome = outcome; });");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => ({ text: toast.firstChild.textContent, " +
      "warning: toast.classList.contains('warning') }))"), [{ text: UNSAVED_CHANGE_WARNING, warning: true }], "the warning should show as a warning toast");
    assert.equal(ctx.evaluate("window.harnessOutcome"), "saved", "the call should resolve to 'saved'");
  });
});

describe("kit/subtabs: createSubtabSwitch", () => {

  test("returned switchFn records the subtab on the root element and moves aria-selected to its button", async () => {

    /* The factory returns a parameterized switch function. Calling it with a subtab name writes the group's root attribute, which the stylesheet reads to show
     * the panel and mark the button, and sets aria-selected on the matching button alone. No class carries the selection.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<button class=\"htb\" data-htsubtab=\"alpha\" aria-selected=\"false\">A</button>' + " +
      "'<button class=\"htb\" data-htsubtab=\"beta\" aria-selected=\"false\">B</button>');"
    );

    ctx.evaluate(
      "window.harnessSwitchFn = window.harnessExports.createSubtabSwitch({ " +
      "  attribute: 'data-ht-subtab', buttonClass: 'htb', buttonAttribute: 'data-htsubtab', parent: 'h', storageKey: 'htkey' " +
      "});"
    );

    ctx.evaluate("window.harnessSwitchFn('beta', false)");

    const alphaBtn = ctx.document.querySelector(".htb[data-htsubtab=\"alpha\"]");
    const betaBtn = ctx.document.querySelector(".htb[data-htsubtab=\"beta\"]");

    assert.ok(alphaBtn, "alpha button fixture should exist");
    assert.ok(betaBtn, "beta button fixture should exist");
    assert.equal(ctx.document.documentElement.getAttribute("data-ht-subtab"), "beta", "the root element records the subtab");
    assert.equal(alphaBtn.getAttribute("aria-selected"), "false");
    assert.equal(betaBtn.getAttribute("aria-selected"), "true");
    assert.equal(betaBtn.classList.contains("active"), false, "no class carries the selection");
  });

  test("switchFn persists the selection to localStorage via the supplied storageKey", async () => {

    /* The switcher's localStorage write uses safeStorageSet. The storageKey from the factory config is honored. Confirms cross-call behavior without testing
     * the implementation detail of safeStorage's try/catch.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button class=\"st-btn\" data-st-tab=\"target\"></button>');");

    ctx.evaluate(
      "const fn = window.harnessExports.createSubtabSwitch({ attribute: 'data-st-subtab', buttonClass: 'st-btn', buttonAttribute: 'data-st-tab', " +
      "parent: 'st', storageKey: 'harness-storage-key' }); fn('target', false);"
    );

    assert.equal(ctx.evaluate("localStorage.getItem('harness-storage-key')"), "target");
  });

  test("clicking a subtab button invokes switchFn with that button's data-attr", async () => {

    /* Each subtab bar's buttons carry their feature's action, which the dispatcher routes to the bar's switch with the subtab the pressed button names. A fresh
     * visit selects the General subtab, so we click the Advanced button of the served Settings bar and verify the root element records the click target.
     */
    await using ctx = await openLandingPage();

    // Click the Advanced button. The dispatcher should run the Settings bar's switch with 'advanced'.
    ctx.evaluate("document.querySelector('.subtab-btn[data-subtab=\"advanced\"]').click()");

    assert.equal(ctx.document.documentElement.getAttribute("data-active-config-subtab"), "advanced", "clicking the advanced button should select the advanced subtab");
  });

  test("the factory marks the button of the subtab the selection script chose, and resolves nothing itself", async () => {

    /* The page's tab selection records each group's subtab on the root element before the page draws, so a switcher created later only carries that choice to its
     * button's aria-selected. It writes neither the root attribute, the saved choice, nor the address, which the page's own tabs wrote as it loaded.
     */
    await using ctx = await openLandingPage();

    const address = ctx.evaluate("window.location.hash");

    ctx.evaluate(
      "document.documentElement.setAttribute('data-mk-subtab', 'second'); localStorage.setItem('mk-key', 'first');" +
      "document.body.insertAdjacentHTML('beforeend', '<button class=\"mk-btn\" data-mk=\"first\"></button><button class=\"mk-btn\" data-mk=\"second\"></button>');" +
      "window.harnessExports.createSubtabSwitch({ attribute: 'data-mk-subtab', buttonClass: 'mk-btn', buttonAttribute: 'data-mk', parent: 'mk', " +
      "storageKey: 'mk-key' });"
    );

    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.mk-btn'), (btn) => btn.getAttribute('aria-selected'))"), [ "false", "true" ],
      "the chosen subtab's button alone is selected");
    assert.equal(ctx.document.documentElement.getAttribute("data-mk-subtab"), "second", "the root element keeps the selection script's choice");
    assert.equal(ctx.evaluate("localStorage.getItem('mk-key')"), "first", "the saved choice is untouched");
    assert.equal(ctx.evaluate("window.location.hash"), address, "the address is untouched");
  });
});

describe("kit/dropdowns: a menu its button invokes", () => {

  /**
   * Plants a toggle naming its menu after it, holding a disabled button, a hidden one and three enabled, and a button outside them, and records every focus
   * call from there on.
   * @param ctx - The DOM test context.
   */
  function plantKeyMenu(ctx: DisposableDomTestContext): void {

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"km-out\">Outside</button><div class=\"dropdown\"><button id=\"km-btn\" " +
      "popovertarget=\"km-menu\">Menu</button><div class=\"dropdown-menu\" id=\"km-menu\" popover><button id=\"km-off\" disabled>Off</button>" +
      "<button id=\"km-hidden\" style=\"display: none;\">Hidden</button><button id=\"km-a\">A</button><button id=\"km-b\">B</button><button id=\"km-c\">C</button>" +
      "</div></div>');");
    recordFocusCalls(ctx);
  }

  // A key's press on the toggle: the focus on it and the click a browser makes of Enter or Space, whose detail reads 0, then the task in which the menu's toggle
  // places its first focus.
  const openByKey = async (ctx: DisposableDomTestContext): Promise<void> => {

    ctx.evaluate("document.getElementById('km-btn').focus(); document.getElementById('km-btn').click();");
    await ctx.flushAsync();
  };

  // A mouse's click on the toggle, whose detail reads 1, then the task its toggle runs in.
  const openByMouse = async (ctx: DisposableDomTestContext): Promise<void> => {

    ctx.evaluate("document.getElementById('km-btn').dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, detail: 1 }));");
    await ctx.flushAsync();
  };

  const menuShown = (ctx: DisposableDomTestContext): boolean => ctx.evaluate("document.getElementById('km-menu').matches(':popover-open')") as boolean;
  const focusedId = (ctx: DisposableDomTestContext): string => ctx.evaluate("document.activeElement ? document.activeElement.id : ''") as string;

  test("a key's press opens the menu with the focus on its first enabled shown control, the page left unscrolled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    assert.equal(menuShown(ctx), true);
    assert.equal(focusedId(ctx), "km-a", "the disabled and hidden controls are passed over");
    assert.deepEqual(takeFocusCalls(ctx).at(-1), { id: "km-a", preventScroll: true }, "and the focus scrolls nothing");
  });

  test("a mouse's open moves no focus", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    ctx.evaluate("document.getElementById('km-out').focus();");
    takeFocusCalls(ctx);
    await openByMouse(ctx);

    assert.equal(menuShown(ctx), true);
    assert.deepEqual(takeFocusCalls(ctx), [], "no control is focused");
    assert.equal(focusedId(ctx), "km-out");
  });

  test("Escape on an item closes the menu onto its toggle, marked handled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    assert.equal(press(ctx, "key: 'Escape'"), true, "the Escape is marked handled");
    assert.equal(menuShown(ctx), false, "the menu closes");
    assert.equal(focusedId(ctx), "km-btn", "and its toggle takes the focus");
    assert.deepEqual(takeFocusCalls(ctx).at(-1), { id: "km-btn", preventScroll: true }, "without scrolling the page");
  });

  test("Escape with the focus on the page's body, as a Safari click leaves it, closes the menu onto its toggle", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    ctx.evaluate("document.activeElement?.blur();");
    await openByMouse(ctx);

    assert.equal(press(ctx, "key: 'Escape'", "document.body"), true, "the Escape is marked handled");
    assert.equal(menuShown(ctx), false, "the menu closes");
    assert.equal(focusedId(ctx), "km-btn", "and its toggle takes the focus");
  });

  test("an Escape already handled, or one an input method is composing, leaves the menu open", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByMouse(ctx);
    ctx.evaluate("document.getElementById('km-a').focus();");
    press(ctx, "key: 'Escape', isComposing: true");

    assert.equal(menuShown(ctx), true, "a composing Escape is the input method's");

    ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }); event.preventDefault(); " +
      "document.activeElement.dispatchEvent(event); })();");

    assert.equal(menuShown(ctx), true, "a handled Escape is left alone");
    assert.equal(focusedId(ctx), "km-a", "and the focus stays where it was");
  });

  test("Tab on the menu's last stop and Shift+Tab on its first close it onto its toggle, marked handled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    assert.equal(press(ctx, "key: 'Tab', shiftKey: true"), true, "Shift+Tab on the first stop is marked handled");
    assert.equal(menuShown(ctx), false, "and closes the menu");
    assert.equal(focusedId(ctx), "km-btn", "onto its toggle");

    await openByKey(ctx);
    ctx.evaluate("document.getElementById('km-c').focus();");

    assert.equal(press(ctx, "key: 'Tab'"), true, "Tab on the last stop is marked handled");
    assert.equal(menuShown(ctx), false, "and closes the menu");
    assert.equal(focusedId(ctx), "km-btn", "onto its toggle");
  });

  test("a Tab between the menu's stops is the browser's, and the menu stays open", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);
    ctx.evaluate("document.getElementById('km-b').focus();");

    assert.equal(press(ctx, "key: 'Tab'"), false, "the step is the browser's");
    assert.equal(press(ctx, "key: 'Tab', shiftKey: true"), false, "and so is Shift+Tab's");
    assert.equal(menuShown(ctx), true, "and the menu stays open");
  });

  test("dropdowns.close() hands the focus to the toggle when the menu held it, and leaves a focus outside the menu where it is", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    assert.equal(focusedId(ctx), "km-a", "precondition: the key's open put the focus in the menu");

    ctx.evaluate("window.harnessExports.dropdowns.close();");

    assert.equal(focusedId(ctx), "km-btn", "a focus the menu held goes to its toggle");

    ctx.evaluate("document.getElementById('km-out').focus();");
    await openByMouse(ctx);
    takeFocusCalls(ctx);
    ctx.evaluate("window.harnessExports.dropdowns.close();");

    assert.equal(menuShown(ctx), false);
    assert.equal(focusedId(ctx), "km-out", "a focus outside the menu stays");
    assert.deepEqual(takeFocusCalls(ctx), [], "and nothing is focused");
  });

  test("a key's open of a menu holding no control leaves the focus on its toggle", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"em-btn\" popovertarget=\"em-menu\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"em-menu\" popover><div class=\"dropdown-divider\"></div></div></div>');");
    ctx.evaluate("document.getElementById('em-btn').focus(); document.getElementById('em-btn').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('em-menu').matches(':popover-open')"), true, "the menu opens");
    assert.equal(focusedId(ctx), "em-btn", "and the focus stays on its toggle");
  });

  test("Escape with the focus on a control outside the menu closes the menu and leaves the focus on that control", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    ctx.evaluate("document.getElementById('km-out').focus();");
    await openByMouse(ctx);

    assert.equal(press(ctx, "key: 'Escape'"), true, "the Escape is marked handled");
    assert.equal(menuShown(ctx), false, "the menu closes");
    assert.equal(focusedId(ctx), "km-out", "and the focus stays where it was");
  });

  // Presses a key at the focused control and reads whether it was marked handled and where the focus went.
  const step = (ctx: DisposableDomTestContext, key: string): { focused: string; handled: boolean } => {

    const handled = press(ctx, "key: '" + key + "'");

    return { focused: focusedId(ctx), handled };
  };

  // The stop of the planted key menu each key enters at from outside it: Down and Home the first, Up and End the last.
  const ENTRY_STOPS = [ [ "ArrowDown", "km-a" ], [ "Home", "km-a" ], [ "ArrowUp", "km-c" ], [ "End", "km-c" ] ] as const;

  test("Down and Up step to the next and the previous stop, each marked handled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    assert.deepEqual(step(ctx, "ArrowDown"), { focused: "km-b", handled: true }, "Down moves to the next stop");
    assert.deepEqual(step(ctx, "ArrowDown"), { focused: "km-c", handled: true }, "and again");
    assert.deepEqual(step(ctx, "ArrowUp"), { focused: "km-b", handled: true }, "Up moves to the previous stop");
    assert.equal(menuShown(ctx), true, "and the menu stays open");
  });

  test("Up on the first stop and Down on the last stay where they are, each still marked handled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    assert.deepEqual(step(ctx, "ArrowUp"), { focused: "km-a", handled: true }, "Up on the first stop stays there");

    ctx.evaluate("document.getElementById('km-c').focus();");

    assert.deepEqual(step(ctx, "ArrowDown"), { focused: "km-c", handled: true }, "Down on the last stop stays there");
  });

  test("Home and End move to the first and the last stop, each marked handled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);
    ctx.evaluate("document.getElementById('km-b').focus();");

    assert.deepEqual(step(ctx, "End"), { focused: "km-c", handled: true }, "End moves to the last stop");
    assert.deepEqual(step(ctx, "Home"), { focused: "km-a", handled: true }, "Home moves to the first stop");
  });

  /**
   * Plants a toggle naming its menu after it, holding a text input, a number input, a checkbox and a button, and opens it by key, the focus on its text input
   * once the menu shows.
   * @param ctx - The DOM test context.
   */
  async function openInputMenu(ctx: DisposableDomTestContext): Promise<void> {

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"im-btn\" popovertarget=\"im-menu\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"im-menu\" popover><input type=\"text\" id=\"im-text\"><input type=\"number\" id=\"im-number\">" +
      "<input type=\"checkbox\" id=\"im-check\"><button id=\"im-a\">A</button></div></div>');");
    ctx.evaluate("document.getElementById('im-btn').focus(); document.getElementById('im-btn').click();");
    await ctx.flushAsync();
  }

  test("a text input and a number input in a menu keep Down, Up, Home and End as their own, unhandled", async () => {

    await using ctx = await openLandingPage();

    await openInputMenu(ctx);

    for(const id of [ "im-text", "im-number" ]) {

      ctx.evaluate("document.getElementById('" + id + "').focus();");

      for(const key of [ "ArrowDown", "ArrowUp", "Home", "End" ]) {

        assert.deepEqual(step(ctx, key), { focused: id, handled: false }, id + " keeps " + key);
      }
    }
  });

  test("a checkbox in a menu keeps no arrow: Down steps from it to the next stop, marked handled", async () => {

    await using ctx = await openLandingPage();

    await openInputMenu(ctx);
    ctx.evaluate("document.getElementById('im-check').focus();");

    assert.deepEqual(step(ctx, "ArrowDown"), { focused: "im-a", handled: true });
  });

  test("from the menu's toggle, Down and Home enter the menu at its first stop and Up and End at its last, each marked handled", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    ctx.evaluate("document.getElementById('km-btn').focus();");
    await openByMouse(ctx);

    for(const [ key, stop ] of ENTRY_STOPS) {

      ctx.evaluate("document.getElementById('km-btn').focus();");

      assert.deepEqual(step(ctx, key), { focused: stop, handled: true }, key + " from the toggle");
    }
  });

  test("from the page's body, as a Safari click leaves the focus, Down and Home enter the menu at its first stop and Up and End at its last", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    ctx.evaluate("document.activeElement?.blur();");
    await openByMouse(ctx);

    for(const [ key, stop ] of ENTRY_STOPS) {

      ctx.evaluate("document.activeElement?.blur();");

      assert.equal(ctx.evaluate("document.activeElement === document.body"), true, "precondition: the body holds the focus");
      assert.deepEqual(step(ctx, key), { focused: stop, handled: true }, key + " from the body");
    }
  });

  test("a menu holding no stop takes Down, Up, Home and End, marked handled, and moves nothing", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"em-btn\" popovertarget=\"em-menu\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"em-menu\" popover><div class=\"dropdown-divider\"></div></div></div>');");
    ctx.evaluate("document.getElementById('em-btn').focus(); document.getElementById('em-btn').click();");
    await ctx.flushAsync();

    for(const key of [ "ArrowDown", "ArrowUp", "Home", "End" ]) {

      assert.deepEqual(step(ctx, key), { focused: "em-btn", handled: true }, key + " is taken");
    }
  });

  test("a key with Alt, Control or Meta held, one an input method is composing, one already handled, or one with the focus outside the menu is left alone", async () => {

    await using ctx = await openLandingPage();

    plantKeyMenu(ctx);
    await openByKey(ctx);

    for(const init of [ "key: 'ArrowDown', altKey: true", "key: 'ArrowDown', ctrlKey: true", "key: 'ArrowDown', metaKey: true", "key: 'End', isComposing: true" ]) {

      assert.equal(press(ctx, init), false, init + " is not marked handled");
      assert.equal(focusedId(ctx), "km-a", init + " moves nothing");
    }

    ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowDown' }); event.preventDefault(); " +
      "document.activeElement.dispatchEvent(event); })();");

    assert.equal(focusedId(ctx), "km-a", "a handled key moves nothing");

    ctx.evaluate("document.getElementById('km-out').focus();");

    assert.deepEqual(step(ctx, "ArrowDown"), { focused: "km-out", handled: false }, "a focus outside the menu keeps the key");
    assert.equal(menuShown(ctx), true, "and the menu stays open");
  });

  /**
   * Plants a button outside every menu and a toggle naming its menu after it, holding a text input, a textarea, a select, a checkbox and a button, opens the
   * menu as a mouse's click does, and plants the menu's height as a browser would measure it, since the DOM lays nothing out.
   * @param ctx - The DOM test context.
   */
  function openFormMenu(ctx: DisposableDomTestContext): void {

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"fm-out\">Outside</button><div class=\"dropdown\"><button id=\"fm-btn\" " +
      "popovertarget=\"fm-menu\">Menu</button><div class=\"dropdown-menu\" id=\"fm-menu\" popover><input type=\"text\" id=\"fm-text\">" +
      "<textarea id=\"fm-area\"></textarea><select id=\"fm-select\"><option>One</option></select><input type=\"checkbox\" id=\"fm-check\">" +
      "<button id=\"fm-a\">A</button></div></div>');");
    ctx.evaluate("document.getElementById('fm-btn').dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, detail: 1 }));");
    ctx.evaluate("Object.defineProperty(document.getElementById('fm-menu'), 'clientHeight', { value: 200 });");
  }

  // Puts the focus on a control the form menu's row planted, or on the page's body for an empty id, whose own id reads empty.
  const focusOn = (ctx: DisposableDomTestContext, id: string): void => {

    ctx.evaluate((id === "") ? "document.activeElement?.blur();" : "document.getElementById('" + id + "').focus();");
  };

  // Presses a key at the focused control through press and reads whether it was marked handled, where the focus went and the form menu's scroll.
  const pressInFormMenu = (ctx: DisposableDomTestContext, init: string): { focused: string; handled: boolean; scrollTop: number } => {

    const handled = press(ctx, init);

    return { focused: focusedId(ctx), handled, scrollTop: ctx.evaluate("document.getElementById('fm-menu').scrollTop") as number };
  };

  const formMenuShown = (ctx: DisposableDomTestContext): boolean => ctx.evaluate("document.getElementById('fm-menu').matches(':popover-open')") as boolean;

  test("Page Down and Page Up from a stop, a text input, the toggle and the page's body scroll the menu down and up by its height, each marked handled and " +
    "moving no focus", async () => {

    await using ctx = await openLandingPage();

    openFormMenu(ctx);

    for(const id of [ "fm-a", "fm-text", "fm-btn", "" ]) {

      focusOn(ctx, id);

      assert.deepEqual(pressInFormMenu(ctx, "key: 'PageDown'"), { focused: id, handled: true, scrollTop: 200 }, "Page Down from '" + id + "' scrolls down a height");
      assert.deepEqual(pressInFormMenu(ctx, "key: 'PageDown'"), { focused: id, handled: true, scrollTop: 400 }, "and again");
      assert.deepEqual(pressInFormMenu(ctx, "key: 'PageUp'"), { focused: id, handled: true, scrollTop: 200 }, "Page Up from '" + id + "' scrolls up a height");
      assert.deepEqual(pressInFormMenu(ctx, "key: 'PageUp'"), { focused: id, handled: true, scrollTop: 0 }, "and again");
    }

    assert.equal(formMenuShown(ctx), true, "and the menu stays open");
  });

  test("a textarea and a select in a menu keep Page Down and Page Up as their own, unhandled, and the menu's scroll stays", async () => {

    await using ctx = await openLandingPage();

    openFormMenu(ctx);

    for(const id of [ "fm-area", "fm-select" ]) {

      focusOn(ctx, id);

      for(const key of [ "PageDown", "PageUp" ]) {

        assert.deepEqual(pressInFormMenu(ctx, "key: '" + key + "'"), { focused: id, handled: false, scrollTop: 0 }, id + " keeps " + key);
      }
    }
  });

  test("Space on the page's body is marked handled while a menu is open, moving nothing and leaving the menu open", async () => {

    await using ctx = await openLandingPage();

    openFormMenu(ctx);
    focusOn(ctx, "");

    assert.deepEqual(pressInFormMenu(ctx, "key: ' '"), { focused: "", handled: true, scrollTop: 0 });
    assert.equal(formMenuShown(ctx), true, "and the menu stays open");
  });

  test("Space on a menu's button, checkbox and text input and on its toggle is the control's, unhandled", async () => {

    await using ctx = await openLandingPage();

    openFormMenu(ctx);

    for(const id of [ "fm-a", "fm-check", "fm-text", "fm-btn" ]) {

      focusOn(ctx, id);

      assert.deepEqual(pressInFormMenu(ctx, "key: ' '"), { focused: id, handled: false, scrollTop: 0 }, id + " keeps Space");
    }
  });

  test("a paging key or Space with Alt, Control or Meta held, one an input method is composing, one already handled, one with the focus outside the menu, " +
    "or one with no menu shown is left alone", async () => {

    await using ctx = await openLandingPage();

    openFormMenu(ctx);
    focusOn(ctx, "");

    for(const key of [ "PageDown", "PageUp", " " ]) {

      for(const held of [ "altKey: true", "ctrlKey: true", "metaKey: true", "isComposing: true" ]) {

        const init = "key: '" + key + "', " + held;

        assert.deepEqual(pressInFormMenu(ctx, init), { focused: "", handled: false, scrollTop: 0 }, init + " is not marked handled and moves nothing");
      }
    }

    ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'PageDown' }); event.preventDefault(); " +
      "document.body.dispatchEvent(event); })();");

    assert.equal(ctx.evaluate("document.getElementById('fm-menu').scrollTop"), 0, "a handled key moves nothing");

    focusOn(ctx, "fm-out");

    for(const key of [ "PageDown", "PageUp", " " ]) {

      assert.deepEqual(pressInFormMenu(ctx, "key: '" + key + "'"), { focused: "fm-out", handled: false, scrollTop: 0 }, "a focus outside the menu keeps '" + key + "'");
    }

    assert.equal(formMenuShown(ctx), true, "precondition: the menu stays open through every key left alone");

    ctx.evaluate("window.harnessExports.dropdowns.close();");
    focusOn(ctx, "");

    for(const key of [ "PageDown", "PageUp", " " ]) {

      assert.deepEqual(pressInFormMenu(ctx, "key: '" + key + "'"), { focused: "", handled: false, scrollTop: 0 }, "with no menu shown, '" + key + "' is left alone");
    }
  });
});

describe("kit/tooltip: startTouchTooltip", () => {

  /**
   * Opens the landing page with the page's reading of whether its primary input can hover planted before the entry runs, every other media query answered as
   * the page answers it.
   * @param touch - Whether the primary input cannot hover, as on a touch screen.
   * @returns The page, which the caller binds with `await using`.
   */
  async function openWithPointer(touch: boolean): Promise<DisposableDomTestContext> {

    return openLandingPage({ beforeScripts: (page) => {

      page.evaluate("(() => { const matchMedia = window.matchMedia.bind(window); window.matchMedia = (query) => (query === '(hover: none)') ? " +
        "{ matches: " + String(touch) + " } : matchMedia(query); })();");
    } });
  }

  test("on a device that can hover, no tooltip element is added", async () => {

    await using ctx = await openWithPointer(false);

    assert.equal(ctx.document.querySelectorAll("." + TOUCH_TOOLTIP_CLASS).length, 0, "a device that can hover has no tooltip element");
  });

  test("on a touch device, one tooltip is appended to the body as a manual popover, closed until a hover", async () => {

    await using ctx = await openWithPointer(true);

    const tooltips = Array.from(ctx.document.querySelectorAll("." + TOUCH_TOOLTIP_CLASS), (tooltip) => ({ open: tooltip.matches(":popover-open"),
      parent: tooltip.parentElement?.tagName, popover: tooltip.getAttribute("popover") }));

    assert.deepEqual(tooltips, [{ open: false, parent: "BODY", popover: "manual" }], "a touch device has one closed manual popover for its tooltip");
  });
});

describe("kit/clipboard: copyToClipboard", () => {

  test("uses navigator.clipboard.writeText when available and shows a success toast", async () => {

    /* copyToClipboard's primary path: when navigator.clipboard.writeText is callable (secure contexts in real browsers), the helper awaits it and shows the
     * supplied successMessage as a success toast. We override navigator.clipboard with a spy that records the written text, then assert (a) the spy received
     * the right value and (b) a success toast landed.
     *
     * happy-dom provides a navigator.clipboard implementation; we override it to capture the call rather than depend on happy-dom's clipboard semantics.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );

    ctx.evaluate("window.harnessExports.copyToClipboard('hello there', 'Copied!');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessClipboardWrite"), "hello there", "clipboard.writeText should have received the supplied text");

    const container = ctx.document.getElementById("toast-container");

    assert.ok((container?.children.length ?? 0) > 0, "success toast should be appended after a successful copy");
    assert.match(container?.children[0]?.textContent ?? "", /Copied!/);
  });

  test("falls back to a hidden textarea + execCommand when navigator.clipboard.writeText is unavailable", async () => {

    /* The HTTP-without-secure-context fallback path: copyToClipboard creates a <textarea> the stylesheet holds out of sight by its class, sets its value, calls
     * .select() and document.execCommand('copy'), then removes the element. We override execCommand to capture invocation and verify the textarea is gone after
     * the call.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessExecCalls = [];" +
      "Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined });" +
      "document.execCommand = (cmd) => { window.harnessExecCalls.push(cmd); return true; };"
    );

    ctx.evaluate("window.harnessExports.copyToClipboard('fallback text', 'Fallback OK!');");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessExecCalls"), ["copy"], "execCommand should be called with 'copy' once");
    assert.ok(ctx.document.querySelector("textarea.clipboard-buffer") === null, "the temporary textarea should be removed after copying");
  });

  test("the fallback gives the focus back, unscrolled, to the control that held it before its textarea took it", async () => {

    // A browser focuses a textarea its select() selects, and the page's synthetic DOM does not, so the row wraps select() to focus first as a browser does.
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined });" +
      "document.execCommand = () => true;" +
      "(() => { const select = HTMLTextAreaElement.prototype.select; " +
      "HTMLTextAreaElement.prototype.select = function() { this.focus(); return select.call(this); }; })();" +
      "document.body.insertAdjacentHTML('beforeend', '<button id=\"cp-held\">Copy</button>'); document.getElementById('cp-held').focus();"
    );
    recordFocusCalls(ctx);
    ctx.evaluate("window.harnessExports.copyToClipboard('fallback text', 'Copied.');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement?.id"), "cp-held", "the control that held the focus holds it again");
    assert.deepEqual(takeFocusCalls(ctx).at(-1), { id: "cp-held", preventScroll: true }, "without scrolling the page");
  });
});

describe("components.shared and kit/render: channelDisplayHtml and serviceIconHtml", () => {

  test("channelDisplayHtml mode='text' returns a span with the channel name and no <img>", async () => {

    /* Text mode is the no-logo fallback: span with the textClass and the name as textContent. No image element. We verify by parsing the returned HTML into
     * a temporary container and checking child structure.
     */
    await using ctx = await openLandingPage();

    const html = ctx.evaluate("window.harnessExports.channelDisplayHtml({ logoClass: 'logo-class', logoUrl: 'https://example.test/logo.png', mode: 'text', " +
      "name: 'CNN', textClass: 'text-class' })") as string;

    assert.ok(!html.includes("<img"), "text mode should not include <img>");
    assert.match(html, /class="text-class"/);
    assert.match(html, /CNN/);
  });

  test("channelDisplayHtml mode='logo' returns an <img> with no handler attribute and a hidden text fallback span", async () => {

    /* Logo mode (default): the image is the primary element with the text span carrying the hidden attribute. The img carries no handler attribute: the
     * kit's one error listener runs it through the fallback, and since channelDisplayHtml emits no data-fallbacks attribute, a broken logo URL exhausts the
     * (empty) fallback chain immediately and reveals the hidden text span. The data-fallbacks chain itself is a property of serviceIconHtml, exercised below in the
     * "serviceIconHtml builds the apple-touch-icon and favicon fallback chain from the domain" test, not channelDisplayHtml.
     */
    await using ctx = await openLandingPage();

    const html = ctx.evaluate("window.harnessExports.channelDisplayHtml({ logoClass: 'logo-class', logoUrl: 'https://example.test/logo.png', mode: 'logo', " +
      "name: 'CNN', textClass: 'text-class' })") as string;

    assert.match(html, /<img[^>]+src="https:\/\/example\.test\/logo\.png"/);
    assert.doesNotMatch(html, /onerror=/, "the image carries no handler attribute");
    assert.match(html, /<span class="text-class" hidden>CNN<\/span>/, "text fallback span should be hidden in logo mode");
    assert.doesNotMatch(html, /\sstyle=/, "and carry no inline style");
  });

  test("channelDisplayHtml's image carries the kit's fallback marker in the logo and the both modes, so a logo that fails to load gives way to the name",
    async () => {

      // The kit's one error listener runs an image through the fallback only where the image carries the marker, so a logo without it stays a broken image.
      await using ctx = await openLandingPage();

      for(const mode of [ "both", "logo" ]) {

        const html = ctx.evaluate("window.harnessExports.channelDisplayHtml({ logoClass: 'logo-class', logoUrl: 'https://example.test/logo.png', mode: '" + mode +
          "', name: 'CNN', textClass: 'text-class' })") as string;

        assert.match(html, /<img[^>]+data-img-fallback/, mode + " mode's image carries the fallback marker");
      }
    });

  test("channelDisplayHtml falls back to text mode when logoUrl is empty even if mode='logo'", async () => {

    /* Defensive coding: an empty logoUrl with mode='logo' would otherwise produce an image with src="" which the browser fails to render. The implementation
     * folds empty logoUrl into text-mode rendering regardless of the mode parameter.
     */
    await using ctx = await openLandingPage();

    const html = ctx.evaluate("window.harnessExports.channelDisplayHtml({ logoClass: 'lc', logoUrl: '', mode: 'logo', name: 'No Logo', textClass: 'tc' })") as string;

    assert.ok(!html.includes("<img"), "empty logoUrl should suppress the <img> regardless of mode");
    assert.match(html, /No Logo/);
  });

  test("serviceIconHtml's image loads lazily in each mode, because a row Show disabled hides has no need of it yet", async () => {

    await using ctx = await openLandingPage();

    for(const mode of [ "both", "logo" ]) {

      const html = ctx.evaluate("window.harnessExports.serviceIconHtml({ domain: 'cnn.com', iconUrl: '', mode: '" + mode + "', name: 'CNN' })") as string;

      assert.match(html, /^<img loading="lazy" /, mode + " mode loads its image lazily");
    }
  });

  test("serviceIconHtml builds the apple-touch-icon and favicon fallback chain from the domain", async () => {

    /* Service icons derive their URL chain from the domain: primary src is the supplied iconUrl (or apple-touch-icon when iconUrl is unset), fallbacks are
     * apple-touch-icon and favicon.ico from the same domain. The data-fallbacks attribute is pipe-separated for the image fallback to consume.
     */
    await using ctx = await openLandingPage();

    const html = ctx.evaluate("window.harnessExports.serviceIconHtml({ domain: 'cnn.com', iconUrl: 'https://example.test/icon.png', mode: 'logo', name: 'CNN' })") as
      string;

    assert.match(html, /src="https:\/\/example\.test\/icon\.png"/, "iconUrl wins as the primary src");
    assert.match(html, /data-fallbacks="https:\/\/cnn\.com\/apple-touch-icon\.png\|https:\/\/cnn\.com\/favicon\.ico"/);
  });

  test("serviceIconHtml loads its image lazily unless the caller asks for it at once, and titles it by the label the caller gives", async () => {

    await using ctx = await openLandingPage();

    const lazy = ctx.evaluate("window.harnessExports.serviceIconHtml({ domain: 'cnn.com', iconUrl: '', mode: 'logo', name: 'CNN' })") as string;
    const eager = ctx.evaluate("window.harnessExports.serviceIconHtml({ domain: 'cnn.com', eager: true, iconUrl: '', label: 'via CNN', mode: 'logo', name: 'CNN' })") as
      string;

    assert.match(lazy, /<img loading="lazy" /, "an icon loads lazily by default");
    assert.doesNotMatch(eager, /loading=/, "and at once when the caller asks");
    assert.match(eager, /alt="via CNN" title="via CNN"/, "titled by the label the caller gives");
  });

  test("serviceIconHtml's logo mode names the service in its icon's title and alt, and holds the name's initial in a hidden tile behind it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<span id=\"logo-scope\">' + " +
      "window.harnessExports.serviceIconHtml({ domain: 'cnn.com', iconUrl: '', mode: 'logo', name: 'Hulu & Co' }) + '</span>');");

    const drawn = ctx.evaluateJson("(() => { const scope = document.getElementById('logo-scope'); const img = scope.querySelector('img'); " +
      "const tile = img.nextElementSibling; return { alt: img.getAttribute('alt'), className: tile.className, hidden: tile.hidden, " +
      "initial: tile.textContent, text: scope.querySelectorAll('.provider-icon-text').length, tileTitle: tile.getAttribute('title'), " +
      "title: img.getAttribute('title') }; })()");

    assert.deepEqual(drawn, { alt: "Hulu & Co", className: "provider-icon-tile", hidden: true, initial: "H", text: 0, tileTitle: "Hulu & Co", title: "Hulu & Co" });
  });

  test("serviceIconHtml's logo mode draws a service with no domain as its initial in a tile titled with the name, where 'both' mode draws the name", async () => {

    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("window.harnessExports.serviceIconHtml({ domain: '', iconUrl: '', mode: 'logo', name: '&Co' })"),
      "<span class=\"provider-icon-tile\" title=\"&amp;Co\">&amp;</span>", "the initial and the title are escaped as the name is");
    assert.equal(ctx.evaluate("window.harnessExports.serviceIconHtml({ domain: '', iconUrl: '', mode: 'both', name: 'Hulu' })"),
      "<span class=\"provider-icon-text\">Hulu</span>");
  });

  test("serviceIconHtml's tile holds the first character a person reads in the name, a flag, a joined emoji or a letter with its combining mark whole, and " +
    "nothing for an empty name", async () => {

    // Each name after the plain one opens on a character its code units or its code points split: the row's flag is two regional indicators, its joined emoji
    // is a person and a computer with a zero-width joiner between them, and the e carries a combining acute accent of its own.
    await using ctx = await openLandingPage();

    const names = [ "Sling", "\u{1F1FA}\u{1F1F3} News", "\u{1F9D1}\u200D\u{1F4BB} Tech", "e\u0301clair", "" ];
    const initials = ctx.evaluateJson("(" + JSON.stringify(names) + ").map((name) => { const holder = document.createElement('span'); " +
      "holder.innerHTML = window.harnessExports.serviceIconHtml({ domain: '', iconUrl: '', mode: 'logo', name }); " +
      "return holder.querySelector('.provider-icon-tile').textContent; })");

    assert.deepEqual(initials, [ "S", "\u{1F1FA}\u{1F1F3}", "\u{1F9D1}\u200D\u{1F4BB}", "e\u0301", "" ], "each tile holds the name's first whole character");
  });
});

describe("kit/render: the image fallback", () => {

  test("advances through the data-fallbacks chain on successive errors", async () => {

    /* The kit's one error listener runs a marked image that fails to load through the fallback, which reads the pipe-separated URL list from data-fallbacks,
     * indexes by data-fb-idx, and rotates src + idx on each error. The first error swaps to fallback[0] and bumps idx to 1; the second swaps to fallback[1] and
     * bumps idx to 2; etc. Each error is an error event dispatched on the image, as the browser dispatches one when a load fails.
     *
     * We assert on the literal stored src via getAttribute("src") rather than the .src property because happy-dom mirrors browsers in resolving .src to an
     * absolute URL against the document base. The DOM literal value is what the production code wrote.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<img id=\"fb-img\" src=\"original.png\" data-fallbacks=\"a.png|b.png\" data-img-fallback>');"
    );

    ctx.evaluate("document.getElementById('fb-img').dispatchEvent(new Event('error'));");

    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("src"), "a.png", "the first error should switch src to fallback[0]");
    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("data-fb-idx"), "1");

    ctx.evaluate("document.getElementById('fb-img').dispatchEvent(new Event('error'));");

    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("src"), "b.png");
    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("data-fb-idx"), "2");
  });

  test("hides the image and reveals the hidden sibling when the fallback chain is exhausted", async () => {

    /* End-of-chain behavior: the image takes the hidden attribute, and the next sibling, which logo-mode rendering hid by the same attribute, is revealed by its
     * removal, so it takes its own class's display: a channel's text reads inline as a span does, and a service's tile keeps its icon box. The error is an error
     * event dispatched on the marked image.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"fb-wrap\"><img id=\"fb-img2\" src=\"orig.png\" data-fallbacks=\"\" data-fb-idx=\"0\" " +
      "data-img-fallback><span class=\"sib\" hidden>name</span></span>');"
    );

    ctx.evaluate("document.getElementById('fb-img2').dispatchEvent(new Event('error'));");

    assert.equal(ctx.evaluate("document.getElementById('fb-img2').hidden"), true, "image should be hidden when fallbacks exhausted");
    assert.equal(ctx.evaluate("document.querySelector('#fb-wrap .sib').hidden"), false, "the hidden sibling should be revealed");
  });

  test("reveals a service icon's initial tile once every fallback fails, the tile keeping its own class's display", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<style>.provider-icon-tile { display: inline-flex; }</style><span id=\"tile-scope\">' + " +
      "window.harnessExports.serviceIconHtml({ domain: 'cnn.com', iconUrl: 'https://example.test/icon.png', mode: 'logo', name: 'Hulu' }) + '</span>');");

    // The icon URL is followed by the touch icon and the favicon, so the third failure exhausts the chain. Each failure is an error event on the icon.
    for(let failure = 0; failure < 3; failure++) {

      assert.equal(ctx.evaluate("document.querySelector('#tile-scope .provider-icon-tile').hidden"), true, "the tile stays hidden while a fallback remains");
      ctx.evaluate("document.querySelector('#tile-scope img').dispatchEvent(new Event('error'));");
    }

    assert.equal(ctx.evaluate("document.querySelector('#tile-scope img').hidden"), true, "the icon hides");
    assert.equal(ctx.evaluate("document.querySelector('#tile-scope .provider-icon-tile').hidden"), false, "the tile is revealed");
    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('#tile-scope .provider-icon-tile')).display"), "inline-flex", "so it takes its class's box");
  });

  test("an image the kit did not mark is left as the browser shows it when it fails to load", async () => {

    /* The fallback runs only the marked images, those the channel display and the service renderer draw, so an image rendered unmarked, as the page's own logo
     * is, keeps the browser's broken image. The unmarked image carries a fallback list and a hidden sibling, so a listener that ran every failing image would move
     * the image and reveal its sibling, and a marked image beside it shows the listener is running.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"plain-wrap\"><img id=\"plain-img\" src=\"orig.png\" data-fallbacks=\"a.png\">" +
      "<span class=\"sib\" hidden>name</span></span><img id=\"marked-img\" src=\"orig.png\" data-fallbacks=\"a.png\" data-img-fallback>');"
    );

    ctx.evaluate("document.getElementById('marked-img').dispatchEvent(new Event('error'));");

    assert.equal(ctx.document.getElementById("marked-img")?.getAttribute("src"), "a.png", "precondition: a marked image runs through its fallback");

    ctx.evaluate("document.getElementById('plain-img').dispatchEvent(new Event('error'));");

    assert.deepEqual(ctx.evaluateJson("(() => { const img = document.getElementById('plain-img'); return { hidden: img.hidden, " +
      "index: img.getAttribute('data-fb-idx'), sibling: document.querySelector('#plain-wrap .sib').hidden, src: img.getAttribute('src') }; })()"),
    { hidden: false, index: null, sibling: true, src: "orig.png" }, "the unmarked image keeps its address, its display and its hidden sibling");
  });
});

describe("kit/render: processServiceDisplays", () => {

  test("renders every .provider-display element via serviceIconHtml and marks them processed", async () => {

    /* processServiceDisplays walks the DOM, transforms each .provider-display into a logo+text rendering, and stamps data-processed='1' to prevent
     * re-processing on subsequent calls. We seed three elements (in a scoped container so we can query only our fixture, not the production-page-rendered
     * .provider-display elements that already exist), run the processor, and confirm every one carries the post-process marker and an inserted <img> for the
     * service icon.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"psd-scope\">' + " +
      "'<span class=\"provider-display\" data-domain=\"a.com\">A</span>' + " +
      "'<span class=\"provider-display\" data-domain=\"b.com\">B</span>' + " +
      "'<span class=\"provider-display\" data-domain=\"c.com\">C</span>' + " +
      "'</div>');"
    );

    ctx.evaluate("window.harnessExports.processServiceDisplays();");

    const elems = ctx.document.querySelectorAll("#psd-scope .provider-display");

    assert.equal(elems.length, 3, "fixture should have exactly three scoped .provider-display elements");

    for(const el of elems) {

      assert.equal(el.getAttribute("data-processed"), "1", "every element should carry the data-processed marker");
      assert.ok(el.querySelector("img"), "every processed element should contain an <img>");
    }
  });

  test("skips elements that already carry data-processed='1' (repeat-safe)", async () => {

    /* Repeated calls must be safe (a no-op on already-processed elements) because processServiceDisplays is called on every relevant DOM mutation. If it did
     * not skip elements already marked processed, repeated calls would re-render the entire list every time, bloating the DOM and clobbering any in-flight
     * image loads. We pre-mark one element processed and confirm it is left untouched.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<span class=\"provider-display\" data-domain=\"x.com\" data-processed=\"1\">PRE-MARKED</span>');"
    );

    ctx.evaluate("window.harnessExports.processServiceDisplays();");

    const elem = ctx.document.querySelector(".provider-display[data-domain=\"x.com\"]");

    assert.ok(elem, "pre-marked fixture element should exist");
    assert.equal(elem.textContent, "PRE-MARKED", "pre-marked element should be left untouched (no img injected)");
    assert.ok(elem.querySelector("img") === null);
  });
});

describe("kit/modal: modalDialog", () => {

  /**
   * Inserts a dialog of the shell's shape at the end of the body, its X the control its Escape presses and counting the clicks that reach it, so a row can tell
   * Escape reached the X.
   * @param ctx - The DOM test context.
   * @param id - The dialog's id.
   * @param content - The markup of its content.
   */
  function seedModal(ctx: DisposableDomTestContext, id: string, content = ""): void {

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '" +
      "<dialog id=\"" + id + "\" class=\"wizard-modal\" closedby=\"none\">" +
      "<div class=\"wizard-header\"><button class=\"wizard-close\" id=\"" + id + "-x\" " + DIALOG_ESCAPE_ATTRIBUTE + ">X</button></div>" +
      "<div class=\"wizard-content\">" + content + "</div></dialog>');" +
      "window.harnessXClicks = window.harnessXClicks || {}; window.harnessXClicks['" + id + "'] = 0;" +
      "document.getElementById('" + id + "-x').addEventListener('click', () => { window.harnessXClicks['" + id + "']++; });");
  }

  const activeId = (ctx: DisposableDomTestContext): string => ctx.evaluate("document.activeElement ? document.activeElement.id : ''") as string;

  test("open shows the modal with the focus on its content; close hides it and gives the focus to the opener", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1", "<input id=\\\"m1-first\\\">");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('opener') });");

    assert.equal(dialogOpen(ctx, "m1"), true);
    assert.equal(activeId(ctx), "m1-first", "the first control in the content takes the focus ahead of the X");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m1'));");

    assert.equal(dialogOpen(ctx, "m1"), false);
    assert.equal(activeId(ctx), "opener");
  });

  test("a modal with no control in its content focuses its first control", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "m1-x");
  });

  test("a repeat open keeps the opener it has, and a close with none open changes nothing", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1", "<input id=\\\"m1-first\\\">");
    seedModal(ctx, "m2");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener-a\">A</button><button id=\"opener-b\">B</button>');");
    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m2'));");

    assert.equal(dialogOpen(ctx, "m2"), false, "a close with none open leaves the modal as it was");

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('opener-a') });");
    ctx.evaluate("document.getElementById('m1-x').focus();");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('opener-b') });");

    assert.equal(activeId(ctx), "m1-x", "a repeat open moves no focus");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m2'));");

    assert.equal(dialogOpen(ctx, "m1"), true, "closing a modal that is not open leaves the open one");
    assert.equal(activeId(ctx), "m1-x", "and the focus");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "opener-a", "the first open's opener stands");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "opener-a", "a second close changes nothing");
  });

  test("a dialog a menu's item opens gives the focus on its close to that menu's toggle, because the menu has hidden the item", async () => {

    // The item opens the dialog from itself, its own action running before its menu hides, and the dialog's open closes the menus first.
    await using ctx = await openLandingPage();

    seedModal(ctx, "m1", "<input id=\\\"m1-first\\\">");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"dm-btn\" popovertarget=\"dm-menu\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"dm-menu\" popover><button id=\"dm-item\">Open</button></div></div>');");
    ctx.evaluate("document.getElementById('dm-btn').focus(); document.getElementById('dm-btn').click();");
    await ctx.flushAsync();

    assert.equal(activeId(ctx), "dm-item", "precondition: a key opened the menu onto its item");

    ctx.evaluate("window.harnessExports.dropdowns.close(); " +
      "window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('dm-item') });");
    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "dm-btn", "the dialog's close lands on the menu's toggle");
  });

  test("an Escape after a menu has closed is the served dialog's, so it reaches the dialog's X", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1", "<input id=\\\"m1-first\\\">");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"de-btn\" popovertarget=\"de-menu\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"de-menu\" popover><button id=\"de-item\">Open</button></div></div>');");
    ctx.evaluate("document.getElementById('de-btn').focus(); document.getElementById('de-btn').click();");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.dropdowns.close(); " +
      "window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('de-item') });");

    assert.equal(activeId(ctx), "m1-first", "precondition: the dialog holds the focus");

    press(ctx, "key: 'Escape'");

    assert.equal(ctx.evaluate("window.harnessXClicks.m1"), 1, "the Escape reaches the dialog's X");
  });

  test("an opener that left the page with nothing in its place gets no focus", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.harnessOpener = document.getElementById('opener'); " +
      "window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: window.harnessOpener });");
    ctx.evaluate("window.harnessOpener.remove(); window.harnessExports.modalDialog.close(document.getElementById('m1'));");

    assert.notEqual(activeId(ctx), "opener");
    assert.equal(dialogOpen(ctx, "m1"), false, "the close still lands");
  });

  test("Escape clicks the X, unless a control already handled it or an input method is composing, and a modal with no X keeps it to itself", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1", "<input id=\\\"a\\\">");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    press(ctx, "key: 'Escape', isComposing: true");

    assert.equal(ctx.evaluate("window.harnessXClicks.m1"), 0, "a composing Escape is the input method's");

    ctx.evaluate("document.getElementById('a').addEventListener('keydown', (event) => { event.preventDefault(); }, { once: true });");
    press(ctx, "key: 'Escape'");

    assert.equal(ctx.evaluate("window.harnessXClicks.m1"), 0, "a handled Escape is the control's");

    press(ctx, "key: 'Escape'");

    assert.equal(ctx.evaluate("window.harnessXClicks.m1"), 1, "any other Escape is the X");

    press(ctx, "key: 'Enter'");

    assert.equal(ctx.evaluate("window.harnessXClicks.m1"), 1, "no other key reaches the X");

    ctx.evaluate("document.getElementById('m1-x').remove();");

    assert.equal(press(ctx, "key: 'Escape'"), false, "with no X Escape does nothing");
    assert.equal(dialogOpen(ctx, "m1"), true, "and the modal stays");
  });

  test("a modal in a hidden tab shows and holds the focus and the keys only once tabactivated finds its tab shown, and hiding the tab again closes it until " +
    "the tab returns", async () => {

    await using ctx = await openLandingPage();

    const clicks = "document.querySelector('#setup-modal .wizard-close')";

    // The X counts its clicks in place of the setup wizard's close, which the page's wizard wires to it as it starts, so the modal a press reaches stays open: a
    // copy of the X, which carries none of the X's listeners, takes its place and counts each click.
    ctx.evaluate("window.harnessX = 0; (() => { const copy = " + clicks + ".cloneNode(true); copy.onclick = () => { window.harnessX++; }; " + clicks +
      ".replaceWith(copy); })();");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('setup-modal'));");

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "the open waits while the served page's Overview shows");
    assert.equal(ctx.evaluate("document.getElementById('setup-modal').contains(document.activeElement)"), false, "and no focus");
    assert.equal(press(ctx, "key: 'Escape'"), false, "Escape on the Overview is not the wizard's");
    assert.equal(ctx.evaluate("window.harnessX"), 0, "so the hidden X is not clicked");

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
    ctx.evaluate("document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: 'channels' } }));");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "the shown tab shows the modal");
    assert.equal(ctx.evaluate("document.getElementById('setup-modal').contains(document.activeElement)"), true, "and the focus");
    assert.equal(press(ctx, "key: 'Escape'"), true, "and the keys");
    assert.equal(ctx.evaluate("window.harnessX"), 1);

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'overview');");
    ctx.evaluate("document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: 'overview' } }));");

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "a browser Back that hides the tab closes the modal");
    assert.equal(press(ctx, "key: 'Escape'"), false, "and lets go of the keys");

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
    ctx.evaluate("document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: 'channels' } }));");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "the modal stays on the stack for its tab's return");
  });

  test("a subtab switch re-reads the served modal, so a modal in a hidden subtab holds nothing", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('setup-modal'));");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "precondition: the Channels subtab shows the wizard");

    ctx.evaluate("window.harnessSwitch = window.harnessExports.createSubtabSwitch({ buttonClass: 'channels-subtab-btn', " +
      "buttonAttribute: 'data-channels-subtab', parent: 'channels', storageKey: 'harness-subtab', attribute: 'data-active-channels-subtab' });");
    ctx.evaluate("window.harnessSwitch('custom-profiles', false);");

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "a hidden subtab's modal closes");

    ctx.evaluate("window.harnessSwitch('channels', false);");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "and shows again when its subtab shows");
  });

  test("the login box over Browse is the served modal: the keys are the box's, and closing it serves Browse again with the focus on the box's opener", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<button id=\"card-login\" type=\"button\">Log in</button>';");
    ctx.evaluate("window.harnessX = 0; document.querySelector('#browse-modal .wizard-close').addEventListener('click', () => { window.harnessX++; });");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('browse-modal'));");

    assert.equal(activeId(ctx), "card-login", "Browse's content takes the first focus");

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('login-modal'), { opener: document.getElementById('card-login') });");

    assert.equal(ctx.evaluate("document.getElementById('login-modal').contains(document.activeElement)"), true, "the box takes the focus");
    assert.equal(press(ctx, "key: 'Escape'"), false, "the box has no X, so Escape stays its own");
    assert.equal(ctx.evaluate("window.harnessX"), 0, "and it never reaches Browse's X beneath it");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('login-modal'));");

    assert.equal(activeId(ctx), "card-login", "the focus returns to the card's Log in");
    assert.equal(press(ctx, "key: 'Escape'"), true, "and Browse, served again, takes the keys");
    assert.equal(ctx.evaluate("window.harnessX"), 1);
  });

  test("a modal closing beneath the served one takes no focus from it", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "low");
    seedModal(ctx, "high");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('low'), { opener: document.getElementById('opener') });");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('high'));");

    assert.equal(activeId(ctx), "high-x");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('low'));");

    assert.equal(activeId(ctx), "high-x", "the served modal keeps the focus");
  });

  test("a dialog whose content holds no control opens on its X, ahead of a shown primary button in its footer", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.getElementById('m1').insertAdjacentHTML('beforeend', '<div class=\"wizard-buttons\">" +
      "<button class=\"btn btn-primary\" id=\"m1-go\">Go</button></div>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "m1-x");
  });

  /**
   * Draws a modal's content anew once it is open, as a read that lands after the open does, and has the modal place the focus as each such draw asks it to.
   * @param ctx - The DOM test context.
   * @param id - The modal's id.
   * @param content - The content's new markup.
   */
  function drawLate(ctx: DisposableDomTestContext, id: string, content: string): void {

    ctx.evaluate("document.querySelector('#" + id + " .wizard-content').innerHTML = '" + content + "'; " +
      "window.harnessExports.modalDialog.focusContent(document.getElementById('" + id + "'));");
  }

  test("a dialog opened on content holding no control focuses its X, and a control its content draws once open takes the focus from it", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1", "<div class=\\\"wizard-spinner\\\">Loading.</div>");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "m1-x", "precondition: the first focus falls to the X");

    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\">");

    assert.equal(activeId(ctx), "m1-list", "the content drawn after the open takes the focus");
  });

  test("a focus a person moves off the X before the content draws stays where they put it, and one brought back to the X after that draw stays too", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.getElementById('m1').insertAdjacentHTML('beforeend', '<div class=\"wizard-buttons\">" +
      "<button class=\"btn btn-secondary\" id=\"m1-cancel\">Cancel</button></div>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");
    ctx.evaluate("document.getElementById('m1-cancel').focus();");
    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\">");

    assert.equal(activeId(ctx), "m1-cancel", "a focus moved to another stop stays there");

    ctx.evaluate("document.getElementById('m1-x').focus();");
    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\"><input id=\\\"m1-more\\\">");

    assert.equal(activeId(ctx), "m1-x", "and a focus brought back to the X stays there at the next draw");
  });

  test("a dialog closed and opened again on content holding a control takes its first focus there, and keeps a focus then moved to its X at a later draw", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('opener') });");

    assert.equal(activeId(ctx), "m1-x", "precondition: the first open falls back to the X");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m1'));");
    ctx.evaluate("document.querySelector('#m1 .wizard-content').innerHTML = '<input id=\"m1-list\">'; " +
      "window.harnessExports.modalDialog.open(document.getElementById('m1'), { opener: document.getElementById('opener') });");

    assert.equal(activeId(ctx), "m1-list", "the open again focuses its content's first control");

    ctx.evaluate("document.getElementById('m1-x').focus();");
    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\">");

    assert.equal(activeId(ctx), "m1-x", "and a focus moved to the X stays there at the next draw");
  });

  test("a dialog served above one whose first focus fell to its X never reads its own X as that fallback", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "low");
    seedModal(ctx, "high", "<input id=\\\"high-first\\\">");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('low'));");

    assert.equal(activeId(ctx), "low-x", "precondition: the dialog beneath falls back to its X");

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('high'));");
    ctx.evaluate("document.getElementById('high-x').focus();");
    drawLate(ctx, "high", "<input id=\\\"high-first\\\">");

    assert.equal(activeId(ctx), "high-x", "a focus moved to the served dialog's X stays there at its next draw");
  });

  test("a person who tabs off the X and back before the content draws keeps the focus on the X", async () => {

    // The synthetic DOM moves no focus for a Tab, so the row sends the key the modal reads and then moves the focus as a browser would have.
    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.getElementById('m1').insertAdjacentHTML('beforeend', '<div class=\"wizard-buttons\">" +
      "<button class=\"btn btn-secondary\" id=\"m1-cancel\">Cancel</button></div>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "m1-x", "precondition: the first focus falls to the X");

    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Tab' }));");
    ctx.evaluate("document.getElementById('m1-cancel').focus();");
    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Tab' }));");
    ctx.evaluate("document.getElementById('m1-x').focus();");
    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\">");

    assert.equal(activeId(ctx), "m1-x", "the focus a person brought back to the X by key stays there as the content draws");
  });

  test("a fallback whose content still holds no control stays ahead of a shown primary button", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.getElementById('m1').insertAdjacentHTML('beforeend', '<div class=\"wizard-buttons\">" +
      "<button class=\"btn btn-primary\" id=\"m1-next\">Next</button></div>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "m1-x", "precondition: the first focus falls to the X, ahead of the primary button");

    drawLate(ctx, "m1", "<p>Nothing to show.</p>");

    assert.equal(activeId(ctx), "m1-x", "a draw holding no control leaves the focus on the X");
  });

  test("a fallback is forgotten once the content takes the focus from it, so a focus then brought back to the X stays at a later draw", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");
    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\">");

    assert.equal(activeId(ctx), "m1-list", "precondition: the content takes the focus from the X");

    ctx.evaluate("document.getElementById('m1-x').focus();");
    drawLate(ctx, "m1", "<input id=\\\"m1-list\\\">");

    assert.equal(activeId(ctx), "m1-x", "the X is no fallback once the focus was placed, so a focus brought back to it stays");
  });

  /**
   * Reads the ids of the dialogs the top layer holds, lowest first, as the stand-in holds the layer.
   * @param ctx - The DOM test context.
   * @returns The ids.
   */
  const layerDialogs = (ctx: DisposableDomTestContext): string[] => readTopLayer(ctx.document).elements.filter((element) => element.tagName === "DIALOG")
    .map((element) => element.id);

  /**
   * Shows the Channels tab on one of its subtabs and has the stack read the page, as the subtab switch does.
   * @param ctx - The DOM test context.
   * @param subtab - The subtab.
   */
  const showSubtab = (ctx: DisposableDomTestContext, subtab: string): void => {

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels'); " +
      "document.documentElement.setAttribute('data-active-channels-subtab', '" + subtab + "'); window.harnessExports.modalDialog.refresh();");
  };

  test("a dialog that returns beneath another stays beneath it: the dialogs above close and show again in the stack's order", async () => {

    await using ctx = await openLandingPage();

    showSubtab(ctx, "channels");
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<button id=\"card-login\" type=\"button\">Log in</button>';");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('browse-modal'));");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('login-modal'), { opener: document.getElementById('card-login') });");

    assert.deepEqual(layerDialogs(ctx), [ "browse-modal", "login-modal" ], "precondition: the login box stands over Browse");

    showSubtab(ctx, "custom-profiles");

    assert.deepEqual(layerDialogs(ctx), ["login-modal"], "Browse closes with its subtab and the page-level box stays");

    ctx.evaluate("document.querySelector('#login-modal .btn-primary').focus();");
    showSubtab(ctx, "channels");

    assert.deepEqual(layerDialogs(ctx), [ "browse-modal", "login-modal" ], "Browse returns beneath the box");
    assert.equal(press(ctx, "key: 'Escape'"), false, "the box holds the keys, its Escape reaching no X beneath it");
  });

  test("a dialog's show marks its entrance, and a dialog closed and shown again only to keep the stack's order carries no mark, while the one returning beneath " +
    "it does", async () => {

    await using ctx = await openLandingPage();

    // Whether Browse and the login box each carry the entrance mark the stylesheet fades a dialog in by.
    const marks = (): { box: boolean; browse: boolean } => ({ box: ctx.document.getElementById("login-modal")?.classList.contains(DIALOG_ENTRANCE_CLASS) ?? false,
      browse: ctx.document.getElementById("browse-modal")?.classList.contains(DIALOG_ENTRANCE_CLASS) ?? false });

    showSubtab(ctx, "channels");
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<button id=\"card-login\" type=\"button\">Log in</button>';");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('browse-modal'));");

    const opened = marks();

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('login-modal'), { opener: document.getElementById('card-login') });");

    const above = marks();

    showSubtab(ctx, "custom-profiles");
    showSubtab(ctx, "channels");

    assert.deepEqual(layerDialogs(ctx), [ "browse-modal", "login-modal" ], "precondition: Browse returns beneath the box");
    assert.deepEqual({ above, opened, returned: marks() }, { above: { box: true, browse: true }, opened: { box: false, browse: true },
      returned: { box: false, browse: true } }, "each open marks its dialog's entrance, and on the return Browse is marked while the box, which never left the " +
      "screen, is not");
  });

  test("a question shows only while the dialog that asked it does, above it, and closes before it", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    showSubtab(ctx, "channels");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('browse-modal'));");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'), { owner: document.getElementById('browse-modal') });");

    assert.deepEqual(layerDialogs(ctx), [ "browse-modal", "m1" ], "precondition: the question stands over its asker");

    showSubtab(ctx, "custom-profiles");

    assert.deepEqual(layerDialogs(ctx), [], "the page-level question hides with its asker");
    assert.equal(ctx.evaluate("window.harnessExports.modalDialog.isServing()"), false, "and no dialog is served");

    showSubtab(ctx, "channels");

    assert.deepEqual(layerDialogs(ctx), [ "browse-modal", "m1" ], "both return, the question above");
    assert.equal(activeId(ctx), "m1-x", "the question takes its first focus");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('browse-modal'));");

    assert.deepEqual(layerDialogs(ctx), [], "closing the asker closes its question first");

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('browse-modal'));");

    assert.deepEqual(layerDialogs(ctx), ["browse-modal"], "and the question left the stack with it");
  });

  test("the stack prevents the cancel of every dialog it holds, and leaves another dialog's cancel alone", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    seedModal(ctx, "m2");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    const cancelled = (id: string): boolean => ctx.evaluate("(() => { const event = new Event('cancel', { cancelable: true }); " +
      "document.getElementById('" + id + "').dispatchEvent(event); return event.defaultPrevented; })()") as boolean;

    assert.equal(cancelled("m1"), true, "a close request never closes a dialog the stack holds");
    assert.equal(cancelled("m2"), false, "a dialog the stack does not hold keeps its own cancel");
    assert.equal(dialogOpen(ctx, "m1"), true, "and the held dialog stays open");
  });

  test("a dialog's show closes the menus first, each menu's hook running", async () => {

    await using ctx = await openLandingPage();

    seedModal(ctx, "m1");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown\"><button id=\"ds-btn\" popovertarget=\"ds-menu\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"ds-menu\" popover><button id=\"ds-item\">Item</button></div></div>');");
    ctx.evaluate("window.harnessHooks = 0; window.harnessExports.dropdowns.register('ds-menu', { beforeHide: () => { window.harnessHooks++; } }); " +
      "document.getElementById('ds-btn').click();");

    assert.equal(ctx.evaluate("document.querySelectorAll('.dropdown-menu:popover-open').length"), 1, "precondition: the menu shows");

    ctx.evaluate("window.harnessHooks = 0; window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(ctx.evaluate("document.querySelectorAll('.dropdown-menu:popover-open').length"), 0, "the menu closes");
    assert.ok((ctx.evaluate("window.harnessHooks") as number) > 0, "and its hook runs as it does on every close");
    assert.equal(dialogOpen(ctx, "m1"), true, "then the dialog shows");
  });

  test("the toast host stands in the served dialog as its last child, above it, and on the body with none; a moved toast keeps its place, a leaving one goes",
    async () => {

      await using ctx = await openLandingPage();

      // Where the host stands, the body or a dialog it is the last child of, whether it shows, and whether it is the top of the layer.
      const host = (): { holder: string; open: boolean; top: boolean } => {

        const element = ctx.document.getElementById("toast-container");
        const parent = element?.parentElement;
        const holder = (parent?.tagName === "BODY") ? "body" : ((parent?.lastElementChild === element) ? parent.id : "");

        return { holder, open: element?.matches(":popover-open") ?? false, top: readTopLayer(ctx.document).elements.at(-1) === element };
      };

      seedModal(ctx, "m1");
      seedModal(ctx, "m2");
      ctx.evaluate("window.harnessExports.showToast('Standing', { duration: 0 }); " +
        "window.harnessExports.dismissToast(window.harnessExports.showToast('Leaving', { duration: 0 }));");

      assert.deepEqual(host(), { holder: "body", open: true, top: true }, "a toast shows the host on the body");

      ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m1'));");

      assert.deepEqual(host(), { holder: "m1", open: true, top: true }, "the served dialog holds the host as its last child, shown above it");
      assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => [ toast.firstChild.textContent, " +
        "toast.classList.contains('" + TOAST_SHOWN_CLASS + "') ])"), [[ "Standing", true ]], "the standing toast moves with no second entrance, and the leaving one " +
        "goes");

      ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('m2'));");

      assert.deepEqual(host(), { holder: "m2", open: true, top: true }, "a dialog served above takes the host");

      ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m2'));");

      assert.deepEqual(host(), { holder: "m1", open: true, top: true }, "the dialog served again takes it back");

      ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('m1'));");

      assert.deepEqual(host(), { holder: "body", open: true, top: true }, "and the body holds it with no dialog served");
    });

  test("a dialog that leaves the page with its section leaves the stack, and a toast shown before the stack reads the page puts the host back on the body", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"section\"></div>');");
    seedModal(ctx, "m1");
    ctx.evaluate("document.getElementById('section').append(document.getElementById('m1')); " +
      "window.harnessExports.modalDialog.open(document.getElementById('m1'));");

    assert.equal(ctx.evaluate("document.getElementById('toast-container').parentElement.id"), "m1", "precondition: the served dialog holds the host");

    ctx.evaluate("document.getElementById('section').remove();");

    assert.equal(ctx.evaluate("window.harnessExports.showToast('After the rewrite', { duration: 0 }) !== null"), true, "the toast is shown");
    assert.equal(ctx.evaluate("document.getElementById('toast-container').parentElement === document.body"), true, "on the body");

    ctx.evaluate("window.harnessExports.modalDialog.refresh();");

    assert.equal(ctx.evaluate("window.harnessExports.modalDialog.isServing()"), false, "the stack lets the dialog go");
    assert.deepEqual(layerDialogs(ctx), [], "and shows it nowhere");
  });
});

describe("kit/wizard: createWizardController", () => {

  /**
   * Inserts a minimal wizard modal DOM into the page so the controller has elements to bind against. Mirrors the structural layout that generateWizardModal
   * produces, the steps it renders being the ones the controller counts: each step a disabled button, the first active and current, and the content its
   * wizard-content area. Each test calls this with its own modal id so multiple modals can coexist without selector collisions.
   */
  function seedWizardDom(ctx: DisposableDomTestContext, id: string, steps: number): void {

    const stepsHtml: string[] = [];

    for(let i = 1; i <= steps; i++) {

      stepsHtml.push("<button type=\"button\" class=\"wizard-step" + ((i === 1) ? " active" : "") + "\" data-step=\"" + String(i) + "\"" +
        ((i === 1) ? " aria-current=\"step\"" : "") + " disabled><span class=\"step-circle\">" + String(i) + "</span></button>");
    }

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '" +
      "<dialog id=\"" + id + "\">" +
      "<div class=\"wizard-steps\" id=\"" + id + "-steps\">" + stepsHtml.join("") + "</div>" +
      "<div class=\"wizard-content\" id=\"" + id + "-content\"></div>" +
      "<div id=\"" + id + "-error\" hidden></div>" +
      "<button data-wizard-role=\"back\" id=\"" + id + "-back\">Back</button>" +
      "<button data-wizard-role=\"next\" id=\"" + id + "-next\">Next</button>" +
      "<button class=\"wizard-close\" id=\"" + id + "-x\">X</button>" +
      "</dialog>');"
    );
  }

  test("open renders before it shows the modal, so the first focus lands on the rendered step", async () => {

    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizF", 2);

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button id=\"wizF-opener\">Open</button>');" +
      "window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizF-content', errorId: 'wizF-error', modalId: 'wizF'," +
      "  onRender: (s) => { document.getElementById('wizF-content').innerHTML = '<input id=\"wizF-field-' + s + '\">'; }," +
      "  onValidate: () => '', signal: window.harnessExports.pageController.signal " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open({ opener: document.getElementById('wizF-opener') });");

    assert.equal(ctx.evaluate("document.activeElement.id"), "wizF-field-1", "the rendered step's control holds the focus");
    assert.equal(dialogOpen(ctx, "wizF"), true);

    ctx.evaluate("window.harnessCtrl.close();");

    assert.equal(dialogOpen(ctx, "wizF"), false);
    assert.equal(ctx.evaluate("document.activeElement.id"), "wizF-opener", "the close gives the focus to the opener the open passed");
  });

  test("open displays the modal, renders step 1, and back/next/goToStep navigate between steps", async () => {

    /* Lifecycle: open shows the modal, render fires for step 1, getStep returns 1. next advances to step 2 (validation passes by default). back returns to
     * step 1. We capture the rendered step number via the onRender callback so the test can verify the rendering observer fired with the correct step.
     *
     * next() and goToStep() are async (validateAndAdvance is wrapped in async even when onValidate is sync). We flushAsync after each transition so the
     * sandbox's microtask queue settles before the next assertion runs.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizA", 3);

    ctx.evaluate(
      "window.harnessRendered = []; window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizA-content', errorId: 'wizA-error', modalId: 'wizA'," +
      "  onRender: (s) => { window.harnessRendered.push(s); }," +
      "  onValidate: () => '', signal: window.harnessExports.pageController.signal " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1);
    assert.equal(dialogOpen(ctx, "wizA"), true);

    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();
    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 2);

    ctx.evaluate("window.harnessCtrl.back();");
    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1);

    assert.deepEqual(ctx.evaluateJson("window.harnessRendered"), [ 1, 2, 1 ], "onRender should fire for every step transition");
  });

  test("next blocks advancement when onValidate returns a non-empty error string", async () => {

    /* Validation gate: returning a truthy string from onValidate should keep currentStep where it was and surface the error via setError. We attempt to
     * advance, confirm step stays at 1, and confirm the error display shows the validation message.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizB", 2);

    ctx.evaluate(
      "window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizB-content', errorId: 'wizB-error', modalId: 'wizB'," +
      "  onRender: () => {}, onValidate: () => 'Required field missing', signal: window.harnessExports.pageController.signal " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");
    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1, "step should not advance when onValidate returns an error");

    const errEl = ctx.document.getElementById("wizB-error");

    assert.equal(errEl?.textContent, "Required field missing");
    assert.equal(ctx.evaluate("document.getElementById('wizB-error').hidden"), false, "error display should be visible");
  });

  test("a step's error sentence is spoken at high priority on its error line as it shows, and the clearing each render makes says nothing", async () => {

    /* The announcer's stand-in records each announcement with the element it was made on, so the row reads the ones made on the step's error line: none as the
     * open's render clears it, the refusal once Next is refused, and nothing more as Next goes on and the next step's render clears it again.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizS", 2);
    ctx.evaluate(
      "window.harnessRefusal = 'Required field missing'; window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizS-content', errorId: 'wizS-error', modalId: 'wizS'," +
      "  onRender: () => {}, onValidate: () => window.harnessRefusal, signal: window.harnessExports.pageController.signal " +
      "});"
    );

    // What has been spoken on the step's error line, in order.
    const spoken = (): { priority: string; words: string }[] => readTopLayer(ctx.document).announcements
      .filter(({ target }) => target === ctx.document.getElementById("wizS-error")).map(({ message, priority }) => ({ priority, words: message }));

    ctx.evaluate("window.harnessCtrl.open();");

    const opened = spoken();

    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    const refused = spoken();

    ctx.evaluate("window.harnessRefusal = ''; window.harnessCtrl.next();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 2, "precondition: Next goes on once the step validates");
    assert.deepEqual({ advanced: spoken(), opened, refused }, { advanced: [{ priority: "high", words: "Required field missing" }], opened: [],
      refused: [{ priority: "high", words: "Required field missing" }] }, "the refusal is spoken once at high priority on the error line, and no clearing speaks");
  });

  test("close hides the modal, fires the onClose callback, and resets state to {}", async () => {

    /* Close lifecycle: optional onClose runs first, modal display goes to none, ctrl.state is reset to a fresh empty object. The state reset matters because
     * tests that re-open the controller should not see leaked state from the previous session.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizC", 2);

    ctx.evaluate(
      "window.harnessClosed = false; window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizC-content', errorId: 'wizC-error', modalId: 'wizC'," +
      "  onRender: () => {}, onValidate: () => '', onClose: () => { window.harnessClosed = true; }" +
      ", signal: window.harnessExports.pageController.signal });"
    );

    ctx.evaluate("window.harnessCtrl.open();");
    ctx.evaluate("window.harnessCtrl.state.persisted = 'value';");
    ctx.evaluate("window.harnessCtrl.close();");

    assert.equal(ctx.evaluate("window.harnessClosed"), true, "onClose callback should fire");
    assert.equal(dialogOpen(ctx, "wizC"), false);
    assert.equal(ctx.evaluate("window.harnessCtrl.state.persisted"), undefined, "state should be reset on close");
  });

  test("the controller binds click handlers to data-wizard-role buttons during construction", async () => {

    /* Role-tagged buttons (data-wizard-role=back/next/close) have their click handlers attached at construction time by createWizardController, closing over the
     * per-controller ctrl instance. We confirm the wiring by clicking the role=next button and asserting that the controller advances the step.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizD", 3);

    ctx.evaluate(
      "window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizD-content', errorId: 'wizD-error', modalId: 'wizD'," +
      "  onRender: () => {}, onValidate: () => '', signal: window.harnessExports.pageController.signal " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");
    ctx.evaluate("document.getElementById('wizD-next').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 2, "click on the role=next button should advance the step");
  });

  test("goToStep blocks forward jumps to unvisited steps but allows backward jumps to visited steps", async () => {

    /* goToStep semantics: jumping to a step beyond highestStep is a no-op (you can't skip ahead without going through Next first). Jumping backward to any
     * visited step is always allowed and bypasses validation.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizE", 4);

    ctx.evaluate(
      "window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizE-content', errorId: 'wizE-error', modalId: 'wizE'," +
      "  onRender: () => {}, onValidate: () => '', signal: window.harnessExports.pageController.signal " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");
    // Advance from step 1 to step 2.
    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    // Advance from step 2 to step 3.
    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    // Try jumping forward beyond highestStep (3): should be a no-op.
    ctx.evaluate("window.harnessCtrl.goToStep(4);");
    await ctx.flushAsync();
    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 3, "forward jump beyond highestStep should not advance");

    // Backward jump to step 1 should work.
    ctx.evaluate("window.harnessCtrl.goToStep(1);");
    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1);
  });

  test("a wizard whose modal renders four steps finishes on its fourth and not before", async () => {

    /* The controller counts the steps the modal renders rather than a number its config carries, so next advances through each rendered step and answers at
     * the last one without advancing or validating. The row walks the modal from its first step and reads where each next leaves it and how often a step was
     * validated on the way.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizF", 4);

    ctx.evaluate(
      "window.harnessValidated = 0; window.harnessCtrl = window.harnessExports.createWizardController({" +
      "  contentId: 'wizF-content', errorId: 'wizF-error', modalId: 'wizF'," +
      "  onRender: () => {}, onValidate: () => { window.harnessValidated++; return ''; }, signal: window.harnessExports.pageController.signal " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");

    const reached: unknown[] = [];

    for(let press = 1; press <= 4; press++) {

      ctx.evaluate("window.harnessCtrl.next();");
      // eslint-disable-next-line no-await-in-loop
      await ctx.flushAsync();
      reached.push(ctx.evaluate("window.harnessCtrl.getStep()"));
    }

    assert.deepEqual(reached, [ 2, 3, 4, 4 ], "each next advances one step until the fourth, where the wizard stays");
    assert.equal(ctx.evaluate("window.harnessValidated"), 3, "a step was validated for each advance and none at the fourth");
    assert.equal(ctx.evaluate("document.querySelector('#wizF-steps .wizard-step[data-step=\"4\"]').classList.contains('active')"), true,
      "the fourth step's indicator is the active one");
  });

  /**
   * Reads each of a wizard's step markers as whether it takes a press and whether it says it is the current step.
   * @param ctx - The DOM test context.
   * @param id - The wizard modal's id.
   * @returns Each marker's reading, in step order.
   */
  function markersOf(ctx: DisposableDomTestContext, id: string): string[] {

    return ctx.evaluateJson("Array.from(document.querySelectorAll('#" + id + "-steps .wizard-step')).map((marker) => (marker.disabled ? 'disabled' : 'pressable') + " +
      "((marker.getAttribute('aria-current') === 'step') ? ' current' : ''))") as string[];
  }

  test("a step marker takes a press only on a visited step other than the current one, which alone says it is current, through next, back and goToStep", async () => {

    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizM", 3);
    ctx.evaluate("window.harnessCtrl = window.harnessExports.createWizardController({ contentId: 'wizM-content', errorId: 'wizM-error', modalId: 'wizM', " +
      "onRender: () => {}, " +
      "onValidate: () => '', signal: window.harnessExports.pageController.signal });");
    ctx.evaluate("window.harnessCtrl.open();");

    assert.deepEqual(markersOf(ctx, "wizM"), [ "disabled current", "disabled", "disabled" ], "the first step is current and none is visited");

    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    assert.deepEqual(markersOf(ctx, "wizM"), [ "pressable", "disabled current", "disabled" ], "next makes the step left behind pressable");

    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    assert.deepEqual(markersOf(ctx, "wizM"), [ "pressable", "pressable", "disabled current" ]);

    ctx.evaluate("window.harnessCtrl.back();");

    assert.deepEqual(markersOf(ctx, "wizM"), [ "pressable", "disabled current", "pressable" ], "back keeps a visited later step pressable");

    ctx.evaluate("window.harnessCtrl.goToStep(1);");

    assert.deepEqual(markersOf(ctx, "wizM"), [ "disabled current", "pressable", "pressable" ], "goToStep moves the current step");
  });

  test("a wizard that forgets on back draws its later marker unpressable after back and after goToStep, and a press on it leaves the first step", async () => {

    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizG", 2);
    ctx.evaluate("window.harnessCtrl = window.harnessExports.createWizardController({ contentId: 'wizG-content', errorId: 'wizG-error', forgetsOnBack: true, " +
      "modalId: 'wizG', " +
      "onRender: () => {}, onValidate: () => '', signal: window.harnessExports.pageController.signal });");

    // Each way back is followed by a forward goToStep, which a step the wizard forgot turns away at its guard.
    const goBack = async (way: string): Promise<void> => {

      ctx.evaluate("window.harnessCtrl.open(); window.harnessCtrl.next();");
      await ctx.flushAsync();
      ctx.evaluate("window.harnessCtrl." + way + ";");

      assert.equal(markersOf(ctx, "wizG")[1], "disabled", "the second step is unvisited after " + way);

      ctx.evaluate("window.harnessCtrl.goToStep(2);");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1, "a press on it leaves the first step drawn after " + way);

      ctx.evaluate("window.harnessCtrl.close();");
    };

    await goBack("back()");
    await goBack("goToStep(1)");
  });

  test("a wizard that keeps its steps on back keeps its later marker clickable, and a press on it goes there", async () => {

    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizH", 2);
    ctx.evaluate("window.harnessCtrl = window.harnessExports.createWizardController({ contentId: 'wizH-content', errorId: 'wizH-error', modalId: 'wizH', " +
      "onRender: () => {}, " +
      "onValidate: () => '', signal: window.harnessExports.pageController.signal });");
    ctx.evaluate("window.harnessCtrl.open(); window.harnessCtrl.next();");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessCtrl.back();");

    const marker = "document.querySelector('#wizH-steps .wizard-step[data-step=\"2\"]')";

    assert.equal(ctx.evaluate(marker + ".classList.contains('clickable')"), true, "the second step stays visited");

    ctx.evaluate(marker + ".onclick();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 2);
  });

  test("a step marker pressed after several renders moves the wizard once", async () => {

    /* A marker stays on the page while the step changes, so each render sets its press again. The row counts the controller's moves by wrapping its goToStep,
     * renders at the open, at a Next and at a Back, then clicks the visited second marker once: one click is one move, however many renders came first.
     */
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizR", 3);
    ctx.evaluate("(() => { const ctrl = window.harnessExports.createWizardController({ contentId: 'wizR-content', errorId: 'wizR-error', modalId: 'wizR', " +
      "onRender: () => {}, onValidate: () => '', signal: window.harnessExports.pageController.signal }); const goToStep = ctrl.goToStep; " +
      "window.harnessMoves = []; ctrl.goToStep = (step) => { window.harnessMoves.push(step); return goToStep.call(ctrl, step); }; window.harnessCtrl = ctrl; })();");
    ctx.evaluate("window.harnessCtrl.open(); window.harnessCtrl.next();");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessCtrl.back();");

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1, "precondition: the third render leaves the wizard on its first step");

    ctx.evaluate("document.querySelector('#wizR-steps .wizard-step[data-step=\"2\"]').click();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessMoves"), [2], "the click moves the wizard once");
    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 2, "to the step its marker names");
  });

  test("on a served wizard, Back onto a step that hides it and Next onto one that hides it each land on the step's first control, scrolled into view", async () => {

    // Back hides on the first step and Next on the last, as the Custom Profiles wizard's do, so each press leaves the focus on a control the step took away.
    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizS", 3);
    ctx.evaluate("window.harnessCtrl = window.harnessExports.createWizardController({ contentId: 'wizS-content', errorId: 'wizS-error', modalId: 'wizS', " +
      "onRender: (step) => { document.getElementById('wizS-content').innerHTML = '<input id=\"wizS-field-' + step + '\">'; " +
      "window.harnessCtrl[(step > 1) ? 'show' : 'hide']('wizS-back'); window.harnessCtrl[(step < 3) ? 'show' : 'hide']('wizS-next'); }, onValidate: () => '', " +
      "signal: window.harnessExports.pageController.signal });");
    ctx.evaluate("window.harnessCtrl.open();");
    recordFocusCalls(ctx);
    ctx.evaluate("document.getElementById('wizS-next').focus(); document.getElementById('wizS-next').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement.id"), "wizS-next", "a Next the step keeps keeps the focus");

    takeFocusCalls(ctx);
    ctx.evaluate("document.getElementById('wizS-next').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement.id"), "wizS-field-3", "Next onto the last step lands on its first control");
    assert.deepEqual(takeFocusCalls(ctx), [{ id: "wizS-field-3", preventScroll: null }], "the dialog's content scrolls the control into view");

    ctx.evaluate("document.getElementById('wizS-back').focus(); document.getElementById('wizS-back').click(); document.getElementById('wizS-back').click();");

    assert.equal(ctx.evaluate("document.activeElement.id"), "wizS-field-1", "Back onto the first step lands on its first control");
    assert.deepEqual(takeFocusCalls(ctx).at(-1), { id: "wizS-field-1", preventScroll: null }, "scrolled into view as well");
  });

  test("on a served wizard whose last step holds no control, Next onto it lands on the footer's shown primary button", async () => {

    await using ctx = await openLandingPage();

    seedWizardDom(ctx, "wizP", 2);
    ctx.evaluate("document.getElementById('wizP').insertAdjacentHTML('beforeend', '<button class=\"btn btn-primary\" id=\"wizP-finish\" hidden>Finish</button>');");
    ctx.evaluate("window.harnessCtrl = window.harnessExports.createWizardController({ contentId: 'wizP-content', errorId: 'wizP-error', modalId: 'wizP', " +
      "onRender: (step) => { document.getElementById('wizP-content').innerHTML = (step === 1) ? '<input id=\"wizP-field\">' : '<p>Ready.</p>'; " +
      "window.harnessCtrl[(step === 1) ? 'show' : 'hide']('wizP-next'); window.harnessCtrl[(step === 2) ? 'show' : 'hide']('wizP-finish'); }, " +
      "onValidate: () => '', signal: window.harnessExports.pageController.signal });");
    ctx.evaluate("window.harnessCtrl.open(); document.getElementById('wizP-next').focus(); document.getElementById('wizP-next').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement.id"), "wizP-finish");
  });
});

describe("kit/channelTable: the channelTable object", () => {

  /**
   * Plants display rows in the page's channel table in place of its own, each named by a letter, a row the tag filter takes out carrying the class the page's
   * sheet hides by, and records every focus and scrollIntoView call from there on.
   * @param ctx - The DOM test context.
   * @param rows - Each row's letter, whether the tag filter takes it out, and whether it holds the control.
   */
  function plantRows(ctx: DisposableDomTestContext, rows: readonly { readonly control: boolean; readonly filtered: boolean; readonly letter: string }[]): void {

    const html = rows.map(({ control, filtered, letter }) => "<tr id=\"display-row-fr-" + letter + "\"" + (filtered ? " class=\"tag-filtered\"" : "") + "><td>" +
      (control ? "<button class=\"fr-control\" id=\"fr-" + letter + "-control\">" + letter + "</button>" : letter) + "</td></tr>").join("");

    ctx.evaluate("document.querySelector('.channel-table tbody').innerHTML = " + JSON.stringify(html) + ";");
    recordFocusCalls(ctx);
    ctx.evaluate("(() => { window.harnessScrollCalls = []; const scroll = Element.prototype.scrollIntoView; Element.prototype.scrollIntoView = function(options) { " +
      "window.harnessScrollCalls.push({ block: options?.block ?? null, id: this.id }); return scroll.call(this, options); }; })();");
  }

  // Reads the scrollIntoView calls recorded since the last reset, each as the block it asked for and its element's id, then resets them.
  const takeScrollCalls = (ctx: DisposableDomTestContext): { block: string | null; id: string }[] => {

    return ctx.evaluateJson("(() => { const calls = window.harnessScrollCalls; window.harnessScrollCalls = []; return calls; })()") as
      { block: string | null; id: string }[];
  };

  // Calls focusRowControl on a planted row and reads the focus and scrollIntoView calls it made.
  const focusRowControl = (ctx: DisposableDomTestContext, letter: string): { focus: ReturnType<typeof takeFocusCalls>; scroll: ReturnType<typeof takeScrollCalls> } => {

    ctx.evaluate("window.harnessExports.channelTable.focusRowControl('fr-" + letter + "', '.fr-control');");

    return { focus: takeFocusCalls(ctx), scroll: takeScrollCalls(ctx) };
  };

  test("focusRowControl gives a shown row's control the focus with no scroll of its own, then scrolls it into view at the nearest edge", async () => {

    await using ctx = await openLandingPage();

    plantRows(ctx, [ { control: true, filtered: false, letter: "a" }, { control: true, filtered: false, letter: "b" } ]);

    assert.deepEqual(focusRowControl(ctx, "a"), { focus: [{ id: "fr-a-control", preventScroll: true }], scroll: [{ block: "nearest", id: "fr-a-control" }] });
  });

  test("removeRow detaches the display row and closes the editor the shell holds for the given key, saying why", async () => {

    /* Each must go: display-row-{key} AND the shell's form. Leaving the form would let a save write the removed channel back. The page carries a form only while
     * its editor is open, so abc's editor opens first on the form the server builds for it, and we verify the display row and the form each vanish after a single
     * removeRow call, and that the toast says why the dialog closed.
     */
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    // Pre-condition: the display row and the form should each exist before the call.
    assert.ok(ctx.document.getElementById("display-row-abc"), "server-rendered abc display row should exist as the precondition");
    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "the open abc form should exist as the precondition");

    ctx.evaluate("window.harnessExports.channelTable.removeRow('abc');");

    assert.ok(ctx.document.getElementById("display-row-abc") === null);
    assert.ok(ctx.document.getElementById("edit-channel-form-abc") === null);
    assert.equal(dialogOpen(ctx, "channel-editor"), false, "the dialog should close with its channel");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast.info').firstChild.nodeValue"), "This channel was removed, so its editor closed.",
      "the toast should say why the dialog closed");
  });

  test("applyPatch dispatches to removeRow for action='remove' rows", async () => {

    /* applyPatch's row dispatch table: remove deletes by key. We confirm by patching with a remove action against a real predefined row.
     */
    await using ctx = await openLandingPage();

    assert.ok(ctx.document.getElementById("display-row-abc"), "predefined abc row should exist before patch");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [ { action: 'remove', key: 'abc' } ] });");

    assert.ok(ctx.document.getElementById("display-row-abc") === null, "row should be gone after applyPatch with remove action");
  });

  test("applyPatch updates the summary count elements when patch.counts is supplied", async () => {

    /* counts dispatch: every #disabled-count, #enabled-count, #predefined-count, #total-count, and #user-count text content updates from the patch values.
     * The user count carries special formatting: an empty string when zero, comma-prefixed N when positive.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessExports.channelTable.applyPatch({ counts: { disabled: 5, enabled: 100, predefined: 80, total: 105, user: 25 } });"
    );

    assert.equal(ctx.document.getElementById("disabled-count")?.textContent, "5");
    assert.equal(ctx.document.getElementById("enabled-count")?.textContent, "100");
    assert.equal(ctx.document.getElementById("predefined-count")?.textContent, "80");
    assert.equal(ctx.document.getElementById("total-count")?.textContent, "105");
    assert.equal(ctx.document.getElementById("user-count")?.textContent, ", 25 user");
  });

  test("applyPatch counts: user=0 produces an empty user-count text", async () => {

    /* Edge case: when user channels are absent, the user-count span should be empty (not "0", not ", 0 user"). The formatting rule lives inline in the patch
     * loop; this test asserts it explicitly.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessExports.channelTable.applyPatch({ counts: { disabled: 0, enabled: 1, predefined: 1, total: 1, user: 0 } });"
    );

    assert.equal(ctx.document.getElementById("user-count")?.textContent, "");
  });

  test("applyPatch processes scopeCounts to update scope-toggle checkboxes and quick-action-count spans", async () => {

    /* scopeCounts entry shape: { scopeName: { enabled: number, total: number } }. The count span carries the numbers as data-enabled and data-total, and the box,
     * which shares the count's label as a served row's does, is drawn from them: checked when every channel of a nonzero total counts, indeterminate when some
     * do. The count span text is formatted as "{enabled} of {total} enabled".
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<label><input type=\"checkbox\" class=\"scope-toggle\" data-scope=\"east\">' + " +
      "'<span class=\"quick-action-count\" data-scope=\"east\"></span></label>');"
    );

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ scopeCounts: { east: { enabled: 5, total: 10 } } });");

    const cb = ctx.document.querySelector(".scope-toggle[data-scope=\"east\"]") as unknown as { checked: boolean; indeterminate: boolean };
    const span = ctx.document.querySelector(".quick-action-count[data-scope=\"east\"]");

    assert.equal(cb.checked, false, "5 of 10 → not all checked");
    assert.equal(cb.indeterminate, true, "5 of 10 → indeterminate");
    assert.equal(span?.textContent, "5 of 10 enabled");
    assert.deepEqual([ span.getAttribute("data-enabled"), span.getAttribute("data-total") ], [ "5", "10" ], "the count carries its numbers");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ scopeCounts: { east: { enabled: 0, total: 0 } } });");

    assert.deepEqual([ cb.checked, cb.indeterminate ], [ false, false ], "0 of 0 → unchecked");
  });

  test("applyPatch processes hdhrCounts to update the bulk hdhr toggle and count", async () => {

    /* HDHR bulk toggle and count update from patch.hdhrCounts. Asserts the field-name and DOM-id mapping (hdhr-bulk-toggle / hdhr-bulk-count), with the count in
     * the box's label and carrying the quick-action-count class, as a served row's does, so the box is drawn from the count's numbers.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<label><input type=\"checkbox\" id=\"hdhr-bulk-toggle\">' + " +
      "'<span class=\"quick-action-count\" id=\"hdhr-bulk-count\"></span></label>');"
    );

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ hdhrCounts: { enabled: 10, total: 10 } });");

    const cb = ctx.document.getElementById("hdhr-bulk-toggle") as unknown as { checked: boolean; indeterminate: boolean };
    const count = ctx.document.getElementById("hdhr-bulk-count");

    assert.equal(cb.checked, true);
    assert.equal(cb.indeterminate, false);
    assert.equal(count?.textContent, "10 of 10");
    assert.deepEqual([ count.getAttribute("data-enabled"), count.getAttribute("data-total") ], [ "10", "10" ], "the count carries its numbers");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ hdhrCounts: { enabled: 0, total: 0 } });");

    assert.deepEqual([ cb.checked, cb.indeterminate ], [ false, false ], "0 of 0 → unchecked");
  });

  test("applyPatch processes tagCounts to update per-tag bulk toggles and counts", async () => {

    /* tagCounts entry shape: { tagName: { count: number, total: number } }. Each tag's bulk-toggle checkbox tracks all-checked / partial state, drawn from the
     * numbers its count carries, the count sitting in the box's label with the quick-action-count class as a served row's does, and the count span shows
     * "{count} of {total}".
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<label><input type=\"checkbox\" class=\"tag-bulk-toggle\" data-tag=\"news\">' + " +
      "'<span class=\"quick-action-count\" data-tag-count=\"news\"></span></label>');"
    );

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ tagCounts: { news: { count: 3, total: 8 } } });");

    const cb = ctx.document.querySelector(".tag-bulk-toggle[data-tag=\"news\"]") as unknown as { checked: boolean; indeterminate: boolean };
    const count = ctx.document.querySelector("[data-tag-count=\"news\"]");

    assert.equal(cb.checked, false);
    assert.equal(cb.indeterminate, true);
    assert.equal(count?.textContent, "3 of 8");
    assert.deepEqual([ count.getAttribute("data-enabled"), count.getAttribute("data-total") ], [ "3", "8" ], "the count carries its numbers");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ tagCounts: { news: { count: 0, total: 0 } } });");

    assert.deepEqual([ cb.checked, cb.indeterminate ], [ false, false ], "0 of 0 → unchecked");
  });

  test("a logos patch for a bare name cell draws the channel's logo beside its name, as the server draws a row with one", async () => {

    /* The patch.logos field is a key->URL map, and each entry draws into the name cell of the row its key names. The cell holds what the channel display draws
     * side by side with the row's classes, parsed as the page parses it, which is what the server writes into a row with a logo.
     */
    await using ctx = await openLandingPage();

    plantNameCell(ctx, "customlogo", "Custom");
    applyPatch(ctx, { logos: { customlogo: "https://example.test/logo.png" } });

    const [ cell, drawn ] = ctx.evaluateJson("(() => { const parsed = document.createElement('template'); parsed.innerHTML = " +
      "window.harnessExports.channelDisplayHtml({ logoClass: 'channel-table-logo', logoUrl: 'https://example.test/logo.png', mode: 'both', name: 'Custom', " +
      "textClass: 'channel-table-text' }); return [ document.querySelector('#display-row-customlogo .channel-name-cell').innerHTML, parsed.innerHTML ]; })()") as
      string[];

    assert.match(drawn ?? "", /<img/, "precondition: the channel display draws an image");
    assert.equal(cell, drawn, "the cell holds the logo beside the name");
  });

  test("a patch's row and a snapshot's row each land holding the logo the server drew, the row landing whole with nothing drawn into its name cell", async () => {

    /* The server draws a row's logo into its markup, so a row a patch lands shows that logo as its own image and the page draws nothing into the row's name cell.
     * A MutationObserver over the table's body records each child-list change the landing makes, and none may target the landed row's name cell. The snapshot
     * the status stream sends on a connect carries the rows a sign-in state reads, so cnn's site is marked verified for its row to stand in it.
     */
    await using ctx = await openLandingPage();

    await mutateChannels((data) => {

      data.channels["cnn"] = { logoUrl: "https://logo.test/cnn.png" };
    });
    markSignInVerified({ domain: getSourceDomain("cnn"), kind: "site" });

    for(const [ what, build ] of [ [ "an update's", (): ChannelTablePatch => buildChannelTablePatch(["cnn"]) ],
      [ "a snapshot's", (): ChannelTablePatch => buildSnapshotChannelPatch() ] ] as const) {

      const patch = build();

      assert.ok(patch.rows.some((row) => row.key === "cnn"), "precondition: " + what + " patch carries cnn's row");

      ctx.evaluate("window.harnessObserver = new MutationObserver(() => {}); window.harnessObserver.observe(document.querySelector('.channel-table tbody'), " +
        "{ childList: true, subtree: true });");
      applyPatch(ctx, patch);

      assert.deepEqual(ctx.evaluateJson("(() => { const cell = document.querySelector('#display-row-cnn .channel-name-cell'); const draws = " +
        "window.harnessObserver.takeRecords().filter((record) => record.target === cell).length; window.harnessObserver.disconnect(); " +
        "return { draws, logo: cell.querySelector('img')?.getAttribute('src') ?? null }; })()"), { draws: 0, logo: "https://logo.test/cnn.png" },
      what + " row lands whole, holding its logo");
    }
  });

  test("a patched row takes the class the server rendered, whichever it holds, because the page holds no pass of its own over the rows", async () => {

    /* A row's availability is the server's: a patch carries each row whose walk moved, and the page applies the row as rendered. The namespace holds no method a row's
     * state could be recomputed through, so a page can never read apart from the server on which rows hide.
     */
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("typeof window.harnessExports.channelTable.filter"), "undefined", "the namespace holds no filter pass");
    assert.equal(ctx.evaluate("typeof window.harnessExports.channelTable.filterSelectOptions"), "undefined");

    const row = (classes: string): string => "<tr id=\\\"display-row-abc\\\" class=\\\"" + classes + "\\\"><td data-sort-value=\\\"abc\\\">abc</td></tr>";

    for(const classes of [ "channel-unavailable", "channel-sources-off" ]) {

      ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [ { action: 'update', displayRow: \"" + row(classes) + "\", key: 'abc' } ] });");

      assert.ok(ctx.document.getElementById("display-row-abc")?.classList.contains(classes), classes + " should land as the server rendered it");
    }
  });

  test("a patch whose rows land runs the icon pass once over them, so each rebuilt Sources cell draws its icon, and a patch with no row runs none", async () => {

    await using ctx = await openLandingPage();

    // The icon pass reads every service span it has not drawn through one query of the document, so a double of that query counts the passes the page runs.
    ctx.evaluate("(() => { const query = document.querySelectorAll.bind(document); window.harnessIconPasses = 0;" +
      " document.querySelectorAll = (selector) => { if(selector === '.provider-display:not([data-processed])') window.harnessIconPasses++; return query(selector); }; " +
      "})();");

    const row = (key: string): string => "<tr id=\\\"display-row-" + key + "\\\"><td data-sort-value=\\\"" + key + "\\\">" + key + "</td><td></td>" +
      "<td><button type=\\\"button\\\" class=\\\"sources-cell\\\">" +
      "<span class=\\\"provider-display\\\" data-domain=\\\"example.test\\\">Example</span></button></td></tr>";

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ logos: { abc: 'https://example.test/logo.png' } });");

    assert.equal(ctx.evaluate("window.harnessIconPasses"), 0, "a patch with no row has no span to draw");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [ { action: 'update', displayRow: \"" + row("abc") + "\", key: 'abc' }, " +
      "{ action: 'update', displayRow: \"" + row("abcnews") + "\", key: 'abcnews' } ] });");

    assert.equal(ctx.evaluate("window.harnessIconPasses"), 1, "the pass runs once however many rows land");

    for(const key of [ "abc", "abcnews" ]) {

      const span = ctx.document.getElementById("display-row-" + key)?.querySelector(".sources-cell .provider-display");

      assert.equal(span?.getAttribute("data-processed"), "1", key + "'s span should be drawn");
      assert.equal(span.querySelector("img")?.getAttribute("loading"), "lazy", key + "'s icon should load lazily, because a row Show disabled hides has no need of it");
    }
  });

  test("a row held for an open editor keeps its old class until the release, which then takes the server's", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("channel-sources-off"), false, "precondition: the row is available");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [ { action: 'update', displayRow: " +
      "\"<tr id=\\\"display-row-abc\\\" class=\\\"channel-sources-off\\\"><td data-sort-value=\\\"abc\\\">abc</td></tr>\", key: 'abc' } ] });");

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("channel-sources-off"), false, "the held row keeps its old class behind the editor");

    closeEditForm(ctx, "abc");

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("channel-sources-off"), true, "the release applies the class the server rendered");
  });

  test("sort on a different field sets ascending; clicking the same field again flips to descending", async () => {

    /* Sort interaction is direction-toggling on the SAME field, ascending-resetting when the field changes. We seed the table with a known starting state
     * (sort-field=other, sort-dir=asc) then click 'name' (different field -> asc) then click 'name' again (same field -> flips to desc). We override
     * window.fetch to capture the calls and confirm the persisted directions.
     */
    await using ctx = await openLandingPage();

    // Assert a known starting state: a different sort field. That way the first click on 'name' is a field-change (asc), the second is a same-field toggle.
    ctx.evaluate("document.querySelector('.channel-table').setAttribute('data-sort-field', 'channelNumber');");
    ctx.evaluate("document.querySelector('.channel-table').setAttribute('data-sort-dir', 'asc');");

    ctx.evaluate(
      "window.harnessFetchCalls = []; " +
      "window.fetch = (url, opts) => { " +
      "  window.harnessFetchCalls.push({ url, body: opts && opts.body }); return Promise.resolve({ json: () => Promise.resolve({ success: true }) }); " +
      "};"
    );

    ctx.evaluate("window.harnessExports.channelTable.sort('name');");
    ctx.evaluate("window.harnessExports.channelTable.sort('name');");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { body: string; url: string }[];

    assert.equal(calls.length, 2, "two sort calls should issue two persists");

    const first = JSON.parse(calls[0]?.body ?? "{}") as { sortDirection: string; sortField: string };
    const second = JSON.parse(calls[1]?.body ?? "{}") as { sortDirection: string; sortField: string };

    assert.equal(first.sortField, "name");
    assert.equal(first.sortDirection, "asc", "first sort on a new field should set ascending");
    assert.equal(second.sortField, "name");
    assert.equal(second.sortDirection, "desc", "second click on the same field should flip direction to desc");
  });

  test("a press on a header's focused button sorts through the header each way, one save each, its order and arrow following and the button keeping the focus",
    async () => {

      // The press is the click a browser makes of Enter or Space on the focused button, through the page's dispatcher, and the header pressed is one the page was
      // not served sorted by, so the header that was loses its order.
      await using ctx = await openLandingPage();

      const served = ctx.evaluate("document.querySelector('.channel-table th[aria-sort]')?.getAttribute('data-field') ?? null") as string | null;
      const field = (served === "name") ? "key" : "name";
      const header = "document.querySelector('.channel-table th[data-field=\"" + field + "\"]')";

      assert.ok(served, "precondition: the page is served with a sorted header");

      ctx.evaluate("window.harnessSaves = []; window.fetch = (url, opts) => { " +
        "if(url === '/config/channels/display-prefs') window.harnessSaves.push(JSON.parse(opts.body)); " +
        "return Promise.resolve({ json: () => Promise.resolve({ success: true }) }); };");
      ctx.evaluate("window.harnessButton = " + header + ".querySelector('button'); window.harnessButton.focus();");

      for(const [ direction, order, arrow ] of [ [ "asc", "ascending", " ▲" ], [ "desc", "descending", " ▼" ] ] as const) {

        ctx.evaluate("window.harnessButton.click();");

        assert.deepEqual(ctx.evaluateJson("window.harnessSaves.at(-1)"), { sortDirection: direction, sortField: field }, "the press sorts by its header " + order);
        assert.equal(ctx.evaluate("window.harnessSaves.length"), (direction === "asc") ? 1 : 2, "one save per press");
        assert.equal(ctx.evaluate(header + ".getAttribute('aria-sort')"), order, "the header names its order");
        assert.equal(ctx.evaluate(header + ".querySelector('.sort-arrow').textContent"), arrow, "and shows its arrow");
        assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.channel-table th[aria-sort]'), (th) => th.getAttribute('data-field'))"), [field],
          "no other header keeps an order");
        assert.equal(ctx.evaluate("document.activeElement === window.harnessButton"), true, "the pressed button keeps the focus");
      }
    });

  test("a sort the server refuses shows its refusal as an error toast and keeps the table sorted as clicked", async () => {

    /* The sort persists through persistDisplayPrefs, so a refusal shows as an error toast, carrying UNKNOWN_SORT_FIELD_MESSAGE, the sentence the route sends for
     * a field it does not sort by. The sort is the page's own state, so the table stays sorted as clicked rather than reordering its rows under the user again.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelector('.channel-table').setAttribute('data-sort-field', 'channelNumber');");
    ctx.evaluate("window.fetch = () => Promise.resolve({ json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_SORT_FIELD_MESSAGE, success: false }) +
      "), ok: false });");
    ctx.evaluate("window.harnessExports.channelTable.sort('name');");
    await ctx.flushAsync();

    const shown = ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => ({ error: toast.classList.contains('error'), " +
      "text: toast.firstChild.textContent }))") as { error: boolean; text: string }[];

    assert.deepEqual(shown, [{ error: true, text: "Failed to save the display preferences: " + UNKNOWN_SORT_FIELD_MESSAGE }],
      "the refusal should show as an error toast");
    assert.equal(ctx.evaluate("document.querySelector('.channel-table').getAttribute('data-sort-field')"), "name", "the table should stay sorted as clicked");
  });

  test("a logos patch naming the address a cell shows draws nothing, its image the same element whether it loaded or failed", async () => {

    /* A cell's drawn logo is read from the image it holds, so the address it already shows draws nothing. A channel's image carries no fallback list, so a failed
     * image keeps the address it was drawn with, hidden, and the same address after the failure draws nothing as well.
     */
    await using ctx = await openLandingPage();

    plantNameCell(ctx, "pl1", "PL1");
    applyPatch(ctx, { logos: { pl1: "https://logo.test/a.png" } });
    ctx.evaluate("window.harnessImage = document.querySelector('#display-row-pl1 .channel-name-cell img');");
    applyPatch(ctx, { logos: { pl1: "https://logo.test/a.png" } });

    assert.equal(ctx.evaluate("document.querySelector('#display-row-pl1 .channel-name-cell img') === window.harnessImage"), true, "the drawn image stays");

    ctx.evaluate("window.harnessImage.dispatchEvent(new Event('error'));");
    applyPatch(ctx, { logos: { pl1: "https://logo.test/a.png" } });

    assert.deepEqual(ctx.evaluateJson("(() => { const image = document.querySelector('#display-row-pl1 .channel-name-cell img'); " +
      "return [ image === window.harnessImage, image.hidden ]; })()"), [ true, true ], "the failed image stays, hidden");
  });

  test("a logos patch naming another address than the one a cell shows draws the cell again with it", async () => {

    await using ctx = await openLandingPage();

    plantNameCell(ctx, "pl1", "PL1");
    applyPatch(ctx, { logos: { pl1: "https://logo.test/a.png" } });
    applyPatch(ctx, { logos: { pl1: "https://logo.test/b.png" } });

    assert.deepEqual(readNameCell(ctx, "pl1"), { logo: "https://logo.test/b.png", text: "PL1" }, "the cell shows the new address beside the name");
  });

  test("a logos patch naming a refused address for a bare cell draws no image, the cell keeping the name alone", async () => {

    await using ctx = await openLandingPage();

    plantNameCell(ctx, "pl1", "PL1");
    applyPatch(ctx, { logos: { pl1: "javascript:alert(1)" } });

    assert.deepEqual(readNameCell(ctx, "pl1"), { logo: null, text: "PL1" }, "the bare cell stays the name alone");
  });

  test("a logos patch naming a refused address for a cell drawn with another draws the name alone, as a reload draws it", async () => {

    await using ctx = await openLandingPage();

    plantNameCell(ctx, "pl1", "PL1");
    applyPatch(ctx, { logos: { pl1: "https://logo.test/a.png" } });

    assert.deepEqual(readNameCell(ctx, "pl1"), { logo: "https://logo.test/a.png", text: "PL1" }, "precondition: the cell is drawn with a valid address");

    applyPatch(ctx, { logos: { pl1: "javascript:alert(1)" } });

    assert.deepEqual(readNameCell(ctx, "pl1"), { logo: null, text: "PL1" }, "the drawn cell takes the name alone");
  });

  test("insertRow places a new row in the correct sort position based on the current table sort field", async () => {

    /* Insertion order: the table carries data-sort-field and data-sort-dir attributes. insertRow reads the new row's sort value, scans existing rows, and
     * splices the new row before the first row whose sort value loses to it. We assert name-asc ordering by inserting "ban" between "abc" and "cnn"; the test
     * uses station IDs that the predefined channel list already orders.
     */
    await using ctx = await openLandingPage();

    // Confirm the table sort attributes for the assertion that follows. The channel-table is rendered by the server with a server-stamped default sort.
    const table = ctx.document.querySelector(".channel-table");

    assert.ok(table, "channel-table should exist on the rendered page");

    /* Build a fresh small-table fixture independent of the rendered predefined catalog: clear the tbody, set sort-field=name asc, insert two rows with
     * data-sort-value, then call insertRow with a row that should land between them. The cell at index 1 (second column) carries data-sort-value because the
     * table's th[data-sort-field=name] is at column index 1 in the production table - we mirror that.
     */
    ctx.evaluate(
      "const t = document.querySelector('.channel-table'); " +
      "t.setAttribute('data-sort-field', 'name'); t.setAttribute('data-sort-dir', 'asc'); " +
      "t.querySelector('tbody').innerHTML = " +
      "'<tr id=\"display-row-aaa\"><td></td><td data-sort-value=\"aaa\">A</td></tr>' + " +
      "'<tr id=\"display-row-ccc\"><td></td><td data-sort-value=\"ccc\">C</td></tr>';"
    );

    // insertRow's first getSortValue call lazily builds the column-index cache from the still-server-rendered thead, mapping each field name to its column
    // position (key=0, name=1, provider=2, ...). The cache is never invalidated, but our replacement tbody preserves the same column layout, so the "name"
    // field still resolves to index 1; our fixture cells sit at index 1 to match, which lands the inserted row between the two existing rows.
    ctx.evaluate(
      "window.harnessExports.channelTable.insertRow('<tr id=\"display-row-bbb\"><td></td><td data-sort-value=\"bbb\">B</td></tr>', 'bbb');"
    );

    const tbody = ctx.document.querySelector(".channel-table tbody");
    const orderedIds = Array.from(tbody?.querySelectorAll("tr") ?? []).map((tr) => tr.getAttribute("id"));

    assert.deepEqual(orderedIds, [ "display-row-aaa", "display-row-bbb", "display-row-ccc" ],
      "insertRow should place 'bbb' between 'aaa' and 'ccc' under name asc sort");
  });

  test("insertRow replaces an existing row with the same key (override pattern)", async () => {

    /* Edit pattern: when a row with key X already exists, insertRow(displayRow, X) removes the existing row and inserts the new one. This is the entry point for
     * row updates after CRUD operations.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "const t = document.querySelector('.channel-table'); " +
      "t.setAttribute('data-sort-field', 'name'); t.setAttribute('data-sort-dir', 'asc'); " +
      "t.querySelector('tbody').innerHTML = " +
      "'<tr id=\"display-row-keyed\"><td></td><td data-sort-value=\"old\">OldName</td></tr>';"
    );

    ctx.evaluate(
      "window.harnessExports.channelTable.insertRow('<tr id=\"display-row-keyed\"><td></td><td data-sort-value=\"new\">NewName</td></tr>', 'keyed');"
    );

    const rows = ctx.document.querySelectorAll("#display-row-keyed");

    assert.equal(rows.length, 1, "exactly one row should carry the id - the new one replaced the old");
    assert.match(rows[0]?.textContent ?? "", /NewName/);
  });
});

describe("kit/channelTable: channelTable holds a row's update while its editor holds the user's changes", () => {

  /* These rows drive the hold through channelTable alone, against the abc rows the server renders into the page and patches the booted server builds for them,
   * so every entry held and released is the server's own markup. The edit form is opened and closed the way the channel editor does it (openEditForm, closeEditForm),
   * so a row holds the kit's part apart from the editor's; config-runtime drives the same paths through the channel editor itself, the loading of a form
   * again among them. An
   * element's absence is asserted through assert.ok, because a failing comparison of an element against null inspects the whole element for its message and
   * stalls the file instead of naming the row.
   */

  test("an update for a row with no editor open replaces its display row and places no edit form", async () => {

    await using ctx = await openLandingPage();

    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "10101" }));

    assert.equal(renderedStationId(ctx, "abc"), "10101", "the display row should be the update's render");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the update should place no edit form");
    assert.equal(hiddenOf(ctx, "display-row-abc"), false, "the display row should stay shown");
  });

  test("an update for a row whose edit form is open and untouched applies its display row behind the form and has showEditForm load the form again", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const openStationId = valueOf(ctx, "edit-abc-stationId");

    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "20202" }));

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "the open form should stay on screen while its new render loads");
    assert.equal(valueOf(ctx, "edit-abc-stationId"), openStationId, "the open form should stay the render it opened on until the new one lands");
    assert.equal(hiddenOf(ctx, "display-row-abc"), false, "the update's display row should arrive shown behind the dialog");
    assert.equal(renderedStationId(ctx, "abc"), "20202", "the display row should be the update's render");
    assert.deepEqual(ctx.evaluateJson("window.harnessReloads"), [["abc"]], "the update should ask showEditForm, with no view, to load the form again");
  });

  test("an update for a row whose edit form holds a typed change is held, the typed value intact, while the patch's counts and another row apply", async () => {

    await using ctx = await openLandingPage();

    const original = renderedStationId(ctx, "abc");

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    const abcPatch = await fetchChannelPatch(ctx, "abc", { stationId: "30303" });
    const aePatch = await fetchChannelPatch(ctx, "ae", { stationId: "40404" });

    // The count is emptied first so its text after the patch can only have come from the patch.
    ctx.evaluate("document.getElementById('total-count').textContent = '';");
    applyPatch(ctx, { ...aePatch, rows: [ ...abcPatch.rows, ...aePatch.rows ] });

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "the editor holding a change should stay open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typed value should be intact");
    assert.equal(renderedStationId(ctx, "abc"), original, "the held row should still show the render it had before the update");
    assert.equal(renderedStationId(ctx, "ae"), "40404", "another row in the same patch should apply on arrival");
    assert.equal(ctx.document.getElementById("total-count")?.textContent, String(aePatch.counts.total), "the patch's counts should apply on arrival");
  });

  test("a second update replaces the held one, and the release applies only the newest", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "50505" }));
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "60606" }));

    // Count the row insertions the release makes, so a release that applied the older entry before the newer one would show two.
    ctx.evaluate(
      "window.harnessInserts = [];" +
      "const harnessInsertRow = window.harnessExports.channelTable.insertRow;" +
      "window.harnessExports.channelTable.insertRow = function(html, key) { window.harnessInserts.push(key); return harnessInsertRow.call(this, html, key); };"
    );
    closeEditForm(ctx, "abc");

    assert.deepEqual(ctx.evaluateJson("window.harnessInserts"), ["abc"], "the release should rebuild the row once");
    assert.equal(renderedStationId(ctx, "abc"), "60606", "the release should apply the newest entry");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the released render should arrive with its editor closed");
  });

  test("a remove for a row with a changed editor removes its display row, closes the editor and drops the held entry", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "70707" }));
    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [ { action: 'remove', key: 'abc' } ] });");

    assert.ok(!ctx.document.getElementById("display-row-abc"), "the remove should take the display row at once");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the remove should take the open form with it");

    ctx.evaluate("window.harnessExports.channelTable.releaseRow('abc');");

    assert.ok(!ctx.document.getElementById("display-row-abc"), "a release after the remove should find no held entry to bring the row back");
  });

  test("an update for a row with an open cell editor is held, the input's value intact", async () => {

    await using ctx = await openLandingPage();

    const original = renderedStationId(ctx, "abc");

    // The cell editor's open state as startInlineEdit leaves it: the cell's content swapped for an input.inline-edit carrying the typed value.
    ctx.evaluate(
      "const harnessCell = document.querySelector('#display-row-abc .col-chnum');" +
      "harnessCell.innerHTML = '<input class=\"inline-edit\" type=\"number\">';" +
      "harnessCell.querySelector('input').value = '88';"
    );
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "80808" }));

    assert.equal(ctx.evaluate("document.querySelector('#display-row-abc input.inline-edit')?.value ?? null"), "88", "the input should survive with its typed value");
    assert.equal(renderedStationId(ctx, "abc"), original, "the row should still show the render it had before the update");
  });

  test("a logo a logos patch names during a hold, the held render carrying no logo, is on the row after the release", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    const patch = await fetchChannelPatch(ctx, "abc", { stationId: "90909" });
    const heldRow = patch.rows[0];

    assert.ok(heldRow?.action === "update", "precondition: the patch updates abc's row");
    assert.doesNotMatch(heldRow.displayRow, /<img/, "the held render should carry no logo, so only the logo recorded on the hold can add one");

    applyPatch(ctx, patch);
    applyPatch(ctx, { logos: { abc: "https://logo.test/abc.png" } });
    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "90909", "the release should apply the held render");
    assert.equal(readNameCell(ctx, "abc").logo, "https://logo.test/abc.png", "the logo named during the hold should be drawn on the released row");
  });

  test("a release with nothing held, or with the editor still open, changes nothing", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessRow = document.getElementById('display-row-abc'); window.harnessExports.channelTable.releaseRow('abc');");

    assert.equal(ctx.evaluate("document.getElementById('display-row-abc') === window.harnessRow"), true, "a release with nothing held should leave the row");

    const original = renderedStationId(ctx, "abc");

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "12121" }));
    ctx.evaluate("window.harnessExports.channelTable.releaseRow('abc');");

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "a release while the editor is open should leave it open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "a release while the editor is open should keep the typed value");
    assert.equal(renderedStationId(ctx, "abc"), original, "a release while the editor is open should leave the held entry waiting");

    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "12121", "the entry should still apply once the editor closes");
  });
});

describe("kit/channelTable: channelTable applies each patch in the order the server rendered it", () => {

  /* Every patch here is the booted server's own render, an inline edit's answer or the builder's patch of the state a row writes, applied through
   * channelTable.applyPatch in an order the row chooses, as an answer and a status event can arrive. A row that stages a restart gives a real patch another
   * run's identifier, because a suite runs in one process and the server names its run once. Each element's presence is read as a boolean, for the reason the
   * suite above gives.
   */

  // A channel of the user's own, which a write can take away and bring back, unlike a builtin channel.
  const OWN_CHANNEL = "zed";

  /**
   * Writes the user's own channel into the channel list, or takes it out.
   * @param name - The channel's name, or null to take it out.
   */
  const writeOwnChannel = async (name: string | null): Promise<void> => {

    await mutateChannels((data) => {

      if(name === null) {

        Reflect.deleteProperty(data.channels, OWN_CHANNEL);

        return;
      }

      data.channels[OWN_CHANNEL] = { name, url: "https://zed.example.test/live" };
    });
  };

  /**
   * Gives a real patch the run of a process started after this one, as a restart's would carry.
   * @param patch - The patch.
   * @param order - The patch's order in that run, its own by default, or one of the low orders a run that has just started counts.
   * @returns The patch under the other run.
   */
  const fromLaterRun = (patch: ChannelTablePatch, order = patch.render.order): ChannelTablePatch => ({ ...patch, render: { order, run: "a-run-after-a-restart" } });

  /**
   * Reads every count the page shows: each summary count, the HDHR, scope and tag counts with their boxes, and the own-order card and note.
   * @param ctx - The DOM test context.
   * @returns The counts as the page shows them.
   */
  const readCounts = (ctx: DisposableDomTestContext): unknown => ctx.evaluateJson("(() => { const text = (selector) => Array.from(document.querySelectorAll(selector), " +
    "(el) => [ el.textContent, el.hidden ]); const boxes = (selector) => Array.from(document.querySelectorAll(selector), (el) => [ el.checked, el.indeterminate ]); " +
    "return { boxes: boxes('.scope-toggle, #hdhr-bulk-toggle, .tag-bulk-toggle'), text: text('#disabled-count, #enabled-count, #predefined-count, #total-count, " +
    "#user-count, #hdhr-bulk-count, .quick-action-count, [data-tag-count], #own-order-card, #own-order-count, #own-order-note') }; })()");

  /**
   * Reads whether the table holds a channel's display row.
   * @param ctx - The DOM test context.
   * @param key - The channel key.
   * @returns Whether the row is on the page.
   */
  const hasRow = (ctx: DisposableDomTestContext, key: string): boolean => ctx.document.getElementById("display-row-" + key) !== null;

  /**
   * Runs a row with the builder's patch of no rows built before a write that moves the summary, scope, HDHR and tag counts, and the same patch built after it: the
   * user's own channel written, tagged and kept out of HDHR, and a builtin channel disabled, with the tags column showing so each patch carries its tag counts. The
   * builtin channel and the column are put back once the row ends. No step writes a source order, so the own-order count stands.
   * @param ctx - The DOM test context, whose booted server takes the channel's edit.
   * @param body - The row, given the patch built before the write and the one built after it.
   */
  const withEveryCountMoved = async (ctx: DisposableDomTestContext, body: (before: ChannelTablePatch, after: ChannelTablePatch) => void): Promise<void> => {

    const visibleColumns = CONFIG.channels.visibleColumns;

    CONFIG.channels.visibleColumns = [ ...visibleColumns, "tags" ];

    try {

      const before = buildChannelTablePatch([]);

      await writeOwnChannel("Zed");
      await patchJson(ctx, "/config/channels/" + OWN_CHANNEL, { hdhrEnabled: false });
      await patchJson(ctx, "/config/channels/" + OWN_CHANNEL, { tags: ["News"] });
      await disablePredefinedChannels(["nbc"]);

      const after = buildChannelTablePatch([]);

      assert.notEqual(before.counts.total, after.counts.total, "precondition: the summary counts differ");
      assert.notDeepEqual(before.scopeCounts, after.scopeCounts, "precondition: the scope counts differ");
      assert.notDeepEqual(before.hdhrCounts, after.hdhrCounts, "precondition: the HDHR counts differ");
      assert.notDeepEqual(before.tagCounts, after.tagCounts, "precondition: the tag counts differ");

      body(before, after);
    } finally {

      await enablePredefinedChannels(["nbc"]);
      CONFIG.channels.visibleColumns = visibleColumns;
    }
  };

  test("an older update arriving after a newer one leaves the row the newer one drew", async () => {

    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "11111" });
    const newer = await fetchChannelPatch(ctx, "abc", { stationId: "22222" });

    applyPatch(ctx, newer);
    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "22222", "the older update should change nothing");
  });

  test("an older update arriving after a removal adds nothing, and a newer one adds the row", async () => {

    await using ctx = await openLandingPage();

    await writeOwnChannel("Zed");

    const older = buildChannelTablePatch([OWN_CHANNEL]);

    await writeOwnChannel(null);

    const removal = buildChannelTablePatch([OWN_CHANNEL]);

    await writeOwnChannel("Zed Again");

    const newer = buildChannelTablePatch([OWN_CHANNEL]);

    assert.deepEqual(removal.rows, [{ action: "remove", key: OWN_CHANNEL }], "precondition: the removal is the builder's");

    applyPatch(ctx, removal);
    applyPatch(ctx, older);

    assert.equal(hasRow(ctx, OWN_CHANNEL), false, "the update rendered before the removal should not put the row back");

    applyPatch(ctx, newer);

    assert.equal(hasRow(ctx, OWN_CHANNEL), true, "the update rendered after the removal should add the row");
  });

  test("older counts arriving after newer ones leave every count", async () => {

    await using ctx = await openLandingPage();

    await withEveryCountMoved(ctx, (older, newer) => {

      applyPatch(ctx, newer);

      const shown = readCounts(ctx);

      applyPatch(ctx, older);

      assert.equal(ctx.document.getElementById("total-count")?.textContent, String(newer.counts.total), "the newer total should stand");
      assert.deepEqual(readCounts(ctx), shown, "the older counts should change none of the counts the newer ones drew");
    });
  });

  test("older counts arriving after newer ones and a logos patch leave every count, because a patch with no render moves no record", async () => {

    await using ctx = await openLandingPage();

    await withEveryCountMoved(ctx, (older, newer) => {

      applyPatch(ctx, newer);

      const shown = readCounts(ctx);

      applyPatch(ctx, { logos: { abc: "https://logo.test/abc.png" } });
      applyPatch(ctx, older);

      assert.deepEqual(readCounts(ctx), shown, "the older counts should change none of the counts the newer ones drew");
    });
  });

  test("with an entry held, an older update arriving once the editor reads untouched applies the held entry in its place", async () => {

    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "33333" });

    await openEditForm(ctx, "abc");

    const openName = valueOf(ctx, "edit-name-abc");

    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "44444" }));
    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(openName) + ";");

    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorState('abc')"), "untouched", "precondition: the form reads as it opened");

    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "44444", "the held entry should apply in the older update's place");
    assert.deepEqual(ctx.evaluateJson("window.harnessReloads"), [["abc"]], "and have showEditForm load the untouched form again on it");
  });

  test("with an entry held, an older update arriving while the editor holds the user's changes leaves the held entry, which the release applies", async () => {

    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "45454" });

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "46464" }));
    applyPatch(ctx, older);
    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "46464", "the release should apply the newer render");
  });

  test("with an entry held, an older removal leaves the row and its editor", async () => {

    await using ctx = await openLandingPage();

    await writeOwnChannel("Zed");
    applyPatch(ctx, buildChannelTablePatch([OWN_CHANNEL]));
    await writeOwnChannel(null);

    const removal = buildChannelTablePatch([OWN_CHANNEL]);

    await writeOwnChannel("Zed Again");
    await openEditForm(ctx, OWN_CHANNEL);
    ctx.evaluate("document.getElementById('edit-name-" + OWN_CHANNEL + "').value = 'Typed Name';");
    applyPatch(ctx, buildChannelTablePatch([OWN_CHANNEL]));
    applyPatch(ctx, removal);

    assert.equal(hasRow(ctx, OWN_CHANNEL), true, "the removal rendered before the held update should leave the row");
    assert.equal(ctx.document.getElementById("edit-channel-form-" + OWN_CHANNEL) !== null, true, "and the editor holding the user's changes");
    assert.equal(valueOf(ctx, "edit-name-" + OWN_CHANNEL), "Typed Name", "with the typed value intact");
  });

  test("after a release, an older patch for the key changes nothing", async () => {

    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "55555" });

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "66666" }));
    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "66666", "precondition: the release applied the held entry");

    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "66666", "the release should record its render, so the older patch changes nothing");
  });

  test("after a new run's patch, a patch of the earlier run changes nothing the new run has written, a held entry of the earlier run included", async () => {

    // The new run's patches are real patches given another run's identifier, as a restart would name them.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "10001" }));

    const earlier = await fetchChannelPatch(ctx, "ae", { stationId: "10002" });
    const laterOlder = fromLaterRun(await fetchChannelPatch(ctx, "ae", { stationId: "20001" }));
    const laterNewer = fromLaterRun(await fetchChannelPatch(ctx, "ae", { stationId: "20002" }));

    applyPatch(ctx, laterNewer);
    applyPatch(ctx, earlier);

    assert.equal(renderedStationId(ctx, "ae"), "20002", "the earlier run's patch should change nothing the new run wrote");

    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "10001", "the earlier run's held entry applies to a row the new run has not written");

    applyPatch(ctx, laterOlder);

    assert.equal(renderedStationId(ctx, "ae"), "20002", "the release should leave the new run's record, so the new run's older patch changes nothing");
  });

  test("after a new run's patches of low orders, the earlier run's patches of higher orders change no row or count the new run wrote, and the new run's update " +
    "replaces a held entry of the earlier run", async () => {

    // The new run's patches are real patches given another run's identifier and the low orders a run that has just started counts, so only the run places them
    // above the earlier run's patches, whose orders are higher.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "30001" }));

    const newAbc = fromLaterRun(await fetchChannelPatch(ctx, "abc", { stationId: "30002" }), 1);
    const newAe = fromLaterRun(await fetchChannelPatch(ctx, "ae", { stationId: "30003" }), 2);
    const lateAe = await fetchChannelPatch(ctx, "ae", { stationId: "30004" });
    const lateAbc = await fetchChannelPatch(ctx, "abc", { stationId: "30005" });

    await withEveryCountMoved(ctx, (before, after) => {

      applyPatch(ctx, newAbc);
      applyPatch(ctx, newAe);
      applyPatch(ctx, fromLaterRun(before, 3));

      const shown = readCounts(ctx);

      applyPatch(ctx, lateAe);
      applyPatch(ctx, after);

      assert.equal(renderedStationId(ctx, "ae"), "30003", "the earlier run's patch of a higher order should leave the row the new run wrote");
      assert.deepEqual(readCounts(ctx), shown, "and its counts should change none of the counts the new run drew");

      closeEditForm(ctx, "abc");

      assert.equal(renderedStationId(ctx, "abc"), "30002", "the new run's update should replace the earlier run's held entry, and the release apply it");

      applyPatch(ctx, lateAbc);

      assert.equal(renderedStationId(ctx, "abc"), "30002", "the release should record the new run's render, so the earlier run's later patch changes nothing");
    });
  });

  test("a late patch of a run the page has left, older than what that run last wrote for a row the new run has not written, leaves that row", async () => {

    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "40001" });
    const newer = await fetchChannelPatch(ctx, "abc", { stationId: "40002" });

    applyPatch(ctx, newer);
    applyPatch(ctx, fromLaterRun(await fetchChannelPatch(ctx, "ae", { stationId: "40003" }), 1));
    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "40002", "the left run's older patch should leave the row its newer patch drew");
  });

  test("a patch with no render applies as it arrives, whatever the page has applied before it (a parity row, passing at base)", async () => {

    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "77771" });
    const newer = await fetchChannelPatch(ctx, "abc", { stationId: "77772" });
    const { render: _render, ...unordered } = older;

    applyPatch(ctx, newer);
    applyPatch(ctx, unordered);

    assert.equal(renderedStationId(ctx, "abc"), "77771", "a patch carrying no render should apply on arrival");
  });

  test("a newer render arriving after an older held one replaces it, and the release applies the newer (a parity row, passing at base)", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "89891" }));
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "89892" }));
    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "89892", "the release should apply the newer render in place of the older held one");
  });

  test("the first patch of a new run applies whatever its order (a parity row, passing at base)", async () => {

    // The new run's patch is a real patch given another run's identifier and the first order a run counts, as a restart would name it.
    await using ctx = await openLandingPage();

    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "88881" }));

    applyPatch(ctx, fromLaterRun(await fetchChannelPatch(ctx, "abc", { stationId: "88882" }), 1));

    assert.equal(renderedStationId(ctx, "abc"), "88882", "the new run's first patch should apply");
  });
});

describe("kit/channelTable: channelTable.applyTagColumnFilter and the rows a patch rebuilds", () => {

  /* The tag column filter hides a row none of whose data-channel-tags is checked, and every row a patch rebuilds takes the filter again, because the server renders
   * no row with the tag-filtered class. Each row replaces the page's own tag filter checkboxes with seeded ones, because the filter reads every .tag-filter-checkbox
   * in the document. The patches are the booted server's own renders after an inline edit of a row's tags.
   */

  test("when all checkboxes are checked, every display row clears its tag-filtered class", async () => {

    /* The "all checked" state means "no client-side filter applied". Every existing row, regardless of its tags, must have tag-filtered removed. We seed rows
     * carrying the class in a body-level table (avoiding the happy-dom tbody.insertAdjacentHTML parser-context drop), check every filter checkbox, run the
     * filter, and assert no row is filtered.
     */
    await using ctx = await openLandingPage();

    /* Replace any production tag-filter-checkboxes the page may already render so we control the input set. The handler queries by class without a scope, so
     * we strip the existing checkboxes first.
     */
    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"a\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"b\" checked>' + " +
      "'<table><tbody>' + " +
      "'<tr id=\"display-row-tcr1\" data-channel-tags=\"a\" class=\"tag-filtered\"><td></td></tr>' + " +
      "'<tr id=\"display-row-tcr2\" data-channel-tags=\"b\" class=\"tag-filtered\"><td></td></tr>' + " +
      "'</tbody></table>');"
    );

    ctx.evaluate("window.harnessExports.channelTable.applyTagColumnFilter()");

    assert.equal(ctx.document.getElementById("display-row-tcr1")?.classList.contains("tag-filtered"), false);
    assert.equal(ctx.document.getElementById("display-row-tcr2")?.classList.contains("tag-filtered"), false);
  });

  test("when only some are checked, rows lacking any of the checked tags get tag-filtered; rows with a checked tag do not", async () => {

    /* The filter intersection: a row is visible iff at least one of its data-channel-tags appears in the checked set. We seed rows with different tag sets and
     * check 'a' only.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"a\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"b\">' + " +
      "'<table><tbody>' + " +
      "'<tr id=\"display-row-mix1\" data-channel-tags=\"a\"><td></td></tr>' + " +
      "'<tr id=\"display-row-mix2\" data-channel-tags=\"b\"><td></td></tr>' + " +
      "'<tr id=\"display-row-mix3\" data-channel-tags=\"a,b\"><td></td></tr>' + " +
      "'</tbody></table>');"
    );

    ctx.evaluate("window.harnessExports.channelTable.applyTagColumnFilter()");

    assert.equal(ctx.document.getElementById("display-row-mix1")?.classList.contains("tag-filtered"), false, "row with 'a' is visible");
    assert.equal(ctx.document.getElementById("display-row-mix2")?.classList.contains("tag-filtered"), true, "row with only 'b' (unchecked) is filtered out");
    assert.equal(ctx.document.getElementById("display-row-mix3")?.classList.contains("tag-filtered"), false, "row with 'a,b' is visible because 'a' is checked");
  });

  test("a patch while a tag is unchecked filters a rebuilt row holding only that tag and shows one holding a checked tag", async () => {

    await using ctx = await openLandingPage();

    // News is unchecked beside Local. The abc update leaves abc holding only News, and the ae update leaves ae holding Local and News.
    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Local\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"News\">');"
    );

    // abc's editor is open and untouched, so its update applies behind the dialog, and ae has no editor.
    await openEditForm(ctx, "abc");

    const abcPatch = await fetchChannelPatch(ctx, "abc", { tags: ["News"] });
    const aePatch = await fetchChannelPatch(ctx, "ae", { tags: [ "Local", "News" ] });

    applyPatch(ctx, { ...aePatch, rows: [ ...abcPatch.rows, ...aePatch.rows ] });

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), true, "the row holding only News should be filtered");
    assert.equal(ctx.document.getElementById("display-row-ae")?.classList.contains("tag-filtered"), false, "the row holding Local should show");
  });

  test("a patch while every tag box is checked leaves its rebuilt rows unfiltered and runs no tag filter", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Local\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"News\" checked>');"
    );

    await openEditForm(ctx, "abc");

    // Count the filter's runs, so a patch that ran it with every box checked would show one.
    ctx.evaluate(
      "window.harnessFilterRuns = 0;" +
      "const harnessFilter = window.harnessExports.channelTable.applyTagColumnFilter;" +
      "window.harnessExports.channelTable.applyTagColumnFilter = function() { window.harnessFilterRuns++; return harnessFilter.call(this); };"
    );
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { tags: ["News"] }));

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), false, "the rebuilt row should show");
    assert.equal(ctx.evaluate("window.harnessFilterRuns"), 0, "the tag filter should not run while every box is checked");
  });

  test("placeEditForm places the server's form in the shell, in place of an open one, and opens the dialog, and removeEditForm compares the shell's key", async () => {

    await using ctx = await openLandingPage();

    // The dialog's tab shows, so the stack shows it.
    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
    await openEditForm(ctx, "abc");

    assert.equal(dialogOpen(ctx, "channel-editor"), true, "the placed form should open the dialog");

    await openEditForm(ctx, "abc");

    assert.equal(ctx.document.querySelectorAll("form[id=\"edit-channel-form-abc\"]").length, 1, "a placed form should replace the open one");
    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorKey()"), "abc", "the shell should name the channel it holds");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor-title').textContent"), "Edit ABC", "the header should take the form's title");

    ctx.evaluate("window.harnessExports.channelTable.removeEditForm('ae');");

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "removeEditForm for another channel should leave the form");
    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorKey()"), "abc", "removeEditForm for another channel should leave the shell's key");

    ctx.evaluate("window.harnessExports.channelTable.removeEditForm('abc');");

    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "removeEditForm should take the form away");
    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorKey()"), null, "the shell should name no channel");
    assert.equal(dialogOpen(ctx, "channel-editor"), false, "removeEditForm should close the dialog");
    assert.ok(ctx.document.getElementById("display-row-abc"), "removeEditForm should leave the display row");
  });

  test("a change on a tag filter checkbox filters the rows through the action dispatcher", async () => {

    // The kit registers the checkbox's change action itself, so the change reaches the filter with no script of the page's own.
    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"a\" checked data-change-action=\"" + ACTIONS.applyTagColumnFilter + "\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"b\" checked data-change-action=\"" + ACTIONS.applyTagColumnFilter + "\" id=\"tca-b\">' + " +
      "'<table><tbody>' + " +
      "'<tr id=\"display-row-tca1\" data-channel-tags=\"a\"><td></td></tr>' + " +
      "'<tr id=\"display-row-tca2\" data-channel-tags=\"b\"><td></td></tr>' + " +
      "'</tbody></table>');"
    );
    ctx.evaluate("const tcaBox = document.getElementById('tca-b'); tcaBox.checked = false; tcaBox.dispatchEvent(new Event('change', { bubbles: true }));");

    assert.equal(ctx.document.getElementById("display-row-tca1")?.classList.contains("tag-filtered"), false, "the row holding the checked tag should show");
    assert.equal(ctx.document.getElementById("display-row-tca2")?.classList.contains("tag-filtered"), true, "the row holding only the unchecked tag should hide");
  });
});

describe("kit/channelTable: channelTable carries a focus through the row a patch rebuilds", () => {

  /* Every patch here is the booted server's own render of the channels, or a removal, applied through channelTable.applyPatch. Each row focuses a control the
   * page serves, keeps that element as window.harnessHeld, and records every focus call from there on, and the controls a patch rebuilds are found anew in the
   * row the page then holds. The channel store outlives a row's page, so a row that disables a channel enables it again as it ends.
   */
  const STATION_BUTTON = ".col-stationid .editable-cell-button";
  const EDIT_BUTTON = "[data-click-action=\"" + ACTIONS.showEditForm + "\"]";
  const LOGIN_BUTTON = "[data-click-action=\"" + ACTIONS.toggleChannelLoginPanel + "\"]";

  // A control of a channel's display row, as a script expression that finds it in the row the page holds when it runs.
  const rowControl = (key: string, selector: string): string => "document.querySelector('#display-row-" + key + " " + selector + "')";

  // Focuses a control, keeps the element, and starts recording focus calls.
  const holdFocus = (ctx: DisposableDomTestContext, control: string): void => {

    ctx.evaluate("(() => { const control = " + control + "; control.focus(); window.harnessHeld = control; })();");
    recordFocusCalls(ctx);
  };

  // Counts every scrollIntoView call from here on in window.harnessScrolls, passing each on to the DOM's own.
  const countScrolls = (ctx: DisposableDomTestContext): void => {

    ctx.evaluate("(() => { window.harnessScrolls = 0; const scroll = Element.prototype.scrollIntoView; Element.prototype.scrollIntoView = function(options) { " +
      "window.harnessScrolls++; return scroll.call(this, options); }; })();");
  };

  // Reads whether a row's computed display shows it.
  const rowShows = (ctx: DisposableDomTestContext, key: string): boolean => ctx.evaluate("window.getComputedStyle(document.getElementById('display-row-" + key +
    "')).display !== 'none'") as boolean;

  test("a patch rebuilding the row whose control holds the focus gives it, once, to the control of the same cell and action in the rebuilt row", async () => {

    // The station ID cell's button carries no action of its own, and a press on it reaches its cell's, the same action the channel number cell's button reaches.
    await using ctx = await openLandingPage();

    holdFocus(ctx, rowControl("abc", STATION_BUTTON));
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "61616" }));

    assert.equal(ctx.evaluate("window.harnessHeld.isConnected"), false, "precondition: the patch rebuilt the row");
    assert.equal(ctx.evaluate("document.activeElement === " + rowControl("abc", STATION_BUTTON)), true, "the rebuilt row's station ID button holds the focus");
    assert.deepEqual(takeFocusCalls(ctx), [{ id: "", preventScroll: true }], "with one focus call that scrolls nothing of its own");
  });

  test("a patch rebuilding the row of a focused control the window shows scrolls to it, and of one the window does not lands the focus with no scroll",
    async () => {

      // The DOM lays nothing out, so the row places the held control's box by hand: inside the window, then far below it, as after a person scrolled away.
      await using ctx = await openLandingPage();

      countScrolls(ctx);

      for(const [ top, scrolls ] of [ [ 10, 1 ], [ 100000, 0 ] ] as const) {

        holdFocus(ctx, rowControl("abc", EDIT_BUTTON));
        ctx.evaluate("window.harnessScrolls = 0; window.harnessHeld.getBoundingClientRect = () => ({ bottom: " + String(top + 20) + ", top: " + String(top) + " });");
        applyPatch(ctx, buildChannelTablePatch(["abc"]));

        assert.equal(ctx.evaluate("document.activeElement === " + rowControl("abc", EDIT_BUTTON)), true,
          "at " + String(top) + ", the rebuilt row's Edit holds the focus");
        assert.equal(ctx.evaluate("window.harnessScrolls"), scrolls, "at " + String(top) + ", the times the page scrolled to it");
      }
    });

  test("a focus outside the row a patch rebuilds stays where it is, and nothing is focused", async () => {

    await using ctx = await openLandingPage();

    holdFocus(ctx, rowControl("cnn", EDIT_BUTTON));
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "62626" }));

    assert.equal(renderedStationId(ctx, "abc"), "62626", "precondition: the patch rebuilt abc's row");
    assert.equal(ctx.evaluate("document.activeElement === window.harnessHeld"), true, "the control outside it keeps the focus");
    assert.deepEqual(takeFocusCalls(ctx), [], "and nothing is focused");
  });

  test("a focused control whose action the rebuilt row's cell lacks moves nothing while the rebuilt row shows", async () => {

    // A disabled channel's row holds no login icon, and with disabled channels shown the rebuilt row stays in view.
    await using ctx = await openLandingPage();

    try {

      await disablePredefinedChannels(["abc"]);
      ctx.evaluate("document.querySelector('.channel-table').classList.remove('hide-disabled');");
      holdFocus(ctx, rowControl("abc", LOGIN_BUTTON));
      applyPatch(ctx, buildChannelTablePatch(["abc"]));

      assert.equal(rowShows(ctx, "abc"), true, "precondition: the rebuilt row shows");
      assert.equal(ctx.evaluate(rowControl("abc", LOGIN_BUTTON) + " === null"), true, "precondition: and holds no login icon");
      assert.deepEqual(takeFocusCalls(ctx), [], "nothing is focused");
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });

  test("a removal of the row whose control holds the focus moves nothing", async () => {

    await using ctx = await openLandingPage();

    holdFocus(ctx, rowControl("abc", EDIT_BUTTON));
    applyPatch(ctx, { rows: [{ action: "remove", key: "abc" }] });

    assert.equal(ctx.document.getElementById("display-row-abc"), null, "precondition: the row is gone");
    assert.deepEqual(takeFocusCalls(ctx), [], "nothing is focused");
  });

  test("an older update that applies the held entry in its place carries the focus once, the nested apply landing it and the enclosing one finding none", async () => {

    // The row places the focus on the station ID button by hand while the untouched editor stands, so the held entry's apply, nested in the older update's,
    // rebuilds the row holding it.
    await using ctx = await openLandingPage();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "63636" });

    await openEditForm(ctx, "abc");

    const openName = valueOf(ctx, "edit-name-abc");

    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "64646" }));
    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(openName) + ";");

    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorState('abc')"), "untouched", "precondition: the form reads as it opened");

    holdFocus(ctx, rowControl("abc", STATION_BUTTON));
    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "64646", "precondition: the held entry applied in the older update's place");
    assert.equal(ctx.evaluate("window.harnessHeld.isConnected"), false, "precondition: and rebuilt the row");
    assert.equal(ctx.evaluate("document.activeElement === " + rowControl("abc", STATION_BUTTON)), true, "the rebuilt row's station ID button holds the focus");
    assert.equal(takeFocusCalls(ctx).length, 1, "with one focus call");
  });
});

describe("kit/actions: action dispatcher modifier scoping", () => {

  /* This block guards the class of bug that escaped string-shape tests in the past: an event modifier on an ancestor element (e.g., a form's preventDefault
   * intended for its submit event) silently breaking unrelated events (e.g., keydown on input fields inside the form). The dispatcher uses event-type-prefixed
   * modifier attributes (data-<event>-prevent-default) so each modifier fires only for its own event type. We assert this
   * property by dispatching synthetic events and reading event.defaultPrevented or the open state of a seeded dropdown menu.
   */

  test("data-submit-prevent-default on a form prevents the submit default but NOT keydown defaults on input fields inside the form", async () => {

    /* This test asserts the rule that an event modifier is scoped to its own event type via the data-<event>-* attribute: a submit-scoped preventDefault on a
     * form must not suppress keydown on input fields inside that form, so typed characters still insert. We assert both halves directly: submit gets
     * defaultPrevented; keydown does not.
     */
    await using ctx = await openLandingPage();

    // Seed a form with a submit-scoped prevent-default and an input inside it.
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<form id=\"test-form\" data-submit-action=\"test-submit\" data-submit-prevent-default>' +" +
      "'<input id=\"test-input\" type=\"text\" />' +" +
      "'</form>');"
    );

    // Register a no-op handler for the action so the dispatcher's typo warning doesn't fire.
    ctx.evaluate("window.harnessExports.registerAction('test-submit', () => {});");

    // Dispatch a submit event on the form. The modifier should fire (preventDefault called).
    const submitPrevented = ctx.evaluate(
      "(() => {" +
      "  const form = document.getElementById('test-form');" +
      "  const ev = new window.Event('submit', { bubbles: true, cancelable: true });" +
      "  form.dispatchEvent(ev);" +
      "  return ev.defaultPrevented;" +
      "})()"
    );

    assert.equal(submitPrevented, true, "submit on the form should have its default prevented by data-submit-prevent-default");

    // Dispatch a keydown event on the input. The submit-scoped modifier should NOT fire - the typed character would insert normally.
    const keydownPrevented = ctx.evaluate(
      "(() => {" +
      "  const input = document.getElementById('test-input');" +
      "  const ev = new window.KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'a' });" +
      "  input.dispatchEvent(ev);" +
      "  return ev.defaultPrevented;" +
      "})()"
    );

    assert.equal(keydownPrevented, false, "keydown on an input inside a form with data-SUBMIT-prevent-default must NOT have its default prevented");
  });

  test("data-click-prevent-default on an anchor prevents the click default but NOT submit defaults on a form inside the anchor", async () => {

    /* Symmetric coverage in the other direction: a click-scoped modifier must not leak to submit events. The modifier dispatch is event-type-scoped via the
     * attribute name, so a click modifier and a submit modifier on the same element are independent.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"click-scope\" data-click-action=\"test-click\" data-click-prevent-default>' +" +
      "'<form id=\"inner-form\"><input id=\"inner-input\" /></form>' +" +
      "'</div>');"
    );

    ctx.evaluate("window.harnessExports.registerAction('test-click', () => {});");

    const clickPrevented = ctx.evaluate(
      "(() => {" +
      "  const el = document.getElementById('click-scope');" +
      "  const ev = new window.Event('click', { bubbles: true, cancelable: true });" +
      "  el.dispatchEvent(ev);" +
      "  return ev.defaultPrevented;" +
      "})()"
    );

    assert.equal(clickPrevented, true, "click on the data-click-prevent-default element should have its default prevented");

    const submitPrevented = ctx.evaluate(
      "(() => {" +
      "  const form = document.getElementById('inner-form');" +
      "  const ev = new window.Event('submit', { bubbles: true, cancelable: true });" +
      "  form.dispatchEvent(ev);" +
      "  return ev.defaultPrevented;" +
      "})()"
    );

    assert.equal(submitPrevented, false, "submit on an inner form must NOT have its default prevented by an outer data-CLICK-prevent-default");
  });

  test("registerAction throws on a duplicate action name", async () => {

    // Collision detection catches duplicate action names before they silently overwrite each other and break dispatch in ways hard to localize.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.registerAction('test-collision-action', () => {});");

    const result = ctx.evaluateJson(
      "(() => {" +
      "  try { window.harnessExports.registerAction('test-collision-action', () => {}); return { threw: false }; }" +
      "  catch(e) { return { threw: true, message: e.message }; }" +
      "})()"
    ) as { threw: boolean; message?: string };

    assert.equal(result.threw, true, "second registerAction call for the same name should throw");
    assert.match(result.message ?? "", /already registered/, "error message should name the collision");
  });

  test("a trigger naming an action no feature registered logs a warning naming it", async () => {

    // A misspelled action shows itself at its first press: the dispatcher finds no handler under the name and the console names the attribute and the action.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessWarnings = []; console.warn = (...args) => { window.harnessWarnings.push(args.join(' ')); }; " +
      "document.body.insertAdjacentHTML('beforeend', '<button id=\"typo-trigger\" type=\"button\" data-click-action=\"no-such-action\"></button>'); " +
      "document.getElementById('typo-trigger').click();");

    assert.deepEqual(ctx.evaluateJson("window.harnessWarnings"), ["No handler registered for data-click-action=\"no-such-action\"."],
      "the press logs one warning naming the attribute and the action");
  });
});

describe("kit/actions: action dispatcher delegation", () => {

  /* These rows guard the delegation rules the dispatcher relies on instead of controlling propagation: dispatchAction resolves the CLOSEST trigger, so a
   * trigger nested inside another fires only its own action; and dispatch is registered in the bubble phase without stopping anything, so element-level
   * listeners above a trigger keep receiving the click. Together they let a control sit inside a larger clickable region - the Tags filter button inside the
   * sortable Tags header - without either one cancelling the other.
   */

  test("a click on a trigger nested inside another trigger fires only the nearest action", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"outer-trigger\" data-click-action=\"outer-probe\">' +" +
      "'<button id=\"inner-trigger\" type=\"button\" data-click-action=\"inner-probe\"></button>' +" +
      "'</div>');"
    );

    // Both actions record into one probe so the assertion reads the full firing set rather than two independent booleans.
    ctx.evaluate("window.__probe = { fired: [] };");
    ctx.evaluate("window.harnessExports.registerAction('outer-probe', () => { window.__probe.fired.push('outer'); });");
    ctx.evaluate("window.harnessExports.registerAction('inner-probe', () => { window.__probe.fired.push('inner'); });");

    ctx.evaluate("document.getElementById('inner-trigger').click();");

    const probe = ctx.evaluateJson("window.__probe") as { fired: string[] };

    assert.deepEqual(probe.fired, ["inner"], "only the nearest trigger's action should fire for a click inside a nested trigger");
  });

  test("an element-level click listener on an ancestor fires alongside the trigger's action", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"ancestor-listener\">' +" +
      "'<button id=\"listener-trigger\" type=\"button\" data-click-action=\"listener-probe\"></button>' +" +
      "'</div>');"
    );

    ctx.evaluate("window.__probe = { fired: [] };");
    ctx.evaluate("window.harnessExports.registerAction('listener-probe', () => { window.__probe.fired.push('action'); });");
    ctx.evaluate("document.getElementById('ancestor-listener').addEventListener('click', () => { window.__probe.fired.push('ancestor'); });");

    ctx.evaluate("document.getElementById('listener-trigger').click();");

    const probe = ctx.evaluateJson("window.__probe") as { fired: string[] };

    // The ancestor sits between the trigger and the document, so its bubble-phase listener runs before the document-level action dispatch.
    assert.deepEqual(probe.fired, [ "ancestor", "action" ],
      "an ancestor's own click listener and the trigger's action should both fire, the ancestor's first");
  });
});

describe("kit/render: escapeHtml and the renderers that consume it", () => {

  test("the shared utilities script installs window.escapeHtml and it encodes the special characters", async () => {

    /* The page reaches the one escaper the server shares through the page's own modules. This asserts that the escaper the page holds works in a real DOM, the
     * runtime counterpart to the escaper's own rows in src/utils/markup.test.ts, which check the function in Node.
     */
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("typeof window.harnessExports.escapeHtml"), "function", "the shared script must install window.escapeHtml");
    assert.equal(ctx.evaluate("window.harnessExports.escapeHtml('<b>&\"')"), "&lt;b&gt;&amp;&quot;",
      "window.escapeHtml must encode angle brackets, the ampersand, and the double quote");
  });

  test("channelDisplayHtml escapes the name in text mode so injected markup cannot parse out", async () => {

    /* channelDisplayHtml is the single escape boundary for channel names; callers pass raw names. In text mode the name lands in a span's text content, so a value
     * carrying a <b> tag must surface as entities with no live element. We inject the rendered HTML into the DOM and assert the span's decoded text equals the raw
     * name (round-trips through the entities) and that no <b> element was parsed out.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-text\">' + " +
      "window.harnessExports.channelDisplayHtml({ logoClass: 'lc', logoUrl: '', mode: 'text', name: 'A & <b>C</b>', textClass: 'tc' }) + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#cdh-text b') !== null"), false, "no live <b> may be parsed out of the escaped name");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-text span').textContent"), "A & <b>C</b>", "the span text must round-trip the raw name");
  });

  test("channelDisplayHtml escapes the name in the title attribute so a double quote cannot break out (both mode)", async () => {

    /* In both/logo mode the name lands in the img title (and alt) attribute as well as a span. The double quote is the attribute-breakout vector: an unescaped " in
     * the title would close the attribute and allow injected attributes or markup. We assert the img's decoded title equals the raw name (so the " survived as an
     * entity and did not break the attribute) and that no injected <b> element parsed out.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-both\">' + " +
      "window.harnessExports.channelDisplayHtml({ logoClass: 'lc', logoUrl: 'http://logo/x.png', mode: 'both', name: 'A \"B\" & <b>C</b>', " +
      "textClass: 'tc' }) + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#cdh-both b') !== null"), false, "no live <b> may be parsed out of the escaped name");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-both img').getAttribute('title')"), "A \"B\" & <b>C</b>",
      "the title attribute must round-trip the raw name, proving the double quote did not break out");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-both span').textContent"), "A \"B\" & <b>C</b>", "the span text must round-trip the raw name");
  });

  test("serviceIconHtml escapes the name in both the title attribute and the text span", async () => {

    /* serviceIconHtml mirrors channelDisplayHtml: callers pass raw service names and it is the single escape boundary. We assert the same attribute-breakout and
     * text-context guarantees - the double quote survives as an entity in the title, and an injected <i> tag does not parse out.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"svc-both\">' + " +
      "window.harnessExports.serviceIconHtml({ domain: 'example.com', iconUrl: '', mode: 'both', name: 'S \"x\" & <i>y</i>' }) + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#svc-both i') !== null"), false, "no live <i> may be parsed out of the escaped service name");
    assert.equal(ctx.evaluate("document.querySelector('#svc-both img').getAttribute('title')"), "S \"x\" & <i>y</i>",
      "the title attribute must round-trip the raw service name");
    assert.equal(ctx.evaluate("document.querySelector('#svc-both span').textContent"), "S \"x\" & <i>y</i>", "the span text must round-trip the raw service name");
  });
});

describe("webUrl.shared: safeUrl and renderer URL handling", () => {

  test("the shared utilities script installs window.safeUrl and it gates schemes", async () => {

    /* The page's URL check is the shared safeUrl, beside the escaper. This asserts that the check the page holds works in a real DOM: http/https/relative pass
     * through and a javascript: scheme collapses to the empty string.
     */
    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate("typeof window.harnessExports.safeUrl"), "function", "the shared script must install window.safeUrl");
    assert.equal(ctx.evaluate("window.harnessExports.safeUrl('https://logo.example/x.png')"), "https://logo.example/x.png", "https URLs must pass through");
    assert.equal(ctx.evaluate("window.harnessExports.safeUrl('/relative.png')"), "/relative.png", "relative URLs must pass through");
    assert.equal(ctx.evaluate("window.harnessExports.safeUrl('javascript:alert(1)')"), "", "a javascript: URL must collapse to the empty string");
  });

  test("channelDisplayHtml neutralizes a dangerous-scheme logo URL to an empty src", async () => {

    /* A logo URL with a javascript: scheme must not survive into the img src. safeUrl collapses it to "", so the rendered src is empty (the image fallback then
     * reveals the text). We assert the src is empty and that the crafted scheme string does not appear anywhere in the rendered markup.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-js\">' + " +
      "window.harnessExports.channelDisplayHtml({ logoClass: 'lc', logoUrl: 'javascript:alert(1)', mode: 'both', name: 'NBC', textClass: 'tc' }) + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#cdh-js img').getAttribute('src')"), "", "a javascript: logo URL must render as an empty src");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-js').innerHTML.indexOf('javascript:')"), -1, "the dangerous scheme must not appear in the markup");
  });

  test("channelDisplayHtml escapes a double quote in the logo URL so it cannot break out of the src attribute", async () => {

    /* Even a scheme-valid URL must be attribute-escaped: a double quote in an https URL would otherwise close the src attribute and inject markup. We assert the
     * img's decoded src round-trips the raw URL (so the quote survived as an entity) and that no injected element parsed out.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-q\">' + " +
      "window.harnessExports.channelDisplayHtml({ logoClass: 'lc', logoUrl: 'https://logo.example/x.png?a=1\\\"><img id=pwned src=y>', mode: 'both', name: 'NBC', " +
      "textClass: 'tc' }) + '</div>')");

    assert.ok(ctx.evaluate("document.querySelector('#cdh-q #pwned')") === null, "no injected element may parse out of the escaped src");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-q img').getAttribute('src')"), "https://logo.example/x.png?a=1\"><img id=pwned src=y>",
      "the src attribute must round-trip the raw URL, proving the double quote did not break out");
  });

  test("serviceIconHtml neutralizes a dangerous-scheme icon URL to an empty src", async () => {

    /* serviceIconHtml accepts an explicit iconUrl that becomes the src; a javascript: value must be collapsed to "" by safeUrl just like channelDisplayHtml's logo.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"svc-js\">' + " +
      "window.harnessExports.serviceIconHtml({ domain: 'example.com', iconUrl: 'javascript:alert(1)', mode: 'both', name: 'Svc' }) + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#svc-js img').getAttribute('src')"), "", "a javascript: icon URL must render as an empty src");
    assert.equal(ctx.evaluate("document.querySelector('#svc-js').innerHTML.indexOf('javascript:')"), -1, "the dangerous scheme must not appear in the markup");
  });
});

describe("openLandingPage: a page that fails during its setup", () => {

  test("rejects the setup and closes its page", async () => {

    await checkThrowingSetupClosesPage(openLandingPage);
  });
});

describe("kit/question: the page's question dialog", () => {

  // Asks a question through the page's kit and records each answer it settles with, in the order they settle.
  const ask = (ctx: DisposableDomTestContext, options: string): void => {

    ctx.evaluate("window.harnessAnswers ??= []; window.harnessExports.askQuestion(" + options + ").answer.then((answer) => { window.harnessAnswers.push(answer); });");
  };

  for(const { answer, name, press } of [
    { answer: true, name: "its act's button", press: "document.getElementById('" + QUESTION_IDS.act + "').click();" },
    { answer: false, name: "its way out", press: "document.getElementById('" + QUESTION_IDS.wayOut + "').click();" },
    { answer: false, name: "Escape", press: "document.getElementById('" + QUESTION_IDS.wayOut + "').dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, " +
      "cancelable: true, key: 'Escape' }));" }
  ]) {

    test("a question answers " + String(answer) + " for " + name + ", closing and giving the focus back to its opener", async () => {

      await using ctx = await openLandingPage();

      ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"harness-asker\"></button>'); document.getElementById('harness-asker').focus();");
      ask(ctx, "{ act: 'Go', opener: document.getElementById('harness-asker'), sentence: 'One sentence.', title: 'Go?', variant: 'danger', wayOut: 'Stay' }");

      assert.deepEqual({ focus: ctx.evaluate("document.activeElement?.id"), open: dialogOpen(ctx, QUESTION_IDS.dialog) }, { focus: QUESTION_IDS.wayOut, open: true },
        "precondition: the question opens on its way out");

      ctx.evaluate(press);
      await ctx.flushAsync();

      assert.deepEqual({ answers: ctx.evaluateJson("window.harnessAnswers"), focus: ctx.evaluate("document.activeElement?.id"),
        open: dialogOpen(ctx, QUESTION_IDS.dialog) }, { answers: [answer], focus: "harness-asker", open: false });
    });
  }

  test("a question a dialog asks settles as its way out when that dialog closes, and closes with it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('changelog-modal'));");
    ask(ctx, "{ act: 'Go', owner: document.getElementById('changelog-modal'), sentence: 'One sentence.', title: 'Go?', variant: 'danger', wayOut: 'Stay' }");

    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), true, "precondition: the question stands over the dialog that asked it");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('changelog-modal'));");
    await ctx.flushAsync();

    assert.deepEqual({ answers: ctx.evaluateJson("window.harnessAnswers"), open: dialogOpen(ctx, QUESTION_IDS.dialog) }, { answers: [false], open: false });
  });

  test("a second question asked while one is pending, hidden with its asker, settles the first as its way out before it opens", async () => {

    // The Tag Manager stands in the Channels tab, which the Overview hides, so a question it asks waits hidden with it, pending all the same.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('tag-manager-modal'));");
    ask(ctx, "{ act: 'First', owner: document.getElementById('tag-manager-modal'), sentence: 'The first.', title: 'First?', variant: 'danger', wayOut: 'Stay' }");

    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "precondition: the first question waits hidden with its asker");

    ask(ctx, "{ act: 'Second', sentence: 'The second.', title: 'Second?', variant: 'danger', wayOut: 'Stay' }");
    await ctx.flushAsync();

    assert.deepEqual({ answers: ctx.evaluateJson("window.harnessAnswers"), open: dialogOpen(ctx, QUESTION_IDS.dialog),
      title: ctx.document.getElementById(QUESTION_IDS.title)?.textContent }, { answers: [false], open: true, title: "Second?" });

    ctx.evaluate("document.getElementById('" + QUESTION_IDS.act + "').click();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessAnswers"), [ false, true ], "the second answers for itself");
  });
});
