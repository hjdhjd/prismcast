/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-table.test.ts: DOM-runtime coverage for the channel table controls of the page's channel modules (src/webui/channels/):
 * the row controls and cell editor, the edit form the server builds on open and its advanced options, the updates a channel editor holds and releases, the
 * table's look against the base sheet, the place a row the page inserts or sorts takes in the server's order, the column and disabled-channel visibility, the
 * stream URL copy, and the outside-click closer. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */
import type { CapturedFetchCall, HeldRequest } from "./config-runtime.helpers.ts";
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { EDIT_FORM_REQUEST, SERVICE_BOXES, advancedLabel, advancedOpen, clickRowAction, createUserChannel, dialogOpen, excludeFromHdhr, getDisplay,
  hdhrBoxChecked, heldRequestCount, holdRequests, installFetchSpy, isFocused, openEditForm, openEditor, readSheets, releaseHeld, routeFetch, rowHdhrRendered,
  saveCellEditor, servedDialog, settled, showChannelsTab, valueOf } = await import("./config-runtime.helpers.ts");
const { answerQuestion, holdUndoDismissal, readQuestion } = await import("./config-runtime.helpers.ts");
const { QUESTION_IDS } = await import("../../../../src/routes/root/question.shared.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.shared.ts");
const { UNKNOWN_COLUMN_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/prefs.ts");
const { UNKNOWN_SERVICE_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/service.ts");
const { patchJson, postJson } = await import("../../../helpers/integration.helpers.ts");
const { getActiveTagVocabulary, getChannelListing, mutateChannels, promoteSource } = await import("../../../../src/config/userChannels.ts");
const { getServiceGroup, getSourceLabel, getTuneWalk } = await import("../../../../src/config/services.ts");
const { buildChannelTablePatch } = await import("../../../../src/routes/config/channels/table.ts");

// The abc row's number button and tags button, as script expressions that find each anew in the row the page holds.
const NUMBER_BUTTON = "document.querySelector('#display-row-abc .col-chnum .editable-cell-button')";
const TAGS_BUTTON = "document.querySelector('#display-row-abc .col-tags .editable-cell-button')";

/**
 * Records every focus call the page makes from here on in window.harnessFocusCalls: whether the element is a cell's button, and the preventScroll it asked for,
 * null when it asked none.
 * @param ctx - The DOM test context.
 */
function recordFocusCalls(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; HTMLElement.prototype.focus = function(options) { " +
    "window.harnessFocusCalls.push({ button: this.matches('.editable-cell-button'), preventScroll: options?.preventScroll ?? null }); " +
    "return focus.call(this, options); }; })();");
}

describe("channels/editor: revertChannel", () => {

  test("POSTs /config/channels/<encoded-key>/revert at once, its toast offering Undo", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { message: "Reverted.", previous: "the revert's record", success: true });
    ctx.evaluate("window.harnessExports.revertChannel('a/b')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/a%2Fb/revert");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
  });

  test("a reverted channel comes back by its Undo through the channel restore route, its override and the restored words with it", async () => {

    // The routes answer for real, so the revert's record is the server's own, and the Undo puts back the override the revert removed.
    await using ctx = await openLandingPage();

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: the override takes the channel out of the lineup");

    holdUndoDismissal(ctx);
    ctx.evaluate("window.harnessExports.revertChannel('abc')");
    await ctx.flushAsync();

    assert.equal(rowHdhrRendered(ctx, "abc"), true, "precondition: the revert puts the channel back in the lineup");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");
    await ctx.flushAsync();

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the Undo puts the override back");
    assert.equal(settled(ctx).toasts.at(-1)?.text.startsWith("Channel 'abc' restored."), true, "and says the channel came back");
  });
});

describe("channels/inlineEdit: toggleHdhr (per-row inline checkbox)", () => {

  test("PATCHes /config/channels/<key> with hdhrEnabled mirroring the checkbox state", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" id=\"th-cb\" data-key=\"my-chan\">');"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate(
      "const cb = document.getElementById('th-cb'); cb.checked = true;" +
      "window.harnessExports.toggleHdhr(cb);"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/my-chan");
    assert.equal(calls[0]!.method, "PATCH");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { hdhrEnabled: boolean };

    assert.equal(body.hdhrEnabled, true);
  });

  test("server failure reverts the checkbox to its prior state and surfaces an error toast", async () => {

    /* The optimistic UX: the click already toggled the checkbox; on server failure the handler sets it back to the state the box was rendered with. We seed
     * checked=true over a box rendered unchecked, return a failure envelope, and assert the box ends false (and a toast appeared).
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" id=\"th-cb-2\" data-key=\"my-chan\">');" +
      "const cb = document.getElementById('th-cb-2'); cb.checked = true;"
    );

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve({ success: false, error: 'Persist failed.' }) });");
    ctx.evaluate("window.harnessExports.toggleHdhr(document.getElementById('th-cb-2'))");
    await ctx.flushAsync();

    assert.equal((ctx.document.getElementById("th-cb-2") as unknown as { checked: boolean }).checked, false,
      "server failure must revert the checkbox to its pre-click state");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an error toast must surface on persist failure");
    assert.match(toast.textContent, /Persist failed\./);
  });

  test("a save whose request fails shows why and sets the box back to the state its row was rendered with", async () => {

    // The abc row's box is served checked, so the click unchecks it into a request the routed stub fails.
    await using ctx = await openLandingPage();

    const box = "document.querySelector('#display-row-abc .col-hdhr input')";

    assert.equal(ctx.evaluate(box + ".checked"), true, "precondition: the served row includes the channel");

    routeFetch(ctx, { "/config/channels/abc": { throws: true } });
    ctx.evaluate("(() => { const cb = " + box + "; cb.checked = false; window.harnessExports.toggleHdhr(cb); })();");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to update HDHR setting: The request failed.", type: "error" }], "the failure should show as an error toast");
    assert.equal(ctx.evaluate(box + ".checked"), true, "the box should read as its row was rendered");
  });

  /* Two saves of the abc row's box overlap through the held-answer harness: the box is unchecked and then checked again, so the booted server keeps the channel
   * in the lineup, and the first answer is released as a refusal and the second as the server answered it, in each order. The box reads as the server keeps it
   * after each answer, because a refusal sets a box that is still the row's to the state its render carries and an acceptance renders the row again.
   */
  const hdhrSave: HeldRequest = { method: "PATCH", urlEnd: "/config/channels/abc" };

  for(const refusalFirst of [ true, false ]) {

    test("two overlapping saves of the box, the first refused, leave it as the server keeps it when the " + (refusalFirst ? "refusal" : "acceptance") +
      " lands first", async () => {

      await using ctx = await openLandingPage();

      const box = "document.querySelector('#display-row-abc .col-hdhr input')";
      const answers = [ { name: "refusal", release: "window.harnessHeld.shift().release('The channel could not be saved.');" },
        { name: "acceptance", release: "window.harnessHeld.pop().release(null);" } ];

      assert.equal(ctx.evaluate(box + ".checked"), true, "precondition: the served row includes the channel");

      holdRequests(ctx, [hdhrSave]);
      ctx.evaluate("(() => { const cb = " + box + "; cb.checked = false; window.harnessExports.toggleHdhr(cb); cb.checked = true; " +
        "window.harnessExports.toggleHdhr(cb); })();");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, hdhrSave), 2, "precondition: both saves are held");

      for(const { name, release } of refusalFirst ? answers : answers.toReversed()) {

        ctx.evaluate(release);

        // eslint-disable-next-line no-await-in-loop -- each answer settles before the box is read and the next answer lands.
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(box + ".checked"), true, "the box should read as the server keeps it after the " + name);
      }

      assert.equal(rowHdhrRendered(ctx, "abc"), true, "the row's render should include the channel");
    });
  }

  test("a save's answer the server rendered before a status patch for its row, landing after that patch, leaves the status patch's row", async () => {

    /* The box's save is held, so the booted server renders its answer at request time and only its delivery waits. A later write moves the row's station ID, the
     * builder's own patch of the row after that write is applied as the status display applies an event's patch, and then the save's answer lands.
     */
    await using ctx = await openLandingPage();

    const station = (): string => ctx.evaluate("document.querySelector('#display-row-abc .col-stationid').getAttribute('data-value')") as string;

    holdRequests(ctx, [hdhrSave]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, hdhrSave), 1, "precondition: the save's answer is held");

    await patchJson(ctx, "/config/channels/abc", { stationId: "77777" });
    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(["abc"])) + ");");

    assert.equal(station(), "77777", "precondition: the status patch draws the row after the later write");

    await releaseHeld(ctx, hdhrSave);

    assert.equal(station(), "77777", "the answer rendered before the status patch should leave its row");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "a row that carries the save the answer was for");
  });

  test("a box holding the focus keeps it through its save's render, on the box the rebuilt row holds", async () => {

    await using ctx = await openLandingPage();

    const box = "document.querySelector('#display-row-abc .col-hdhr input')";

    ctx.evaluate("(() => { const cb = " + box + "; window.harnessOldBox = cb; cb.focus(); cb.checked = false; window.harnessExports.toggleHdhr(cb); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessOldBox.isConnected"), false, "precondition: the save rebuilt the row");
    assert.equal(ctx.evaluate("document.activeElement === " + box), true, "the rebuilt row's box holds the focus");
  });
});

describe("channels/inlineEdit: startInlineEdit (channel number / station ID)", () => {

  test("replaces the cell with an input, focuses it, and pre-populates with data-value", async () => {

    /* The handler swaps td.innerHTML for a single input.inline-edit, focuses, and selects. The input's value is the existing data-value attribute.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td\" data-field=\"channelNumber\" data-key=\"my-chan\" data-value=\"42\">42</td></tr></tbody></table>');"
    );

    ctx.evaluate("window.harnessExports.startInlineEdit(document.getElementById('sie-td'))");

    const input = ctx.document.querySelector("#sie-td input.inline-edit");

    assert.ok(input, "td must contain an input.inline-edit after startInlineEdit");
    assert.equal((input as unknown as { value: string }).value, "42", "input must be pre-populated with data-value");
    assert.equal(input.getAttribute("type"), "number", "channelNumber field must use type=number");
  });

  test("Escape restores the original cell content without firing fetch", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td-esc\" data-field=\"stationId\" data-key=\"abc\" data-value=\"10001\">10001</td></tr></tbody></table>');"
    );
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.startInlineEdit(document.getElementById('sie-td-esc'))");

    /* Dispatch an Escape keydown via the input's addEventListener-bound handler. The handler reads e.key, so a synthetic KeyboardEvent works.
     */
    ctx.evaluate(
      "const inp = document.querySelector('#sie-td-esc input.inline-edit');" +
      "inp.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' }));"
    );
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector("#sie-td-esc input.inline-edit") === null, "Escape must restore the cell (input gone)");
    assert.equal(ctx.document.getElementById("sie-td-esc")?.textContent, "10001", "original text content must be restored");
    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0, "Escape must NOT fetch");
  });

  test("Enter PATCHes /config/channels/<key> with the typed channelNumber as an integer", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td-enter\" data-field=\"channelNumber\" data-key=\"my-chan\" data-value=\"5\">5</td></tr></tbody></table>');"
    );
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.startInlineEdit(document.getElementById('sie-td-enter'))");
    ctx.evaluate(
      "const inp = document.querySelector('#sie-td-enter input.inline-edit');" +
      "inp.value = '99';" +
      "inp.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' }));"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels/my-chan");
    assert.equal(calls[0]!.method, "PATCH");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { channelNumber: number | null };

    assert.equal(body.channelNumber, 99, "channelNumber must be parsed as integer (number, not string)");
  });

  test("Empty channelNumber input on Enter sends null (the clear signal)", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td-empty\" data-field=\"channelNumber\" data-key=\"my-chan\" data-value=\"7\">7</td></tr></tbody></table>');"
    );
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.startInlineEdit(document.getElementById('sie-td-empty'))");
    ctx.evaluate(
      "const inp = document.querySelector('#sie-td-empty input.inline-edit');" +
      "inp.value = '';" +
      "inp.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' }));"
    );
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { channelNumber: number | null };

    assert.equal(body.channelNumber, null, "empty channelNumber must serialize as null (the clear signal)");
  });

  test("a press on a cell's button opens the cell's editor in place of the button", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("(() => { const button = " + NUMBER_BUTTON + "; button.focus(); button.click(); })();");

    assert.equal(ctx.evaluate("document.querySelector('#display-row-abc .col-chnum').firstElementChild.matches('input.inline-edit')"), true,
      "the cell holds the editor where its button stood");
    assert.equal(ctx.evaluate("document.activeElement.matches('#display-row-abc .col-chnum > input.inline-edit')"), true, "and the editor takes the focus");
  });

  test("Escape with a typed value restores the cell with the focus on its button, and the blur the input's removal can fire sends nothing", async () => {

    // The page's synthetic DOM fires no blur as a focused input leaves the page, and a browser can, so the row dispatches the blur itself.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate("(() => { const button = " + NUMBER_BUTTON + "; button.focus(); button.click(); window.harnessInput = document.activeElement; " +
      "window.harnessInput.value = '777'; window.harnessInput.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' })); " +
      "window.harnessInput.dispatchEvent(new FocusEvent('blur')); })();");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0, "nothing is sent");
    assert.equal(ctx.evaluate("document.activeElement === " + NUMBER_BUTTON), true, "the cell's restored button holds the focus");
  });

  test("Enter with a changed value ends with the focus on the saved row's button, its focus asking no scroll of its own, " +
    "its label carrying the new value", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("(() => { const button = " + NUMBER_BUTTON + "; button.focus(); button.click(); window.harnessOldButton = button; })();");
    recordFocusCalls(ctx);
    ctx.evaluate("(() => { const input = document.activeElement; input.value = '777'; input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' })); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#display-row-abc .col-chnum').getAttribute('data-value')"), "777", "precondition: the row is the save's render");
    assert.equal(ctx.evaluate("document.activeElement === " + NUMBER_BUTTON), true, "the saved row's button holds the focus");
    assert.equal(ctx.evaluate(NUMBER_BUTTON + ".getAttribute('aria-label')"), "Channel number for ABC: 777", "and the label reads the saved value");
    assert.deepEqual((ctx.evaluateJson("window.harnessFocusCalls") as { button: boolean; preventScroll: boolean | null }[]).at(-1),
      { button: true, preventScroll: true }, "with a focus that asks no scroll of its own");
  });

  test("a blur's save leaves the focus where the user moved it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("(() => { document.querySelector('#display-row-abc .col-chnum').click(); const input = document.activeElement; input.value = '778'; " +
      "document.getElementById('show-disabled-toggle').focus(); input.dispatchEvent(new FocusEvent('blur')); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#display-row-abc .col-chnum').getAttribute('data-value')"), "778", "precondition: the blur saved the value");
    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control the user moved to keeps the focus");
  });

  test("Escape while an Enter's save is in flight, the answer then rebuilding the row, leaves the focus on the cell's button the rebuilt row holds", async () => {

    // The save's answer is held, so Escape restores the cell with the focus on its button before the answer rebuilds the row around that button.
    await using ctx = await openLandingPage();

    const cellSave: HeldRequest = { method: "PATCH", urlEnd: "/config/channels/abc" };

    holdRequests(ctx, [cellSave]);
    ctx.evaluate("(() => { const button = " + NUMBER_BUTTON + "; button.focus(); button.click(); const input = document.activeElement; input.value = '779'; " +
      "input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' })); input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' })); " +
      "window.harnessRestored = document.activeElement; })();");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, cellSave), 1, "precondition: the save's answer is held");
    assert.equal(ctx.evaluate("window.harnessRestored === " + NUMBER_BUTTON), true, "precondition: Escape left the focus on the restored cell's button");

    await releaseHeld(ctx, cellSave);

    assert.equal(ctx.evaluate("document.querySelector('#display-row-abc .col-chnum').getAttribute('data-value')"), "779", "precondition: the row is the save's render");
    assert.equal(ctx.evaluate("window.harnessRestored.isConnected"), false, "precondition: the answer rebuilt the row");
    assert.equal(ctx.evaluate("document.activeElement === " + NUMBER_BUTTON), true, "the rebuilt row's button holds the focus");
  });
});

describe("channels/tagDropdown: toggleInlineTagDropdown (the tags cell)", () => {

  test("Escape on the open dropdown closes it through the save hook, which sends the change it holds", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate(TAGS_BUTTON + ".click();");
    await ctx.flushAsync();

    const tag = ctx.evaluate("(() => { const box = Array.from(document.querySelectorAll('#inline-tag-portal .inline-tag-checkbox')).find((b) => !b.checked); " +
      "box.checked = true; box.focus(); return box.getAttribute('data-tag'); })()") as string;

    ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(ctx.evaluate("document.getElementById('inline-tag-portal').matches(':popover-open')"), false, "Escape closes the dropdown");
    assert.equal(calls.length, 1, "the close sends one save");
    assert.equal(calls[0]!.url, "/config/channels/abc");
    assert.equal(calls[0]!.method, "PATCH");
    assert.ok((JSON.parse(calls[0]!.body ?? "{}") as { tags: string[] }).tags.includes(tag), "carrying the tag the box added");
  });

  /* A key's press on the abc row's tags button: the focus on it and the click a browser makes of the key, whose detail reads 0. The page hides the Tags column
   * until the column picker shows it, and a menu's close gives the focus back only to a control the page renders, so the column shows first, as the picker
   * leaves it.
   */
  const pressTags = "(() => { document.querySelector('.channel-table').classList.remove('hide-col-tags'); const button = " + TAGS_BUTTON + "; button.focus(); " +
    "button.click(); })();";
  const escape = "document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));";

  test("a key's press on the cell's button opens the dropdown onto its first box, and Escape with no change lands on the button", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate(pressTags);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#inline-tag-portal .inline-tag-checkbox')"), true, "the first box takes the focus");

    ctx.evaluate(escape);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === " + TAGS_BUTTON), true, "Escape lands on the cell's button");
    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0, "and a dropdown holding no change sends nothing");
  });

  test("a change then Escape sends its save and lands on the button of the row the save rebuilt", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(pressTags + "window.harnessOldTags = " + TAGS_BUTTON + ";");
    await ctx.flushAsync();
    ctx.evaluate("(() => { const box = document.querySelector('#inline-tag-portal .inline-tag-checkbox[data-tag=\"News\"]'); box.checked = true; box.focus(); })();");
    ctx.evaluate(escape);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#display-row-abc .col-tags').getAttribute('data-tags')"), "Local,News",
      "precondition: the row is the save's render");
    assert.equal(ctx.evaluate("window.harnessOldTags.isConnected"), false, "precondition: the save rebuilt the row");
    assert.equal(ctx.evaluate("document.activeElement === " + TAGS_BUTTON), true, "the rebuilt row's button holds the focus");
  });

  test("a save that leaves its row out of the narrowed tag filter lands on the tags button of the next row the filter shows", async () => {

    // The filter shows the Local rows alone, abc and nbc, with cnn's News row between them hidden, and the save takes Local off abc.
    await using ctx = await openLandingPage();

    ctx.evaluate("for(const box of document.querySelectorAll('.tag-filter-checkbox')) box.checked = box.getAttribute('data-tag') === 'Local'; " +
      "window.harnessExports.channelTable.applyTagColumnFilter();");
    ctx.evaluate(pressTags);
    await ctx.flushAsync();
    ctx.evaluate("(() => { const box = document.querySelector('#inline-tag-portal .inline-tag-checkbox[data-tag=\"Local\"]'); box.checked = false; box.focus(); })();");
    ctx.evaluate(escape);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('display-row-abc').classList.contains('tag-filtered')"), true, "precondition: the filter hides the saved row");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#display-row-nbc .col-tags .editable-cell-button')"), true,
      "the next row the filter shows holds the focus");
  });

  test("a mouse's open of the dropdown moves no focus", async () => {

    await using ctx = await openLandingPage();

    recordFocusCalls(ctx);
    ctx.evaluate(TAGS_BUTTON + ".dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, detail: 1 }));");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('inline-tag-portal').matches(':popover-open')"), true, "precondition: the dropdown opened");
    assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls"), [], "no control is focused");
  });

  // A row's tags button, whether the menu shows, and the boxes it holds checked, as script expressions, with the Tags column shown as the picker leaves it.
  const tagsButtonOf = (key: string): string => "document.querySelector('#display-row-" + key + " .col-tags .editable-cell-button')";
  const tagMenuOpen = "document.getElementById('inline-tag-portal').matches(':popover-open')";
  const checkedBoxes = "Array.from(document.querySelectorAll('#inline-tag-portal .inline-tag-checkbox:checked'), (box) => box.getAttribute('data-tag'))";
  const showTagsColumn = "document.querySelector('.channel-table').classList.remove('hide-col-tags');";

  // The tag saves the page sent, each as its channel's address and the tags it carries, sorted.
  const tagSaves = (ctx: DisposableDomTestContext): { tags: string[]; url: string }[] => (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])
    .filter(({ method }) => method === "PATCH").map(({ body, url }) => ({ tags: (JSON.parse(body ?? "{}") as { tags: string[] }).tags.toSorted(), url }));

  test("a press on another row's tags button saves the change the menu holds before that row's boxes are drawn, and a second press on it closes " +
    "the menu", async () => {

    /* The stand-in fires a hide's beforetoggle at once and queues its toggle, as a browser does, so the save, which runs before the menu hides, reads the first
     * row's boxes ahead of the press drawing the second row's, where a save run at the toggle would read the second row's and send nothing.
     */
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { patch: {}, success: true });
    ctx.evaluate(showTagsColumn + tagsButtonOf("abc") + ".click();");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#inline-tag-portal .inline-tag-checkbox[data-tag=\"News\"]').checked = true;");
    ctx.evaluate(tagsButtonOf("nbc") + ".click();");
    await ctx.flushAsync();

    assert.deepEqual(tagSaves(ctx), [{ tags: [ "Local", "News" ], url: "/config/channels/abc" }], "the first row's change is sent once, from its own boxes");
    assert.equal(ctx.evaluate(tagMenuOpen), true, "the menu stands open for the second row");
    assert.deepEqual(ctx.evaluateJson(checkedBoxes), ctx.evaluateJson("document.querySelector('#display-row-nbc .col-tags').getAttribute('data-tags').split(',')"),
      "with the second row's tags checked");
    assert.equal(ctx.evaluate(tagsButtonOf("nbc") + ".getAttribute('popovertarget')"), "inline-tag-portal", "the second row's button names the menu");
    assert.equal(ctx.evaluate(tagsButtonOf("abc") + ".hasAttribute('popovertarget')"), false, "and the first row's names none");

    ctx.evaluate(tagsButtonOf("nbc") + ".click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(tagMenuOpen), false, "a second press on the second row's button closes the menu");
    assert.equal(tagSaves(ctx).length, 1, "and a menu holding no change sends nothing");
  });

  test("an open tag menu follows its row through a patch that rebuilds it, and closes, its change sent, once the Tags filter hides the rebuilt row", async () => {

    // The filter shows the Local rows alone. A change arriving as a patch rebuilds abc's row twice: first as it stands, then with Local gone, after the menu's box
    // holds a change.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { patch: {}, success: true });
    ctx.evaluate(showTagsColumn + "for(const box of document.querySelectorAll('.tag-filter-checkbox')) box.checked = box.getAttribute('data-tag') === 'Local'; " +
      "window.harnessExports.channelTable.applyTagColumnFilter(); window.harnessOldTags = " + tagsButtonOf("abc") + "; window.harnessOldTags.click();");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#inline-tag-portal .inline-tag-checkbox[data-tag=\"News\"]').checked = true;");
    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(["abc"])) + ");");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessOldTags.isConnected"), false, "precondition: the patch rebuilt the row");
    assert.equal(ctx.evaluate(tagMenuOpen), true, "the menu stays open");
    assert.equal(ctx.evaluate(tagsButtonOf("abc") + ".getAttribute('popovertarget')"), "inline-tag-portal", "named on the rebuilt row's button");
    assert.equal(ctx.evaluate(tagsButtonOf("abc") + ".style.getPropertyValue('anchor-name')"), "--inline-tag-portal", "which carries the anchor it stands against");
    assert.deepEqual(tagSaves(ctx), [], "its change waiting for its close");

    await mutateChannels((data) => {

      data.channels["abc"] = { tags: ["News"] };
    });
    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(["abc"])) + ");");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('display-row-abc').classList.contains('tag-filtered')"), true, "precondition: the filter hides the rebuilt row");
    assert.equal(ctx.evaluate(tagMenuOpen), false, "the menu closes");
    assert.deepEqual(tagSaves(ctx), [{ tags: [ "Local", "News" ], url: "/config/channels/abc" }], "its hook sending the change it held");
  });

  test("a tag made in Manage Tags joins the tag menu's boxes, and the next press on a row's tags button checks them from that row's tags", async () => {

    // The Tag Manager's Add answers through the app's tag route, so the boxes the menu takes are the ones the server renders for the vocabulary the create leaves.
    await using ctx = await openLandingPage();

    const boxes = "Array.from(document.querySelectorAll('#inline-tag-portal .inline-tag-checkbox'), (box) => box.getAttribute('data-tag'))";

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openTagManager(); document.getElementById('tag-manager-input').value = 'Weekend'; " +
      "document.querySelector('#tag-manager-modal [data-click-action=\"" + ACTIONS.createTag + "\"]').click();");
    await ctx.flushAsync();

    assert.equal(getActiveTagVocabulary().includes("Weekend"), true, "precondition: the create landed");
    assert.deepEqual(ctx.evaluateJson(boxes), getActiveTagVocabulary(), "the menu holds a box for each tag of the vocabulary, the new one among them");

    ctx.evaluate("window.harnessExports.closeTagManager(); " + showTagsColumn + tagsButtonOf("abc") + ".click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(tagMenuOpen), true, "precondition: the menu opened for the row");
    assert.deepEqual(ctx.evaluateJson(checkedBoxes), ctx.evaluateJson("document.querySelector('#display-row-abc .col-tags').getAttribute('data-tags').split(',')"),
      "its boxes are checked from the pressed row's tags");
  });
});

describe("channels/addForm: the Show Advanced Options toggle and toggleProfileReference", () => {

  test("the Show Advanced Options toggle opens and closes its section, its label following", async () => {

    /* The summary the server renders in the add form, pressed as a person presses it, so the section it opens and its labels are the server's markup. The editor
     * lays the same fields flat.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelector('#add-advanced > summary').click();");

    assert.equal(advancedOpen(ctx), true, "the first click should open the section");
    assert.equal(advancedLabel(ctx), "Hide Advanced Options", "the label should offer to hide the open section");

    ctx.evaluate("document.querySelector('#add-advanced > summary').click();");

    assert.equal(advancedOpen(ctx), false, "the second click should close the section");
    assert.equal(advancedLabel(ctx), "Show Advanced Options", "the label should offer to show the closed section");
  });

  test("a service pill opens the Show Advanced Options section, its label following, and keeps it open", async () => {

    await using ctx = await openLandingPage();

    clickRowAction(ctx, "add-channel-form", ACTIONS.selectServicePill);

    assert.deepEqual([ advancedOpen(ctx), advancedLabel(ctx) ], [ true, "Hide Advanced Options" ], "a pill opens the closed section");

    clickRowAction(ctx, "add-channel-form", ACTIONS.selectServicePill);
    clickRowAction(ctx, "add-channel-form", ACTIONS.selectServicePill);

    assert.deepEqual([ advancedOpen(ctx), advancedLabel(ctx) ], [ true, "Hide Advanced Options" ], "and a pill chosen again leaves it open");
  });

  test("the add form's link opens the profile reference beside itself, reading expanded, and the panel's close closes it, the link reading collapsed", async () => {

    await using ctx = await openLandingPage();

    const link = "document.querySelector('#add-channel-form [data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]')";
    const read = (): unknown => ctx.evaluateJson("({ expanded: " + link + ".getAttribute('aria-expanded'), open: document.getElementById('profile-reference')" +
      ".classList.contains('profile-reference-expanded') })");

    ctx.evaluate(link + ".click();");
    assert.deepEqual(read(), { expanded: "true", open: true }, "the link opens the panel");

    ctx.evaluate("document.querySelector('#profile-reference .profile-reference-close').click();");
    assert.deepEqual(read(), { expanded: "false", open: false }, "and the panel's close closes it");

    ctx.evaluate(link + ".click();");
    ctx.evaluate(link + ".click();");
    assert.deepEqual(read(), { expanded: "false", open: false }, "as a second press on the link does");
  });
});

describe("channels/columns: toggleDisabledVisibility", () => {

  test("checking the toggle removes 'hide-disabled' from the channel-table and persists the preference", async () => {

    /* The toggle sets a localStorage flag and toggles a class on .channel-table. Assert both endpoints.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "const t = document.querySelector('.channel-table'); t.classList.add('hide-disabled');" +
      "const cb = document.getElementById('show-disabled-toggle'); cb.checked = true;"
    );
    ctx.evaluate("window.harnessExports.toggleDisabledVisibility()");

    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-disabled')"), false,
      "checked toggle must REMOVE the hide-disabled class");
    assert.equal(ctx.evaluate("localStorage.getItem('prismcast-show-disabled-channels')"), "true",
      "preference must persist as 'true' on enable");
  });

  test("unchecking the toggle re-adds 'hide-disabled' and removes the preference key", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "const cb = document.getElementById('show-disabled-toggle'); cb.checked = false;" +
      "localStorage.setItem('prismcast-show-disabled-channels', 'true');"
    );
    ctx.evaluate("window.harnessExports.toggleDisabledVisibility()");

    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-disabled')"), true,
      "unchecked toggle must ADD the hide-disabled class");
    assert.equal(ctx.evaluate("localStorage.getItem('prismcast-show-disabled-channels')"), null,
      "unchecking must REMOVE the preference key");
  });
});

describe("channels/actions: copyStreamUrl", () => {

  test("an item of a row's copy menu copies the stream address of the channel the menu is open for and closes the menu", async () => {

    await using ctx = await openLandingPage();

    const menuOpen = (): unknown => ctx.evaluate("document.getElementById('channel-copy-menu').matches(':popover-open')");

    ctx.evaluate("window.harnessClipboardWrite = null; Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: (text) => { " +
      "window.harnessClipboardWrite = text; return Promise.resolve(); } } });");
    ctx.evaluate("document.querySelector('#display-row-nbc .btn-icon-copy').click();");
    await ctx.flushAsync();

    assert.equal(menuOpen(), true, "precondition: the row's copy button opens the menu");

    ctx.evaluate("document.querySelector('#channel-copy-menu [data-protocol=\"hls\"]').click();");
    await ctx.flushAsync();

    assert.deepEqual({ copied: ctx.evaluate("window.harnessClipboardWrite"), open: menuOpen() },
      { copied: String(ctx.evaluate("location.origin")) + "/hls/nbc/stream.m3u8", open: false }, "the item copies the channel's address, and the menu closes");
  });

  test("HLS type composes /hls/<key>/stream.m3u8 against location.origin and dispatches to copyToClipboard", async () => {

    /* copyStreamUrl is a thin wrapper. We override navigator.clipboard.writeText to capture the URL string.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );
    ctx.evaluate("window.harnessExports.copyStreamUrl('hls', 'nbc')");
    await ctx.flushAsync();

    const written = ctx.evaluate("window.harnessClipboardWrite") as string;

    assert.match(written, /\/hls\/nbc\/stream\.m3u8$/, "HLS URL must end with /hls/<key>/stream.m3u8");
    assert.match(written, /^http/, "URL must include the origin (full http(s) URL)");
    assert.deepEqual(settled(ctx).toasts, [{ text: "Stream URL copied to clipboard.", type: "success" }]);
  });

  test("MPEG-TS type composes /stream/<key>", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );
    ctx.evaluate("window.harnessExports.copyStreamUrl('mpegts', 'sports')");
    await ctx.flushAsync();

    assert.match(ctx.evaluate("window.harnessClipboardWrite") as string, /\/stream\/sports$/);
  });

  test("a copy menu a key opened, its row then rebuilt by an update, closes by Escape onto the copy button the new row holds", async () => {

    await using ctx = await openLandingPage();

    const copyButton = "document.querySelector('#display-row-abc .btn-icon-copy')";

    ctx.evaluate("(() => { window.harnessOldCopy = " + copyButton + "; window.harnessOldCopy.focus(); window.harnessOldCopy.click(); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement.textContent"), "Copy HLS URL", "precondition: a key's open gives the menu's first item the focus");

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessOldCopy.isConnected"), false, "precondition: the update rebuilt the row");

    ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(ctx.evaluate("document.activeElement === " + copyButton), true, "the focus goes to the copy button the rebuilt row holds");
  });
});

describe("channels/editor: showEditForm and hideEditForm", () => {

  test("showEditForm opens the dialog on the form the server built, its display row staying shown", async () => {

    // The open places the form the server builds for abc in the one shell, which names the channel it holds and takes the title the form carries.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    assert.equal(openEditor(ctx), "abc", "the dialog should open on abc's form");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor-title').textContent"), "Edit ABC", "the dialog's header should name the channel");
    assert.equal(ctx.evaluate("document.querySelector('#channel-editor-content form .form-buttons button[type=\"submit\"]').textContent"), "Save Changes",
      "the form should carry its own footer");
  });

  test("hideEditForm empties the shell and closes the dialog", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("window.harnessExports.hideEditForm('abc')");

    assert.equal(dialogOpen(ctx, "channel-editor"), false, "the dialog should close");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor').getAttribute('data-channel-key')"), null, "the shell should name no channel");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor-content').innerHTML"), "", "the form should leave the shell");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown");
  });

  test("a tag box's change writes the form's checked tags, sorted and joined, into the hidden tags field the form submits", async () => {

    // Each tag box of the edit form carries the hidden field's action, which the dispatcher runs at the box's change. The row first unchecks every box with no
    // change dispatched, so the field reads what each change the row makes leaves.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const boxes = "document.querySelectorAll('#edit-channel-form-abc .tag-checkbox')";
    const tags = ctx.evaluateJson("Array.from(" + boxes + ", (box) => box.getAttribute('data-tag'))") as string[];
    const last = tags.length - 1;

    // Sets one box and dispatches its change, and reads the hidden field after it.
    const change = (index: number, checked: boolean): unknown => ctx.evaluate("(() => { const box = " + boxes + "[" + String(index) + "]; box.checked = " +
      String(checked) + "; box.dispatchEvent(new Event('change', { bubbles: true })); return document.getElementById('edit-abc-tags-hidden').value; })()");

    assert.ok(tags.length > 1, "precondition: the form offers several tags");

    ctx.evaluate("for(const box of " + boxes + ") box.checked = false;");

    assert.equal(change(last, true), tags[last], "a checked box writes its tag");
    assert.equal(change(0, true), [ tags[0], tags[last] ].toSorted().join(", "), "another checked box joins it, the tags sorted and joined");
    assert.equal(change(last, false), tags[0], "and an unchecked box leaves the field");
  });
});

describe("channels/editor: one channel editor shell serves every channel", () => {

  /* One shell serves every channel, and the form opens only when it lands, so the table's rows stay clickable during a load. An open dialog covers the rows, so a new
   * open over an open form reaches the page programmatically here, as a row's own click cannot, which holds each rule on its own. Each row opens abc and ae, channels
   * of the page's catalog.
   */

  for(const newestFirst of [ true, false ]) {

    test("a new open marks another channel's load closed, " + (newestFirst ? "the newest answer landing first" : "the closed load's answer landing first"), async () => {

      await using ctx = await openLandingPage();

      showChannelsTab(ctx);
      holdRequests(ctx, [EDIT_FORM_REQUEST]);
      clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
      clickRowAction(ctx, "display-row-ae", ACTIONS.showEditForm);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "precondition: each Edit asked for its form");

      ctx.evaluate(newestFirst ? "window.harnessHeld.pop().release(null);" : "window.harnessHeld.shift().release(null);");
      await ctx.flushAsync();

      assert.equal(openEditor(ctx), newestFirst ? "ae" : null, "only the newest open's answer should open the dialog");

      await releaseHeld(ctx, EDIT_FORM_REQUEST);

      assert.equal(openEditor(ctx), "ae", "the newest open should end holding the dialog");
      assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the closed load should place no form");
    });
  }

  test("a landing for another channel is dropped while the shell holds changes, the typed form standing", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    await openEditForm(ctx, "ae");

    assert.equal(openEditor(ctx), "abc", "the dialog should stay on the channel the user changed");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typed value should be intact");
    assert.ok(!ctx.document.getElementById("edit-channel-form-ae"), "the other channel's answer should place no form");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor-title').textContent"), "Edit ABC", "the title should stay the held channel's");
    assert.deepEqual(settled(ctx).toasts, [], "the dropped answer should show nothing");
  });

  test("a landing for another channel over an untouched form closes that editor, applying what its row held, and opens on the first field", async () => {

    await using ctx = await openLandingPage();

    // abc's update is held while its form holds typing, and the typing undone leaves the form untouched with the entry still held.
    await openEditForm(ctx, "abc");

    const opened = valueOf(ctx, "edit-name-abc");

    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(rowHdhrRendered(ctx, "abc"), true, "precondition: the update is held");

    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(opened) + ";");
    await openEditForm(ctx, "ae");

    assert.equal(openEditor(ctx), "ae", "the dialog should move to the new channel");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the untouched form should leave the shell");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the closed editor's row should apply what it held");
    assert.equal(isFocused(ctx, "edit-name-ae"), true, "the new form's first field should hold the focus");
  });

  test("a form that loses its reload to a new open is marked as having missed the update, so its save loads the form again", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const opened = valueOf(ctx, "edit-name-abc");

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "precondition: the update starts a reload of the untouched form");

    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    ctx.evaluate("window.harnessExports.showEditForm('ae');");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(openEditor(ctx), "abc", "precondition: the typed form holds the dialog");
    assert.equal(hdhrBoxChecked(ctx, "abc"), true, "precondition: the form is the render from before the update");

    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(opened) + ";");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 3, "the save should load the form again");
  });

  test("a close for a channel the shell does not hold leaves the open editor alone", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    ctx.evaluate("window.harnessExports.hideEditForm('ae')");

    assert.equal(openEditor(ctx), "abc", "the dialog should stay open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typed value should be intact");
    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorState('ae')"), "none", "the other channel has no editor");
    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorState('abc')"), "changed", "the shell's channel holds the change");
  });

  test("a remove for the channel the shell holds closes the editor with a toast, and a remove for another leaves it", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [{ action: 'remove', key: 'ae' }] });");

    assert.ok(!ctx.document.getElementById("display-row-ae"), "precondition: the remove took the other row");
    assert.equal(openEditor(ctx), "abc", "a remove for another channel should leave the dialog open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typed value should be intact");
    assert.deepEqual(settled(ctx).toasts, [], "a remove for another channel should say nothing");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [{ action: 'remove', key: 'abc' }] });");

    assert.equal(openEditor(ctx), null, "a remove for the shell's channel should close the dialog");
    assert.equal(dialogOpen(ctx, "channel-editor"), false, "the dialog should leave the screen");
    assert.deepEqual(settled(ctx).toasts, [{ text: "This channel was removed, so its editor closed.", type: "info" }], "the close should say why");
  });

  test("a form's missed-update mark leaves with its form, so another channel's save from the same shell sends at once", async () => {

    await using ctx = await openLandingPage();

    // abc's form misses an update while it holds typing, and Cancel takes the form and its mark away.
    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(openEditor(ctx), null, "precondition: Cancel closed the editor");

    clickRowAction(ctx, "display-row-ae", ACTIONS.showEditForm);
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(openEditor(ctx), "ae", "precondition: the shell holds the next channel's form");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "precondition: abc's reload and ae's open each asked for a form");

    ctx.evaluate("(() => { const send = window.fetch; window.harnessPuts = 0; window.fetch = (url, opts) => { " +
      "if(opts && (opts.method === 'PUT')) window.harnessPuts++; return send(url, opts); }; })();");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-ae') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the save should load no form, because ae's form missed nothing");
    assert.equal(ctx.evaluate("window.harnessPuts"), 1, "the save should send at once");
  });
});

describe("channels/editor: Escape and the focus in the edit form", () => {

  /* A key pressed in the form reaches the page's modal stack as a browser's keydown does, bubbling from the control it was pressed in to the document. A composing
   * press is one an input method is still building, and a handled press is one a listener on the control has already prevented.
   */
  const pressKey = (ctx: DisposableDomTestContext, id: string, key: string, kind: "composing" | "handled" | "plain" = "plain"): void => {

    ctx.evaluate("(() => { const control = document.getElementById('" + id + "');" +
      ((kind === "handled") ? " control.addEventListener('keydown', (event) => event.preventDefault(), { once: true });" : "") +
      " control.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, isComposing: " + String(kind === "composing") + ", key: '" + key +
      "' })); })();");
  };

  /* Reads whether the editor's close carried the focus to a row's control through channelTable.focusRowControl, whose walk every carry through a rebuild takes:
   * the control holds the focus, and the last focus call recordFocusCalls recorded asked for no scroll of its own, as that walk's focus does.
   */
  const carriedTo = (ctx: DisposableDomTestContext, key: string, selector: string): boolean => {

    return ctx.evaluate("(document.activeElement === document.querySelector('#display-row-" + key + " " + selector + "')) && " +
      "(window.harnessFocusCalls?.at(-1)?.preventScroll === true)") as boolean;
  };

  // Reads whether the editor's close carried the focus to a row's Edit button.
  const editButtonFocused = (ctx: DisposableDomTestContext, key: string): boolean => carriedTo(ctx, key, "[data-click-action=\"" + ACTIONS.showEditForm + "\"]");

  // Reads whether the editor's close carried the focus to a row's Sources cell.
  const sourcesCellFocused = (ctx: DisposableDomTestContext, key: string): boolean => carriedTo(ctx, key, ".sources-cell");

  test("Edit gives the focus to the form's first field", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "abc", "precondition: the editor is open");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "the form's first field should hold the focus");
  });

  for(const { close, name } of [
    { close: (ctx: DisposableDomTestContext): void => clickRowAction(ctx, "channel-editor", ACTIONS.closeChannelEditor), name: "The dialog's X" },
    { close: (ctx: DisposableDomTestContext): void => pressKey(ctx, "edit-name-abc", "Escape"), name: "Escape" }
  ]) {

    test(name + " closes an untouched editor with no question", async () => {

      await using ctx = await openLandingPage();

      await openEditForm(ctx, "abc");
      close(ctx);

      assert.equal(openEditor(ctx), null, "the editor should close");
      assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "an untouched editor has nothing to discard");
      assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should show");
    });

    test(name + " opens the discard question over a changed editor, naming the channel, on Keep Editing, with no native confirm", async () => {

      await using ctx = await openLandingPage();

      await openEditForm(ctx, "abc");

      const opened = valueOf(ctx, "edit-name-abc");

      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
      close(ctx);

      assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), true, "the question should open");
      assert.equal(ctx.document.getElementById(QUESTION_IDS.title)?.textContent, "Discard Changes?", "the title should read as the other dialogs' do");
      assert.equal(ctx.document.getElementById(QUESTION_IDS.sentence)?.textContent, "Your changes to " + opened + " have not been saved.",
        "the message should name the channel");
      assert.equal(ctx.document.getElementById(QUESTION_IDS.dialog)?.getAttribute("aria-describedby"), QUESTION_IDS.sentence,
        "the dialog should say so to a screen reader");
      assert.equal(ctx.document.getElementById(QUESTION_IDS.wayOut)?.className, "btn btn-secondary", "Keep Editing takes the default size");
      assert.equal(ctx.document.getElementById(QUESTION_IDS.act)?.className, "btn btn-danger", "Discard takes the default size");
      assert.equal(isFocused(ctx, QUESTION_IDS.wayOut), true, "the focus should start on Keep Editing");
      assert.equal(servedDialog(ctx), QUESTION_IDS.dialog, "the question should stack over the editor and hold the keys");
      assert.equal(openEditor(ctx), "abc", "the editor should stay open beneath it");
      assert.deepEqual(readQuestion(ctx), { act: "Discard", open: true, sentence: "Your changes to " + opened + " have not been saved.", title: "Discard Changes?",
        wayOut: "Keep Editing" }, "the question should be the page's own");
    });
  }

  for(const { keep, name } of [
    { keep: (ctx: DisposableDomTestContext): void => clickRowAction(ctx, QUESTION_IDS.dialog, ACTIONS.declineQuestion), name: "Keep Editing" },
    { keep: (ctx: DisposableDomTestContext): void => { ctx.evaluate("document.querySelector('#" + QUESTION_IDS.dialog + " .wizard-close').click();"); },
      name: "The question's X" },
    { keep: (ctx: DisposableDomTestContext): void => pressKey(ctx, QUESTION_IDS.wayOut, "Escape"), name: "Escape on the question" }
  ]) {

    test(name + " closes the question alone, keeps the typing, and gives the focus back to the field that held it", async () => {

      await using ctx = await openLandingPage();

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
      pressKey(ctx, "edit-name-abc", "Escape");

      assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), true, "precondition: the question is open");

      keep(ctx);

      assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "the question should close");
      assert.equal(openEditor(ctx), "abc", "the editor should stay open");
      assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typing should stand");
      assert.equal(isFocused(ctx, "edit-name-abc"), true, "the focus should go back where it was");
    });
  }

  test("Keep Editing after a click on the X focuses the X alone, so no first control scrolls the editor, and a modal beneath with no opener takes its own", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    ctx.evaluate("document.activeElement.blur();");
    clickRowAction(ctx, "channel-editor", ACTIONS.closeChannelEditor);
    ctx.evaluate("(() => { const focus = HTMLElement.prototype.focus; window.harnessFocused = []; " +
      "HTMLElement.prototype.focus = function(...args) { window.harnessFocused.push(this.id || this.className); return focus.apply(this, args); }; })();");
    clickRowAction(ctx, QUESTION_IDS.dialog, ACTIONS.declineQuestion);

    assert.deepEqual(ctx.evaluateJson("window.harnessFocused"), ["wizard-close"], "the focus goes to the X with no detour");
    assert.equal(servedDialog(ctx), "channel-editor", "the editor holds the keys");

    ctx.evaluate("window.harnessFocused = [];");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('" + QUESTION_IDS.dialog + "'));");
    ctx.evaluate("document.getElementById('" + QUESTION_IDS.wayOut + "').focus();");
    ctx.evaluate("window.harnessFocused = [];");
    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('" + QUESTION_IDS.dialog + "'));");

    assert.equal((ctx.evaluateJson("window.harnessFocused") as string[]).length, 1, "with no opener the modal beneath takes one focus of its own");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor').contains(document.activeElement)"), true, "inside it");
  });

  test("Discard closes the question and the editor, and gives the focus to what opened the editor", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    recordFocusCalls(ctx);
    clickRowAction(ctx, "channel-editor", ACTIONS.closeChannelEditor);
    clickRowAction(ctx, QUESTION_IDS.dialog, ACTIONS.acceptQuestion);
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "the question should close");
    assert.equal(openEditor(ctx), null, "the editor should close");
    assert.equal(ctx.evaluate("window.harnessExports.modalDialog.isServing()"), false, "no modal should hold the keys");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the focus should go back to Edit");
  });

  test("the question closes with the editor when the channel is removed under it", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    clickRowAction(ctx, "channel-editor", ACTIONS.closeChannelEditor);
    ctx.evaluate("window.harnessExports.channelTable.removeRow('abc');");

    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "the question should close");
    assert.equal(openEditor(ctx), null, "the editor should close");
    assert.equal(ctx.evaluate("window.harnessExports.modalDialog.isServing()"), false, "no modal should hold the keys");
  });

  test("the question closes with the editor when the editor is hidden under it, and the focus goes back to what opened the editor", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    clickRowAction(ctx, "channel-editor", ACTIONS.closeChannelEditor);

    assert.equal(isFocused(ctx, QUESTION_IDS.wayOut), true, "precondition: the question holds the focus");

    recordFocusCalls(ctx);
    ctx.evaluate("window.harnessExports.hideEditForm('abc');");

    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "the question should close");
    assert.equal(openEditor(ctx), null, "the editor should close");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the focus should go back to Edit");
  });

  test("Cancel discards a changed editor with no question", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(openEditor(ctx), null, "Cancel should close the editor");
    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "Cancel says what it does, so it asks nothing");
  });

  for(const { key, kind, name } of [ { key: "a", kind: "plain", name: "a key other than Escape" },
    { key: "Escape", kind: "composing", name: "an Escape an input method is composing" },
    { key: "Escape", kind: "handled", name: "an Escape a control in the form has already handled" } ] as const) {

    test(name + " leaves the edit form open", async () => {

      await using ctx = await openLandingPage();

      await openEditForm(ctx, "abc");
      pressKey(ctx, "edit-name-abc", key, kind);

      assert.equal(openEditor(ctx), "abc", "the editor should stay open");
      assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind it");
    });
  }

  test("Escape gives the focus to the row's Edit button", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-url-abc').focus();");
    recordFocusCalls(ctx);
    pressKey(ctx, "edit-url-abc", "Escape");

    assert.equal(openEditor(ctx), null, "precondition: Escape closed the editor");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the row's Edit button should hold the focus");
  });

  test("Cancel gives the focus to the Edit button of the row the held update rebuilt", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#channel-editor [data-click-action=\"" + ACTIONS.hideEditForm + "\"]').focus();");
    recordFocusCalls(ctx);
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: Cancel applied the held update");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the rebuilt row's Edit button should hold the focus");
  });

  test("a close from a button a browser does not focus on click gives the focus to the row's Edit button", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.activeElement.blur();");

    assert.equal(ctx.evaluate("document.activeElement === document.body"), true, "precondition: nothing holds the focus, as after such a click");

    recordFocusCalls(ctx);
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(editButtonFocused(ctx, "abc"), true, "the row's Edit button should hold the focus");
  });

  test("a save gives the focus to the Edit button of the row its patch rebuilt", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Saved Name';");
    recordFocusCalls(ctx);
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.match(ctx.document.querySelector("#display-row-abc .channel-name-cell")?.textContent ?? "", /Saved Name/, "precondition: the patch rebuilt the row");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the rebuilt row's Edit button should hold the focus");
  });

  test("a save whose patch leaves its row out of the narrowed tag filter gives the focus to the Edit button of the next row the filter shows", async () => {

    // The filter shows the Local rows alone, abc and nbc, with cnn's News row between them hidden, and the save turns abc's tags from Local to News through the
    // form's own tag boxes, so its patch renders the row the filter hides.
    await using ctx = await openLandingPage();

    ctx.evaluate("for(const box of document.querySelectorAll('.tag-filter-checkbox')) box.checked = box.getAttribute('data-tag') === 'Local'; " +
      "window.harnessExports.channelTable.applyTagColumnFilter();");
    await openEditForm(ctx, "abc");
    ctx.evaluate("for(const box of document.querySelectorAll('#edit-channel-form-abc .tag-checkbox')) { box.checked = box.getAttribute('data-tag') === 'News'; " +
      "box.dispatchEvent(new Event('change', { bubbles: true })); }");
    recordFocusCalls(ctx);
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('display-row-abc').classList.contains('tag-filtered')"), true, "precondition: the filter hides the saved row");
    assert.equal(editButtonFocused(ctx, "nbc"), true, "the next row the filter shows holds the focus");
  });

  test("a revert gives the focus to the Edit button of the row its patch rebuilt", async () => {

    await using ctx = await openLandingPage();

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await openEditForm(ctx, "abc");
    recordFocusCalls(ctx);
    clickRowAction(ctx, "channel-editor", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.equal(rowHdhrRendered(ctx, "abc"), true, "precondition: the patch rebuilt the row");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the rebuilt row's Edit button should hold the focus");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo",
      "the revert's toast offers Undo, which takes no focus from a field the person stood on");
  });

  test("an editor the Sources cell opened gives the focus back to the cell of the row the held update rebuilt", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    ctx.evaluate("document.querySelector('#display-row-abc .sources-cell').click();");
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "abc", "precondition: the cell opened the editor");

    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    recordFocusCalls(ctx);
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: Cancel applied the held update");
    assert.equal(sourcesCellFocused(ctx, "abc"), true, "the rebuilt row's Sources cell should hold the focus");
  });

  test("a reload keeps the opener its first open recorded", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    ctx.evaluate("document.querySelector('#display-row-abc .sources-cell').click();");
    await ctx.flushAsync();
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "precondition: the update reloaded the untouched form");

    recordFocusCalls(ctx);
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(sourcesCellFocused(ctx, "abc"), true, "the Sources cell that opened the editor should hold the focus");
  });

  test("a close while the focus sits outside the form leaves the focus where it is", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    ctx.evaluate("window.harnessExports.hideEditForm('abc')");

    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control focused outside the form should keep the focus");
  });

  test("a dialog in a hidden tab holds no keys, and the form is the first thing the keys reach once its tab shows", async () => {

    // The page opens on the Overview, so the form lands in a dialog the stack does not serve: an Escape reaches nothing until the Channels tab shows.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.showEditForm('abc');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorKey()"), "abc", "precondition: the form landed");
    assert.equal(dialogOpen(ctx, "channel-editor"), false, "precondition: its dialog waits while its tab is hidden");

    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(ctx.evaluate("window.harnessExports.channelTable.editorKey()"), "abc", "an Escape on another tab should leave the editor as it was");

    showChannelsTab(ctx);

    assert.equal(ctx.evaluate("window.harnessExports.tabStops(document.querySelector('#channel-editor .wizard-content'))[0] === document.activeElement"), true,
      "the focus should stand on the first tab stop of the editor's content as its tab shows");
    pressKey(ctx, "edit-name-abc", "Escape");
    assert.equal(openEditor(ctx), null, "an Escape on its own tab should close the editor");
  });
});

describe("channels: every way a channel editor closes applies the update its row held", () => {

  /* These rows drive the channel editors themselves against the abc rows the server renders into the page, with every open, save and update going to the booted
   * server, so each form placed and each patch held and released is the server's own render. An update from outside the editors comes through the row's
   * HDHomeRun checkbox (excludeFromHdhr), whose render shows the HDHomeRun box unchecked, on the display row and in the edit form built after it, which tells it
   * from the render before. A closed editor's form leaves the shell, so a row reads the render a close applied from the display row. An element's absence is
   * asserted through assert.ok, because a failing comparison of an element against null inspects the whole element for its message and stalls the file instead
   * of naming the row.
   */

  test("Cancel releases an update held while the edit form held a change", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "abc", "the editor holding a change should stay open while the update waits");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typed value should be intact");
    assert.equal(hdhrBoxChecked(ctx, "abc"), true, "the open form should still be the render it opened on");
    assert.equal(rowHdhrRendered(ctx, "abc"), true, "the display row should hold the update while the editor holds a change");

    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(openEditor(ctx), null, "Cancel should close the editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "Cancel should apply the held update");
  });

  test("an edit save with a patch ends with the editor closed on the save's render", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Saved Name';");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), null, "the save should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the save should show the display row");
    assert.match(ctx.document.querySelector("#display-row-abc .channel-name-cell")?.textContent ?? "", /Saved Name/, "the display row should be the save's render");
  });

  test("revert from an untouched form ends with the editor closed on the revert's render", async () => {

    await using ctx = await openLandingPage();

    // The override the revert removes, made through the row's own checkbox. The edit form built on its render carries Revert to Defaults.
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await openEditForm(ctx, "abc");
    clickRowAction(ctx, "channel-editor", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), null, "the revert should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the revert should show the display row");
    assert.equal(rowHdhrRendered(ctx, "abc"), true, "the closed editor should be the revert's render");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
  });

  test("revert from a changed form ends with the editor closed on the revert's render", async () => {

    await using ctx = await openLandingPage();

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    clickRowAction(ctx, "channel-editor", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.equal(readQuestion(ctx).title, "Discard Changes?", "a changed form asks Discard Changes first");

    await answerQuestion(ctx, "act");

    assert.equal(openEditor(ctx), null, "the revert should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the revert should show the display row");
    assert.equal(rowHdhrRendered(ctx, "abc"), true, "the closed editor should be the revert's render");
    assert.doesNotMatch(ctx.document.querySelector("#display-row-abc .channel-name-cell")?.textContent ?? "", /Typed Name/,
      "the revert's render should replace the typed form");
  });

  test("the cell editor's Escape restores the cell and releases an update held while it was open", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.startInlineEdit(document.querySelector('#display-row-abc .col-stationid'));");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector("#display-row-abc input.inline-edit"), "the open cell editor should survive the update");
    assert.equal(rowHdhrRendered(ctx, "abc"), true, "the row should still be the render from before the update");

    ctx.evaluate("document.querySelector('#display-row-abc input.inline-edit').dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' }));");
    await ctx.flushAsync();

    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "Escape should close the cell editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "Escape should apply the held update");
  });

  test("the cell editor's Enter ends with the input gone on the save's render", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.startInlineEdit(document.querySelector('#display-row-abc .col-chnum'));");
    saveCellEditor(ctx, "abc", "501");
    await ctx.flushAsync();

    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "the saved cell editor should close");
    assert.equal(ctx.document.querySelector("#display-row-abc .col-chnum")?.getAttribute("data-value"), "501", "the row should be the save's render");
  });

  test("Edit on a row whose tag dropdown holds a change opens on the rows that save rendered, as does a second Edit during the wait", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    ctx.evaluate(TAGS_BUTTON + ".click();");

    const tag = ctx.evaluate(
      "(() => { const box = Array.from(document.querySelectorAll('#inline-tag-portal .inline-tag-checkbox')).find((b) => !b.checked); box.checked = true;" +
      " return box.getAttribute('data-tag'); })()"
    ) as string;

    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);

    assert.equal(openEditor(ctx), null, "Edit should wait for the tag save before it opens");

    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);

    assert.equal(openEditor(ctx), null, "a second Edit during the wait should wait as well");

    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "abc", "the editor should open once the tag save lands");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind the open editor");
    assert.ok(valueOf(ctx, "edit-abc-tags-hidden").split(", ").includes(tag), "the hidden tags input should carry the tag the save added");
  });

  test("Edit while the row's cell save is in flight opens on that save's render", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.startInlineEdit(document.querySelector('#display-row-abc .col-chnum'));");
    saveCellEditor(ctx, "abc", "502");
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);

    assert.equal(openEditor(ctx), null, "Edit should wait for the cell save before it opens");

    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "abc", "the editor should open once the cell save lands");
    assert.equal(valueOf(ctx, "edit-abc-channelNumber"), "502", "the editor should open on the cell save's render");
    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "the cell editor should have closed");
  });
});

describe("channels/editor: an untouched channel editor refreshes in place", () => {

  /* These rows let an update reach an edit form opened through the channel editor's own showEditForm and never typed in, so the refresh runs the reader and the opener
   * the page runs, loading the form again from the booted server. The update comes from outside the editor through the row's HDHomeRun checkbox
   * (excludeFromHdhr), whose render shows the HDHomeRun box unchecked in the edit form built after it, which tells the new render from the one the editor
   * opened on.
   */

  test("an update for an untouched form applies and leaves the editor open on the new render", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "abc", "the untouched editor should be open again after the update");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind the open editor");
    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open editor should be the update's render");
  });

  test("the refresh keeps the form's tab and its focused control, on the new render", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-tab-sources').click();");
    ctx.evaluate("document.getElementById('edit-abc-stationId').focus();");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open editor should be the update's render");
    assert.equal(ctx.evaluate("document.getElementById('edit-channel-form-abc').dataset.editorTab"), "sources", "the new render should show the tab the form showed");
    assert.equal(isFocused(ctx, "edit-abc-stationId"), true, "the new render's station ID field should hold the focus");
  });

  test("the refresh leaves a control focused outside the editor where it is", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open editor should be the update's render");
    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control focused outside the editor should keep the focus");
  });
});

describe("channels/editor: the edit form the server builds when the user opens Edit", () => {

  /* The page carries no edit form, so opening Edit fetches the channel's form from the booted server. The rows that read the page while that answer is on its
   * way hold it through the held-answer harness (holdRequests), which sends each held request at once and keeps its answer until the row releases it, so the
   * server answers from the state it holds when the request is made. A refresh is the load an update starts for an open form the user has not changed, and its
   * update comes through the row's HDHomeRun checkbox (excludeFromHdhr), whose render shows the edit form's HDHomeRun box unchecked. The open form a refresh
   * replaces is marked, so a row tells it from the form the refresh placed.
   */

  // Marks the open edit form, which a form the server builds later never carries.
  const markOpenForm = (ctx: DisposableDomTestContext): void => {

    ctx.evaluate("document.getElementById('edit-channel-form-abc').dataset.harnessOpen = 'yes';");
  };

  // Reads whether the edit form in the dialog is the one markOpenForm marked.
  const isMarkedForm = (ctx: DisposableDomTestContext): boolean => {

    return ctx.evaluate("document.getElementById('edit-channel-form-abc')?.dataset.harnessOpen === 'yes'") as boolean;
  };

  // Records the body of every PUT the page sends. Installed ahead of the held-answer harness, it sees each request as the harness passes it on.
  const recordPuts = (ctx: DisposableDomTestContext): void => {

    ctx.evaluate("(() => { const send = window.fetch; window.harnessPuts = []; window.fetch = (url, opts) => { " +
      "if(opts && (opts.method === 'PUT')) window.harnessPuts.push(JSON.parse(opts.body)); return send(url, opts); }; })();");
  };

  // Reads the PUT bodies recordPuts recorded, in the order the page sent them.
  const sentPuts = (ctx: DisposableDomTestContext): readonly Record<string, string>[] => ctx.evaluateJson("window.harnessPuts") as Record<string, string>[];

  test("the served page carries every channel's display row and no edit form", async () => {

    await using ctx = await openLandingPage();

    assert.ok(ctx.document.querySelectorAll("tr[id^=\"display-row-\"]").length > 0, "precondition: the page renders display rows");
    assert.equal(ctx.document.querySelectorAll("form[id^=\"edit-channel-form-\"]").length, 0, "the page carries no edit form");
  });

  test("the display row stays on screen until the edit form lands", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "Edit should request the form");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay on screen while the form is on its way");
    assert.equal(openEditor(ctx), null, "no form should show before the server's lands");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind the form once it lands");
    assert.equal(openEditor(ctx), "abc", "the server's form should show once it lands");
  });

  test("a failed first open shows the refusal and leaves the row as it was", async () => {

    await using ctx = await openLandingPage();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST, "The edit form could not be built.");

    assert.deepEqual(settled(ctx).toasts, [{ text: "The edit form could not be built.", type: "error" }], "the refusal should show as an error toast");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay on screen");
    assert.equal(openEditor(ctx), null, "no form should be placed");
  });

  test("a second Edit during the wait joins the first request", async () => {

    await using ctx = await openLandingPage();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the second Edit should join the first request");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(ctx.document.querySelectorAll("form[id=\"edit-channel-form-abc\"]").length, 1, "one form should be placed");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind it");
  });

  test("an update during the first open's wait loads the form again on the update's render", async () => {

    await using ctx = await openLandingPage();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the answer made before the update should load the form again");
    assert.equal(openEditor(ctx), null, "the form older than its row should not be placed");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the placed form should be the update's render");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind it");
  });

  test("a removal during the wait drops the answer", async () => {

    await using ctx = await openLandingPage();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ rows: [{ action: 'remove', key: 'abc' }] });");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(!ctx.document.getElementById("display-row-abc"), "precondition: the remove took the row");
    assert.equal(openEditor(ctx), null, "the answer should not place a form for a row that is gone");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the answer should not load again");
    assert.deepEqual(settled(ctx).toasts, [], "the dropped answer should show nothing");
  });

  test("a cell save during the first open's wait opens on the save's render", async () => {

    // The cell save's request is held as well, so the form's answer lands while the save is in flight and the cell editor's input is still on the page.
    const cellSave = { method: "PATCH", urlEnd: "/config/channels/abc" };

    await using ctx = await openLandingPage();

    holdRequests(ctx, [ EDIT_FORM_REQUEST, cellSave ]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.startInlineEdit(document.querySelector('#display-row-abc .col-chnum'));");
    saveCellEditor(ctx, "abc", "503");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(ctx.document.querySelector("#display-row-abc input.inline-edit"), "precondition: the cell editor is open while its save is in flight");
    assert.equal(openEditor(ctx), null, "the answer made before the save should not be placed");

    await releaseHeld(ctx, cellSave);
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the open should load again once the save lands");
    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "the save's render should close the cell editor");
    assert.equal(valueOf(ctx, "edit-abc-channelNumber"), "503", "the form should open on the save's render");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind it");
  });

  test("during a refresh's wait the open form stays on screen", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    markOpenForm(ctx);

    /* The shell's content records every removal of the open form, because a browser blurs the control holding the focus when its form leaves the document, and a
     * phone closes its keyboard with the focus.
     */
    ctx.evaluate("window.harnessFormRemovals = 0; new MutationObserver((records) => { for(const record of records) { " +
      "window.harnessFormRemovals += record.removedNodes.length; } })" +
      ".observe(document.getElementById('channel-editor-content'), { childList: true }); document.getElementById('edit-name-abc').focus();");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the update should load the untouched form again");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the update's display row should arrive shown behind the open form");
    assert.ok(isMarkedForm(ctx), "the open form should stay on screen while the new one is on its way");
    assert.equal(ctx.evaluate("window.harnessFormRemovals"), 0, "the update should leave the open form in place, never taking it out of the document");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "the open form's focused control should keep the focus");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(!isMarkedForm(ctx), "the new form should replace the open one");
    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the new form should be the update's render");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind it");
  });

  test("an update that moves an open untouched form's row in a channel-number sort leaves the form open and the focus on its control", async () => {

    // The update numbers abc first, as another page's edit does, so the channel-number sort moves its display row ahead of every unnumbered row.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    markOpenForm(ctx);
    ctx.evaluate("window.harnessExports.channelTable.sort('channelNumber');");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').focus();");

    const firstRowId = (): string => ctx.evaluate("document.querySelector('.channel-table tbody').firstElementChild.id") as string;

    assert.notEqual(firstRowId(), "display-row-abc", "precondition: abc's row does not lead the sort before the update");

    const { body: { patch } } = await patchJson(ctx, "/config/channels/abc", { channelNumber: 1 });

    assert.ok(patch, "precondition: the channel's move answers a patch");

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    await ctx.flushAsync();

    assert.equal(firstRowId(), "display-row-abc", "the update's display row should lead the channel-number sort");
    assert.ok(isMarkedForm(ctx), "the open form should be the one the user had open");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "the control focused in the open form should keep the focus");
  });

  test("typing during a refresh's wait keeps the typed form", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    markOpenForm(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(isMarkedForm(ctx), "the typed form should stay open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed During Wait", "the typed value should be intact");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the refresh should not load again over the typed form");
  });

  test("a tab switch and a focus move during a refresh's wait carry to the new form", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-tab-sources').click();");
    ctx.evaluate("document.getElementById('edit-abc-stationId').focus();");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the new form should be the update's render");
    assert.equal(ctx.evaluate("document.getElementById('edit-channel-form-abc').dataset.editorTab"), "sources", "the new form should show the tab the user left it on");
    assert.equal(isFocused(ctx, "edit-abc-stationId"), true, "the new form's station ID field should hold the focus");
  });

  test("a failed refresh shows the refusal and closes the editor", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST, "The edit form could not be built.");

    assert.deepEqual(settled(ctx).toasts, [{ text: "The edit form could not be built.", type: "error" }], "the refusal should show as an error toast");
    assert.equal(openEditor(ctx), null, "the form older than its channel should close");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should show again");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row should be the update's render");
  });

  test("a failed refresh after the user typed into the open form shows the refusal and keeps the typed form", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    markOpenForm(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST, "The edit form could not be built.");

    assert.deepEqual(settled(ctx).toasts, [{ text: "The edit form could not be built.", type: "error" }], "the refusal should show as an error toast");
    assert.ok(isMarkedForm(ctx), "the typed form should stay open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed During Wait", "the typed value should be intact");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay shown behind the open form");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row behind it should be the update's render");

    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(getDisplay(ctx, "display-row-abc"), "", "Cancel should show the display row");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row Cancel shows should be the update's render");
  });

  test("Cancel during a refresh's wait drops the refresh's answer", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(openEditor(ctx), null, "the answer should not reopen the closed editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay on screen");
  });

  test("a save sends each source's fields as its own row in the order the rows stand, with nothing of them at the body's top", async () => {

    await using ctx = await openLandingPage();

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });
    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Renamed';");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    const sent = sentPuts(ctx)[0] as unknown as Record<string, unknown>;

    assert.equal(sent["name"], "Renamed", "the identity fields stay at the top");
    assert.deepEqual((sent["sources"] as unknown[])[0], { channelSelector: "ABC", key: "abc-hulu", profile: "", url: "https://www.hulu.com/live" });
    assert.deepEqual([ "channelSelector", "profile", "url" ].filter((field) => field in sent), [], "the route refuses them there");
    assert.equal(openEditor(ctx), null, "the route took the body, so the save closed the editor");
  });

  test("a save during an untouched form's refresh waits for the refresh, then sends the new render's values once", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(sentPuts(ctx).length, 0, "the save should send nothing while the refresh is on its way");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(sentPuts(ctx).length, 1, "the save should send once the refresh lands");
    assert.equal(sentPuts(ctx)[0]?.["hdhrEnabled"], "false", "the save should send the HDHomeRun exclusion the new render carries");
    assert.equal(openEditor(ctx), null, "the save should close the editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the update's exclusion should stand after the save");
  });

  test("Cancel while a save waits on a refresh sends nothing", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();
    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(sentPuts(ctx).length, 0, "the save should send nothing once Cancel closed its form");
    assert.equal(openEditor(ctx), null, "the answer should not reopen the closed editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row should be the update's render");
  });

  /* A new Edit inside the refresh's wait opens the form again under a load of its own, whose form can land before the save's wait ends. The save waits on the
   * load Cancel closed, so it sends nothing whichever held answer lands first, and the form the new Edit opened stays open.
   */
  for(const order of [ "in the order they were asked for", "the new Edit's first" ]) {

    test("Cancel and a new Edit while a save waits on a refresh send nothing, the held answers released " + order, async () => {

      await using ctx = await openLandingPage();

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      holdRequests(ctx, [EDIT_FORM_REQUEST]);
      excludeFromHdhr(ctx, "abc");
      await ctx.flushAsync();
      ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
      await ctx.flushAsync();
      clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);
      clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "precondition: the refresh and the new Edit should each have asked for a form");

      if(order === "the new Edit's first") {

        ctx.evaluate("window.harnessHeld.pop().release(null);");
        await ctx.flushAsync();
      }

      await releaseHeld(ctx, EDIT_FORM_REQUEST);

      assert.equal(sentPuts(ctx).length, 0, "the save should send nothing once Cancel closed the form it was made from");
      assert.equal(openEditor(ctx), "abc", "the form the new Edit opened should stay open");
      assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open form should be the update's render");
    });
  }

  /* A form that held the user's typing when its refresh landed or failed keeps the render from before the update, and the typing undone leaves it matching the
   * values it opened with. A save from it loads the form again and sends the update's render, while a save from a form still holding the typing sends that
   * form at once. Each row records the name the form opened with, so it can undo the typing, and keeps the hold, so the save's own load is held as well.
   */
  for(const refresh of [ "landed", "failed" ]) {

    test("a save from a form whose " + refresh + " refresh missed the update, its typing undone, loads the form again and sends the update's values", async () => {

      await using ctx = await openLandingPage();

      await openEditForm(ctx, "abc");

      const opened = valueOf(ctx, "edit-name-abc");

      recordPuts(ctx);
      holdRequests(ctx, [EDIT_FORM_REQUEST]);
      excludeFromHdhr(ctx, "abc");
      await ctx.flushAsync();
      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
      await releaseHeld(ctx, EDIT_FORM_REQUEST, (refresh === "failed") ? "The edit form could not be built." : undefined);

      assert.equal(hdhrBoxChecked(ctx, "abc"), true, "precondition: the typed form is still the render from before the update");

      ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(opened) + ";");
      ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the save should load the form again");
      assert.equal(sentPuts(ctx).length, 0, "the save should send nothing while the form loads again");

      await releaseHeld(ctx, EDIT_FORM_REQUEST);

      assert.equal(sentPuts(ctx).length, 1, "the save should send once the form lands");
      assert.equal(sentPuts(ctx)[0]?.["hdhrEnabled"], "false", "the save should send the HDHomeRun exclusion the update's render carries");
      assert.equal(openEditor(ctx), null, "the save should close the editor");
      assert.equal(rowHdhrRendered(ctx, "abc"), false, "the update's exclusion should stand after the save");
    });
  }

  test("a save from a form whose refresh missed the update while it still holds the typing sends the typed form at once", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the save should not load the form again");
    assert.equal(sentPuts(ctx).length, 1, "the save should send at once");
    assert.equal(sentPuts(ctx)[0]?.["name"], "Typed During Wait", "the save should send the typed form");
  });

  test("a refresh placed after one that missed the update leaves no mark, so a save from the placed form sends at once", async () => {

    // The second update comes from outside the editor as another page's edit does, and finds the form matching the values it opened with again.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const opened = valueOf(ctx, "edit-name-abc");

    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);
    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(opened) + ";");

    const { body: { patch } } = await patchJson(ctx, "/config/channels/abc", { channelNumber: 7 });

    assert.ok(patch, "precondition: the second update answers a patch");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "precondition: the second update loads the untouched form again");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(valueOf(ctx, "edit-abc-channelNumber"), "7", "precondition: the placed form is the second update's render");

    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the save should not load the placed form again");
    assert.equal(sentPuts(ctx).length, 1, "the save should send at once");
    assert.equal(sentPuts(ctx)[0]?.["hdhrEnabled"], "false", "the save should send the placed form's values");
  });

  test("a save from an untouched form closes its editor before its patch, so it requests no form", async () => {

    // The server's channel moves under the open form, as another page's edit moves it, so a save of the untouched form writes it back and answers a patch.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const { status } = await patchJson(ctx, "/config/channels/abc", { channelNumber: 9 });

    assert.equal(status, 200, "precondition: the channel moves on the server");

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), null, "the save should close the editor");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 0, "the save's patch should find no editor to load the form for");
  });

  test("a revert closes its editor before its patch, so it requests no form", async () => {

    await using ctx = await openLandingPage();

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "channel-editor", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), null, "the revert should close the editor");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 0, "the revert's patch should find no editor to load the form for");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
  });
});

describe("the channel table's look against the base sheet", () => {

  /* The base sheet stripes the even rows of every table, and the channel table opts its rows out, because a row a filter hides would shift the parity of the rows it
   * leaves showing. These rows read the computed style the served sheets give the page's rows where this tier can resolve it, and the rule a row matches where it
   * cannot: happy-dom resolves no light-dark() or color-mix() color, so a themed background is asserted as the row matching its rule and the sheet declaring the
   * rule's token. happy-dom keeps an element's computed style once read, so each phone-width row sets its viewport before it reads one.
   */
  test("an even display row computes no stripe, and a user channel's row takes its tint's rule", async () => {

    await using ctx = await openLandingPage();

    // A user channel added through the page's own create route, whose answered patch carries the server's render of its row.
    const patch = await createUserChannel(ctx, { key: "look-user", name: "Look User" });

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");

    const evenRow = ctx.evaluate("document.querySelector('.channel-table tbody tr:nth-child(even):not(.user-channel)')?.id") as string | undefined;

    assert.ok(evenRow, "precondition: the table has an even row of a builtin channel");
    assert.equal(ctx.evaluate("getComputedStyle(document.getElementById('" + evenRow + "')).backgroundColor"), "none", "an even display row should carry no stripe");
    assert.equal(ctx.evaluate("document.getElementById('display-row-look-user').matches('.channel-table tr.user-channel')"), true,
      "a user channel's row should match the tint's rule");
    assert.ok(readSheets(ctx).includes(".channel-table tr.user-channel { background: var(--user-channel-tint); }"), "and the rule should draw the user channel tint");
  });

  test("an even row of a content table and of the custom profiles table keeps its stripe", async () => {

    const { mutateProfiles } = await import("../../../../src/config/userProfiles.ts");
    const { generateCustomProfilesPanel } = await import("../../../../src/routes/config/services.ts");

    await using ctx = await openLandingPage();

    // The seeded user profiles give the profiles table an even row, and the panel is the server's render, placed where the page's applyProfilePanel places it.
    await mutateProfiles((data) => {

      data.profiles["lookFirstProfile"] = { description: "The first profile." };
      data.profiles["lookSecondProfile"] = { description: "The second profile." };
    });
    ctx.evaluate("document.querySelector('#channels-subtab-custom-profiles .section').innerHTML = " + JSON.stringify(generateCustomProfilesPanel()) + ";");

    for(const { selector, table } of [ { selector: "table:not(.channel-table) tr:nth-child(even)", table: "a content table's" },
      { selector: "#channels-subtab-custom-profiles .channel-table tbody tr:nth-child(even)", table: "the profiles table's" } ]) {

      // A reset that reaches the row computes none, which a stripe never does, whether or not this tier can resolve the stripe's color.
      assert.notEqual(ctx.evaluate("getComputedStyle(document.querySelector('" + selector + "')).backgroundColor"), "none",
        table + " even row should be out of every reset, so it keeps the stripe");
    }

    assert.ok(readSheets(ctx).includes("tr:nth-child(even) { background: var(--table-row-even); }"), "and the stripe should draw the even-row token");
  });

  test("at phone width the editor's form shows while the key cell and the key header hide", async () => {

    await using ctx = await openLandingPage();

    ctx.window.happyDOM.setViewport({ height: 800, width: 600 });

    assert.equal(ctx.evaluate("matchMedia('(max-width: 768px)').matches"), true, "precondition: the viewport is phone width");

    await openEditForm(ctx, "abc");

    assert.notEqual(ctx.evaluate("getComputedStyle(document.querySelector('#channel-editor .channel-form')).display"), "none", "the editor's form should show");
    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('#display-row-ae td')).display"), "none", "a display row's key cell should hide");
    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('.channel-table thead th')).display"), "none", "the key header should hide");
  });

  test("at phone width each phone rule reaches the markup it is written for, and the shared row rule reaches every row kind of each form family", async () => {

    /* The sheet rows hold each phone rule's text, and this row holds that each selector reaches its markup and wins there, which neither a text row nor the
     * cascade audit shows. A label-and-field row wraps with no row gap, its label taking the first line whole and a field with no narrow or medium width class
     * growing from nothing, while a narrow field keeps its width; a checkbox row of each form stays on one line, the settings label's minimum width lifted;
     * the tags row's grid keeps its own sizing. The profiles table, seeded and placed as the stripe row places it, keeps its first column, because the column
     * rule reaches the channel table inside its wrapper alone. The Browse Channels legend, which the page's script builds once a service's channels load, is
     * placed in the Browse window's content box with the markup that script writes there, and each header menu holds a row with the markup its writer gives it.
     */
    const { mutateProfiles } = await import("../../../../src/config/userProfiles.ts");
    const { generateCustomProfilesPanel } = await import("../../../../src/routes/config/services.ts");
    const { renderLoginAlert } = await import("../../../../src/routes/root/loginAlert.ts");

    await using ctx = await openLandingPage();

    ctx.window.happyDOM.setViewport({ height: 800, width: 600 });

    assert.equal(ctx.evaluate("matchMedia('(max-width: 768px)').matches"), true, "precondition: the viewport is phone width");

    await mutateProfiles((data) => {

      data.profiles["reachProfile"] = { description: "A profile the reach row reads." };
    });
    ctx.evaluate("document.querySelector('#channels-subtab-custom-profiles .section').innerHTML = " + JSON.stringify(generateCustomProfilesPanel()) + ";");

    const legend = "<div class=\"browse-legend\"><span class=\"browse-legend-item\"><input type=\"checkbox\" disabled> New channel</span>" +
      "<span class=\"browse-legend-item\"><input type=\"checkbox\" class=\"browse-legend-indeterminate\" disabled> Available via another service</span>" +
      "<span class=\"browse-legend-item\"><input type=\"checkbox\" checked disabled> Active on this service</span></div>";

    ctx.evaluate("document.getElementById('browse-content').innerHTML = " + JSON.stringify(legend) + ";");

    // A stream popover row as the status display writes it for a stream whose show name passes a phone's width, and the login alert's menu as the server
    // renders it, each placed in its header menu. The page's service-display pass then draws the menu's service name as it does on load, its icon beside the
    // chip text the wrap reaches.
    const popoverRow = "<div class=\"stream-popover-row\"><span class=\"status-dot\" style=\"color: var(--stream-healthy);\">&#9679;</span>" +
      "<span class=\"stream-popover-channel\">Reach Channel</span> <span class=\"stream-popover-show\">A Show Whose Name Runs Past The Width Of A Phone</span>" +
      "<span class=\"stream-popover-duration\">1h 5m</span></div>";

    ctx.evaluate("document.getElementById('stream-popover-menu').innerHTML = " + JSON.stringify(popoverRow) + ";");
    ctx.evaluate("document.getElementById('login-alert-menu').innerHTML = " + JSON.stringify(renderLoginAlert([{ name: "Reach Service", tag: "reach" }]).menu) + ";");
    ctx.evaluate("window.harnessExports.processServiceDisplays();");
    await openEditForm(ctx, "abc");

    // These helpers read one computed property of the element a page expression finds, and build the expressions that find a field by its id, its row and
    // that row's own label.
    const read = (element: string, property: string): unknown => ctx.evaluate("getComputedStyle(" + element + ")." + property);
    const byId = (id: string): string => "document.getElementById('" + id + "')";
    const rowOf = (id: string): string => byId(id) + ".closest('.form-row')";
    const labelOf = (id: string): string => rowOf(id) + ".querySelector(':scope > label')";
    const profilesPanel = "#channels-subtab-custom-profiles";
    const channelText = "document.querySelector('#stream-popover-menu .stream-popover-channel')";
    const showName = "document.querySelector('#stream-popover-menu .stream-popover-show')";
    const serviceName = "document.querySelector('#login-alert-menu .login-alert-service .provider-icon-text-sm')";

    assert.equal(ctx.evaluate("Boolean(" + byId("paths-chromeDataDir") + ".closest('.advanced-section'))"), true, "precondition: the Advanced row sits in its section");
    assert.equal(ctx.evaluate("Boolean(document.querySelector('#browse-modal .wizard-content > .browse-legend'))"), true,
      "precondition: the legend sits in the Browse window's content box");
    assert.equal(ctx.evaluate("Boolean(document.querySelector('.stream-popover > #stream-popover-menu > .stream-popover-row > .stream-popover-show'))"), true,
      "precondition: the stream popover's row sits in its menu");
    assert.equal(ctx.evaluate("Boolean(document.querySelector('.login-alert > #login-alert-menu > .login-alert-row > .login-alert-service .provider-icon-text-sm'))"),
      true, "precondition: the login alert's row sits in its menu, its service name drawn as chip text");

    for(const { id, kind } of [ { id: "server-host", kind: "a settings text row" }, { id: "paths-chromeDataDir", kind: "an Advanced row" },
      { id: "edit-name-abc", kind: "a channel text row" }, { id: "edit-profile-abc", kind: "a channel profile row" } ]) {

      assert.equal(read(rowOf(id), "flexWrap"), "wrap", kind + " should wrap");
      assert.equal(read(rowOf(id), "rowGap"), "0", kind + " should carry no row gap");
      assert.equal(read(labelOf(id), "flexBasis"), "100%", kind + "'s label should take the first line whole");
      assert.equal(read(byId(id), "flexGrow"), "1", kind + "'s field should fill its line");
      assert.equal(read(byId(id), "minWidth"), "0", kind + "'s field should shrink to the room its line leaves");
    }

    assert.equal(read(byId("server-port"), "flexGrow"), "0", "a narrow settings field should keep its width");
    assert.equal(read(rowOf("edit-abc-tags-hidden"), "flexWrap"), "wrap", "the tags row should wrap");
    assert.equal(read(labelOf("edit-abc-tags-hidden"), "flexBasis"), "100%", "the tags row's label should take the first line whole");
    assert.notEqual(read(rowOf("edit-abc-tags-hidden") + ".querySelector('.tag-checkbox-grid')", "flexGrow"), "1", "the tags grid should keep its own sizing");

    for(const { id, kind } of [ { id: "hdhr-enabled", kind: "a settings checkbox row" }, { id: "edit-abc-hdhrEnabled", kind: "a channel checkbox row" } ]) {

      assert.notEqual(read(rowOf(id), "flexWrap"), "wrap", kind + " should stay on one line");
      assert.notEqual(read(labelOf(id), "flexBasis"), "100%", kind + "'s label should sit beside its box");
    }

    assert.equal(read(labelOf("hdhr-enabled"), "minWidth"), "0", "a settings label's minimum width should be lifted");

    // The header, toolbar, legend, code, scroll-box, streams and menu rules each reach their own markup.
    assert.equal(read("document.querySelector('.header')", "flexWrap"), "wrap", "the header should wrap");
    assert.equal(read("document.querySelector('.header-left')", "flexWrap"), "wrap", "the header's left group should wrap");
    assert.equal(read(byId("system-status"), "flexWrap"), "wrap", "the status group should wrap");
    assert.equal(read(byId("system-status"), "marginLeft"), "auto", "the status group should keep the end of its line");
    assert.equal(read(byId("system-status"), "justifyContent"), "flex-end", "the status group should set each line it wraps onto against its end");
    assert.equal(read("document.querySelector('" + profilesPanel + " .channel-toolbar .toolbar-group')", "flexWrap"), "wrap",
      "the Custom Profiles toolbar group should wrap");
    assert.equal(read("document.querySelector('#browse-content .browse-legend')", "flexWrap"), "wrap", "the Browse Channels legend should wrap its items");
    assert.equal(read(byId("overview-playlist-url"), "overflowWrap"), "anywhere", "code in running text should break to fit");
    assert.equal(read("document.querySelector('td.endpoint code')", "overflowWrap"), "normal", "code in a table cell should stay whole");
    assert.equal(read("document.querySelector('.table-scroll')", "overflowX"), "auto", "a reference table's scroll box should scroll sideways");
    assert.equal(read("document.querySelector('" + profilesPanel + " .table-scroll')", "overflowX"), "auto", "the profiles table's box should scroll sideways");
    assert.equal(read(byId("streams-container"), "overflowX"), "auto", "the streams container should scroll sideways");
    assert.equal(read(byId("stream-popover-menu"), "maxWidth"), "calc(600px - 40px)", "the stream popover should be no wider than the body");
    assert.equal(read(byId("stream-popover-menu"), "width"), "max-content", "the stream popover should be as wide as its content");
    assert.equal(read(channelText, "whiteSpace"), "normal", "the stream popover's channel text should wrap");
    assert.equal(read(channelText, "overflowWrap"), "anywhere", "the channel text should break within a word only when that word alone is too wide");
    assert.equal(read(showName, "flexGrow"), "1", "the show name should take the room its row leaves");
    assert.equal(read(showName, "flexBasis"), "0px", "the show name should start from no width, so it gives way first");
    assert.equal(read(showName, "overflow"), "hidden", "the show name should clip the text that passes its room");
    assert.equal(read(showName, "textOverflow"), "ellipsis", "the show name should end in an ellipsis");
    assert.equal(read(byId("system-status"), "anchorName"), "--header-status",
      "the status group should name the anchor the login alert's menu and the health panel take");
    assert.equal(read(byId("login-alert-menu"), "positionAnchor"), "--header-status", "the login alert's menu should take the status group's anchor");
    assert.equal(read(byId("login-alert-menu"), "maxWidth"), "calc(600px - 40px)", "the login alert's menu should be no wider than the body");
    assert.equal(read(byId("login-alert-menu"), "width"), "max-content", "the login alert's menu should be as wide as its content");
    assert.equal(read(byId("login-alert-menu"), "minWidth"), "0", "the login alert's menu should carry no floor");
    assert.equal(read(byId("health-popover-menu"), "positionAnchor"), "--header-status", "the health panel should take the status group's anchor");
    assert.equal(read(byId("health-popover-menu"), "maxWidth"), "calc(600px - 40px)", "the health panel should be no wider than the body");
    assert.equal(read(byId("health-popover-menu"), "width"), "max-content", "the health panel should be as wide as its content");
    assert.equal(read(byId("health-popover-menu"), "minWidth"), "0", "the health panel should carry no floor");
    assert.equal(read("document.querySelector('#health-popover-menu .health-popover-row:has(> .status-dot)')", "whiteSpace"), "normal",
      "the health panel's rows should wrap");
    assert.equal(read(serviceName, "whiteSpace"), "normal", "the login alert's service name should wrap");
    assert.equal(read(serviceName, "overflowWrap"), "anywhere", "the service name should break within a word only when that word alone is too wide");
    assert.notEqual(read("document.querySelector('" + profilesPanel + " .channel-table tbody td')", "display"), "none", "the profiles table's first cell should show");
  });
});

describe("kit/channelTable: a row the editor hold releases takes the tag column filter", () => {

  /* A held update applies when its editor closes, and the row it rebuilds takes the tag column filter by its new tags, as every row a patch rebuilds does. The
   * filter is set through the page's own checkbox and its change action. The update reaches the row from outside its editor as an SSE update delivers one: the
   * booted server's patch after an inline edit of the row's tags, applied through channelTable.applyPatch.
   */

  test("an update held for a changed editor, its new tags outside the checked set, is hidden once Cancel releases it", async () => {

    await using ctx = await openLandingPage();

    // News is unchecked through the page's own filter checkbox. abc holds Local, which stays checked, so its rows show while its editor opens and holds a change.
    ctx.evaluate(
      "(() => { const box = document.querySelector('.tag-filter-checkbox[data-tag=\"News\"]'); box.checked = false;" +
      " box.dispatchEvent(new Event('change', { bubbles: true })); })();"
    );

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), false, "abc's Local tag should keep it shown");

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    const { body: { patch } } = await patchJson(ctx, "/config/channels/abc", { tags: ["News"] });

    assert.ok(patch, "the tags edit should answer a patch");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");

    assert.equal(openEditor(ctx), "abc", "the editor holding a change should stay open while the update waits");

    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(ctx.document.getElementById("display-row-abc")?.getAttribute("data-channel-tags"), "News", "Cancel should apply the held update");
    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), true, "the released row should be hidden by its new tags");
    assert.equal(openEditor(ctx), null, "its edit form should leave with the closed editor");
  });
});

describe("kit/channelTable: a row the page places or sorts stands where the next render places it", () => {

  /* The page inserts a live row and sorts its rows through the comparison the server's render orders by, so each row reads the server's order from the display
   * rows of the landing page's markup, fetched afresh, and never from a page it reloads, because a loaded page's status stream applies a catch-up patch of its
   * own. Each row sorts the table through the page's own headers first, because the booted server renders in the sort it holds saved, which the running
   * configuration keeps from one row to the next, and the page's disposal saves back the sort each press found.
   */

  // A name differing from CNN's in case, and one opening with a letter whose base letter sorts between CNN and NBC while its code point sorts after NBC's.
  const CASE_CHANNEL = { key: "case-cnn", name: "Cnn" };
  const ACCENT_CHANNEL = { key: "eclair", name: "Éclair" };

  // The channel keys in the order the booted server's render of the landing page places them.
  const renderedOrder = async (ctx: DisposableDomTestContext): Promise<string[]> => {

    const html = await (await fetch(ctx.urlFor("/"))).text();

    return Array.from(html.matchAll(/<tr id="display-row-([^"]+)"/g), ([ , key = "" ]) => key);
  };

  // The channel keys in the order the page's table shows them.
  const tableOrder = (ctx: DisposableDomTestContext): string[] => ctx.evaluateJson("Array.from(document.querySelectorAll('.channel-table tbody " +
    "tr[id^=\"display-row-\"]'), (row) => row.id.slice('display-row-'.length))") as string[];

  // Lands a user channel through the page, the create route's answered patch applied as the add form's save applies it, and reads the page's order and the
  // render's after it.
  const landChannel = async (ctx: DisposableDomTestContext, channel: { readonly channelNumber?: string; readonly key: string; readonly name: string }):
    Promise<{ page: string[]; render: string[] }> => {

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(await createUserChannel(ctx, channel)) + ");");

    return { page: tableOrder(ctx), render: await renderedOrder(ctx) };
  };

  // Presses a sortable header's button through the dispatcher and lets the sort's save land on the booted server.
  const pressSort = async (ctx: DisposableDomTestContext, field: string): Promise<void> => {

    ctx.evaluate("document.querySelector('.channel-table th[data-field=\"" + field + "\"] button').click();");
    await ctx.flushAsync();
  };

  // The sort the page's table stands in, as the display preferences route saves one.
  const tableSort = (ctx: DisposableDomTestContext): { sortDirection: string; sortField: string } => ctx.evaluateJson("(() => { const table = " +
    "document.querySelector('.channel-table'); return { sortDirection: table.getAttribute('data-sort-dir'), sortField: table.getAttribute('data-sort-field') }; " +
    "})()") as { sortDirection: string; sortField: string };

  // Sorts the table through its own headers to a field and a direction, each press's save landing on the booted server so its render takes the same sort, and has
  // the page's disposal save back the sort the table stood in before.
  const sortTable = async (ctx: DisposableDomTestContext, sortField: string, sortDirection: string): Promise<void> => {

    const before = tableSort(ctx);

    ctx.registerCleanup(async () => {

      await postJson(ctx, "/config/channels/display-prefs", before);
    });

    await pressSort(ctx, sortField);

    if(tableSort(ctx).sortDirection !== sortDirection) {

      await pressSort(ctx, sortField);
    }

    assert.deepEqual(tableSort(ctx), { sortDirection, sortField }, "precondition: the table stands sorted by " + sortField + " " + sortDirection);
  };

  test("a channel added through the page lands where the render places it under the name sort ascending, its name differing from a neighbor's in case with " +
    "its key ahead, opening with an accented letter, or matching a neighbor's with its key ahead or behind", async () => {

    await using ctx = await openLandingPage();

    await sortTable(ctx, "name", "asc");

    for(const [ channel, what ] of [
      [ CASE_CHANNEL, "a name differing from CNN's in case, its key ahead of CNN's," ],
      [ ACCENT_CHANNEL, "a name opening with an accented letter" ],
      [ { key: "nba-twin", name: "NBC" }, "a name matching NBC's, its key ahead of NBC's," ],
      [ { key: "nbc-twin", name: "NBC" }, "a name matching NBC's, its key behind NBC's," ]
    ] as const) {

      // eslint-disable-next-line no-await-in-loop -- Each channel lands on the table the one before it left, as channels added one after another do.
      const { page, render } = await landChannel(ctx, channel);

      assert.deepEqual(page, render, what + " lands where the render places it");
    }
  });

  test("a channel whose name differs from a neighbor's in case, its key ahead, lands where the render places it under the name sort descending the page saved",
    async () => {

      await using ctx = await openLandingPage();

      await sortTable(ctx, "name", "desc");

      assert.deepEqual(tableOrder(ctx), await renderedOrder(ctx), "precondition: the render takes the descending sort the page saved");

      const { page, render } = await landChannel(ctx, CASE_CHANNEL);

      assert.deepEqual(page, render, "the channel lands where the descending render places it, its key ahead of CNN's among the names that tie");
    });

  test("channels sharing a name, their numbers ordering them opposite to their keys, and one opening with an accented letter, sorted by number and then by " +
    "name on the page, stand in the render's order", async () => {

    await using ctx = await openLandingPage();

    await landChannel(ctx, { channelNumber: "20", key: "twin-a", name: "Twin" });
    await landChannel(ctx, { channelNumber: "10", key: "twin-b", name: "Twin" });
    await landChannel(ctx, ACCENT_CHANNEL);
    await sortTable(ctx, "channelNumber", "asc");

    assert.deepEqual(tableOrder(ctx).filter((key) => key.startsWith("twin-")), [ "twin-b", "twin-a" ], "precondition: the number sort puts twin-b ahead");

    await sortTable(ctx, "name", "asc");

    assert.deepEqual(tableOrder(ctx), await renderedOrder(ctx), "the name sort stands the two where the render places them, by key, and the accented " +
      "channel where the render places it");
  });

  test("a catch-up patch over every channel, applied to a table holding an accented name where the render places it, leaves every row where the render placed it",
    async () => {

      // The table starts in the render's order, the accented channel's row placed by hand where the render holds it, so the patch's re-inserts alone can move a row.
      await using ctx = await openLandingPage();

      await sortTable(ctx, "name", "asc");
      await createUserChannel(ctx, ACCENT_CHANNEL);

      const rendered = await renderedOrder(ctx);
      const [added] = buildChannelTablePatch([ACCENT_CHANNEL.key]).rows;

      assert.ok(added?.action === "update", "precondition: the server renders the accented channel's row");
      assert.ok(rendered.indexOf(ACCENT_CHANNEL.key) < (rendered.length - 1), "precondition: the render places the accented row ahead of at least one row");

      ctx.evaluate("(() => { const tbody = document.querySelector('.channel-table tbody'); const holder = document.createElement('tbody'); holder.innerHTML = " +
        JSON.stringify(added.displayRow) + "; tbody.append(holder.firstElementChild); for(const key of " + JSON.stringify(rendered) + ") { " +
        "tbody.append(document.getElementById('display-row-' + key)); } })();");

      assert.deepEqual(tableOrder(ctx), rendered, "precondition: the table stands in the render's order");

      ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(getChannelListing().map(({ key }) => key))) + ");");
      await ctx.flushAsync();

      assert.deepEqual(tableOrder(ctx), rendered, "the patch's re-inserts leave every row where the render placed it");
    });
});

describe("channels/columns: toggleColumn", () => {

  test("checking the column toggle removes the corresponding hide-<col> class and persists via /config/channels/display-prefs", async () => {

    /* toggleColumn flips the hide-<col> class on .channel-table and POSTs the visibleColumns array. We seed a column-picker menu with one checkbox checked and
     * confirm both endpoints.
     */
    await using ctx = await openLandingPage();

    /* The page already renders a .column-picker-menu in the production channel-table summary; querySelector returns the first match, which would be the
     * production menu (with its own checkboxes that may or may not be checked). We strip every existing menu first so our fresh fixture is the only one the
     * handler sees, then add our checkbox with an explicit .checked=true (happy-dom v20 does not reliably reflect the `checked` attribute via insertAdjacentHTML).
     */
    ctx.evaluate("document.querySelectorAll('.column-picker-menu').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"column-picker-menu\">' + " +
      "'<input type=\"checkbox\" id=\"tc-cb\" data-col-class=\"channelNumber\" data-col-field=\"channelNumber\">' + " +
      "'</div>');" +
      "document.getElementById('tc-cb').checked = true;"
    );

    /* persistDisplayPrefs hits /config/channels/display-prefs. We spy fetch to confirm.
     */
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.toggleColumn(document.getElementById('tc-cb'))");
    await ctx.flushAsync();

    const tableHasHide = ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-channelNumber')") as boolean;

    assert.equal(tableHasHide, false, "checked column toggle must REMOVE the hide-<col> class");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const persistCall = calls.find((c) => c.url === "/config/channels/display-prefs");

    assert.ok(persistCall, "persistDisplayPrefs must fire one POST to /config/channels/display-prefs");

    const body = JSON.parse(persistCall.body ?? "{}") as { visibleColumns: string[] };

    assert.deepEqual(body.visibleColumns, ["channelNumber"], "visibleColumns must reflect the checked column-picker entries");
  });

  test("a column save the server refuses shows the refusal and sets the column, its checkbox and its Quick Action back", async () => {

    /* The picker's channel number checkbox is the one fixture, as in the row above. A save that lands shows its column and its Quick Action, and the next click
     * unchecks it into a refusal, which carries UNKNOWN_COLUMN_MESSAGE, the sentence the route sends for a column it does not know.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("for(const menu of document.querySelectorAll('.column-picker-menu')) menu.remove();");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"column-picker-menu\"><input type=\"checkbox\" id=\"tc-cb\" " +
      "data-col-class=\"channelNumber\" data-col-field=\"channelNumber\"></div>');");
    ctx.evaluate("document.getElementById('tc-cb').checked = true;");
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.toggleColumn(document.getElementById('tc-cb'))");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "", "precondition: the save that lands shows the column's Quick Action");

    ctx.evaluate("document.getElementById('tc-cb').checked = false;");
    routeFetch(ctx, { "/config/channels/display-prefs": { body: { error: UNKNOWN_COLUMN_MESSAGE, success: false }, ok: false } });
    ctx.evaluate("window.harnessExports.toggleColumn(document.getElementById('tc-cb'))");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: UNKNOWN_COLUMN_MESSAGE, type: "error" }], "the refusal should show as an error toast");
    assert.equal(ctx.evaluate("document.getElementById('tc-cb').checked"), true, "the checkbox should read shown again");
    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-channelNumber')"), false, "the column should show again");
    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "", "the column's Quick Action should show again");
  });

  test("a column save whose request fails leaves the column, its checkbox and its Quick Action as clicked", async () => {

    // The served picker hides the channel number column, so the click checks it into a request the routed stub fails.
    await using ctx = await openLandingPage();

    const box = "document.querySelector('.column-picker-menu input[data-col-field=\"channelNumber\"]')";

    assert.equal(ctx.evaluate(box + ".checked"), false, "precondition: the served picker hides the column");
    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "none", "precondition: the served page hides the column's Quick Action");

    routeFetch(ctx, { "/config/channels/display-prefs": { throws: true } });
    ctx.evaluate("(() => { const cb = " + box + "; cb.checked = true; window.harnessExports.toggleColumn(cb); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(box + ".checked"), true, "the checkbox should keep the click");
    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-col-chnum')"), false, "the column should show");
    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "", "the column's Quick Action should show");
  });

  /* Two saves of the served picker's channel number column overlap: the column is shown and then hidden again, so the server keeps it hidden, and the first
   * answer is released as a refusal and the second as a save that lands, in each order. A stub holds each answer until the row releases it, and the checkbox
   * and the column read as the server keeps them after each answer.
   */
  for(const refusalFirst of [ true, false ]) {

    test("two overlapping saves of a column, the first refused, leave it as the server keeps it when the " + (refusalFirst ? "refusal" : "acceptance") +
      " lands first", async () => {

      await using ctx = await openLandingPage();

      const box = "document.querySelector('.column-picker-menu input[data-col-field=\"channelNumber\"]')";
      const refusal = "({ json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_COLUMN_MESSAGE, success: false }) + "), ok: false })";
      const answers = [ { name: "refusal", release: "window.harnessAnswers.shift()(" + refusal + ");" },
        { name: "acceptance", release: "window.harnessAnswers.pop()({ json: () => Promise.resolve({ success: true }), ok: true });" } ];

      assert.equal(ctx.evaluate(box + ".checked"), false, "precondition: the served picker hides the column");

      ctx.evaluate("window.harnessAnswers = []; window.fetch = () => new Promise((resolve) => { window.harnessAnswers.push(resolve); });");
      ctx.evaluate("(() => { const cb = " + box + "; cb.checked = true; window.harnessExports.toggleColumn(cb); cb.checked = false; " +
        "window.harnessExports.toggleColumn(cb); })();");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.harnessAnswers.length"), 2, "precondition: both saves are held");

      for(const { name, release } of refusalFirst ? answers : answers.toReversed()) {

        ctx.evaluate(release);

        // eslint-disable-next-line no-await-in-loop -- each answer settles before the column is read and the next answer lands.
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(box + ".checked"), false, "the checkbox should read hidden after the " + name);
        assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-col-chnum')"), true,
          "the column should be hidden after the " + name);
      }
    });
  }
});

describe("channels/columns: the columns and the service list a page is served with", () => {

  test("a refused column save and a refused list save each set their boxes back to the state the page was served with", async () => {

    /* A page served the default configuration shows no optional column and an empty service list, so setting its boxes back to an empty column list and an empty
     * service list reads the same as setting them back to what the page was served with. This row serves a saved configuration instead: the saves write the
     * configuration, which the next page's boot serves, so a second page context stands in for the reload, its picker checking the channel number column and
     * the Services tab one service alone. A column save and then a list save each check one more box and are refused, and each sets its boxes back to the
     * state the page was served with, the one the server last accepted. The configuration outlives the page context, so the row clears the saved columns and
     * the saved service list at its end. The second boot also leaves the first-run setup marked done, the channels.setupCompleted flag the saved list implies, which
     * the reset cannot clear because no writer clears it, so it stays set for the rows after this one.
     */
    let tag = "";

    {

      await using saving = await openLandingPage();

      tag = saving.evaluate("document.querySelector(" + SERVICE_BOXES + ").closest('.service-row').getAttribute('data-tag')") as string;
      await postJson(saving, "/config/channels/display-prefs", { visibleColumns: ["channelNumber"] });
      await postJson(saving, "/config/service-order", { services: [tag] });
    }

    await using ctx = await openLandingPage();

    const checkedColumns = (): string[] => ctx.evaluateJson("Array.from(document.querySelectorAll('.column-picker-menu input[data-col-field]'))" +
      ".filter((box) => box.checked).map((box) => box.getAttribute('data-col-field'))") as string[];
    const checkedServices = (): string[] => ctx.evaluateJson("Array.from(document.querySelectorAll(" + SERVICE_BOXES + "))" +
      ".filter((box) => box.checked).map((box) => box.closest('.service-row').getAttribute('data-tag'))") as string[];

    try {

      assert.deepEqual(checkedColumns(), ["channelNumber"], "precondition: the served picker checks the saved column alone");
      assert.deepEqual(checkedServices(), [tag], "precondition: the served tab checks the saved service alone");

      routeFetch(ctx, { "/config/channels/display-prefs": { body: { error: UNKNOWN_COLUMN_MESSAGE, success: false }, ok: false },
        "/config/service-order": { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false } });
      ctx.evaluate("(() => { const cb = document.querySelector('.column-picker-menu input[data-col-field=\"stationId\"]'); cb.checked = true;" +
        " window.harnessExports.toggleColumn(cb); })();");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [{ text: UNKNOWN_COLUMN_MESSAGE, type: "error" }], "the column refusal should show as an error toast");
      assert.deepEqual(checkedColumns(), ["channelNumber"], "the picker should check the served column alone again");
      assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-col-chnum')"), false, "the served column should still show");

      ctx.evaluate("(() => { const box = Array.from(document.querySelectorAll(" + SERVICE_BOXES + ")).find((b) => !b.checked); box.checked = true;" +
        " box.dispatchEvent(new Event('change', { bubbles: true })); })();");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [ { text: UNKNOWN_COLUMN_MESSAGE, type: "error" }, { text: UNKNOWN_SERVICE_MESSAGE, type: "error" } ],
        "the list's refusal should show as an error toast");
      assert.deepEqual(checkedServices(), [tag], "the tab should check the served service alone again");
    } finally {

      await postJson(ctx, "/config/channels/display-prefs", { visibleColumns: [] });
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });
});

describe("the Sources cell's icon run", () => {

  // The cell every row here reads, as a script expression.
  const CELL = "document.querySelector('#display-row-cnn .sources-cell')";

  /**
   * Saves a list holding every service of cnn's, Channel Website third, gives cnn an order of its own, and places cnn's row as a save's patch places it, with the icon
   * pass run. cnn's walk then runs past the icon run's length, and a channel website stands behind other sources.
   * @param ctx - The page.
   * @returns The labels of the sources the walk holds, in order.
   */
  async function placeLongWalk(ctx: DisposableDomTestContext): Promise<string[]> {

    const tags = (getServiceGroup("cnn")?.variants ?? []).map((source) => source.listTag).filter((tag) => tag !== "direct");

    assert.ok(tags.length >= 6, "precondition: cnn holds sources past the icon run's length");

    await postJson(ctx, "/config/service-order", { services: [ ...tags.slice(0, 2), "direct", ...tags.slice(2) ] });

    const walk = getTuneWalk("cnn");

    await mutateChannels((data) => {

      promoteSource(data, "cnn", walk[0] ?? "");
    });

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(["cnn"])) + ");");

    assert.deepEqual(getTuneWalk("cnn"), walk, "precondition: naming the head first moved no source");

    return walk.map((sourceKey) => getSourceLabel(sourceKey) ?? "");
  }

  test("each source after the first shows as its service's icon alone in walk order up to the run's length, then a count titled with the rest", async () => {

    await using ctx = await openLandingPage();

    try {

      const labels = await placeLongWalk(ctx);
      const cell = ctx.evaluateJson("(() => { const cell = " + CELL + "; const joiner = cell.children[1]; const count = cell.querySelector('.sources-cell-icons > " +
        ".sources-cell-more'); return { children: Array.from(cell.children, (child) => child.className), count: [ count.textContent, count.getAttribute('title') ], " +
        "icons: Array.from(cell.querySelectorAll('.sources-cell-icons > .provider-display'), (span) => { const img = span.querySelector('img'); " +
        "return [ img.getAttribute('title'), img.getAttribute('alt'), span.hasAttribute('data-logo-only') ]; }), joiner: [ joiner.textContent, " +
        "joiner.getAttribute('aria-hidden') ], label: cell.getAttribute('aria-label') }; })()") as { children: string[]; count: string[]; icons: unknown[][];
        joiner: string[]; label: string; };

      assert.deepEqual(cell.children, [ "provider-display", "sources-cell-more", "sources-cell-icons", "badge badge-next-stream" ],
        "the head, the joiner, the run and then the badge");
      assert.deepEqual(cell.joiner, [ "›", "true" ], "the joiner is the arrow, hidden from the label's reader");
      assert.deepEqual(cell.icons, labels.slice(1, 5).map((label) => [ label, label, true ]), "the run's icons in walk order, each named by its title and alt");
      assert.deepEqual(cell.count, [ "+" + String(labels.length - 5), labels.slice(5).join(", ") ], "the rest are counted, their names in the count's title");
      assert.ok(cell.label.endsWith(": " + labels.join(", ")), "the button's label names every source");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("an icon whose every fallback fails shows its source's initial in a tile titled with its name, as a source with no domain does", async () => {

    await using ctx = await openLandingPage();

    try {

      const labels = await placeLongWalk(ctx);
      const icon = CELL + ".querySelectorAll('.sources-cell-icons > .provider-display')";

      // Each failure, an error event on the icon as the browser dispatches one when a load fails, moves the icon to its next fallback, and the one after the
      // last hides it.
      for(let failure = 0; (failure < 4) && (ctx.evaluate(icon + "[0].querySelector('img').style.display") !== "none"); failure++) {

        ctx.evaluate(icon + "[0].querySelector('img').dispatchEvent(new Event('error'));");
      }

      const tileOf = (index: number): unknown => ctx.evaluateJson("(() => { const tile = " + icon + "[" + String(index) + "].querySelector('.provider-icon-tile'); " +
        "return [ tile.textContent, tile.getAttribute('title'), tile.style.display ]; })()");

      assert.equal(ctx.evaluate(icon + "[0].querySelector('img').style.display"), "none", "precondition: every fallback failed");
      assert.deepEqual(tileOf(0), [ labels[1]?.charAt(0), labels[1], "" ], "the tile shows, its display the class's own");

      // No catalog source lacks a domain, so the row hands the pass a run icon with its domain taken away, as a span the server drew with none would arrive.
      ctx.evaluate("(() => { const span = " + icon + "[1]; span.removeAttribute('data-domain'); span.removeAttribute('data-icon-url'); " +
        "span.removeAttribute('data-processed'); span.textContent = " + JSON.stringify(labels[2]) + "; window.harnessExports.processServiceDisplays(); })();");

      assert.equal(ctx.evaluate(icon + "[1].querySelectorAll('img').length"), 0, "a span with no domain draws no icon");
      assert.deepEqual(tileOf(1), [ labels[2]?.charAt(0), labels[2], "" ], "and shows its initial's tile at once");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });
});
