/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-table.test.ts: DOM-runtime coverage for the channel table controls of the configuration-tab client-side script (src/routes/root/scripts/config.ts):
 * the row controls and cell editor, the edit form the server builds on open and its advanced options, the updates a channel editor holds and releases, the
 * table's look against the base sheet, the column and disabled-channel visibility, the stream URL copy, and the outside-click closer. The harness and the
 * guidance for adding tests sit in config-runtime.helpers.ts.
 */
import type { CapturedFetchCall, HeldRequest } from "./config-runtime.helpers.ts";
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { EDIT_FORM_REQUEST, SERVICE_BOXES, advancedLabel, advancedOpen, clickRowAction, excludeFromHdhr, getDisplay, hdhrBoxChecked, heldRequestCount, holdRequests,
  installFetchSpy, isFocused, openEditForm, releaseHeld, routeFetch, rowHdhrRendered, saveCellEditor, settled, setupConfigRuntime, valueOf } =
  await import("./config-runtime.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.ts");
const { UNKNOWN_COLUMN_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/prefs.ts");
const { UNKNOWN_SERVICE_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/service.ts");

describe("config.ts: window.revertChannel", () => {

  test("aborts on cancelled confirm", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.revertChannel('nbc')");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0);
  });

  test("POSTs /config/channels/<encoded-key>/revert when confirmed", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { message: "Reverted.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.revertChannel('a/b')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/a%2Fb/revert");
    assert.equal(calls[0]!.method, "POST");
  });
});

describe("config.ts: window.toggleHdhr (per-row inline checkbox)", () => {

  test("PATCHes /config/channels/<key> with hdhrEnabled mirroring the checkbox state", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" id=\"th-cb\" data-key=\"my-chan\">');"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate(
      "const cb = document.getElementById('th-cb'); cb.checked = true;" +
      "window.toggleHdhr(cb);"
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
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" id=\"th-cb-2\" data-key=\"my-chan\">');" +
      "const cb = document.getElementById('th-cb-2'); cb.checked = true;"
    );

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve({ success: false, error: 'Persist failed.' }) });");
    ctx.evaluate("window.toggleHdhr(document.getElementById('th-cb-2'))");
    await ctx.flushAsync();

    assert.equal((ctx.document.getElementById("th-cb-2") as unknown as { checked: boolean }).checked, false,
      "server failure must revert the checkbox to its pre-click state");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an error toast must surface on persist failure");
    assert.match(toast.textContent, /Persist failed\./);
  });

  test("a save whose request fails shows why and sets the box back to the state its row was rendered with", async () => {

    // The abc row's box is served checked, so the click unchecks it into a request the routed stub fails.
    await using ctx = await setupConfigRuntime();

    const box = "document.querySelector('#display-row-abc .col-hdhr input')";

    assert.equal(ctx.evaluate(box + ".checked"), true, "precondition: the served row includes the channel");

    routeFetch(ctx, { "/config/channels/abc": { throws: true } });
    ctx.evaluate("(() => { const cb = " + box + "; cb.checked = false; window.toggleHdhr(cb); })();");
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

      await using ctx = await setupConfigRuntime();

      const box = "document.querySelector('#display-row-abc .col-hdhr input')";
      const answers = [ { name: "refusal", release: "window.harnessHeld.shift().release('The channel could not be saved.');" },
        { name: "acceptance", release: "window.harnessHeld.pop().release(null);" } ];

      assert.equal(ctx.evaluate(box + ".checked"), true, "precondition: the served row includes the channel");

      holdRequests(ctx, [hdhrSave]);
      ctx.evaluate("(() => { const cb = " + box + "; cb.checked = false; window.toggleHdhr(cb); cb.checked = true; window.toggleHdhr(cb); })();");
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
});

describe("config.ts: window.startInlineEdit (channel number / station ID)", () => {

  test("replaces the cell with an input, focuses it, and pre-populates with data-value", async () => {

    /* The handler swaps td.innerHTML for a single input.inline-edit, focuses, and selects. The input's value is the existing data-value attribute.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td\" data-field=\"channelNumber\" data-key=\"my-chan\" data-value=\"42\">42</td></tr></tbody></table>');"
    );

    ctx.evaluate("window.startInlineEdit(document.getElementById('sie-td'))");

    const input = ctx.document.querySelector("#sie-td input.inline-edit");

    assert.ok(input, "td must contain an input.inline-edit after startInlineEdit");
    assert.equal((input as unknown as { value: string }).value, "42", "input must be pre-populated with data-value");
    assert.equal(input.getAttribute("type"), "number", "channelNumber field must use type=number");
  });

  test("Escape restores the original cell content without firing fetch", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td-esc\" data-field=\"stationId\" data-key=\"abc\" data-value=\"10001\">10001</td></tr></tbody></table>');"
    );
    installFetchSpy(ctx);
    ctx.evaluate("window.startInlineEdit(document.getElementById('sie-td-esc'))");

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

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td-enter\" data-field=\"channelNumber\" data-key=\"my-chan\" data-value=\"5\">5</td></tr></tbody></table>');"
    );
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.startInlineEdit(document.getElementById('sie-td-enter'))");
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

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr><td id=\"sie-td-empty\" data-field=\"channelNumber\" data-key=\"my-chan\" data-value=\"7\">7</td></tr></tbody></table>');"
    );
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.startInlineEdit(document.getElementById('sie-td-empty'))");
    ctx.evaluate(
      "const inp = document.querySelector('#sie-td-empty input.inline-edit');" +
      "inp.value = '';" +
      "inp.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' }));"
    );
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { channelNumber: number | null };

    assert.equal(body.channelNumber, null, "empty channelNumber must serialize as null (the clear signal)");
  });
});

describe("config.ts: the Show Advanced Options toggle and toggleProfileReference", () => {

  test("the Show Advanced Options toggle opens and closes its section, its label following", async () => {

    /* The toggle the server renders in the abc edit form, clicked through the page's delegated dispatcher, so the section it names and its label are the
     * server's markup.
     */
    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    clickRowAction(ctx, "edit-row-abc", ACTIONS.toggleAdvancedFields);

    assert.equal(advancedOpen(ctx, "abc"), true, "the first click should open the section");
    assert.equal(advancedLabel(ctx, "abc"), "Hide Advanced Options", "the label should offer to hide the open section");

    clickRowAction(ctx, "edit-row-abc", ACTIONS.toggleAdvancedFields);

    assert.equal(advancedOpen(ctx, "abc"), false, "the second click should close the section");
    assert.equal(advancedLabel(ctx, "abc"), "Show Advanced Options", "the label should offer to show the closed section");
  });

  test("toggleProfileReference toggles display between 'block' and 'none'", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<div id=\"profile-reference\" style=\"display:none\"></div>');"
    );

    ctx.evaluate("window.toggleProfileReference()");
    assert.equal(getDisplay(ctx, "profile-reference"), "block");

    ctx.evaluate("window.toggleProfileReference()");
    assert.equal(getDisplay(ctx, "profile-reference"), "none");
  });
});

describe("config.ts: window.toggleDisabledVisibility", () => {

  test("checking the toggle removes 'hide-disabled' from the channel-table and persists the preference", async () => {

    /* The toggle sets a localStorage flag and toggles a class on .channel-table. Assert both endpoints.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "const t = document.querySelector('.channel-table'); t.classList.add('hide-disabled');" +
      "const cb = document.getElementById('show-disabled-toggle'); cb.checked = true;"
    );
    ctx.evaluate("window.toggleDisabledVisibility()");

    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-disabled')"), false,
      "checked toggle must REMOVE the hide-disabled class");
    assert.equal(ctx.evaluate("localStorage.getItem('prismcast-show-disabled-channels')"), "true",
      "preference must persist as 'true' on enable");
  });

  test("unchecking the toggle re-adds 'hide-disabled' and removes the preference key", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "const cb = document.getElementById('show-disabled-toggle'); cb.checked = false;" +
      "localStorage.setItem('prismcast-show-disabled-channels', 'true');"
    );
    ctx.evaluate("window.toggleDisabledVisibility()");

    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-disabled')"), true,
      "unchecked toggle must ADD the hide-disabled class");
    assert.equal(ctx.evaluate("localStorage.getItem('prismcast-show-disabled-channels')"), null,
      "unchecking must REMOVE the preference key");
  });
});

describe("config.ts: window.copyStreamUrl", () => {

  test("HLS type composes /hls/<key>/stream.m3u8 against location.origin and dispatches to copyToClipboard", async () => {

    /* copyStreamUrl is a thin wrapper. We override navigator.clipboard.writeText to capture the URL string.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );
    ctx.evaluate("window.copyStreamUrl('hls', 'nbc')");
    await ctx.flushAsync();

    const written = ctx.evaluate("window.harnessClipboardWrite") as string;

    assert.match(written, /\/hls\/nbc\/stream\.m3u8$/, "HLS URL must end with /hls/<key>/stream.m3u8");
    assert.match(written, /^http/, "URL must include the origin (full http(s) URL)");
  });

  test("MPEG-TS type composes /stream/<key>", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );
    ctx.evaluate("window.copyStreamUrl('mpegts', 'sports')");
    await ctx.flushAsync();

    assert.match(ctx.evaluate("window.harnessClipboardWrite") as string, /\/stream\/sports$/);
  });
});

describe("config.ts: window.showEditForm and hideEditForm", () => {

  test("showEditForm hides the display row and shows the edit row", async () => {

    // The open places the form the server builds for abc right after abc's display row.
    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");

    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "display row must hide");
    assert.ok(ctx.document.getElementById("edit-row-abc"), "the edit row must be placed");
    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "edit row must show");
    assert.equal(ctx.document.getElementById("display-row-abc")?.nextElementSibling.id, "edit-row-abc", "the edit row must follow its display row");
  });

  test("hideEditForm reverses showEditForm", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("window.hideEditForm('abc')");

    assert.equal(getDisplay(ctx, "display-row-abc"), "", "display row must restore to default display ('')");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the edit row must leave the table");
  });
});

describe("config.ts: Escape and the focus in the edit form", () => {

  /* A key pressed in the form reaches the page's delegated dispatcher as a browser's keydown does, bubbling from the control it was pressed in. A composing
   * press is one an input method is still building, and a handled press is one a listener on the control has already prevented.
   */
  const pressKey = (ctx: DisposableDomTestContext, id: string, key: string, kind: "composing" | "handled" | "plain" = "plain"): void => {

    ctx.evaluate("(() => { const control = document.getElementById('" + id + "');" +
      ((kind === "handled") ? " control.addEventListener('keydown', (event) => event.preventDefault(), { once: true });" : "") +
      " control.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, isComposing: " + String(kind === "composing") + ", key: '" + key +
      "' })); })();");
  };

  // Reads whether a row's Edit button holds the focus.
  const editButtonFocused = (ctx: DisposableDomTestContext, key: string): boolean => {

    return ctx.evaluate("document.activeElement === document.querySelector('#display-row-" + key + " [data-click-action=\"" + ACTIONS.showEditForm + "\"]')") as boolean;
  };

  test("Edit gives the focus to the form's first field", async () => {

    await using ctx = await setupConfigRuntime();

    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();

    assert.ok(ctx.document.getElementById("edit-row-abc"), "precondition: the editor is open");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "the form's first field should hold the focus");
  });

  test("Escape in the edit form closes it as Cancel does", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    pressKey(ctx, "edit-name-abc", "Escape");

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "Escape should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "Escape should show the display row");
  });

  for(const { key, kind, name } of [ { key: "a", kind: "plain", name: "a key other than Escape" },
    { key: "Escape", kind: "composing", name: "an Escape an input method is composing" },
    { key: "Escape", kind: "handled", name: "an Escape a control in the form has already handled" } ] as const) {

    test(name + " leaves the edit form open", async () => {

      await using ctx = await setupConfigRuntime();

      await openEditForm(ctx, "abc");
      pressKey(ctx, "edit-name-abc", key, kind);

      assert.ok(ctx.document.getElementById("edit-row-abc"), "the editor should stay open");
      assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should stay hidden behind it");
    });
  }

  test("Escape gives the focus to the row's Edit button", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-url-abc').focus();");
    pressKey(ctx, "edit-url-abc", "Escape");

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "precondition: Escape closed the editor");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the row's Edit button should hold the focus");
  });

  test("Cancel gives the focus to the Edit button of the row the held update rebuilt", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#edit-row-abc [data-click-action=\"" + ACTIONS.hideEditForm + "\"]').focus();");
    clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: Cancel applied the held update");
    assert.equal(editButtonFocused(ctx, "abc"), true, "the rebuilt row's Edit button should hold the focus");
  });

  test("a close while the focus sits outside the form leaves the focus where it is", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    ctx.evaluate("window.hideEditForm('abc')");

    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control focused outside the form should keep the focus");
  });
});

describe("config.ts: every way a channel editor closes applies the update its row held", () => {

  /* These rows drive config.ts's own editors against the abc rows the server renders into the page, with every open, save and update going to the booted
   * server, so each form placed and each patch held and released is the server's own render. An update from outside the editors comes through the row's
   * HDHomeRun checkbox (excludeFromHdhr), whose render shows the HDHomeRun box unchecked, on the display row and in the edit form built after it, which tells it
   * from the render before. A closed editor's form leaves the table, so a row reads the render a close applied from the display row. An element's absence is
   * asserted through assert.ok, because a failing comparison of an element against null inspects the whole element for its message and stalls the file instead
   * of naming the row.
   */

  test("Cancel releases an update held while the edit form held a change", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "the editor holding a change should stay open while the update waits");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the typed value should be intact");
    assert.equal(hdhrBoxChecked(ctx, "abc"), true, "the open form should still be the render it opened on");

    clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "Cancel should close the editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "Cancel should apply the held update");
  });

  test("an edit save with a patch ends with the editor closed on the save's render", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Saved Name';");
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the save should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the save should show the display row");
    assert.match(ctx.document.querySelector("#display-row-abc .channel-name-cell")?.textContent ?? "", /Saved Name/, "the display row should be the save's render");
  });

  test("revert from an untouched form ends with the editor closed on the revert's render", async () => {

    await using ctx = await setupConfigRuntime();

    // The override the revert removes, made through the row's own checkbox. The edit form built on its render carries Revert to Defaults.
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.confirm = () => true;");
    await openEditForm(ctx, "abc");
    clickRowAction(ctx, "edit-row-abc", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the revert should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the revert should show the display row");
    assert.equal(rowHdhrRendered(ctx, "abc"), true, "the closed editor should be the revert's render");
  });

  test("revert from a changed form ends with the editor closed on the revert's render", async () => {

    await using ctx = await setupConfigRuntime();

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.confirm = () => true;");
    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    clickRowAction(ctx, "edit-row-abc", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the revert should close the editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the revert should show the display row");
    assert.equal(rowHdhrRendered(ctx, "abc"), true, "the closed editor should be the revert's render");
    assert.doesNotMatch(ctx.document.querySelector("#display-row-abc .channel-name-cell")?.textContent ?? "", /Typed Name/,
      "the revert's render should replace the typed form");
  });

  test("the cell editor's Escape restores the cell and releases an update held while it was open", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.startInlineEdit(document.querySelector('#display-row-abc .col-stationid'));");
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

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.startInlineEdit(document.querySelector('#display-row-abc .col-chnum'));");
    saveCellEditor(ctx, "abc", "501");
    await ctx.flushAsync();

    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "the saved cell editor should close");
    assert.equal(ctx.document.querySelector("#display-row-abc .col-chnum")?.getAttribute("data-value"), "501", "the row should be the save's render");
  });

  test("Edit on a row whose tag dropdown holds a change opens on the rows that save rendered, as does a second Edit during the wait", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.toggleInlineTagDropdown(document.querySelector('#display-row-abc td.col-tags'));");

    const tag = ctx.evaluate(
      "(() => { const box = Array.from(document.querySelectorAll('#inline-tag-portal .inline-tag-checkbox')).find((b) => !b.checked); box.checked = true;" +
      " return box.getAttribute('data-tag'); })()"
    ) as string;

    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "Edit should wait for the tag save before it opens");

    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "a second Edit during the wait should wait as well");

    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "the editor should open once the tag save lands");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should hide behind the open editor");
    assert.ok(valueOf(ctx, "edit-abc-tags-hidden").split(", ").includes(tag), "the hidden tags input should carry the tag the save added");
  });

  test("Edit while the row's cell save is in flight opens on that save's render", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.startInlineEdit(document.querySelector('#display-row-abc .col-chnum'));");
    saveCellEditor(ctx, "abc", "502");
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "Edit should wait for the cell save before it opens");

    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "the editor should open once the cell save lands");
    assert.equal(valueOf(ctx, "edit-abc-channelNumber"), "502", "the editor should open on the cell save's render");
    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "the cell editor should have closed");
  });
});

describe("config.ts: an untouched channel editor refreshes in place", () => {

  /* These rows let an update reach an edit form opened through config.ts's own showEditForm and never typed in, so the refresh runs the reader and the opener
   * the page runs, loading the form again from the booted server. The update comes from outside the editor through the row's HDHomeRun checkbox
   * (excludeFromHdhr), whose render shows the HDHomeRun box unchecked in the edit form built after it, which tells the new render from the one the editor
   * opened on.
   */

  test("an update for an untouched form applies and leaves the editor open on the new render", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "the untouched editor should be open again after the update");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should stay hidden behind the open editor");
    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open editor should be the update's render");
  });

  test("the refresh keeps the advanced section open and its focused control focused, on the new render", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    clickRowAction(ctx, "edit-row-abc", ACTIONS.toggleAdvancedFields);
    ctx.evaluate("document.getElementById('edit-abc-stationId').focus();");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open editor should be the update's render");
    assert.equal(advancedOpen(ctx, "abc"), true, "the new render's advanced section should be open");
    assert.equal(advancedLabel(ctx, "abc"), "Hide Advanced Options", "the new render's toggle should offer to hide the open section");
    assert.equal(isFocused(ctx, "edit-abc-stationId"), true, "the new render's station ID field should hold the focus");
  });

  test("the refresh leaves a control focused outside the editor where it is", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open editor should be the update's render");
    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control focused outside the editor should keep the focus");
  });
});

describe("config.ts: the edit form the server builds when the user opens Edit", () => {

  /* The page carries no edit form, so opening Edit fetches the channel's form from the booted server. The rows that read the page while that answer is on its
   * way hold it through the held-answer harness (holdRequests), which sends each held request at once and keeps its answer until the row releases it, so the
   * server answers from the state it holds when the request is made. A refresh is the load an update starts for an open form the user has not changed, and its
   * update comes through the row's HDHomeRun checkbox (excludeFromHdhr), whose render shows the edit form's HDHomeRun box unchecked. The open form a refresh
   * replaces is marked, so a row tells it from the form the refresh placed.
   */

  // Marks the open edit form, which a form the server builds later never carries.
  const markOpenForm = (ctx: DisposableDomTestContext): void => {

    ctx.evaluate("document.getElementById('edit-row-abc').dataset.harnessOpen = 'yes';");
  };

  // Reads whether the edit form in the table is the one markOpenForm marked.
  const isMarkedForm = (ctx: DisposableDomTestContext): boolean => ctx.evaluate("document.getElementById('edit-row-abc')?.dataset.harnessOpen === 'yes'") as boolean;

  // Records the body of every PUT the page sends. Installed ahead of the held-answer harness, it sees each request as the harness passes it on.
  const recordPuts = (ctx: DisposableDomTestContext): void => {

    ctx.evaluate("(() => { const send = window.fetch; window.harnessPuts = []; window.fetch = (url, opts) => { " +
      "if(opts && (opts.method === 'PUT')) window.harnessPuts.push(JSON.parse(opts.body)); return send(url, opts); }; })();");
  };

  // Reads the PUT bodies recordPuts recorded, in the order the page sent them.
  const sentPuts = (ctx: DisposableDomTestContext): readonly Record<string, string>[] => ctx.evaluateJson("window.harnessPuts") as Record<string, string>[];

  test("the served page carries every channel's display row and no edit form", async () => {

    await using ctx = await setupConfigRuntime();

    assert.ok(ctx.document.querySelectorAll("tr[id^=\"display-row-\"]").length > 0, "precondition: the page renders display rows");
    assert.equal(ctx.document.querySelectorAll("tr[id^=\"edit-row-\"]").length, 0, "the page carries no edit form");
  });

  test("the display row stays on screen until the edit form lands", async () => {

    await using ctx = await setupConfigRuntime();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "Edit should request the form");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay on screen while the form is on its way");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "no form should show before the server's lands");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should hide behind the form once it lands");
    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "the server's form should show once it lands");
  });

  test("a failed first open shows the refusal and leaves the row as it was", async () => {

    await using ctx = await setupConfigRuntime();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST, "The edit form could not be built.");

    assert.deepEqual(settled(ctx).toasts, [{ text: "The edit form could not be built.", type: "error" }], "the refusal should show as an error toast");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay on screen");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "no form should be placed");
  });

  test("a second Edit during the wait joins the first request", async () => {

    await using ctx = await setupConfigRuntime();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the second Edit should join the first request");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(ctx.document.querySelectorAll("tr[id=\"edit-row-abc\"]").length, 1, "one form should be placed");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should hide behind it");
  });

  test("an update during the first open's wait loads the form again on the update's render", async () => {

    await using ctx = await setupConfigRuntime();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the answer made before the update should load the form again");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the form older than its row should not be placed");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the placed form should be the update's render");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should hide behind it");
  });

  test("a removal during the wait drops the answer", async () => {

    await using ctx = await setupConfigRuntime();

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    ctx.evaluate("window.channelTable.applyPatch({ rows: [{ action: 'remove', key: 'abc' }] });");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(!ctx.document.getElementById("display-row-abc"), "precondition: the remove took the row");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the answer should not place a form for a row that is gone");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the answer should not load again");
    assert.deepEqual(settled(ctx).toasts, [], "the dropped answer should show nothing");
  });

  test("a cell save during the first open's wait opens on the save's render", async () => {

    // The cell save's request is held as well, so the form's answer lands while the save is in flight and the cell editor's input is still on the page.
    const cellSave = { method: "PATCH", urlEnd: "/config/channels/abc" };

    await using ctx = await setupConfigRuntime();

    holdRequests(ctx, [ EDIT_FORM_REQUEST, cellSave ]);
    clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
    await ctx.flushAsync();
    ctx.evaluate("window.startInlineEdit(document.querySelector('#display-row-abc .col-chnum'));");
    saveCellEditor(ctx, "abc", "503");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(ctx.document.querySelector("#display-row-abc input.inline-edit"), "precondition: the cell editor is open while its save is in flight");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the answer made before the save should not be placed");

    await releaseHeld(ctx, cellSave);
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the open should load again once the save lands");
    assert.ok(!ctx.document.querySelector("#display-row-abc input.inline-edit"), "the save's render should close the cell editor");
    assert.equal(valueOf(ctx, "edit-abc-channelNumber"), "503", "the form should open on the save's render");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should hide behind it");
  });

  test("during a refresh's wait the display row stays hidden and the open form stays on screen", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    markOpenForm(ctx);

    /* The table body records every removal of the open form, because a browser blurs the control holding the focus when its form leaves the document, and a
     * phone closes its keyboard with the focus.
     */
    ctx.evaluate("window.harnessFormRemovals = 0; new MutationObserver((records) => { for(const record of records) { " +
      "if(Array.from(record.removedNodes).some((node) => node.id === 'edit-row-abc')) window.harnessFormRemovals++; } })" +
      ".observe(document.querySelector('.channel-table tbody'), { childList: true }); document.getElementById('edit-name-abc').focus();");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the update should load the untouched form again");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the update's display row should arrive hidden behind the open form");
    assert.ok(isMarkedForm(ctx), "the open form should stay on screen while the new one is on its way");
    assert.equal(ctx.evaluate("window.harnessFormRemovals"), 0, "the update should leave the open form in place, never taking it out of the document");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "the open form's focused control should keep the focus");
    assert.equal(ctx.document.getElementById("display-row-abc")?.nextElementSibling.id, "edit-row-abc", "the open form should follow the update's display row");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(!isMarkedForm(ctx), "the new form should replace the open one");
    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the new form should be the update's render");
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should stay hidden behind it");
  });

  test("an update that moves an open untouched form's row in a channel-number sort keeps the form after its display row and the focus on its control", async () => {

    // The update numbers abc first, as another page's edit does, so the channel-number sort moves its display row ahead of every unnumbered row.
    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    markOpenForm(ctx);
    ctx.evaluate("window.channelTable.sort('channelNumber');");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').focus();");

    const firstRowId = (): string => ctx.evaluate("document.querySelector('.channel-table tbody').firstElementChild.id") as string;

    assert.notEqual(firstRowId(), "display-row-abc", "precondition: abc's row does not lead the sort before the update");

    const response = await fetch(ctx.urlFor("/config/channels/abc"), { body: JSON.stringify({ channelNumber: 1 }), headers: { "Content-Type": "application/json" },
      method: "PATCH" });
    const { patch } = await response.json() as { patch?: unknown };

    assert.ok(patch, "precondition: the channel's move answers a patch");

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    ctx.evaluate("window.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    await ctx.flushAsync();

    assert.equal(firstRowId(), "display-row-abc", "the update's display row should lead the channel-number sort");
    assert.equal(ctx.document.getElementById("display-row-abc")?.nextElementSibling.id, "edit-row-abc", "the open form should follow its display row");
    assert.ok(isMarkedForm(ctx), "the open form should be the one the user had open");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "the control focused in the open form should keep the focus");
  });

  test("typing during a refresh's wait keeps the typed form", async () => {

    await using ctx = await setupConfigRuntime();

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

  test("a toggle and a focus move during a refresh's wait carry to the new form", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    clickRowAction(ctx, "edit-row-abc", ACTIONS.toggleAdvancedFields);
    ctx.evaluate("document.getElementById('edit-abc-stationId').focus();");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the new form should be the update's render");
    assert.equal(advancedOpen(ctx, "abc"), true, "the new form's advanced section should be open as the user left it");
    assert.equal(advancedLabel(ctx, "abc"), "Hide Advanced Options", "the new form's toggle should offer to hide the open section");
    assert.equal(isFocused(ctx, "edit-abc-stationId"), true, "the new form's station ID field should hold the focus");
  });

  test("a failed refresh shows the refusal and closes the editor", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    await releaseHeld(ctx, EDIT_FORM_REQUEST, "The edit form could not be built.");

    assert.deepEqual(settled(ctx).toasts, [{ text: "The edit form could not be built.", type: "error" }], "the refusal should show as an error toast");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the form older than its channel should close");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should show again");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row should be the update's render");
  });

  test("a failed refresh after the user typed into the open form shows the refusal and keeps the typed form", async () => {

    await using ctx = await setupConfigRuntime();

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
    assert.equal(getDisplay(ctx, "display-row-abc"), "none", "the display row should stay hidden behind the open form");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the hidden display row should be the update's render");

    clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);

    assert.equal(getDisplay(ctx, "display-row-abc"), "", "Cancel should show the display row");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row Cancel shows should be the update's render");
  });

  test("Cancel during a refresh's wait drops the refresh's answer", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the answer should not reopen the closed editor");
    assert.equal(getDisplay(ctx, "display-row-abc"), "", "the display row should stay on screen");
  });

  test("a save during an untouched form's refresh waits for the refresh, then sends the new render's values once", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(sentPuts(ctx).length, 0, "the save should send nothing while the refresh is on its way");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(sentPuts(ctx).length, 1, "the save should send once the refresh lands");
    assert.equal(sentPuts(ctx)[0]?.["hdhrEnabled"], "false", "the save should send the HDHomeRun exclusion the new render carries");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the save should close the editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the update's exclusion should stand after the save");
  });

  test("Cancel while a save waits on a refresh sends nothing", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();
    clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(sentPuts(ctx).length, 0, "the save should send nothing once Cancel closed its form");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the answer should not reopen the closed editor");
    assert.equal(rowHdhrRendered(ctx, "abc"), false, "the display row should be the update's render");
  });

  /* A new Edit inside the refresh's wait opens the form again under a load of its own, whose form can land before the save's wait ends. The save waits on the
   * load Cancel closed, so it sends nothing whichever held answer lands first, and the form the new Edit opened stays open.
   */
  for(const order of [ "in the order they were asked for", "the new Edit's first" ]) {

    test("Cancel and a new Edit while a save waits on a refresh send nothing, the held answers released " + order, async () => {

      await using ctx = await setupConfigRuntime();

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      holdRequests(ctx, [EDIT_FORM_REQUEST]);
      excludeFromHdhr(ctx, "abc");
      await ctx.flushAsync();
      ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
      await ctx.flushAsync();
      clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);
      clickRowAction(ctx, "display-row-abc", ACTIONS.showEditForm);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "precondition: the refresh and the new Edit should each have asked for a form");

      if(order === "the new Edit's first") {

        ctx.evaluate("window.harnessHeld.pop().release(null);");
        await ctx.flushAsync();
      }

      await releaseHeld(ctx, EDIT_FORM_REQUEST);

      assert.equal(sentPuts(ctx).length, 0, "the save should send nothing once Cancel closed the form it was made from");
      assert.ok(ctx.document.getElementById("edit-row-abc"), "the form the new Edit opened should stay open");
      assert.equal(hdhrBoxChecked(ctx, "abc"), false, "the open form should be the update's render");
    });
  }

  /* A form that held the user's typing when its refresh landed or failed keeps the render from before the update, and the typing undone leaves it matching the
   * values it opened with. A save from it loads the form again and sends the update's render, while a save from a form still holding the typing sends that
   * form at once. Each row records the name the form opened with, so it can undo the typing, and keeps the hold, so the save's own load is held as well.
   */
  for(const refresh of [ "landed", "failed" ]) {

    test("a save from a form whose " + refresh + " refresh missed the update, its typing undone, loads the form again and sends the update's values", async () => {

      await using ctx = await setupConfigRuntime();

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
      ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the save should load the form again");
      assert.equal(sentPuts(ctx).length, 0, "the save should send nothing while the form loads again");

      await releaseHeld(ctx, EDIT_FORM_REQUEST);

      assert.equal(sentPuts(ctx).length, 1, "the save should send once the form lands");
      assert.equal(sentPuts(ctx)[0]?.["hdhrEnabled"], "false", "the save should send the HDHomeRun exclusion the update's render carries");
      assert.ok(!ctx.document.getElementById("edit-row-abc"), "the save should close the editor");
      assert.equal(rowHdhrRendered(ctx, "abc"), false, "the update's exclusion should stand after the save");
    });
  }

  test("a save from a form whose refresh missed the update while it still holds the typing sends the typed form at once", async () => {

    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 1, "the save should not load the form again");
    assert.equal(sentPuts(ctx).length, 1, "the save should send at once");
    assert.equal(sentPuts(ctx)[0]?.["name"], "Typed During Wait", "the save should send the typed form");
  });

  test("a refresh placed after one that missed the update leaves no mark, so a save from the placed form sends at once", async () => {

    // The second update comes from outside the editor as another page's edit does, and finds the form matching the values it opened with again.
    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");

    const opened = valueOf(ctx, "edit-name-abc");

    recordPuts(ctx);
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed During Wait';");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);
    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(opened) + ";");

    const response = await fetch(ctx.urlFor("/config/channels/abc"), { body: JSON.stringify({ channelNumber: 7 }), headers: { "Content-Type": "application/json" },
      method: "PATCH" });
    const { patch } = await response.json() as { patch?: unknown };

    assert.ok(patch, "precondition: the second update answers a patch");

    ctx.evaluate("window.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "precondition: the second update loads the untouched form again");

    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(valueOf(ctx, "edit-abc-channelNumber"), "7", "precondition: the placed form is the second update's render");

    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 2, "the save should not load the placed form again");
    assert.equal(sentPuts(ctx).length, 1, "the save should send at once");
    assert.equal(sentPuts(ctx)[0]?.["hdhrEnabled"], "false", "the save should send the placed form's values");
  });

  test("a save from an untouched form closes its editor before its patch, so it requests no form", async () => {

    // The server's channel moves under the open form, as another page's edit moves it, so a save of the untouched form writes it back and answers a patch.
    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");

    const response = await fetch(ctx.urlFor("/config/channels/abc"), { body: JSON.stringify({ channelNumber: 9 }), headers: { "Content-Type": "application/json" },
      method: "PATCH" });

    assert.equal(response.status, 200, "precondition: the channel moves on the server");

    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the save should close the editor");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 0, "the save's patch should find no editor to load the form for");
  });

  test("a revert closes its editor before its patch, so it requests no form", async () => {

    await using ctx = await setupConfigRuntime();

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("window.confirm = () => true;");
    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    clickRowAction(ctx, "edit-row-abc", ACTIONS.revertChannel);
    await ctx.flushAsync();

    assert.ok(!ctx.document.getElementById("edit-row-abc"), "the revert should close the editor");
    assert.equal(heldRequestCount(ctx, EDIT_FORM_REQUEST), 0, "the revert's patch should find no editor to load the form for");
  });
});

describe("the channel table's look against the base sheet", () => {

  /* The base sheet stripes the even rows of every table, and the channel table opts its rows out, because an edit form placed among them would shift the parity
   * of every row below it. These rows read the computed backgrounds the served sheets give the page's rows. happy-dom keeps an element's computed style once
   * read, so each phone-width row sets its viewport before it reads one.
   */

  test("an even display row computes no stripe, and a user channel's row keeps its tint", async () => {

    await using ctx = await setupConfigRuntime();

    // A user channel added through the page's own create route, whose answered patch carries the server's render of its row.
    const response = await fetch(ctx.urlFor("/config/channels"), { body: JSON.stringify({ channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true",
      key: "look-user", logoUrl: "", name: "Look User", profile: "", stationId: "", tags: "", url: "https://example.test/look-user" }),
    headers: { "Content-Type": "application/json" }, method: "POST" });
    const { patch } = await response.json() as { patch?: unknown };

    assert.ok(patch, "precondition: the create answers a patch");

    ctx.evaluate("window.channelTable.applyPatch(" + JSON.stringify(patch) + ");");

    const evenRow = ctx.evaluate("document.querySelector('.channel-table tbody tr:nth-child(even):not(.user-channel)')?.id") as string | undefined;

    assert.ok(evenRow, "precondition: the table has an even row of a builtin channel");
    assert.equal(ctx.evaluate("getComputedStyle(document.getElementById('" + evenRow + "')).backgroundColor"), "none", "an even display row should carry no stripe");
    assert.equal(ctx.evaluate("getComputedStyle(document.getElementById('display-row-look-user')).backgroundColor"), "rgba(52, 152, 219, 0.06)",
      "a user channel's row should keep its tint");
  });

  test("an even row of a content table and of the custom profiles table keeps its stripe", async () => {

    const { mutateProfiles } = await import("../../../../src/config/userProfiles.ts");
    const { generateCustomProfilesPanel } = await import("../../../../src/routes/config/services.ts");

    await using ctx = await setupConfigRuntime();

    // The seeded user profiles give the profiles table an even row, and the panel is the server's render, placed where the page's applyProfilePanel places it.
    await mutateProfiles((data) => {

      data.profiles["lookFirstProfile"] = { description: "The first profile." };
      data.profiles["lookSecondProfile"] = { description: "The second profile." };
    });
    ctx.evaluate("document.querySelector('#channels-subtab-custom-profiles .section').innerHTML = " + JSON.stringify(generateCustomProfilesPanel()) + ";");

    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('table:not(.channel-table) tr:nth-child(even)')).backgroundColor"), "#fafafa",
      "a content table's even row should keep its stripe");
    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('#channels-subtab-custom-profiles .channel-table tbody tr:nth-child(even)')).backgroundColor"),
      "#fafafa", "the profiles table's even row should keep its stripe");
  });

  test("at phone width a placed edit form's cell shows while the key cell and the key header hide", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.window.happyDOM.setViewport({ height: 800, width: 600 });

    assert.equal(ctx.evaluate("matchMedia('(max-width: 768px)').matches"), true, "precondition: the viewport is phone width");

    await openEditForm(ctx, "abc");

    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('#edit-row-abc td')).display"), "", "the edit form's cell should show");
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

    await using ctx = await setupConfigRuntime();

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

    // A stream popover row as the status script writes it for a stream whose show name passes a phone's width, and the login alert's menu as the server
    // renders it, each placed in its header menu. The page's service-display pass then draws the menu's service name as it does on load, its icon beside the
    // chip text the wrap reaches.
    const popoverRow = "<div class=\"stream-popover-row\"><span class=\"status-dot\" style=\"color: var(--stream-healthy);\">&#9679;</span>" +
      "<span class=\"stream-popover-channel\">Reach Channel</span> <span class=\"stream-popover-show\">A Show Whose Name Runs Past The Width Of A Phone</span>" +
      "<span class=\"stream-popover-duration\">1h 5m</span></div>";

    ctx.evaluate("document.getElementById('stream-popover-menu').innerHTML = " + JSON.stringify(popoverRow) + ";");
    ctx.evaluate("document.getElementById('login-alert-menu').innerHTML = " + JSON.stringify(renderLoginAlert([{ name: "Reach Service", tag: "reach" }]).menu) + ";");
    ctx.evaluate("window.processServiceDisplays();");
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
    const serviceName = "document.querySelector('#login-alert-menu .login-alert-service .provider-chip-text')";

    assert.equal(ctx.evaluate("Boolean(" + byId("paths-chromeDataDir") + ".closest('.advanced-section'))"), true, "precondition: the Advanced row sits in its section");
    assert.equal(ctx.evaluate("Boolean(document.querySelector('#browse-modal .wizard-content > .browse-legend'))"), true,
      "precondition: the legend sits in the Browse window's content box");
    assert.equal(ctx.evaluate("Boolean(document.querySelector('.stream-popover > #stream-popover-menu > .stream-popover-row > .stream-popover-show'))"), true,
      "precondition: the stream popover's row sits in its menu");
    assert.equal(ctx.evaluate("Boolean(document.querySelector('.login-alert > #login-alert-menu > .login-alert-row > .login-alert-service .provider-chip-text'))"),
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
    assert.equal(read(byId("system-status"), "position"), "relative", "the status group should position the login alert's menu and the health panel");
    assert.equal(read(byId("login-alert"), "position"), "static", "the login alert should leave its menu to the status group");
    assert.equal(read(byId("login-alert-menu"), "maxWidth"), "calc(600px - 40px)", "the login alert's menu should be no wider than the body");
    assert.equal(read(byId("login-alert-menu"), "width"), "max-content", "the login alert's menu should be as wide as its content");
    assert.equal(read(byId("login-alert-menu"), "minWidth"), "0", "the login alert's menu should carry no floor");
    assert.equal(read(byId("health-popover-menu") + ".parentElement", "position"), "static", "the health indicator should leave its panel to the status group");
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

describe("config.ts: a row the editor hold releases takes the tag column filter", () => {

  /* A held update applies when its editor closes, and the row it rebuilds takes the tag column filter by its new tags, as every row a patch rebuilds does. The
   * filter is set through the page's own checkbox and its change action. The update reaches the row from outside its editor as an SSE update delivers one: the
   * booted server's patch after an inline edit of the row's tags, applied through channelTable.applyPatch.
   */

  test("an update held for a changed editor, its new tags outside the checked set, is hidden once Cancel releases it", async () => {

    await using ctx = await setupConfigRuntime();

    // News is unchecked through the page's own filter checkbox. abc holds Local, which stays checked, so its rows show while its editor opens and holds a change.
    ctx.evaluate(
      "(() => { const box = document.querySelector('.tag-filter-checkbox[data-tag=\"News\"]'); box.checked = false;" +
      " box.dispatchEvent(new Event('change', { bubbles: true })); })();"
    );

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), false, "abc's Local tag should keep it shown");

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    const response = await fetch(ctx.urlFor("/config/channels/abc"), { body: JSON.stringify({ tags: ["News"] }), headers: { "Content-Type": "application/json" },
      method: "PATCH" });
    const { patch } = await response.json() as { patch?: unknown };

    assert.ok(patch, "the tags edit should answer a patch");

    ctx.evaluate("window.channelTable.applyPatch(" + JSON.stringify(patch) + ");");

    assert.equal(getDisplay(ctx, "edit-row-abc"), "", "the editor holding a change should stay open while the update waits");
    assert.equal(ctx.document.getElementById("edit-row-abc")?.classList.contains("tag-filtered"), false, "the open editor should keep the tags the filter shows");

    clickRowAction(ctx, "edit-row-abc", ACTIONS.hideEditForm);

    assert.equal(ctx.document.getElementById("display-row-abc")?.getAttribute("data-channel-tags"), "News", "Cancel should apply the held update");
    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), true, "the released row should be hidden by its new tags");
    assert.ok(!ctx.document.getElementById("edit-row-abc"), "its edit form should leave with the closed editor");
  });
});

describe("config.ts: window.toggleColumn", () => {

  test("checking the column toggle removes the corresponding hide-<col> class and persists via /config/channels/display-prefs", async () => {

    /* toggleColumn flips the hide-<col> class on .channel-table and POSTs the visibleColumns array. We seed a column-picker menu with one checkbox checked and
     * confirm both endpoints.
     */
    await using ctx = await setupConfigRuntime();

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
    ctx.evaluate("window.toggleColumn(document.getElementById('tc-cb'))");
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
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("for(const menu of document.querySelectorAll('.column-picker-menu')) menu.remove();");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"column-picker-menu\"><input type=\"checkbox\" id=\"tc-cb\" " +
      "data-col-class=\"channelNumber\" data-col-field=\"channelNumber\"></div>');");
    ctx.evaluate("document.getElementById('tc-cb').checked = true;");
    installFetchSpy(ctx);
    ctx.evaluate("window.toggleColumn(document.getElementById('tc-cb'))");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "", "precondition: the save that lands shows the column's Quick Action");

    ctx.evaluate("document.getElementById('tc-cb').checked = false;");
    routeFetch(ctx, { "/config/channels/display-prefs": { body: { error: UNKNOWN_COLUMN_MESSAGE, success: false }, ok: false } });
    ctx.evaluate("window.toggleColumn(document.getElementById('tc-cb'))");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: UNKNOWN_COLUMN_MESSAGE, type: "error" }], "the refusal should show as an error toast");
    assert.equal(ctx.evaluate("document.getElementById('tc-cb').checked"), true, "the checkbox should read shown again");
    assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-channelNumber')"), false, "the column should show again");
    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "", "the column's Quick Action should show again");
  });

  test("a column save whose request fails leaves the column, its checkbox and its Quick Action as clicked", async () => {

    // The served picker hides the channel number column, so the click checks it into a request the routed stub fails.
    await using ctx = await setupConfigRuntime();

    const box = "document.querySelector('.column-picker-menu input[data-col-field=\"channelNumber\"]')";

    assert.equal(ctx.evaluate(box + ".checked"), false, "precondition: the served picker hides the column");
    assert.equal(getDisplay(ctx, "quick-action-autonumber"), "none", "precondition: the served page hides the column's Quick Action");

    routeFetch(ctx, { "/config/channels/display-prefs": { throws: true } });
    ctx.evaluate("(() => { const cb = " + box + "; cb.checked = true; window.toggleColumn(cb); })();");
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

      await using ctx = await setupConfigRuntime();

      const box = "document.querySelector('.column-picker-menu input[data-col-field=\"channelNumber\"]')";
      const refusal = "({ json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_COLUMN_MESSAGE, success: false }) + "), ok: false })";
      const answers = [ { name: "refusal", release: "window.harnessAnswers.shift()(" + refusal + ");" },
        { name: "acceptance", release: "window.harnessAnswers.pop()({ json: () => Promise.resolve({ success: true }), ok: true });" } ];

      assert.equal(ctx.evaluate(box + ".checked"), false, "precondition: the served picker hides the column");

      ctx.evaluate("window.harnessAnswers = []; window.fetch = () => new Promise((resolve) => { window.harnessAnswers.push(resolve); });");
      ctx.evaluate("(() => { const cb = " + box + "; cb.checked = true; window.toggleColumn(cb); cb.checked = false; window.toggleColumn(cb); })();");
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

describe("config.ts: the columns and the service filter a page is served with", () => {

  test("a refused column save and a refused filter save each set their boxes back to the state the page was served with", async () => {

    /* A page served the default configuration shows no optional column and an empty filter, so setting its boxes back to an empty column list and an empty
     * filter reads the same as setting them back to what the page was served with. This row serves a saved configuration instead: the saves write the
     * configuration, which the next page's boot serves, so a second page context stands in for the reload, its picker checking the channel number column and
     * its filter menu one service alone. A column save and then a filter save each check one more box and are refused, and each sets its boxes back to the
     * state the page was served with, the one the server last accepted. The configuration outlives the page context, so the row clears the saved columns and
     * the saved filter at its end. The second boot also leaves the first-run setup marked done, the channels.setupCompleted flag the saved filter implies, which
     * the reset cannot clear because no writer clears it, so it stays set for the rows after this one.
     */
    const save = async (page: DisposableDomTestContext, path: string, body: Record<string, unknown>): Promise<void> => {

      await fetch(page.urlFor(path), { body: JSON.stringify(body), headers: { "Content-Type": "application/json" }, method: "POST" });
    };

    let tag = "";

    {

      await using saving = await setupConfigRuntime();

      tag = saving.evaluate("document.querySelector(" + SERVICE_BOXES + ").getAttribute('data-tag')") as string;
      await save(saving, "/config/channels/display-prefs", { visibleColumns: ["channelNumber"] });
      await save(saving, "/config/service-filter", { enabledServices: [tag] });
    }

    await using ctx = await setupConfigRuntime();

    const checkedColumns = (): string[] => ctx.evaluateJson("Array.from(document.querySelectorAll('.column-picker-menu input[data-col-field]'))" +
      ".filter((box) => box.checked).map((box) => box.getAttribute('data-col-field'))") as string[];
    const checkedServices = (): string[] => ctx.evaluateJson("Array.from(document.querySelectorAll(" + SERVICE_BOXES + "))" +
      ".filter((box) => box.checked).map((box) => box.getAttribute('data-tag'))") as string[];

    try {

      assert.deepEqual(checkedColumns(), ["channelNumber"], "precondition: the served picker checks the saved column alone");
      assert.deepEqual(checkedServices(), [tag], "precondition: the served menu checks the saved service alone");

      routeFetch(ctx, { "/config/channels/display-prefs": { body: { error: UNKNOWN_COLUMN_MESSAGE, success: false }, ok: false },
        "/config/service-filter": { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false } });
      ctx.evaluate("(() => { const cb = document.querySelector('.column-picker-menu input[data-col-field=\"stationId\"]'); cb.checked = true;" +
        " window.toggleColumn(cb); })();");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [{ text: UNKNOWN_COLUMN_MESSAGE, type: "error" }], "the column refusal should show as an error toast");
      assert.deepEqual(checkedColumns(), ["channelNumber"], "the picker should check the served column alone again");
      assert.equal(ctx.evaluate("document.querySelector('.channel-table').classList.contains('hide-col-chnum')"), false, "the served column should still show");

      ctx.evaluate("(() => { const box = Array.from(document.querySelectorAll(" + SERVICE_BOXES + ")).find((b) => !b.checked); box.checked = true;" +
        " window.toggleServiceTag(box); })();");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [ { text: UNKNOWN_COLUMN_MESSAGE, type: "error" }, { text: UNKNOWN_SERVICE_MESSAGE, type: "error" } ],
        "the filter refusal should show as an error toast");
      assert.deepEqual(checkedServices(), [tag], "the menu should check the served service alone again");
    } finally {

      await save(ctx, "/config/channels/display-prefs", { visibleColumns: [] });
      await save(ctx, "/config/service-filter", { enabledServices: [] });
    }
  });
});

describe("config.ts: the outside-click closer decides by containment", () => {

  test("a click inside an open menu leaves it open and a click outside closes it", async () => {

    /* The document-level closer config.ts installs is what keeps an open menu open while the operator works inside it, and the only thing that closes it on a
     * click elsewhere. It tests both .dropdown and .dropdown-menu because toggleDropdown portals an opened menu onto body, away from its .dropdown container -
     * so the seeded markup below puts the open menu directly under body beside its container, the state every opened menu is actually in. Seeded back inside
     * its container the row would pass on the .dropdown check alone and never exercise the .dropdown-menu one.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"dropdown\"><button id=\"oc-btn\"></button></div>' +" +
      "'<div class=\"dropdown-menu show\" id=\"oc-menu\"><label id=\"oc-label\"><input type=\"checkbox\"></label></div>' +" +
      "'<div id=\"oc-outside\"></div>');"
    );

    ctx.evaluate("document.getElementById('oc-label').click();");

    assert.equal(ctx.document.getElementById("oc-menu")?.classList.contains("show"), true,
      "a click on a control inside an open menu must leave the menu open");

    ctx.evaluate("document.getElementById('oc-outside').click();");

    assert.equal(ctx.document.getElementById("oc-menu")?.classList.contains("show"), false,
      "a click outside every dropdown and menu must close the open menu");
  });
});
