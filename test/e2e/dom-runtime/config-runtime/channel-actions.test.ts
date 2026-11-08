/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-actions.test.ts: DOM-runtime coverage for the channel actions of the configuration-tab client-side script (src/routes/root/scripts/config.ts): the
 * channel and M3U imports, the channel form, the delete, the predefined channel toggles, the bulk HDHomeRun and tag toggles, and the auto-numbering. The
 * harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */
import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { getDisplay, installFetchSpy, isFocused, openEditForm, setupConfigRuntime, valueOf } = await import("./config-runtime.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.ts");
const { UNSAVED_CHANGE_WARNING } = await import("../../../../src/routes/config/http/envelope.ts");

describe("config.ts: window.importChannels and importM3U", () => {

  test("importChannels POSTs /config/channels/import and applies the returned patch on success", async () => {

    /* importChannels parses JSON, confirms, POSTs, then on success calls channelTable.applyPatch. The patch lands in the rendered counts; we observe via the
     * #total-count and #enabled-count cells.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: opts.method, body: opts.body, contentType: opts.headers['Content-Type'] });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "    success: true, message: 'Done.'," +
      "    patch: { counts: { disabled: 0, enabled: 42, predefined: 30, total: 42, user: 12 }, rows: [], scopeCounts: {} }" +
      "  }) });" +
      "};"
    );
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate(
      "const input = { files: [ new File(['{\\\"channels\\\":[]}'], 'c.json', { type: 'application/json' }) ], value: 'unset' };" +
      "window.importChannels(input);"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels/import");
    assert.equal(calls[0]!.method, "POST");

    /* applyPatch lands counts into the rendered count elements - the page's #total-count / #enabled-count are part of the channel-table summary.
     */
    assert.equal(ctx.document.getElementById("total-count")?.textContent, "42", "patch.counts.total must land in #total-count");
  });

  test("importM3U sends conflictMode='replace' when the m3u-replace-duplicates checkbox is checked", async () => {

    /* The conflictMode is read from the #m3u-replace-duplicates checkbox: checked -> 'replace', unchecked -> 'skip'. We toggle the checkbox and assert the body.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "const cb = document.getElementById('m3u-replace-duplicates');" +
      "if(cb) cb.checked = true;"
    );

    installFetchSpy(ctx, { errors: [], imported: 1, replaced: 0, skipped: 0, success: true });
    ctx.evaluate(
      "const input = { files: [ new File(['#EXTM3U'], 'p.m3u', { type: 'text/plain' }) ], value: 'unset' };" +
      "window.importM3U(input);"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels/import-m3u");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { conflictMode: string; content: string };

    assert.equal(body.conflictMode, "replace", "checked replace-duplicates must yield conflictMode='replace'");
    assert.equal(body.content, "#EXTM3U", "file content must round-trip into the request body");
  });

  test("importM3U sends conflictMode='skip' when the checkbox is absent or unchecked (default)", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("const cb = document.getElementById('m3u-replace-duplicates'); if(cb) cb.checked = false;");
    installFetchSpy(ctx, { errors: [], imported: 1, replaced: 0, skipped: 0, success: true });
    ctx.evaluate(
      "const input = { files: [ new File(['#EXTM3U'], 'p.m3u', { type: 'text/plain' }) ], value: 'unset' };" +
      "window.importM3U(input);"
    );
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { conflictMode: string };

    assert.equal(body.conflictMode, "skip", "unchecked replace-duplicates must yield conflictMode='skip'");
  });
});

describe("config.ts: window.submitChannelForm", () => {

  test("action='add' POSTs /config/channels with the form data as the body", async () => {

    /* The split: add -> POST /config/channels; edit -> PUT /config/channels/:key. We synthesize a form with name+key, dispatch a submit-like call, and assert.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<form id=\"harness-add-form\">' + " +
      "'<input name=\"name\" value=\"NewChan\">' + " +
      "'<input name=\"channelSelector\" value=\"NEW\">' + " +
      "'</form>');"
    );

    installFetchSpy(ctx, { message: "Added.", success: true });
    ctx.evaluate(
      "const f = document.getElementById('harness-add-form');" +
      "window.submitChannelForm({ preventDefault: () => {}, target: f }, 'add');"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels");
    assert.equal(calls[0]!.method, "POST");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { channelSelector: string; name: string };

    assert.equal(body.name, "NewChan");
    assert.equal(body.channelSelector, "NEW");
  });

  test("action='edit' PUTs /config/channels/:key with the URL-encoded key from the form's hidden 'key' input", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<form id=\"harness-edit-form\">' + " +
      "'<input name=\"key\" value=\"my/chan\">' + " +
      "'<input name=\"name\" value=\"Edited\">' + " +
      "'</form>');"
    );

    installFetchSpy(ctx, { message: "Updated.", success: true });
    ctx.evaluate(
      "const f = document.getElementById('harness-edit-form');" +
      "window.submitChannelForm({ preventDefault: () => {}, target: f }, 'edit');"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/my%2Fchan", "key must be URL-encoded so route matching is deterministic");
    assert.equal(calls[0]!.method, "PUT");
  });

  test("a save the server refuses toasts the refusal as one sentence naming its field once", async () => {

    /* The save goes to the booted server, which refuses the over-long name in its field-errors map, so the toast is the channel validator's own sentence as
     * extractErrorMessage reads it. The toast's first text node is its message, ahead of its close button.
     */
    await using ctx = await setupConfigRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'N'.repeat(101);");
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast.error').firstChild.nodeValue"), "Channel name must be 100 characters or less.",
      "the toast should read the refusal alone");
  });

  test("Escape in the add form closes it as its Cancel does, keeping what it holds", async () => {

    // The form opens through the page's own Add Channel control, and the Escape bubbles from the field it was pressed in to the page's delegated dispatcher.
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]').click();");

    assert.equal(getDisplay(ctx, "add-channel-form"), "block", "precondition: the add form is open");

    ctx.evaluate("(() => { const name = document.getElementById('add-name'); name.value = 'Typed Name';" +
      " name.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' })); })();");

    assert.equal(getDisplay(ctx, "add-channel-form"), "none", "Escape should close the add form");
    assert.equal(valueOf(ctx, "add-name"), "Typed Name", "the add form should keep what it holds, as its Cancel does");
  });

  /* Each way the add form closes gives the focus the form held to the Manage Channels button, whose menu opened the form. A save answers the success the spy
   * gives, so it closes the form as a save that adds its channel does.
   */
  const cancel = "document.querySelector('#add-channel-form [data-click-action=\"" + ACTIONS.hideAddChannelForm + "\"]').click();";

  for(const { close, name } of [
    { close: "document.getElementById('add-name').dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));",
      name: "Escape in the add form" },
    { close: cancel, name: "the add form's Cancel" },
    { close: "window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('add-channel-form-el') }, 'add');",
      name: "a save that adds the add form's channel" }
  ]) {

    test(name + " gives the focus to the Manage Channels button", async () => {

      await using ctx = await setupConfigRuntime();

      ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]').click();");
      ctx.evaluate("document.getElementById('add-name').focus();");
      installFetchSpy(ctx, { message: "Added.", success: true });
      ctx.evaluate(close);
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, "add-channel-form"), "none", "precondition: the add form closed");
      assert.equal(isFocused(ctx, "manage-channels-btn"), true, "the Manage Channels button should hold the focus");
    });
  }

  test("an add form close while the focus sits outside the form leaves the focus where it is", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]').click();");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    ctx.evaluate(cancel);

    assert.equal(getDisplay(ctx, "add-channel-form"), "none", "precondition: Cancel closed the add form");
    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control focused outside the form should keep the focus");
  });
});

describe("config.ts: the add form's hint for a URL on a predefined channel's site", () => {

  test("it names each channel with its count of sources and offers Browse, one channel and several in their own words, and hides on a site with none", async () => {

    await using ctx = await setupConfigRuntime();

    const typeUrl = (url: string): void => {

      ctx.evaluate("(() => { const input = document.getElementById('add-url'); input.value = '" + url + "'; " +
        "input.dispatchEvent(new Event('input', { bubbles: true })); })();");
    };
    const hint = (): string => ctx.document.getElementById("add-predefined-hint")?.textContent ?? "";

    ctx.evaluate("window.predefinedByDomain = { 'example.test': [{ name: 'Planted', serviceCount: 3 }], 'several.test': [ { name: 'One', serviceCount: 1 }, " +
      "{ name: 'Two', serviceCount: 2 } ] };");

    typeUrl("https://www.example.test/live");
    assert.equal(hint(), "Planted (3 sources) available as a predefined channel. Browse predefined channels");
    assert.equal(ctx.evaluate("document.querySelector('#add-predefined-hint a').dataset.clickAction"), ACTIONS.openBrowseModal);

    typeUrl("https://several.test/live");
    assert.equal(hint(), "One (1 source), Two (2 sources) available as predefined channels. Browse predefined channels");

    typeUrl("https://elsewhere.test/live");
    assert.equal(getDisplay(ctx, "add-predefined-hint"), "none");
  });
});

describe("config.ts: window.deleteChannel", () => {

  test("aborts the request when confirm() returns false", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.deleteChannel('abc')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0);
  });

  test("DELETEs /config/channels/<encoded-key> when confirmed", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { message: "Deleted.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.deleteChannel('my/key')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels/my%2Fkey");
    assert.equal(calls[0]!.method, "DELETE");
  });
});

describe("config.ts: window.togglePredefinedChannel and bulkTogglePredefined", () => {

  test("togglePredefinedChannel POSTs /config/channels/toggle-predefined with { key, enabled }", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { message: "Done.", success: true });
    ctx.evaluate("window.togglePredefinedChannel('nbc', true)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/toggle-predefined");
    assert.equal(calls[0]!.method, "POST");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { enabled: boolean; key: string };

    assert.deepEqual(body, { enabled: true, key: "nbc" });
  });

  test("bulkTogglePredefined POSTs /config/channels/bulk-toggle-predefined with { enabled, scope }", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { message: "Done.", success: true });
    ctx.evaluate("window.bulkTogglePredefined(true, 'pacific')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/bulk-toggle-predefined");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { enabled: boolean; scope: string };

    assert.deepEqual(body, { enabled: true, scope: "pacific" });
  });

  test("togglePredefinedChannel shows the unsaved-change warning a success carries as a warning toast after its success toast", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { persistenceWarning: UNSAVED_CHANGE_WARNING, success: true });
    ctx.evaluate("window.togglePredefinedChannel('nbc', true)");
    await ctx.flushAsync();

    // The type is read as a class token, because a toast whose auto-dismiss fires during a slow run also carries the exit class.
    const toasts = ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast')).map((toast) => ({ text: toast.firstChild.textContent, " +
      "type: [ 'success', 'warning' ].find((type) => toast.classList.contains(type)) }))") as { text: string; type: string }[];

    assert.deepEqual(toasts.map((toast) => toast.type), [ "success", "warning" ], "the warning follows the success toast");
    assert.equal(toasts[1]?.text, UNSAVED_CHANGE_WARNING, "the warning toast carries the sentence the server sent");
  });
});

describe("config.ts: window.bulkToggleHdhr", () => {

  test("aborts when confirm() returns false", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.bulkToggleHdhr()");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0);
  });

  test("POSTs /config/channels/hdhr-bulk with enable inverted from the toggle's checked state", async () => {

    /* The toggle's checked state represents the current bulk state. Clicking inverts it: from checked (all enabled) -> enable=false (disable all). We set the
     * toggle to checked and confirm enable=false in the body.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("const t = document.getElementById('hdhr-bulk-toggle'); if(t) t.checked = true;");

    installFetchSpy(ctx, { message: "Updated.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.bulkToggleHdhr()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/hdhr-bulk");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { enable: boolean };

    assert.equal(body.enable, false, "from checked=true, the bulk toggle must request enable=false");
  });
});

describe("config.ts: window.bulkToggleTag", () => {

  test("POSTs /config/channels/bulk-tags with { action: 'add', tag } when add=true", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("window.bulkToggleTag('news', true)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/bulk-tags");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { action: string; tag: string };

    assert.deepEqual(body, { action: "add", tag: "news" });
  });

  test("POSTs action='remove' when add=false", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("window.bulkToggleTag('sports', false)");
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { action: string };

    assert.equal(body.action, "remove");
  });
});

describe("config.ts: window.autoNumberChannels", () => {

  test("aborts on cancelled confirm", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.autoNumberChannels()");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0);
  });

  test("POSTs /config/channels/auto-number with start=parseInt(input.value) and the table's sort attributes", async () => {

    /* The handler reads the start value from #auto-number-start, parses to int (clamped to 1 minimum), and reads sort field/direction from .channel-table data
     * attributes. The page already renders #auto-number-start with value='1'; we mutate the existing input rather than inserting a duplicate id.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "const inp = document.getElementById('auto-number-start');" +
      "if(inp) inp.value = '50';"
    );
    ctx.evaluate(
      "const t = document.querySelector('.channel-table');" +
      "if(t) { t.setAttribute('data-sort-field', 'channelNumber'); t.setAttribute('data-sort-dir', 'desc'); }"
    );

    installFetchSpy(ctx, { message: "Numbered.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.autoNumberChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/auto-number");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { sortDirection: string; sortField: string; start: number };

    assert.equal(body.start, 50);
    assert.equal(body.sortField, "channelNumber");
    assert.equal(body.sortDirection, "desc");
  });

  test("an empty start input clears channel numbers (start=0, with the 'clear' confirm message)", async () => {

    /* Empty input -> clear path -> start=0. We blank the production-rendered input rather than adding a duplicate id.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "const inp = document.getElementById('auto-number-start');" +
      "if(inp) inp.value = '';"
    );

    installFetchSpy(ctx, { message: "Cleared.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.autoNumberChannels()");
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { start: number };

    assert.equal(body.start, 0, "empty input must produce start=0 (the clear-numbers signal)");
  });
});
