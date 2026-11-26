/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-actions.test.ts: DOM-runtime coverage for the channel actions of the page's channel and settings modules (src/webui/channels/, src/webui/settings/):
 * the channel and M3U imports, the channel form, the delete, the predefined channel toggles, the bulk HDHomeRun and tag toggles, the Quick Actions toggles as a
 * press, its settle and the page's load reach them, and the auto-numbering. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */
import type { CapturedFetchCall, HeldRequest } from "./config-runtime.helpers.ts";
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { clickRowAction, createUserChannel, dialogOpen, editSelectorData, failHeld, getDisplay, holdRequests, installFetchSpy, isFocused, openEditForm, releaseHeld,
  routeFetch, showChannelsTab, valueOf } = await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.shared.ts");
const { UNSAVED_CHANGE_WARNING } = await import("../../../../src/routes/config/http/envelope.ts");
const { enablePredefinedChannels, mutateChannels } = await import("../../../../src/config/userChannels.ts");
const { buildChannelTablePatch } = await import("../../../../src/routes/config/channels/table.ts");

describe("settings/backup: importChannels and importM3U", () => {

  test("importChannels POSTs /config/channels/import and applies the returned patch on success", async () => {

    /* importChannels parses JSON, confirms, POSTs, then on success calls channelTable.applyPatch. The patch lands in the rendered counts; we observe via the
     * #total-count and #enabled-count cells.
     */
    await using ctx = await openLandingPage();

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
      "window.harnessExports.importChannels(input);"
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
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "const cb = document.getElementById('m3u-replace-duplicates');" +
      "if(cb) cb.checked = true;"
    );

    installFetchSpy(ctx, { errors: [], imported: 1, replaced: 0, skipped: 0, success: true });
    ctx.evaluate(
      "const input = { files: [ new File(['#EXTM3U'], 'p.m3u', { type: 'text/plain' }) ], value: 'unset' };" +
      "window.harnessExports.importM3U(input);"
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

    await using ctx = await openLandingPage();

    ctx.evaluate("const cb = document.getElementById('m3u-replace-duplicates'); if(cb) cb.checked = false;");
    installFetchSpy(ctx, { errors: [], imported: 1, replaced: 0, skipped: 0, success: true });
    ctx.evaluate(
      "const input = { files: [ new File(['#EXTM3U'], 'p.m3u', { type: 'text/plain' }) ], value: 'unset' };" +
      "window.harnessExports.importM3U(input);"
    );
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { conflictMode: string };

    assert.equal(body.conflictMode, "skip", "unchecked replace-duplicates must yield conflictMode='skip'");
  });
});

describe("channels/editor: submitChannelForm", () => {

  test("action='add' POSTs /config/channels with the form data as the body", async () => {

    /* The split: add -> POST /config/channels; edit -> PUT /config/channels/:key. We synthesize a form with name+key, dispatch a submit-like call, and assert.
     */
    await using ctx = await openLandingPage();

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
      "window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: f }, 'add');"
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

    await using ctx = await openLandingPage();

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
      "window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: f }, 'edit');"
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
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'N'.repeat(101);");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast.error').firstChild.nodeValue"), "Channel name must be 100 characters or less.",
      "the toast should read the refusal alone");
  });

  test("Escape in the add form closes it as its Cancel does, keeping what it holds", async () => {

    // The form opens through the page's own Add Channel control, and the Escape bubbles from the field it was pressed in to the page's delegated dispatcher.
    await using ctx = await openLandingPage();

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
    { close: "window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('add-channel-form-el') }, 'add');",
      name: "a save that adds the add form's channel" }
  ]) {

    test(name + " gives the focus to the Manage Channels button", async () => {

      await using ctx = await openLandingPage();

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

    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]').click();");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    ctx.evaluate(cancel);

    assert.equal(getDisplay(ctx, "add-channel-form"), "none", "precondition: Cancel closed the add form");
    assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the control focused outside the form should keep the focus");
  });

  /* Manage Channels opens by a key's press, the focus on its button and the click a browser makes of the key, whose detail reads 0, so the menu opens onto Add
   * Channel once it shows, a task later. Every focus call from there on is recorded with the preventScroll it asked for.
   */
  const openManageByKey = "(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; HTMLElement.prototype.focus = function(options) { " +
    "window.harnessFocusCalls.push({ pill: this.classList.contains('provider-pill'), preventScroll: options?.preventScroll ?? null }); " +
    "return focus.call(this, options); }; const manage = document.getElementById('manage-channels-btn'); manage.focus(); manage.click(); })();";

  test("Add Channel chosen by a key shows the add form with the focus on its first service, scrolled into view", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(openManageByKey);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement.getAttribute('data-click-action')"), ACTIONS.showAddChannelForm,
      "precondition: the menu opened onto Add Channel");

    ctx.evaluate("document.activeElement.click();");

    assert.equal(getDisplay(ctx, "add-channel-form"), "block", "the add form opens");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#add-channel-form .provider-pill')"), true, "its first service takes the focus");
    assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls.at(-1)"), { pill: true, preventScroll: false }, "and the page scrolls the form into view");
  });

  test("Add Channel chosen by a mouse shows the add form and leaves the focus where the menu's close put it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(openManageByKey);
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]')" +
      ".dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, detail: 1 }));");

    assert.equal(getDisplay(ctx, "add-channel-form"), "block", "the add form opens");
    assert.equal(isFocused(ctx, "manage-channels-btn"), true, "the menu's close leaves the focus on Manage Channels");
  });
});

describe("channels/suggestions: the add form's hint for a URL on a predefined channel's site", () => {

  test("it names each channel with its count of sources and offers Browse, one channel and several in their own words, and hides on a site with none", async () => {

    await using ctx = await openLandingPage();

    const typeUrl = (url: string): void => {

      ctx.evaluate("(() => { const input = document.getElementById('add-url'); input.value = '" + url + "'; " +
        "input.dispatchEvent(new Event('input', { bubbles: true })); })();");
    };
    const hint = (): string => ctx.document.getElementById("add-predefined-hint")?.textContent ?? "";

    editSelectorData(ctx, "data.predefinedByDomain = { 'example.test': [{ name: 'Planted', serviceCount: 3 }], 'several.test': [ { name: 'One', serviceCount: 1 }, " +
      "{ name: 'Two', serviceCount: 2 } ] };");

    typeUrl("https://www.example.test/live");
    assert.equal(hint(), "Planted (3 sources) available as a predefined channel. Browse predefined channels");
    assert.equal(ctx.evaluate("document.querySelector('#add-predefined-hint a').dataset.clickAction"), ACTIONS.openBrowseModal);

    typeUrl("https://several.test/live");
    assert.equal(hint(), "One (1 source), Two (2 sources) available as predefined channels. Browse predefined channels");

    typeUrl("https://elsewhere.test/live");
    assert.equal(getDisplay(ctx, "add-predefined-hint"), "none");
  });

  test("its Browse link carries the dispatcher's prevent-default, so a click opens Browse and leaves the address as it was", async () => {

    // Browse's start-up registers the Browse action, so the row watches the Browse window open from the press.
    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    editSelectorData(ctx, "data.predefinedByDomain = { 'example.test': [{ name: 'Planted', serviceCount: 3 }] };");
    ctx.evaluate("(() => { const input = document.getElementById('add-url'); input.value = 'https://www.example.test/live'; " +
      "input.dispatchEvent(new Event('input', { bubbles: true })); })();");

    const link = "document.querySelector('#add-predefined-hint a')";

    assert.equal(dialogOpen(ctx, "browse-modal"), false, "precondition: the Browse window is closed");
    assert.equal(ctx.evaluate(link + ".hasAttribute('data-click-prevent-default')"), true, "the link carries the attribute");
    assert.equal(ctx.evaluate("(() => { const event = new MouseEvent('click', { bubbles: true, cancelable: true }); " + link + ".dispatchEvent(event); " +
      "return event.defaultPrevented; })()"), true, "a click on it is prevented");
    assert.equal(dialogOpen(ctx, "browse-modal"), true, "and opens Browse");
  });
});

describe("channels/actions: deleteChannel", () => {

  test("aborts the request when confirm() returns false", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.harnessExports.deleteChannel('abc')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0);
  });

  test("DELETEs /config/channels/<encoded-key> when confirmed", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { message: "Deleted.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.harnessExports.deleteChannel('my/key')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels/my%2Fkey");
    assert.equal(calls[0]!.method, "DELETE");
  });

  test("a press on a user channel's Delete, confirmed, sends one DELETE of that channel through the action the page registers", async () => {

    // The page-test catalog serves no user channel, and Delete is served on a user channel's row alone, so the row first lands one through the create route's
    // answered patch.
    await using ctx = await openLandingPage();

    const patch = await createUserChannel(ctx, { key: "press-delete", name: "Press Delete" });

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    installFetchSpy(ctx, { message: "Deleted.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    clickRowAction(ctx, "display-row-press-delete", ACTIONS.deleteChannel);
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ method, url }) => ({ method, url })), [{ method: "DELETE", url: "/config/channels/press-delete" }], "one DELETE of the channel");
  });
});

describe("channels/actions: togglePredefinedChannel and bulkTogglePredefined", () => {

  test("togglePredefinedChannel POSTs /config/channels/toggle-predefined with { key, enabled }", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { message: "Done.", success: true });
    ctx.evaluate("window.harnessExports.togglePredefinedChannel('nbc', true)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/toggle-predefined");
    assert.equal(calls[0]!.method, "POST");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { enabled: boolean; key: string };

    assert.deepEqual(body, { enabled: true, key: "nbc" });
  });

  test("bulkTogglePredefined POSTs /config/channels/bulk-toggle-predefined with { enabled, scope }", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { message: "Done.", success: true });
    ctx.evaluate("window.harnessExports.bulkTogglePredefined(true, 'pacific')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/bulk-toggle-predefined");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { enabled: boolean; scope: string };

    assert.deepEqual(body, { enabled: true, scope: "pacific" });
  });

  test("togglePredefinedChannel shows the unsaved-change warning a success carries as a warning toast after its success toast", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { persistenceWarning: UNSAVED_CHANGE_WARNING, success: true });
    ctx.evaluate("window.harnessExports.togglePredefinedChannel('nbc', true)");
    await ctx.flushAsync();

    // The type is read as a class token, because a toast whose auto-dismiss fires during a slow run also carries the exit class.
    const toasts = ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast')).map((toast) => ({ text: toast.firstChild.textContent, " +
      "type: [ 'success', 'warning' ].find((type) => toast.classList.contains(type)) }))") as { text: string; type: string }[];

    assert.deepEqual(toasts.map((toast) => toast.type), [ "success", "warning" ], "the warning follows the success toast");
    assert.equal(toasts[1]?.text, UNSAVED_CHANGE_WARNING, "the warning toast carries the sentence the server sent");
  });

  /* The page serves the ae, abc, cnn and nbc rows in that order, each a predefined channel holding its toggle, under Show disabled's hiding. A press is the click a
   * browser makes of Enter or Space on the focused toggle, through the page's dispatcher, and the booted server answers it. Every focus call from the press on
   * is recorded with whether it lands on a toggle and the preventScroll it asked for. The channel store outlives a row's page, so each row that disables a
   * channel enables it again as it ends.
   */
  const toggleOf = (key: string): string => "document.querySelector('#display-row-" + key + " [data-click-action=\"" + ACTIONS.togglePredefinedChannel + "\"]')";
  const pressToggle = (key: string): string => "(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; " +
    "HTMLElement.prototype.focus = function(options) { window.harnessFocusCalls.push({ preventScroll: options?.preventScroll ?? null, " +
    "toggle: this.matches('[data-click-action=\"" + ACTIONS.togglePredefinedChannel + "\"]') }); return focus.call(this, options); }; " +
    "const toggle = " + toggleOf(key) + "; toggle.focus(); toggle.click(); })();";

  test("with disabled channels shown, a focused Disable lands on the Enable its rebuilt row holds, its focus asking no scroll of its own", async () => {

    await using ctx = await openLandingPage();

    try {

      ctx.evaluate("document.querySelector('.channel-table').classList.remove('hide-disabled');");
      ctx.evaluate(pressToggle("abc"));
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(toggleOf("abc") + ".getAttribute('data-enabled')"), "true", "precondition: the row is rebuilt with its Enable");
      assert.equal(ctx.evaluate("document.activeElement === " + toggleOf("abc")), true, "the Enable holds the focus");
      assert.deepEqual((ctx.evaluateJson("window.harnessFocusCalls") as unknown[]).at(-1), { preventScroll: true, toggle: true },
        "with a focus that asks no scroll of its own");
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });

  test("with disabled channels hidden, a focused Disable lands on the toggle of the next shown row, and on the last row on the previous row's", async () => {

    await using ctx = await openLandingPage();

    try {

      ctx.evaluate(pressToggle("abc"));
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.getComputedStyle(document.getElementById('display-row-abc')).display"), "none", "precondition: the disabled row hides");
      assert.equal(ctx.evaluate("document.activeElement === " + toggleOf("cnn")), true, "the next shown row's toggle holds the focus");

      ctx.evaluate(pressToggle("nbc"));
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("document.activeElement === " + toggleOf("cnn")), true, "with no shown row after it, the previous shown row's toggle holds the focus");
    } finally {

      await enablePredefinedChannels([ "abc", "nbc" ]);
    }
  });

  test("with disabled channels hidden, a focused Disable passes over the user channel's row after it, which holds no toggle, to the next shown row's", async () => {

    // The row writes a user channel of its own, named to sort between abc and cnn, brings its display row onto the page through the builder's patch, and takes
    // the channel away as it ends.
    await using ctx = await openLandingPage();

    const userChannel = "bay";
    const userRow = "document.getElementById('display-row-" + userChannel + "')";

    await mutateChannels((data) => {

      data.channels[userChannel] = { name: "Bay News", url: "https://bay.example.test/live" };
    });

    try {

      ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch([userChannel])) + ");");

      assert.equal(ctx.evaluate("document.getElementById('display-row-abc').nextElementSibling === " + userRow), true,
        "precondition: the user channel's row follows abc's");
      assert.notEqual(ctx.evaluate("window.getComputedStyle(" + userRow + ").display"), "none", "precondition: and shows");

      ctx.evaluate(pressToggle("abc"));
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.getComputedStyle(document.getElementById('display-row-abc')).display"), "none", "precondition: the disabled row hides");
      assert.equal(ctx.evaluate("document.activeElement === " + toggleOf("cnn")), true, "the toggle of the shown row after the user channel's holds the focus");
    } finally {

      await mutateChannels((data) => {

        Reflect.deleteProperty(data.channels, userChannel);
      });
      await enablePredefinedChannels(["abc"]);
    }
  });

  test("a toggle pressed with the focus elsewhere leaves the focus there", async () => {

    await using ctx = await openLandingPage();

    try {

      ctx.evaluate(pressToggle("abc") + "document.getElementById('show-disabled-toggle').focus(); window.harnessFocusCalls = [];");
      await ctx.flushAsync();

      assert.equal(isFocused(ctx, "show-disabled-toggle"), true, "the focus stays where the user moved it");
      assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls"), [], "and nothing is focused");
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });

  test("a toggle the server refuses makes no focus call", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { error: "The channel could not be toggled.", success: false });
    ctx.evaluate(pressToggle("abc") + "window.harnessFocusCalls = [];");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls"), [], "nothing is focused");
    assert.equal(ctx.evaluate("document.activeElement === " + toggleOf("abc")), true, "and the toggle keeps the focus");
  });
});

describe("channels/actions: bulkToggleHdhr", () => {

  test("aborts when confirm() returns false", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.harnessExports.bulkToggleHdhr(true)");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0);
  });

  for(const enable of [ true, false ]) {

    test("POSTs /config/channels/hdhr-bulk with enable=" + String(enable) + " when given enable=" + String(enable), async () => {

      await using ctx = await openLandingPage();

      installFetchSpy(ctx, { message: "Updated.", success: true });
      ctx.evaluate("window.confirm = () => true;");
      ctx.evaluate("window.harnessExports.bulkToggleHdhr(" + String(enable) + ")");
      await ctx.flushAsync();

      const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

      assert.equal(calls[0]!.url, "/config/channels/hdhr-bulk");

      const body = JSON.parse(calls[0]!.body ?? "{}") as { enable: boolean };

      assert.equal(body.enable, enable, "the request carries the direction it was given");
    });
  }
});

describe("channels/actions: bulkToggleTag", () => {

  test("POSTs /config/channels/bulk-tags with { action: 'add', tag } when add=true", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("window.harnessExports.bulkToggleTag('news', true)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/bulk-tags");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { action: string; tag: string };

    assert.deepEqual(body, { action: "add", tag: "news" });
  });

  test("POSTs action='remove' when add=false", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("window.harnessExports.bulkToggleTag('sports', false)");
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { action: string };

    assert.equal(body.action, "remove");
  });
});

describe("channels/actions: the Quick Actions toggles", () => {

  /* Each toggle is named by its box on the served page, with the request a press sends, the body each direction carries and the patch that plants its count. A
   * row plants the count, out of a total of TOTAL, through the page's own patch, which writes the count and draws the box from it as a status event's counts do.
   * A press is a click on the box or on its row's label, which the synthetic DOM, as a browser does, turns into the box's flip and then its change. Space on a
   * focused box gives a browser the same click, and the synthetic DOM makes no press of a key, so the click stands for it. The HDHomeRun toggle asks first, and
   * its rows agree unless they decline.
   */
  const TOTAL = 4;
  const TOGGLES = [
    { body: (on: boolean): unknown => ({ enabled: on, scope: "all" }), box: "document.querySelector('.scope-toggle[data-scope=\"all\"]')",
      counts: (enabled: number): unknown => ({ scopeCounts: { all: { enabled, total: TOTAL } } }), name: "the All Predefined toggle",
      url: "/config/channels/bulk-toggle-predefined" },
    { body: (on: boolean): unknown => ({ enable: on }), box: "document.getElementById('hdhr-bulk-toggle')",
      counts: (enabled: number): unknown => ({ hdhrCounts: { enabled, total: TOTAL } }), name: "the HDHomeRun toggle", url: "/config/channels/hdhr-bulk" },
    { body: (on: boolean): unknown => ({ action: on ? "add" : "remove", tag: "News" }), box: "document.querySelector('.tag-bulk-toggle[data-tag=\"News\"]')",
      counts: (count: number): unknown => ({ tagCounts: { News: { count, total: TOTAL } } }), name: "the News tag toggle", url: "/config/channels/bulk-tags" }
  ];
  const HDHR_TOGGLE = TOGGLES[1]!;

  // Each state a toggle starts from, as its count and the box drawn from it, with the direction a press sends from it: all on from unchecked or partial, and all
  // off from checked.
  const STATES = [
    { counted: 0, drawn: { checked: false, indeterminate: false }, name: "unchecked", on: true },
    { counted: TOTAL, drawn: { checked: true, indeterminate: false }, name: "checked", on: false },
    { counted: 2, drawn: { checked: false, indeterminate: true }, name: "partial", on: true }
  ];

  const PRESSES = [ { name: "its box", press: (box: string): string => box + ".click();" },
    { name: "its label", press: (box: string): string => box + ".closest('label').click();" } ];

  /**
   * Plants a toggle's count through the page's own patch.
   * @param ctx - The DOM test context.
   * @param toggle - The toggle.
   * @param counted - How many of the total the count counts.
   */
  const plant = (ctx: DisposableDomTestContext, toggle: (typeof TOGGLES)[number], counted: number): void => {

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(toggle.counts(counted)) + ");");
  };

  /**
   * Reads a toggle's box as it is drawn.
   * @param ctx - The DOM test context.
   * @param toggle - The toggle.
   * @returns Whether the box is checked and whether it is partial.
   */
  const boxOf = (ctx: DisposableDomTestContext, toggle: (typeof TOGGLES)[number]): unknown => ctx.evaluateJson("(() => { const box = " + toggle.box + "; " +
    "return { checked: box.checked, indeterminate: box.indeterminate }; })()");

  for(const toggle of TOGGLES) {

    for(const state of STATES) {

      for(const { name, press } of PRESSES) {

        test("a press on " + name + " sends " + toggle.name + " toward all " + (state.on ? "on" : "off") + " from " + state.name, async () => {

          await using ctx = await openLandingPage();

          plant(ctx, toggle, state.counted);

          assert.deepEqual(boxOf(ctx, toggle), state.drawn, "precondition: the box is drawn " + state.name);

          installFetchSpy(ctx);
          ctx.evaluate("window.confirm = () => true;");
          ctx.evaluate(press(toggle.box));
          await ctx.flushAsync();

          const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

          assert.deepEqual(calls.map(({ url }) => url), [toggle.url], "the press sends one request");
          assert.deepEqual(JSON.parse(calls[0]?.body ?? "{}"), toggle.body(state.on), "toward all " + (state.on ? "on" : "off"));
        });
      }
    }
  }

  // A refusal and a request that fails each leave the count where it stood, so the box the press flipped is drawn from it again, partial included.
  const FAILURES = [
    { answer: (ctx: DisposableDomTestContext): void => {

      installFetchSpy(ctx, { error: "The toggle was refused.", success: false });
    }, name: "an error answer" },
    { answer: (ctx: DisposableDomTestContext, url: string): void => {

      routeFetch(ctx, { [url]: { throws: true } });
    }, name: "a request that fails" }
  ];

  for(const toggle of TOGGLES) {

    for(const state of STATES) {

      for(const { answer, name } of FAILURES) {

        test(name + " leaves " + toggle.name + " drawn " + state.name + " from its count", async () => {

          await using ctx = await openLandingPage();

          plant(ctx, toggle, state.counted);
          answer(ctx, toggle.url);
          ctx.evaluate("window.confirm = () => true;");
          ctx.evaluate(toggle.box + ".click();");
          await ctx.flushAsync();

          assert.deepEqual(boxOf(ctx, toggle), state.drawn, "the box shows its count rather than the press");
        });
      }
    }
  }

  for(const state of STATES) {

    test("a declined question leaves " + HDHR_TOGGLE.name + " drawn " + state.name + " from its count and sends nothing", async () => {

      await using ctx = await openLandingPage();

      plant(ctx, HDHR_TOGGLE, state.counted);
      installFetchSpy(ctx);
      ctx.evaluate("window.confirm = () => false;");
      ctx.evaluate(HDHR_TOGGLE.box + ".click();");
      await ctx.flushAsync();

      assert.deepEqual(boxOf(ctx, HDHR_TOGGLE), state.drawn, "the box shows its count rather than the press");
      assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0, "and no request goes");
    });
  }

  /* A success's answer carries the patch that writes the new count, here partial where the press asked for all on, so the box reads the answer rather than the
   * press. A tag toggle's answer lands through the tags module's tag response, which the page starts beside the channel actions.
   */
  for(const toggle of TOGGLES) {

    test("a success leaves " + toggle.name + " as its answer's patch draws it", async () => {

      await using ctx = await openLandingPage();

      plant(ctx, toggle, 0);
      installFetchSpy(ctx, { patch: toggle.counts(TOTAL - 1), success: true });
      ctx.evaluate("window.confirm = () => true;");
      ctx.evaluate(toggle.box + ".click();");
      await ctx.flushAsync();

      assert.deepEqual(boxOf(ctx, toggle), { checked: false, indeterminate: true }, "the box shows the answer's count");
    });
  }

  /* A toggle holds one request at a time. installFetchSpy answers every request and records it as it is made, and holdRequests, laid over the spy, holds the
   * answer of the toggle's request open until releaseHeld hands it back as the spy answered it or as a refusal, or failHeld fails the request in its place, so a
   * row presses again while the request runs and then settles it each way.
   */
  const holdOf = (toggle: (typeof TOGGLES)[number]): HeldRequest => ({ method: "POST", urlEnd: toggle.url });

  /**
   * Plants a toggle's count and presses its box, its request held open and its question, for the HDHomeRun toggle, accepted.
   * @param ctx - The DOM test context.
   * @param toggle - The toggle.
   * @param counted - How many of the total the count counts.
   */
  const pressHeld = async (ctx: DisposableDomTestContext, toggle: (typeof TOGGLES)[number], counted: number): Promise<void> => {

    plant(ctx, toggle, counted);
    installFetchSpy(ctx);
    holdRequests(ctx, [holdOf(toggle)]);
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate(toggle.box + ".click();");
    await ctx.flushAsync();
  };

  for(const toggle of TOGGLES) {

    for(const state of STATES) {

      for(const { name, press } of PRESSES) {

        test("a second press on " + name + " while " + toggle.name + " runs toward all " + (state.on ? "on" : "off") + " from " + state.name +
          " sends nothing and leaves its box on that direction", async () => {

          await using ctx = await openLandingPage();

          await pressHeld(ctx, toggle, state.counted);

          const requested = { checked: state.on, indeterminate: false };

          assert.deepEqual(boxOf(ctx, toggle), requested, "while the request runs the box shows the direction it asked for");

          ctx.evaluate(press(toggle.box));
          await ctx.flushAsync();

          const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

          assert.deepEqual(calls.map(({ body }) => JSON.parse(body ?? "{}") as unknown), [toggle.body(state.on)], "the second press sends no request of its own");
          assert.deepEqual(boxOf(ctx, toggle), requested, "and leaves the box on the direction the running request asked for");

          await releaseHeld(ctx, holdOf(toggle));
        });
      }
    }
  }

  // A status update that lands while a request runs draws the box from its count again, so the box no longer shows the direction requested. A press after it
  // tells setting the box to that direction from undoing the press's own flip, which would leave the box unchecked here.
  for(const toggle of TOGGLES) {

    test("a second press on " + toggle.name + " after a status update drew its box mid-request sets the box to the direction requested and sends nothing", async () => {

      await using ctx = await openLandingPage();

      await pressHeld(ctx, toggle, 2);
      plant(ctx, toggle, 2);

      assert.deepEqual(boxOf(ctx, toggle), { checked: false, indeterminate: true }, "precondition: the update draws the box partial from its count");

      ctx.evaluate(toggle.box + ".click();");
      await ctx.flushAsync();

      const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

      assert.deepEqual(calls.map(({ body }) => JSON.parse(body ?? "{}") as unknown), [toggle.body(true)], "the second press sends no request of its own");
      assert.deepEqual(boxOf(ctx, toggle), { checked: true, indeterminate: false }, "and sets the box to the direction the running request asked for");

      await releaseHeld(ctx, holdOf(toggle));
    });
  }

  // Each way a held request settles. The next press after any of them sends its own request, toward all on from the partial count the settle draws again.
  const SETTLES = [
    { name: "a success", settle: async (ctx: DisposableDomTestContext, hold: HeldRequest): Promise<void> => releaseHeld(ctx, hold) },
    { name: "an error answer", settle: async (ctx: DisposableDomTestContext, hold: HeldRequest): Promise<void> => releaseHeld(ctx, hold, "The toggle was refused.") },
    { name: "a request that fails", settle: async (ctx: DisposableDomTestContext, hold: HeldRequest): Promise<void> => failHeld(ctx, hold) }
  ];

  for(const toggle of TOGGLES) {

    for(const { name, settle } of SETTLES) {

      test("after " + name + ", the next press on " + toggle.name + " sends again", async () => {

        await using ctx = await openLandingPage();

        await pressHeld(ctx, toggle, 2);
        await settle(ctx, holdOf(toggle));
        ctx.evaluate(toggle.box + ".click();");
        await ctx.flushAsync();

        const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

        assert.deepEqual(calls.map(({ body }) => JSON.parse(body ?? "{}") as unknown), [ toggle.body(true), toggle.body(true) ], "the next press sends its own request");
      });
    }
  }

  test("after a declined question, the next press on " + HDHR_TOGGLE.name + " sends", async () => {

    await using ctx = await openLandingPage();

    plant(ctx, HDHR_TOGGLE, 2);
    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate(HDHR_TOGGLE.box + ".click();");
    await ctx.flushAsync();
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate(HDHR_TOGGLE.box + ".click();");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body }) => JSON.parse(body ?? "{}") as unknown), [HDHR_TOGGLE.body(true)], "the press after the declined question sends");
  });

  test("the page draws every toggle from its count as it loads, a partial count partial and a zero total unchecked", async () => {

    // The served page's counts come from the page-test catalog, which holds every kind of count: a full one, a partial one, an empty one and a zero total.
    await using ctx = await openLandingPage();

    const toggles = ctx.evaluateJson("Array.from(document.querySelectorAll('.scope-toggle, #hdhr-bulk-toggle, .tag-bulk-toggle'), (box) => { " +
      "const count = box.closest('label').querySelector('.quick-action-count'); return { checked: box.checked, enabled: Number(count.dataset.enabled), " +
      "indeterminate: box.indeterminate, total: Number(count.dataset.total) }; })") as { checked: boolean; enabled: number; indeterminate: boolean; total: number }[];
    const kinds = new Set(toggles.map(({ enabled, total }) => (total === 0) ? "zero total" : ((enabled === total) ? "full" : ((enabled === 0) ? "empty" : "partial"))));

    assert.deepEqual([...kinds].toSorted(), [ "empty", "full", "partial", "zero total" ], "precondition: the page holds every kind of count");

    for(const { checked, enabled, indeterminate, total } of toggles) {

      assert.deepEqual({ checked, indeterminate }, { checked: (total > 0) && (enabled === total), indeterminate: (enabled > 0) && (enabled < total) },
        "a count of " + String(enabled) + " of " + String(total) + " draws its box");
    }
  });
});

describe("channels/actions: autoNumberChannels", () => {

  test("aborts on cancelled confirm", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate("window.harnessExports.autoNumberChannels()");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0);
  });

  test("POSTs /config/channels/auto-number with start=parseInt(input.value) and the table's sort attributes", async () => {

    /* The handler reads the start value from #auto-number-start, parses to int (clamped to 1 minimum), and reads sort field/direction from .channel-table data
     * attributes. The page already renders #auto-number-start with value='1'; we mutate the existing input rather than inserting a duplicate id.
     */
    await using ctx = await openLandingPage();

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
    ctx.evaluate("window.harnessExports.autoNumberChannels()");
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
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "const inp = document.getElementById('auto-number-start');" +
      "if(inp) inp.value = '';"
    );

    installFetchSpy(ctx, { message: "Cleared.", success: true });
    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.harnessExports.autoNumberChannels()");
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { start: number };

    assert.equal(body.start, 0, "empty input must produce start=0 (the clear-numbers signal)");
  });
});
