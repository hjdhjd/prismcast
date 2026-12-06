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

const { INHERITED_HOSTS, answerQuestion, createUserChannel, dialogOpen, editSelectorData, failHeld, hiddenOf, holdRequests, holdActionDismissal, installFetchSpy,
  isFocused, openEditForm, readPageFailures, readQuestion, recordPageFailures, releaseHeld, routeFetch, settled, showChannelsTab, valueOf } =
  await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/kit/clientActions.shared.ts");
const { CHANNEL_ACT_ATTRIBUTE, CHANNEL_MENU_IDS } = await import("../../../../src/routes/config/channels/menus.shared.ts");
const { PLAYLIST_HINT } = await import("../../../../src/routes/config/channels/http/playlistHint.shared.ts");
const { QUESTION_IDS } = await import("../../../../src/routes/root/question.shared.ts");
const { UNSAVED_CHANGE_WARNING } = await import("../../../../src/routes/config/http/envelope.ts");
const { disablePredefinedChannels, enablePredefinedChannels } = await import("../../../../src/config/channels/pageState.ts");
const { buildChannelTablePatch } = await import("../../../../src/routes/config/channels/table.ts");

describe("settings/backup: importChannels and importM3U", () => {

  test("importChannels POSTs /config/channels/import and applies the returned patch on success", async () => {

    /* importChannels parses JSON, asks in the question dialog, POSTs once answered Import, then on success calls channelTable.applyPatch. The patch lands in the
     * rendered counts; we observe via the #total-count and #enabled-count cells.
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
    ctx.evaluate(
      "const input = { files: [ new File(['{\\\"channels\\\":[]}'], 'c.json', { type: 'application/json' }) ], value: 'unset' };" +
      "window.harnessExports.importChannels(input);"
    );
    await ctx.flushAsync();

    assert.deepEqual(readQuestion(ctx), { act: "Import", open: true, sentence: "This will replace all existing user channels.", title: "Import Channels?",
      wayOut: "Cancel" }, "the import asks first");
    assert.equal(ctx.document.getElementById(QUESTION_IDS.act)?.className, "btn btn-danger", "Import takes the look of an act that replaces what stands");

    await answerQuestion(ctx, "act");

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

  test("an M3U import's toast offers the Undo its answer carries, whose press posts the record to the channel restore route and says the import was undone",
    async () => {

      // The routes answer for real, so the record the import answers is the server's own, and a recorder that passes every request on reads where each post went.
      await using ctx = await openLandingPage();

      holdActionDismissal(ctx);
      ctx.evaluate("window.harnessPosts = []; (() => { const app = window.fetch; window.fetch = (url, options) => { if(options?.method === 'POST') { " +
        "window.harnessPosts.push(url); } return app(url, options); }; })();");
      ctx.evaluate("window.harnessExports.importM3U({ files: [ new File([" + JSON.stringify("#EXTM3U\n#EXTINF:-1,Undo Import\nhttps://example.com/live") +
        "], 'playlist.m3u') ], value: 'unset' });");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast:last-child .toast-action')?.textContent ?? null"), "Undo",
        "the import's toast offers Undo");

      ctx.evaluate("document.querySelector('#toast-container .toast:last-child .toast-action').click();");
      await ctx.flushAsync();

      assert.deepEqual(ctx.evaluateJson("window.harnessPosts"), [ "/config/channels/import-m3u", "/config/channels/restore" ],
        "the Undo posts the import's record to the channel restore route");
      assert.equal(settled(ctx).toasts.at(-1)?.text.startsWith("M3U playlist import undone."), true, "and says the import was undone");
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

    /* The save goes to the booted server, which refuses the over-long name in its field-errors map, so the toast is the save's words and then the channel
     * validator's own sentence as extractErrorMessage reads it. The toast's first text node is its message, ahead of its close button.
     */
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'N'.repeat(101);");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast.error').firstChild.nodeValue"),
      "Failed to save channel: Channel name must be 100 characters or less.", "the toast should read the save's words and the refusal, its field named once");
  });

  test("Escape in the add form closes it as its Cancel does, keeping what it holds", async () => {

    // The form opens through the page's own Add Channel control, and the Escape bubbles from the field it was pressed in to the page's delegated dispatcher.
    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]').click();");

    assert.equal(hiddenOf(ctx, "add-channel-form"), false, "precondition: the add form is open");

    ctx.evaluate("(() => { const name = document.getElementById('add-name'); name.value = 'Typed Name';" +
      " name.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' })); })();");

    assert.equal(hiddenOf(ctx, "add-channel-form"), true, "Escape should close the add form");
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

      assert.equal(hiddenOf(ctx, "add-channel-form"), true, "precondition: the add form closed");
      assert.equal(isFocused(ctx, "manage-channels-btn"), true, "the Manage Channels button should hold the focus");
    });
  }

  test("an add form close while the focus sits outside the form leaves the focus where it is", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]').click();");
    ctx.evaluate("document.getElementById('show-disabled-toggle').focus();");
    ctx.evaluate(cancel);

    assert.equal(hiddenOf(ctx, "add-channel-form"), true, "precondition: Cancel closed the add form");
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

    assert.equal(hiddenOf(ctx, "add-channel-form"), false, "the add form opens");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#add-channel-form .provider-pill')"), true, "its first service takes the focus");
    assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls.at(-1)"), { pill: true, preventScroll: false }, "and the page scrolls the form into view");
  });

  test("Add Channel chosen by a mouse shows the add form and leaves the focus where the menu's close put it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(openManageByKey);
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.showAddChannelForm + "\"]')" +
      ".dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, detail: 1 }));");

    assert.equal(hiddenOf(ctx, "add-channel-form"), false, "the add form opens");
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
    assert.equal(hiddenOf(ctx, "add-predefined-hint"), true);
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

describe("channels/suggestions: the add form's reads of the page's data by its address's host", () => {

  // Plants what the page's data block holds for the rows' hosts, a known host's entry carrying a station ID, and answers the discovery route a service's host
  // asks with no channel, so the list holds the page's data alone.
  const plantData = (ctx: DisposableDomTestContext): void => {

    editSelectorData(ctx, "data.channelSelectorsByDomain = { 'watch.sling.com': [{ label: 'Guide', value: 'guide' }], 'www.hulu.com': [{ label: 'Planted', " +
      "stationId: '10001', value: 'planted' }] }; data.predefinedByDomain = { 'hulu.com': [{ name: 'Planted', serviceCount: 2 }] }; data.serviceByDomain = { " +
      "'watch.sling.com': 'sling', 'www.hulu.com': 'hulu' }; data.serviceGuideUrl = { hulu: 'https://www.hulu.com/live', " +
      "sling: 'https://watch.sling.com/dashboard/grid_guide' };");
    ctx.evaluate("(() => { const send = window.fetch; window.fetch = (url, opts) => String(url).startsWith('/services/') ? " +
      "Promise.resolve({ ok: true, json: () => Promise.resolve([]) }) : send(url, opts); })();");
  };

  // Types into one of the add form's fields as a person does: its address or its channel selector, each read as its input is heard.
  const type = (ctx: DisposableDomTestContext, id: string, value: string): void => {

    ctx.evaluate("(() => { const field = document.getElementById(" + JSON.stringify(id) + "); field.value = " + JSON.stringify(value) + "; " +
      "field.dispatchEvent(new Event('input', { bubbles: true })); })();");
  };

  // Reads what the add form shows for its address and its selector: the selector list, the hint below the address and the predefined channels' hint, each null
  // while hidden, and the station ID.
  const readForm = (ctx: DisposableDomTestContext): unknown => ctx.evaluateJson("(() => { const hint = document.getElementById('add-url-url-hint'); " +
    "const predefined = document.getElementById('add-predefined-hint'); return { hint: hint.hidden ? null : hint.textContent, " +
    "options: Array.from(document.querySelectorAll('#add-selectorList option'), (option) => option.value), " +
    "predefined: predefined.hidden ? null : predefined.textContent, station: document.getElementById('add-stationId').value }; })()");

  // The predefined channels' hint for the known host's site, as a person reads it.
  const PREDEFINED = "Planted (2 sources) available as a predefined channel. Browse predefined channels";

  test("an address whose host names a member every object inherits suggests nothing, names no predefined channel and fills no station ID, with no error " +
    "reported", async () => {

    // The page's data holds no such host, so each reads as a host the data does not hold. The recorder hears every error the page reports from the first host on.
    await using ctx = await openLandingPage();

    plantData(ctx);
    recordPageFailures(ctx);

    for(const host of INHERITED_HOSTS) {

      type(ctx, "add-url", "https://" + host + "/");
      type(ctx, "add-channelSelector", "planted");

      assert.deepEqual(readForm(ctx), { hint: null, options: [], predefined: null, station: "" }, host + " suggests nothing, names no predefined channel and " +
        "fills no station ID");
    }

    assert.deepEqual(readPageFailures(ctx), [], "the page reports no error");
  });

  test("an address naming a scheme other than the web's suggests nothing, names no predefined channel and fills no station ID, its host a known one", async () => {

    // A save refuses the scheme, so the suggestions read the address as no address, though its host is one the planted data holds entries for.
    await using ctx = await openLandingPage();

    plantData(ctx);
    type(ctx, "add-url", "ftp://www.hulu.com/live");
    type(ctx, "add-channelSelector", "planted");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: null, options: [], predefined: null, station: "" }, "the address suggests nothing, names no predefined channel " +
      "and fills no station ID");
  });

  test("an address on a known host fills the list and the station ID from its entries and names its predefined channel, and its www variant and a provider's " +
    "base host fill the list from their host's entries with the service's guide", async () => {

    await using ctx = await openLandingPage();

    plantData(ctx);
    type(ctx, "add-url", "https://www.hulu.com/live");
    type(ctx, "add-channelSelector", "planted");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: null, options: ["planted"], predefined: PREDEFINED, station: "10001" },
      "the known host's entries fill the list and the station ID, and its predefined channel is named");

    type(ctx, "add-url", "https://hulu.com/live");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: "Did you mean https://www.hulu.com/live?", options: ["planted"], predefined: PREDEFINED, station: "10001" },
      "the www variant's entries fill the list, with its service's guide");

    type(ctx, "add-url", "https://sling.com/near");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: "Did you mean https://watch.sling.com/dashboard/grid_guide?", options: ["guide"], predefined: null, station: "10001" },
      "the provider host's entries fill the list for its base host, with its service's guide");
  });

  test("an address on a site that is no provider's fills the list from its own host's entries ahead of its www variant's, and from the www variant's when its " +
    "own host holds none, with no guide", async () => {

    // No host the row itself adds selectors under is a key of serviceByDomain or the base of one, so no provider host's entries stand behind the exact and www
    // reads of its addresses, and each list comes from those reads alone.
    await using ctx = await openLandingPage();

    plantData(ctx);
    editSelectorData(ctx, "Object.assign(data.channelSelectorsByDomain, { 'example.net': [{ label: 'Bare', value: 'bare-net' }], 'example.org': [{ label: 'Bare', " +
      "value: 'bare-org' }], 'www.example.com': [{ label: 'Prefixed', value: 'www-com' }], 'www.example.org': [{ label: 'Prefixed', value: 'www-org' }] });");

    type(ctx, "add-url", "https://example.com/live");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: null, options: ["www-com"], predefined: null, station: "" },
      "a host with no entries of its own fills the list from its www variant's, with no guide");

    type(ctx, "add-url", "https://www.example.net/live");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: null, options: ["bare-net"], predefined: null, station: "" },
      "a www host with no entries of its own fills the list from its bare host's, with no guide");

    type(ctx, "add-url", "https://example.org/live");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: null, options: ["bare-org"], predefined: null, station: "" },
      "a host with entries of its own fills the list from them, ahead of its www variant's");

    type(ctx, "add-url", "https://www.example.org/live");
    await ctx.flushAsync();

    assert.deepEqual(readForm(ctx), { hint: null, options: ["www-org"], predefined: null, station: "" },
      "and a www host with entries of its own fills the list from them, ahead of its bare host's");
  });

  test("the station ID fills for an address typed without its scheme and for a provider's base host, each from the entry the suggestions list", async () => {

    // The provider host's entry carries a station ID of its own, so its case reads its own fill. The station ID is emptied between the cases, which also drops the
    // mark of a value the fill wrote, so the second case never reads the fill the first left.
    await using ctx = await openLandingPage();

    plantData(ctx);
    editSelectorData(ctx, "data.channelSelectorsByDomain['watch.sling.com'][0].stationId = '20002';");
    type(ctx, "add-url", "hulu.com/live");
    type(ctx, "add-channelSelector", "planted");
    await ctx.flushAsync();

    const noScheme = valueOf(ctx, "add-stationId");

    type(ctx, "add-stationId", "");
    type(ctx, "add-url", "https://sling.com/near");
    type(ctx, "add-channelSelector", "guide");
    await ctx.flushAsync();

    assert.deepEqual({ noScheme, providerBase: valueOf(ctx, "add-stationId") }, { noScheme: "10001", providerBase: "20002" },
      "an address with no scheme fills from its site's entry, and a provider's base host from the provider host's");
  });

  test("the station ID fills from the www variant's entries for a host no service domain reaches", async () => {

    // No service domain is example.com or ends in it, so only the www variant's read reaches the planted entry.
    await using ctx = await openLandingPage();

    plantData(ctx);
    editSelectorData(ctx, "data.channelSelectorsByDomain['www.example.com'] = [{ label: 'Prefixed', stationId: '30003', value: 'www-com' }];");
    type(ctx, "add-url", "https://example.com/live");
    type(ctx, "add-channelSelector", "www-com");
    await ctx.flushAsync();

    assert.equal(valueOf(ctx, "add-stationId"), "30003");
  });

  test("an address typed without its scheme names its site's predefined channel", async () => {

    await using ctx = await openLandingPage();

    plantData(ctx);
    type(ctx, "add-url", "hulu.com/live");
    await ctx.flushAsync();

    assert.equal((readForm(ctx) as { predefined: string | null }).predefined, PREDEFINED);
  });

  test("an address whose scheme carries a capital lists its site's suggestions and fills the station ID from the one chosen", async () => {

    await using ctx = await openLandingPage();

    plantData(ctx);
    type(ctx, "add-url", "Https://www.hulu.com/live");
    await ctx.flushAsync();
    type(ctx, "add-channelSelector", "planted");

    assert.deepEqual(readForm(ctx), { hint: null, options: ["planted"], predefined: PREDEFINED, station: "10001" });
  });
});

/**
 * The page's expression of a channel row's More button.
 * @param key - The channel's key.
 * @returns The expression.
 */
function moreOf(key: string): string {

  return "document.querySelector('#display-row-" + key + " [data-click-action=\"" + ACTIONS.toggleMoreMenu + "\"]')";
}

// The page's expression of the channel item the More menu shows, the one act it offers the channel it is open for.
const SHOWN_ACT = "document.querySelector('#" + CHANNEL_MENU_IDS.more + " [" + CHANNEL_ACT_ATTRIBUTE + "]:not([hidden])')";

/**
 * The page's statement that opens a channel's More menu by a key on its More button, then presses the channel item the menu shows, as a keyboard makes each.
 * @param key - The channel's key.
 * @returns The statement.
 */
function pressShownAct(key: string): string {

  return "(() => { const more = " + moreOf(key) + "; more.focus(); more.click(); " + SHOWN_ACT + ".click(); })();";
}

describe("channels/actions: deleteChannel", () => {

  test("DELETEs /config/channels/<encoded-key> at once, its toast offering Undo", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { message: "Deleted.", previous: "the delete's record", success: true });
    ctx.evaluate("window.harnessExports.deleteChannel('my/key')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/channels/my%2Fkey");
    assert.equal(calls[0]!.method, "DELETE");
    assert.deepEqual(settled(ctx).toasts, [{ text: "Deleted.", type: "success" }], "the delete's toast keeps its words and kind");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "and offers Undo");
  });

  test("a press on a user channel's Delete sends one DELETE of that channel through the action the page registers, its toast offering Undo with the focus " +
    "on it", async () => {

    // The page-test catalog serves no user channel, and Delete is offered for a user channel alone, so the row first lands one through the create route's answered
    // patch. Delete is pressed in the channel's More menu, whose close leaves the focus on the row's More button, from where the Undo takes it.
    await using ctx = await openLandingPage();

    const patch = await createUserChannel(ctx, { key: "press-delete", name: "Press Delete" });

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    installFetchSpy(ctx, { message: "Deleted.", previous: "the delete's record", success: true });
    ctx.evaluate(pressShownAct("press-delete"));

    assert.equal(ctx.evaluate("document.activeElement === " + moreOf("press-delete")), true, "precondition: the menu's close leaves the focus on the More button");

    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ method, url }) => ({ method, url })), [{ method: "DELETE", url: "/config/channels/press-delete" }], "one DELETE of the channel");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#toast-container .toast-action')"), true,
      "the Undo takes the focus from the row's More button");
  });

  test("a deleted user channel comes back by its Undo through the channel restore route, the row and the restored words with it", async () => {

    // The route answers for real, so the record the delete answers is the server's own and the restore puts the channel back as it stood.
    await using ctx = await openLandingPage();

    const patch = await createUserChannel(ctx, { key: "undo-delete", name: "Undo Delete" });

    ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessExports.deleteChannel('undo-delete')");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("display-row-undo-delete"), null, "precondition: the delete takes the row away");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");
    await ctx.flushAsync();

    assert.notEqual(ctx.document.getElementById("display-row-undo-delete"), null, "the Undo brings the row back");
    assert.equal(settled(ctx).toasts.at(-1)?.text.startsWith("Channel 'undo-delete' restored."), true, "and says the channel came back");
  });

  for(const { answer, name, toast } of [
    { answer: { body: { error: "This change can no longer be undone.", success: false }, ok: false }, name: "was refused",
      toast: { text: "Failed to undo the change: This change can no longer be undone.", type: "error" } },
    { answer: { throws: true }, name: "failed", toast: { text: "Failed to undo the change: The request failed.", type: "error" } },
    { answer: { body: { message: "Nothing was restored, because everything this change touched has changed since.", passedOver: 1, playlistHint: false, restored: 0,
      success: true } }, name: "put nothing back", toast: { text: "Nothing was restored, because everything this change touched has changed since.", type: "warning" } }
  ]) {

    test("an Undo whose restore " + name + " says so in its own toast, never the restored words", async () => {

      await using ctx = await openLandingPage();

      routeFetch(ctx, { "/config/channels/abc": { body: { message: "Deleted.", previous: "the delete's record", success: true } }, "/config/channels/restore": answer });
      holdActionDismissal(ctx);
      ctx.evaluate("window.harnessExports.deleteChannel('abc')");
      await ctx.flushAsync();
      ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts.at(-1), toast);
    });
  }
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

  test("each scope's toast names the scope's channels by the name the Quick Actions menu shows it under", async () => {

    // The spy answers with no record, so each toast stands alone in the act's own words. Each is read as it lands, since the tier fires a toast's dismissal at the
    // next flush.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { message: "Done.", success: true });

    const toasts: unknown[] = [];

    for(const scope of [ "all", "east", "pacific" ]) {

      ctx.evaluate("window.harnessExports.bulkTogglePredefined(true, '" + scope + "')");
      // eslint-disable-next-line no-await-in-loop -- each scope's toast is read in turn, on the one page.
      await ctx.flushAsync();
      toasts.push(settled(ctx).toasts.at(-1));
    }

    assert.deepEqual(toasts, [ "All Predefined", "East Variants", "Pacific Variants" ].map((name) => ({ text: name + " channels enabled." + PLAYLIST_HINT,
      type: "success" })), "each scope's toast reads the menu's name");
  });

  test("a Quick Actions box's Undo posts its record to the predefined restore route and says the scope's channels came back", async () => {

    // The routes answer for real, so the record the toggle answers is the server's own, and a recorder that passes every request on reads where each post went.
    await using ctx = await openLandingPage();

    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessPosts = []; (() => { const app = window.fetch; window.fetch = (url, options) => { if(options?.method === 'POST') { " +
      "window.harnessPosts.push(url); } return app(url, options); }; })();");
    ctx.evaluate("window.harnessExports.bulkTogglePredefined(false, 'all')");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessPosts"), [ "/config/channels/bulk-toggle-predefined", "/config/channels/restore-predefined" ],
      "the Undo posts the toggle's record to the predefined restore route");
    assert.equal(settled(ctx).toasts.at(-1)?.text.startsWith("All Predefined channels restored."), true, "and says the scope's channels came back");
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

  /* The page serves the ae, abc, cnn and nbc rows in that order, each a predefined channel, under Show disabled's hiding. A press opens the channel's More menu by a
   * key on its More button and presses the Disable or Enable the menu shows, each the click a browser makes of Enter or Space, through the page's dispatcher,
   * and the booted server answers it. Every focus call from the press on is recorded with whether it lands on a More button and the preventScroll it asked for.
   * The channel store outlives a row's page, so each row that disables a channel enables it again as it ends.
   */
  const pressToggle = (key: string): string => "(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; " +
    "HTMLElement.prototype.focus = function(options) { window.harnessFocusCalls.push({ more: this.matches('[data-click-action=\"" + ACTIONS.toggleMoreMenu + "\"]'), " +
    "preventScroll: options?.preventScroll ?? null }); return focus.call(this, options); }; })();" + pressShownAct(key);

  test("with disabled channels shown, Disable pressed in the More menu a key opened lands the focus on the More button its rebuilt row holds, which offers " +
    "Enable, its focus asking no scroll of its own", async () => {

    await using ctx = await openLandingPage();

    try {

      ctx.evaluate("document.querySelector('.channel-table').classList.remove('hide-disabled');");
      ctx.evaluate("window.harnessOldMore = " + moreOf("abc") + ";");
      ctx.evaluate(pressToggle("abc"));
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.harnessOldMore.isConnected"), false, "precondition: the row is rebuilt");
      assert.equal(ctx.evaluate("document.activeElement === " + moreOf("abc")), true, "the rebuilt row's More button holds the focus");
      assert.deepEqual((ctx.evaluateJson("window.harnessFocusCalls") as unknown[]).at(-1), { more: true, preventScroll: true },
        "with a focus that asks no scroll of its own");

      ctx.evaluate(moreOf("abc") + ".click();");

      assert.equal(ctx.evaluate(SHOWN_ACT + ".textContent.trim()"), "Enable", "the menu then offers abc Enable");
    } finally {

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
    assert.equal(ctx.evaluate("document.activeElement === " + moreOf("abc")), true, "and the row's More button keeps the focus");
  });

  test("Disable pressed in the More menu after a second row's More button moved it acts on the channel the menu is open for, the second row's", async () => {

    // The menu opens for abc, then cnn's More button moves it to cnn in one press, and Disable in it sends the one toggle, naming cnn.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { error: "The channel could not be toggled.", success: false });
    ctx.evaluate(moreOf("abc") + ".click();");
    ctx.evaluate(pressShownAct("cnn"));
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body, url }) => ({ body: JSON.parse(body ?? "{}") as unknown, url })), [{ body: { enabled: false, key: "cnn" },
      url: "/config/channels/toggle-predefined" }], "one toggle, of cnn");
  });

  test("the More menu's channel item reads Disable for an enabled predefined row, Enable for a disabled one with Show disabled on, and Delete for a user " +
    "channel", async () => {

    await using ctx = await openLandingPage();

    try {

      const patch = await createUserChannel(ctx, { key: "menu-act", name: "Menu Act" });

      ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
      await disablePredefinedChannels(["abc"]);
      ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(["abc"])) + ");");
      ctx.evaluate("document.getElementById('show-disabled-toggle').click();");

      const offered = (key: string): unknown => ctx.evaluateJson("(() => { " + moreOf(key) + ".click(); return Array.from(document.querySelectorAll('#" +
        CHANNEL_MENU_IDS.more + " [" + CHANNEL_ACT_ATTRIBUTE + "]')).filter((item) => !item.hidden).map((item) => item.textContent.trim()); })()");

      assert.deepEqual([ offered("cnn"), offered("abc"), offered("menu-act") ], [ ["Disable"], ["Enable"], ["Delete"] ]);
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });

  test("with a channel's More menu open, a patch that disables the channel leaves the menu offering Enable", async () => {

    // Show disabled is on, so the patch rebuilds abc's row in place under the open menu, as a change from another tab or session lands while it is open.
    await using ctx = await openLandingPage();

    try {

      ctx.evaluate("document.getElementById('show-disabled-toggle').click();");
      ctx.evaluate(moreOf("abc") + ".click();");

      assert.equal(ctx.evaluate(SHOWN_ACT + ".textContent.trim()"), "Disable", "precondition: the menu opens offering abc Disable");

      await disablePredefinedChannels(["abc"]);
      ctx.evaluate("window.harnessExports.channelTable.applyPatch(" + JSON.stringify(buildChannelTablePatch(["abc"])) + ");");

      assert.equal(ctx.evaluate("document.getElementById('" + CHANNEL_MENU_IDS.more + "').matches(':popover-open')"), true,
        "precondition: the menu stays open beside the rebuilt row");
      assert.equal(ctx.evaluate(SHOWN_ACT + ".textContent.trim()"), "Enable", "the open menu offers abc Enable");
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });
});

describe("channels/actions: bulkToggleHdhr", () => {

  for(const enable of [ true, false ]) {

    test("POSTs /config/channels/hdhr-bulk with enable=" + String(enable) + " when given enable=" + String(enable), async () => {

      await using ctx = await openLandingPage();

      installFetchSpy(ctx, { message: "Updated.", previous: "the lineup's record", success: true });
      ctx.evaluate("window.harnessExports.bulkToggleHdhr(" + String(enable) + ")");
      await ctx.flushAsync();

      const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

      assert.equal(calls[0]!.url, "/config/channels/hdhr-bulk");

      const body = JSON.parse(calls[0]!.body ?? "{}") as { enable: boolean };

      assert.equal(body.enable, enable, "the request carries the direction it was given");
      assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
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

  test("a tag box's toast offers Undo, whose press puts the tags back through the channel restore route, the tag surfaces following, and a press that changed " +
    "nothing offers none", async () => {

    // The routes answer for real, so the add's record is the server's own, and the Undo leaves every channel's tags as the add found them.
    await using ctx = await openLandingPage();

    const tag = ctx.evaluate("document.querySelector('.tag-bulk-toggle').getAttribute('data-tag')") as string;
    const tagsOf = (): unknown => ctx.evaluateJson("Array.from(document.querySelectorAll('tr[id^=\"display-row-\"]'), (row) => row.getAttribute('data-channel-tags'))");
    const before = tagsOf();

    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessExports.bulkToggleTag(" + JSON.stringify(tag) + ", true)");
    await ctx.flushAsync();

    assert.notDeepEqual(tagsOf(), before, "precondition: the add changes a channel's tags");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");
    await ctx.flushAsync();

    assert.deepEqual(tagsOf(), before, "the Undo puts every channel's tags back");
    assert.equal(settled(ctx).toasts.at(-1)?.text, "Channel tags restored." + PLAYLIST_HINT, "and says so, the playlist hint after the restored words");

    routeFetch(ctx, { "/config/channels/bulk-tags": { body: { message: "No channel changed.", success: true } } });
    ctx.evaluate("window.harnessExports.bulkToggleTag(" + JSON.stringify(tag) + ", true)");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast:last-child .toast-action') === null"), true,
      "a press that changed nothing offers no Undo");
  });
});

describe("the Tags filter sentence on the Quick Actions' toasts", () => {

  for(const act of [ { name: "Auto-number", route: "/config/channels/auto-number", run: "window.harnessExports.autoNumberChannels()" },
    { name: "HDHomeRun include all", route: "/config/channels/hdhr-bulk", run: "window.harnessExports.bulkToggleHdhr(true)" },
    { name: "a tag box", route: "/config/channels/bulk-tags", run: "window.harnessExports.bulkToggleTag('News', true)" } ]) {

    test(act.name + "'s toast adds one sentence with its count when the Tags filter hides a channel it changed, and nothing with no filter", async () => {

      // The answer's patch rebuilds one channel's row. The filter, with every tag unchecked, hides every row, so the rebuilt row is a changed channel it hides.
      await using ctx = await openLandingPage();

      const key = (ctx.evaluate("document.querySelector('tr[id^=\"display-row-\"]').id") as string).replace(/^display-row-/, "");
      const run = async (): Promise<string | undefined> => {

        routeFetch(ctx, { [act.route]: { body: { message: "Done.", patch: buildChannelTablePatch([key]), success: true } } });
        ctx.evaluate(act.run);
        await ctx.flushAsync();

        return settled(ctx).toasts.at(-1)?.text;
      };
      const unfiltered = await run();

      ctx.evaluate("for(const box of document.querySelectorAll('.tag-filter-checkbox')) { box.checked = false; } " +
        "window.harnessExports.channelTable.applyTagColumnFilter();");

      assert.deepEqual({ filtered: await run(), unfiltered }, { filtered: "Done. The Tags filter hides 1 of the channels this changed.", unfiltered: "Done." });
    });
  }

  test("a tag box that takes away the one tag the filter shows adds the sentence, counting the changed rows the filter then hides", async () => {

    // The routes answer for real. The filter shows the rows carrying News alone, and the removal leaves each of them hidden, so the count is read once the
    // patch is placed.
    await using ctx = await openLandingPage();

    const shown = (): number => ctx.evaluate("document.querySelectorAll('tr[id^=\"display-row-\"]:not(.tag-filtered)').length") as number;

    ctx.evaluate("for(const box of document.querySelectorAll('.tag-filter-checkbox')) { box.checked = box.getAttribute('data-tag') === 'News'; } " +
      "window.harnessExports.channelTable.applyTagColumnFilter();");

    const before = shown();

    assert.ok(before > 0, "precondition: the filter shows the rows carrying the tag");

    ctx.evaluate("window.harnessExports.bulkToggleTag('News', false)");
    await ctx.flushAsync();

    assert.deepEqual({ shown: shown(), toast: settled(ctx).toasts.at(-1)?.text.endsWith(" The Tags filter hides " + String(before) + " of the channels this changed.") },
      { shown: 0, toast: true }, "the toast counts every changed row the filter hides once the removal lands");
  });
});

describe("channels/actions: the Undo of Auto-number and of the HDHomeRun toggle", () => {

  /* Each act runs from Quick Actions, pressed with the focus on its control as a key leaves it, and the routes answer for real, so the record the act answers is the
   * server's own. Its Undo takes the focus, puts back each row's value through the channel restore route and says so in the act's own restored words.
   */
  for(const act of [
    { cell: ".col-chnum", control: "document.querySelector('#quick-actions-menu [data-click-action=\"" + ACTIONS.autoNumberChannels + "\"]')", name: "Auto-number",
      value: "data-value", words: "Channel numbers restored." + PLAYLIST_HINT },
    { cell: ".col-hdhr", control: "document.getElementById('hdhr-bulk-toggle')", name: "the HDHomeRun toggle", value: "data-sort-value",
      words: "HDHomeRun lineup restored." }
  ]) {

    test(act.name + "'s Undo takes the focus, puts back what the act changed and says so in its own words", async () => {

      await using ctx = await openLandingPage();

      const values = (): unknown => ctx.evaluateJson("Array.from(document.querySelectorAll('tr[id^=\"display-row-\"] " + act.cell + "'), (cell) => " +
        "cell.getAttribute('" + act.value + "'))");
      const undo = "document.querySelector('#toast-container .toast:last-child .toast-action')";
      const before = values();

      holdActionDismissal(ctx);
      ctx.evaluate("document.querySelector('[popovertarget=\"quick-actions-menu\"]').click(); (() => { const control = " + act.control + "; control.focus(); " +
        "control.click(); })();");
      await ctx.flushAsync();

      assert.notDeepEqual(values(), before, "precondition: the act changes a channel");
      assert.equal(ctx.evaluate("document.activeElement === " + undo), true, "the Undo takes the focus");

      ctx.evaluate(undo + ".click();");
      await ctx.flushAsync();

      assert.deepEqual(values(), before, "the Undo puts every row's value back");
      assert.equal(settled(ctx).toasts.at(-1)?.text, act.words, "and says so in the act's restored words");
    });
  }
});

describe("channels/actions: the Quick Actions toggles", () => {

  /* Each toggle is named by its box on the served page, with the request a press sends, the body each direction carries and the patch that plants its count. A
   * row plants the count, out of a total of TOTAL, through the page's own patch, which writes the count and draws the box from it as a status event's counts do.
   * A press is a click on the box or on its row's label, which the synthetic DOM, as a browser does, turns into the box's flip and then its change. Space on a
   * focused box gives a browser the same click, and the synthetic DOM makes no press of a key, so the click stands for it. Every toggle runs at once.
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
          ctx.evaluate(toggle.box + ".click();");
          await ctx.flushAsync();

          assert.deepEqual(boxOf(ctx, toggle), state.drawn, "the box shows its count rather than the press");
        });
      }
    }
  }

  /* A success's answer carries the patch that writes the new count, here partial where the press asked for all on, so the box reads the answer rather than the
   * press. A tag toggle's answer lands through the tags module's tag response, which the page starts beside the channel actions.
   */
  for(const toggle of TOGGLES) {

    test("a success leaves " + toggle.name + " as its answer's patch draws it", async () => {

      await using ctx = await openLandingPage();

      plant(ctx, toggle, 0);
      installFetchSpy(ctx, { patch: toggle.counts(TOTAL - 1), success: true });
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
   * Plants a toggle's count and presses its box, its request held open.
   * @param ctx - The DOM test context.
   * @param toggle - The toggle.
   * @param counted - How many of the total the count counts.
   */
  const pressHeld = async (ctx: DisposableDomTestContext, toggle: (typeof TOGGLES)[number], counted: number): Promise<void> => {

    plant(ctx, toggle, counted);
    installFetchSpy(ctx);
    holdRequests(ctx, [holdOf(toggle)]);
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

    installFetchSpy(ctx, { message: "Numbered.", previous: "the numbers' record", success: true });
    ctx.evaluate("window.harnessExports.autoNumberChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/auto-number");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { sortDirection: string; sortField: string; start: number };

    assert.equal(body.start, 50);
    assert.equal(body.sortField, "channelNumber");
    assert.equal(body.sortDirection, "desc");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
  });

  test("an empty start input clears channel numbers (start=0)", async () => {

    /* Empty input -> clear path -> start=0. We blank the production-rendered input rather than adding a duplicate id.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "const inp = document.getElementById('auto-number-start');" +
      "if(inp) inp.value = '';"
    );

    installFetchSpy(ctx, { message: "Cleared.", previous: "the numbers' record", success: true });
    ctx.evaluate("window.harnessExports.autoNumberChannels()");
    await ctx.flushAsync();

    const body = JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[])[0]!.body ?? "{}") as { start: number };

    assert.equal(body.start, 0, "empty input must produce start=0 (the clear-numbers signal)");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
  });
});
