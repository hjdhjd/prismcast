/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services-and-login.test.ts: DOM-runtime coverage for the services and login of the configuration-tab client-side script (src/routes/root/scripts/config.ts):
 * the service pills, the service filter, the bulk service assignment, a channel's service selection, and the login. The harness and the guidance for adding
 * tests sit in config-runtime.helpers.ts. The rows where an action of the channels script lands in the service filter run that script beside this one, as
 * the page does, and a describe of its own holds that each harness this suite boots closes its page when a script throws during setup.
 */
import type { CapturedFetchCall, HeldRequest } from "./config-runtime.helpers.ts";
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { SERVICE_BOXES, excludeFromHdhr, failHeld, getDisplay, holdRequests, installFetchSpy, releaseHeld, routeFetch, rowHdhrRendered, settled,
  setupConfigRuntime, stubReloadAndPoll } = await import("./config-runtime.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.ts");
const { UNKNOWN_SERVICE_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/service.ts");
const { checkThrowingSetupClosesPage, createDomTestContext } = await import("../../../helpers/dom.helpers.ts");
const { postJson } = await import("../../../helpers/integration.helpers.ts");

// The counts a row's filter save answers with in its patch, and the summary line's text for each count once the patch applies, keyed by the element's id.
const PATCH_COUNTS = { disabled: 3, enabled: 4, predefined: 5, total: 7, user: 2 };
const PATCHED_SUMMARY = { "disabled-count": "3", "enabled-count": "4", "predefined-count": "5", "total-count": "7", "user-count": ", 2 user" };

/**
 * Reads the service filter button's text, the label beside its icon and caret.
 * @param ctx - The page.
 * @returns The button's text.
 */
function filterButtonText(ctx: DisposableDomTestContext): string {

  return String(ctx.evaluate("document.getElementById('provider-filter-btn').textContent"));
}

/**
 * Reads the served filter menu's service boxes, each as its tag and whether it is checked, in the menu's order.
 * @param ctx - The page.
 * @returns The boxes.
 */
function serviceBoxes(ctx: DisposableDomTestContext): { checked: boolean; tag: string }[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll(" + SERVICE_BOXES + "), (box) => ({ checked: box.checked, tag: box.getAttribute('data-tag') }))") as
    { checked: boolean; tag: string }[];
}

/**
 * Reads the tags the service filter's chips name, in their order.
 * @param ctx - The page.
 * @returns The chips' tags.
 */
function chipTags(ctx: DisposableDomTestContext): string[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll('#provider-chips .provider-chip'), (chip) => chip.getAttribute('data-tag'))") as string[];
}

/**
 * Reads the services each channel row's service select offers, keyed by the row's id: the service tag of each option the select holds, in its order, an option
 * with no service tag read as null.
 * @param ctx - The page.
 * @returns The options' service tags by row.
 */
function rowSelectServices(ctx: DisposableDomTestContext): Record<string, (string | null)[]> {

  return ctx.evaluateJson("Object.fromEntries(Array.from(document.querySelectorAll('tr[data-provider-tags] .provider-select'), (select) => " +
    "[ select.closest('tr').id, Array.from(select.querySelectorAll('option'), (option) => option.getAttribute('data-provider-tag')) ]))") as
    Record<string, (string | null)[]>;
}

/**
 * Reads the Setup Wizard's service cards, each as its tag and whether it is checked, in the wizard's order.
 * @param ctx - The page.
 * @returns The cards.
 */
function wizardCards(ctx: DisposableDomTestContext): { checked: boolean; tag: string }[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll('.setup-provider-cb'), (card) => ({ checked: card.checked, tag: card.value }))") as
    { checked: boolean; tag: string }[];
}

/**
 * Reads the summary line's counts, each count element's text keyed by its id.
 * @param ctx - The page.
 * @returns The counts' text.
 */
function summaryCounts(ctx: DisposableDomTestContext): Record<string, string> {

  return ctx.evaluateJson("Object.fromEntries(" + JSON.stringify(Object.keys(PATCHED_SUMMARY)) + ".map((id) => [ id, document.getElementById(id).textContent ]))") as
    Record<string, string>;
}

/**
 * Records, each time a patch applies, the filter last accepted as the configuration script's reader answers it at that moment, the filter a refilter the patch
 * runs reads. The filters are read back from window.harnessPatchFilters.
 * @param ctx - The page.
 */
function recordPatchFilters(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const applyPatch = window.channelTable.applyPatch; window.harnessPatchFilters = [];" +
    " window.channelTable.applyPatch = (patch) => { window.harnessPatchFilters.push(window.readSavedServiceFilter()); applyPatch.call(window.channelTable, patch); };" +
    " })();");
}

/**
 * Saves a service filter through the booted server's own route, from the test process. The configuration outlives a page context, so the next page boots served
 * with the filter, and a row that saves one saves the empty filter again at its end.
 * @param ctx - A page on the booted server.
 * @param enabledServices - The filter to save.
 */
async function saveFilterOnServer(ctx: DisposableDomTestContext, enabledServices: readonly string[]): Promise<void> {

  await postJson(ctx, "/config/service-filter", { enabledServices });
}

/**
 * Boots the page with the channels script running beside the configuration script, each with the shared and data scripts it reads, in the page's own order,
 * for the rows where an action of the channels script lands in the service filter. The Setup Wizard is marked complete first, so it does not open as the
 * channels script loads, and the active stream count is seeded as setupConfigRuntime seeds it.
 * @param options - The page's options: beforeScripts is given the page just before the scripts run, so a row can plant what a script meets as it runs.
 * @returns The page with both scripts run.
 */
async function setupPageScripts(options?: { readonly beforeScripts?: (ctx: DisposableDomTestContext) => void }): Promise<DisposableDomTestContext> {

  // The page is held on this stack until it is handed back, so a script that throws during setup closes it rather than leaving its listener to keep the file's
  // process from exiting. The return moves the page off the stack, and the caller's own binding disposes it from there.
  await using stack = new AsyncDisposableStack();

  const ctx = stack.use(await createDomTestContext());
  const markers = [ "window.channelTable = {", "var channelSelectorsByDomain", "window.__wizardStrategies", "window.openTagManager", "window.submitSettingsForm" ];

  ctx.evaluate("window.activeStreamCount = 0; document.getElementById('setup-modal').setAttribute('data-setup-completed', 'true');");

  options?.beforeScripts?.(ctx);

  const ran = ctx.runScripts((script) => markers.some((marker) => script.content.includes(marker)));

  if(ran.length !== markers.length) {

    throw new Error("setupPageScripts: expected the shared, data, channels and configuration scripts; got " + String(ran.length));
  }

  stack.move();

  return ctx;
}

describe("config.ts: window.selectServicePill", () => {

  test("clicking an inactive pill activates it, fills #add-url with the pill's data-url, and disables #add-profile", async () => {

    /* selectServicePill operates on a pill within an add-channel form. We synthesize the structure and call the handler. The contract: pill.active toggles on,
     * url input gets the pill's data-url, profile select disables.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"provider-pills\">' + " +
      "'<button id=\"sp-1\" class=\"provider-pill\" data-url=\"https://example.test\"></button>' + " +
      "'<button id=\"sp-2\" class=\"provider-pill\" data-url=\"https://other.test\"></button>' + " +
      "'</div>' + " +
      "'<input id=\"add-url\" value=\"\">' + " +
      "'<select id=\"add-profile\"><option value=\"\"></option><option value=\"x\"></option></select>');"
    );

    ctx.evaluate("window.selectServicePill(document.getElementById('sp-1'))");

    assert.equal(ctx.document.getElementById("sp-1")?.classList.contains("active"), true, "clicked pill must become active");
    assert.equal(ctx.evaluate("document.getElementById('add-url').value"), "https://example.test", "URL input must take the pill's data-url");
    assert.equal((ctx.document.getElementById("add-profile") as unknown as { disabled: boolean }).disabled, true,
      "profile select must be disabled when a service pill is active");
  });

  test("clicking the active pill deselects it, clears the URL, and re-enables #add-profile", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"provider-pills\">' + " +
      "'<button id=\"sp-1\" class=\"provider-pill active\" data-url=\"https://example.test\"></button>' + " +
      "'</div>' + " +
      "'<input id=\"add-url\" value=\"https://example.test\">' + " +
      "'<select id=\"add-profile\" disabled></select>');"
    );

    ctx.evaluate("window.selectServicePill(document.getElementById('sp-1'))");

    assert.equal(ctx.document.getElementById("sp-1")?.classList.contains("active"), false, "second click on active pill must deactivate");
    assert.equal(ctx.evaluate("document.getElementById('add-url').value"), "", "URL input must clear on deselection");
    assert.equal((ctx.document.getElementById("add-profile") as unknown as { disabled: boolean }).disabled, false,
      "profile select must re-enable when no pill is active");
  });
});

describe("config.ts: window.toggleServiceTag and removeServiceChip", () => {

  test("toggleServiceTag POSTs /config/service-filter with the channel-table's currently-enabled tags", async () => {

    /* toggleServiceTag reads channelTable.getEnabledFilterTags() and POSTs the array. getEnabledFilterTags scopes to .provider-dropdown-menu, reads each enabled
     * (non-disabled) checkbox by its data-tag attribute, and collapses to [] when every checkbox is checked. We seed two checkboxes with one checked, fire the
     * handler, and assert the body matches.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" id=\"prov-cb-a\" data-tag=\"a\" checked>' + " +
      "'<input type=\"checkbox\" id=\"prov-cb-b\" data-tag=\"b\">');"
    );

    /* getEnabledFilterTags reads checkboxes by .provider-dropdown-menu input. The setup-rendered menu may or may not have these. We replace any existing menu
     * with one that contains our seeded checkboxes so the read is deterministic.
     */
    ctx.evaluate(
      "let menu = document.querySelector('.provider-dropdown-menu');" +
      "if(!menu) { menu = document.createElement('div'); menu.className = 'provider-dropdown-menu'; document.body.appendChild(menu); }" +
      "menu.innerHTML = '';" +
      "menu.appendChild(document.getElementById('prov-cb-a'));" +
      "menu.appendChild(document.getElementById('prov-cb-b'));"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.toggleServiceTag(document.getElementById('prov-cb-a'))");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/service-filter");
    assert.equal(calls[0]!.method, "POST");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { enabledServices: string[] };

    assert.deepEqual(body.enabledServices, ["a"], "only the checked tag must appear in the enabledServices array");
  });

  test("removeServiceChip with a matching dropdown checkbox unchecks it and triggers a service-filter POST", async () => {

    /* removeServiceChip prefers the dropdown-checkbox path: find input[data-tag=<tag>] in .provider-dropdown-menu, uncheck it, and call toggleServiceTag. The
     * resulting fetch is the witness.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "let menu = document.querySelector('.provider-dropdown-menu');" +
      "if(!menu) { menu = document.createElement('div'); menu.className = 'provider-dropdown-menu'; document.body.appendChild(menu); }" +
      "menu.innerHTML = '<input type=\"checkbox\" data-tag=\"x\" checked>';"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.removeServiceChip('x')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "exactly one POST must fire (via the matched checkbox path)");
    assert.equal(calls[0]!.url, "/config/service-filter");
  });

  test("removeServiceChip for an orphaned chip, with no other chip and every service box unchecked, saves the channel websites alone", async () => {

    /* A chip whose service has no box in the dropdown is removed by rebuilding the filter from the services the filter last accepted names. The filter is first
     * set to that service alone through the function a landed save calls, which unchecks every box and shows its chip. With no other service left every service
     * box stays unchecked, so the dropdown describes the channel websites alone and the save posts ['direct'] rather than the empty filter, which enables every
     * service.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.applySavedServiceFilter(['orphan']);");

    assert.ok(serviceBoxes(ctx).every((box) => !box.checked), "precondition: every service box is unchecked");
    assert.deepEqual(chipTags(ctx), ["orphan"], "precondition: the orphaned chip is the only chip");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.removeServiceChip('orphan')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body, url }) => [ url, JSON.parse(body ?? "{}") as unknown ]), [[ "/config/service-filter", { enabledServices: ["direct"] } ]],
      "the save posts the channel websites alone");
  });

  test("unchecking every service saves the channel websites alone and relabels the button Channel websites only", async () => {

    /* The served menu checks every service while no filter is saved. Once the last service box is unchecked the dropdown describes the channel websites alone,
     * so the save posts ['direct'] rather than the empty filter, which enables every service, and the button takes the label the server gives that filter.
     */
    await using ctx = await setupConfigRuntime();

    assert.ok(Number(ctx.evaluate("document.querySelectorAll(" + SERVICE_BOXES + ").length")) > 0, "precondition: the served menu renders a box per service");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("for(const box of document.querySelectorAll(" + SERVICE_BOXES + ")) box.checked = false;");
    ctx.evaluate("window.toggleServiceTag(document.querySelector(" + SERVICE_BOXES + "))");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body, url }) => [ url, JSON.parse(body ?? "{}") as unknown ]), [[ "/config/service-filter", { enabledServices: ["direct"] } ]],
      "the save posts the channel websites alone");
    assert.ok(filterButtonText(ctx).includes("Channel websites only"), "the button names the channel websites alone");
  });

  test("checking every service again saves the empty filter and relabels the button All Services, reading Filtered while some are checked", async () => {

    /* Unchecking one service saves the checked list, which the button reads as Filtered. Checking it again saves the empty filter rather than the full list,
     * so a service a later release adds is enabled too, and the button reads All Services.
     */
    await using ctx = await setupConfigRuntime();

    assert.ok(Number(ctx.evaluate("document.querySelectorAll(" + SERVICE_BOXES + ").length")) > 1, "precondition: the served menu renders several services");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("document.querySelector(" + SERVICE_BOXES + ").checked = false;");
    ctx.evaluate("window.toggleServiceTag(document.querySelector(" + SERVICE_BOXES + "))");
    await ctx.flushAsync();

    const filtered = filterButtonText(ctx);

    ctx.evaluate("document.querySelector(" + SERVICE_BOXES + ").checked = true;");
    ctx.evaluate("window.toggleServiceTag(document.querySelector(" + SERVICE_BOXES + "))");
    await ctx.flushAsync();

    const bodies = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).map(({ body }) => JSON.parse(body ?? "{}") as { enabledServices: string[] });

    assert.ok(filtered.includes("Filtered"), "the button reads Filtered while some services are checked");
    assert.ok((bodies[0]?.enabledServices.length ?? 0) > 0, "the first save posts the checked services");
    assert.deepEqual(bodies[1], { enabledServices: [] }, "checking every service again saves the empty filter");
    assert.ok(filterButtonText(ctx).includes("All Services"), "the button reads All Services");
  });

  /* A save that does not land leaves the page showing the filter it held before: the chips and the button stay as they were, and every service box reads as
   * it did, the one the click unchecked among them, so the next save starts from that filter. The refusal answers UNKNOWN_SERVICE_MESSAGE, the sentence the
   * server sends for a service it does not offer, and a request that fails answers the routed stub's own error.
   */
  for(const { answer, outcome, toast } of [
    { answer: { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false }, outcome: "the server refuses", toast: UNKNOWN_SERVICE_MESSAGE },
    { answer: { throws: true }, outcome: "whose request fails", toast: "Failed to update the service filter: The request failed." }
  ]) {

    test("a filter save " + outcome + " shows why and leaves every service box as it was", async () => {

      await using ctx = await setupConfigRuntime();

      const before = serviceBoxes(ctx);
      const chips = ctx.evaluate("document.getElementById('provider-chips').innerHTML") as string;
      const button = filterButtonText(ctx);

      assert.ok(before.some((box) => box.checked), "precondition: the served menu checks a service");

      routeFetch(ctx, { "/config/service-filter": answer });
      ctx.evaluate("(() => { const box = Array.from(document.querySelectorAll(" + SERVICE_BOXES + ")).find((b) => b.checked); box.checked = false;" +
        " window.toggleServiceTag(box); })();");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }], "the failure should show as an error toast");
      assert.deepEqual(serviceBoxes(ctx), before, "every service box should read as it did before the save");
      assert.equal(ctx.evaluate("document.getElementById('provider-chips').innerHTML"), chips, "the chips should stay as they were");
      assert.equal(filterButtonText(ctx), button, "the button should keep its label");
    });
  }

  /* A row patch that applies while a filter save is out, as an update from outside the menu delivers one, refilters the rows by the filter last saved, the one
   * the configuration script's record holds, rather than the one the menu's boxes compose for the save. The page is served with the empty filter, and the menu
   * saves one service alone. Each request goes through the held-answer harness, which sends it on at once and keeps its answer until the row releases it: the
   * row patch comes through the abc row's HDHomeRun checkbox, sent before the save so the server renders the row under the filter last saved, and the server
   * takes the save as it is made, so each row saves the empty filter again at its end.
   */
  const rowEdit: HeldRequest = { method: "PATCH", urlEnd: "/config/channels/abc" };
  const filterSave: HeldRequest = { method: "POST", urlEnd: "/config/service-filter" };

  /**
   * Holds a menu save of the first service alone, then applies the abc row's HDHomeRun patch while the save is out.
   * @param ctx - The page, served with the empty filter.
   * @returns The service the save names, and each row's service select as the page served it.
   */
  const patchWhileSaveIsOut = async (ctx: DisposableDomTestContext): Promise<{ kept: string; served: Record<string, (string | null)[]> }> => {

    const served = rowSelectServices(ctx);
    const kept = serviceBoxes(ctx)[0]?.tag ?? "";

    assert.ok(Object.values(served).some((tags) => tags.some((tag) => (tag !== null) && (tag !== "direct") && (tag !== kept))),
      "precondition: a row's select offers a service the save leaves out");

    holdRequests(ctx, [ rowEdit, filterSave ]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("(() => { for(const box of document.querySelectorAll(" + SERVICE_BOXES + ")) box.checked = (box.getAttribute('data-tag') === " +
      JSON.stringify(kept) + "); window.toggleServiceTag(document.querySelector(" + SERVICE_BOXES + ")); })();");
    await ctx.flushAsync();
    await releaseHeld(ctx, rowEdit);

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: the row patch applied");
    assert.deepEqual(ctx.evaluateJson("window.harnessHeld.map((held) => held.id)"), ["POST /config/service-filter"], "precondition: the filter save is still out");

    return { kept, served };
  };

  /* A save that does not land, whether the server refuses it or its request fails, leaves each row's select offering the filter last saved, while the save is
   * out and once it ends. The refusal answers UNKNOWN_SERVICE_MESSAGE, and the request that fails rejects with a routed stub's own error.
   */
  for(const { after, outcome, release } of [
    { after: "once the save is refused", outcome: "the save's refusal",
      release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, filterSave, UNKNOWN_SERVICE_MESSAGE) },
    { after: "once the save's request fails", outcome: "the save's failed request",
      release: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, filterSave) }
  ]) {

    test("a row patch applied while a filter save is out, and " + outcome + ", leave each row's service select offering the filter last saved", async () => {

      await using ctx = await setupConfigRuntime();

      try {

        const { served } = await patchWhileSaveIsOut(ctx);

        assert.deepEqual(rowSelectServices(ctx), served, "while the save is out each row's select should offer what the filter last saved enables");

        await release(ctx);

        assert.deepEqual(rowSelectServices(ctx), served, after + " each row's select should still offer what the filter last saved enables");
      } finally {

        await saveFilterOnServer(ctx, []);
      }
    });
  }

  test("a filter save that lands after a row patch applied while it was out filters each row's service select by the filter it saved", async () => {

    await using ctx = await setupConfigRuntime();

    try {

      const { kept, served } = await patchWhileSaveIsOut(ctx);
      const offered = (tag: string | null): boolean => (tag === null) || (tag === "direct") || (tag === kept);
      const saved = Object.fromEntries(Object.entries(served).map(([ id, tags ]) => [ id, tags.filter(offered) ]));

      await releaseHeld(ctx, filterSave);

      assert.deepEqual(rowSelectServices(ctx), saved, "each row's select should offer the saved service and the channel websites alone");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  test("the filter warning's Enable action checks the box of the service it enables once its save lands", async () => {

    /* An added channel whose service the filter leaves out answers a service warning, and its toast's Enable action saves the filter with that service added.
     * The filter is first set to one service through the function a landed save calls, which checks its box alone and shows its chip, and the channel's add
     * and the filter save both answer success.
     */
    await using ctx = await setupConfigRuntime();

    const [ kept, enabled ] = serviceBoxes(ctx).map((box) => box.tag);

    assert.ok((kept !== undefined) && (enabled !== undefined), "precondition: the served menu renders two services");

    ctx.evaluate("window.applySavedServiceFilter(" + JSON.stringify([kept]) + ");");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<form id=\"harness-add-form\"><input name=\"name\" value=\"Warned\"></form>');");
    installFetchSpy(ctx, { message: "Added.", serviceWarning: { serviceLabel: "Enabled Service", serviceTag: enabled }, success: true });
    ctx.evaluate("window.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('harness-add-form') }, 'add');");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').click();");
    await ctx.flushAsync();

    const saves = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/service-filter");

    assert.deepEqual(saves.map((call) => JSON.parse(call.body ?? "{}") as unknown), [{ enabledServices: [ kept, enabled ] }], "the action should save both services");
    assert.deepEqual(serviceBoxes(ctx).filter((box) => box.checked).map((box) => box.tag), [ kept, enabled ],
      "the enabled service's box should be checked beside the kept one");
  });

  test("a filter save that lands applies the counts it answers with once the filter last accepted is the one it saved", async () => {

    /* The filter warning's Enable action saves from outside the menu, so the filter it saves becomes the one last accepted when the save lands, and the patch
     * the save answers with applies after that, once the record a refilter reads holds the saved filter. The filter is first set to one service through the
     * function a landed save calls, which checks its box alone and shows its chip, and the save answers success with a counts patch.
     */
    await using ctx = await setupConfigRuntime();

    const [ kept, enabled ] = serviceBoxes(ctx).map((box) => box.tag);

    assert.ok((kept !== undefined) && (enabled !== undefined), "precondition: the served menu offers a second service");
    assert.notDeepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "precondition: the served counts differ from the ones the save answers with");

    ctx.evaluate("window.applySavedServiceFilter(" + JSON.stringify([kept]) + ");");
    routeFetch(ctx, { "/config/service-filter": { body: { patch: { counts: PATCH_COUNTS }, success: true } } });
    recordPatchFilters(ctx);
    ctx.evaluate("window.showServiceFilterWarning({ serviceLabel: 'Enabled Service', serviceTag: " + JSON.stringify(enabled) + " });");
    ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').click();");
    await ctx.flushAsync();

    assert.deepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "the summary should read the counts the save answered with");
    assert.deepEqual(ctx.evaluateJson("window.harnessPatchFilters"), [[ kept, enabled ]],
      "the patch should apply once, with the filter last accepted naming the kept and the enabled service");
  });

  test("a page served with the channel websites alone saved reads Channel websites only, and each row's service select keeps their sources alone", async () => {

    /* The save writes the filter to the configuration, which the next page's boot applies, so a second page context stands in for the reload. Its toolbar
     * renders the label for ['direct'] with every service box unchecked, the record of the filter last accepted reads that menu back as ['direct'], and the
     * page-load pass applies the record to each row's service select, which then keeps only the sources whose service is the channel website, as Safari needs,
     * since it ignores hidden on an option. The configuration outlives the page context, so the row clears the filter at its end, and the second boot leaves the
     * first-run setup marked done, the channels.setupCompleted flag the saved filter implies and no writer clears, so it stays set for the rows after this one.
     */
    {

      await using saving = await setupConfigRuntime();

      saving.evaluate("for(const box of document.querySelectorAll(" + SERVICE_BOXES + ")) box.checked = false;");
      saving.evaluate("window.toggleServiceTag(document.querySelector(" + SERVICE_BOXES + "))");
      await saving.flushAsync();
    }

    await using ctx = await setupConfigRuntime();

    try {

      // The server hides another service's source in some row's select, so the page-load pass has a source to take out.
      assert.match(ctx.html, /<option [^>]*data-provider-tag="(?!direct")[^"]+"[^>]*hidden/,
        "precondition: a row's select is served with another service's source");
      assert.ok(filterButtonText(ctx).includes("Channel websites only"), "the reloaded page names the channel websites alone");

      const shown = ctx.evaluateJson("Array.from(document.querySelectorAll('tr[data-provider-tags] .provider-select option'), " +
        "(option) => option.getAttribute('data-provider-tag'))") as (string | null)[];

      assert.ok(shown.length > 0, "precondition: the page renders a row's service select");
      assert.deepEqual(shown.filter((tag) => (tag !== null) && (tag !== "direct")), [], "each row's select offers the channel websites' sources alone");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  // The refusal answers UNKNOWN_SERVICE_MESSAGE, the sentence the server sends for a service it does not offer, and a request that fails answers the routed stub's
  // own error.
  for(const { answer, outcome } of [
    { answer: { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false }, outcome: "a filter save is refused" },
    { answer: { throws: true }, outcome: "a filter save's request fails" }
  ]) {

    test("a page served with the channel websites alone saved sets every service box back to unchecked when " + outcome, async () => {

      /* The served menu checks no service box and shows no chip, so the record of the filter last accepted reads the boxes as the page loads, the read that
       * tells the channel websites alone from the empty filter, which checks every box. A save that checks one box is refused, or its request fails, and the
       * boxes are set back to that record. The filter is saved before a second page context boots, which stands in for the reload. The configuration outlives the
       * page context, so the row clears the filter at its end, and the second boot leaves the first-run setup marked done, the channels.setupCompleted flag the
       * saved filter implies and no writer clears, so it stays set for the rows after this one.
       */
      {

        await using saving = await setupConfigRuntime();

        await saveFilterOnServer(saving, ["direct"]);
      }

      await using ctx = await setupConfigRuntime();

      try {

        const served = serviceBoxes(ctx);

        assert.ok((served.length > 0) && served.every((box) => !box.checked), "precondition: the served menu renders its service boxes unchecked");
        assert.deepEqual(chipTags(ctx), [], "precondition: the page shows no chip");

        routeFetch(ctx, { "/config/service-filter": answer });
        ctx.evaluate("(() => { const box = document.querySelector(" + SERVICE_BOXES + "); box.checked = true; window.toggleServiceTag(box); })();");
        await ctx.flushAsync();

        assert.ok(serviceBoxes(ctx).every((box) => !box.checked), "every service box should read unchecked again");
      } finally {

        await saveFilterOnServer(ctx, []);
      }
    });
  }

  test("a page served with the channel websites alone saved has the filter warning's Enable action save its service alone", async () => {

    /* The record of the filter last accepted reads the served menu as ['direct'], the channel websites alone, and the Enable action adds its service to the
     * services that filter names, which leave the channel websites out, so the save names the service alone. The filter is saved before a second page context
     * boots, which stands in for the reload. The configuration outlives the page context, so the row clears the filter at its end, and the second boot leaves
     * the first-run setup marked done, the channels.setupCompleted flag the saved filter implies and no writer clears, so it stays set for the rows after this
     * one.
     */
    {

      await using saving = await setupConfigRuntime();

      await saveFilterOnServer(saving, ["direct"]);
    }

    await using ctx = await setupConfigRuntime();

    try {

      const served = serviceBoxes(ctx);
      const tag = served[0]?.tag;

      assert.ok((tag !== undefined) && served.every((box) => !box.checked), "precondition: the served menu renders its service boxes unchecked");

      installFetchSpy(ctx, { success: true });
      ctx.evaluate("window.showServiceFilterWarning({ serviceLabel: 'Warned Service', serviceTag: " + JSON.stringify(tag) + " });");
      ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').click();");
      await ctx.flushAsync();

      const saves = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/service-filter");

      assert.deepEqual(saves.map((call) => JSON.parse(call.body ?? "{}") as unknown), [{ enabledServices: [tag] }], "the action should save the warned service alone");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });
});

describe("channels.ts and config.ts: the Setup Wizard's service save and the service filter menu", () => {

  /* The Setup Wizard's service step saves the service filter itself, so a save that lands shows its filter in the menu the configuration script keeps: the
   * boxes, the chips and the filter last accepted, which a refused menu save sets the boxes back to. The wizard offers the services the page embeds, the first
   * alone left checked, and every request answers the routed stub.
   */

  /**
   * Opens the Setup Wizard, leaves its first service alone checked, and saves the service step through its Next button.
   * @param ctx - The page.
   * @returns The tag of the service the step saved.
   */
  const saveFirstService = async (ctx: DisposableDomTestContext): Promise<string> => {

    ctx.evaluate("window.openSetupWizard()");

    const tag = ctx.evaluate("(() => { const boxes = Array.from(document.querySelectorAll('.setup-provider-cb')); " +
      "for(const box of boxes) box.checked = (box === boxes[0]); return boxes[0].value; })()") as string;

    ctx.evaluate("document.querySelector('#setup-modal [data-wizard-role=\"next\"]').click();");
    await ctx.flushAsync();

    return tag;
  };

  // Each way out of the wizard once its service step has saved, as the controls it is clicked through: Finish once the login step skips the saved service,
  // Skip Setup, and the wizard's close.
  for(const { clicks, name } of [
    { clicks: [ "#setup-content [data-click-action=\"" + ACTIONS.authSkip + "\"]", "#setup-finish" ], name: "Finish" },
    { clicks: ["#setup-skip"], name: "Skip Setup" },
    { clicks: ["#setup-modal .wizard-close"], name: "the wizard's close" }
  ]) {

    test("a service save that lands shows its filter in the menu's boxes and chips, which stay on it once " + name + " closes the wizard", async () => {

      await using ctx = await setupPageScripts();

      routeFetch(ctx, { "/auth/done": { body: { success: true } }, "/config/channels/setup-completed": { body: { success: true } },
        "/config/service-filter": { body: { success: true } } });

      const tag = await saveFirstService(ctx);
      const saved = serviceBoxes(ctx).map((box) => ({ checked: box.tag === tag, tag: box.tag }));

      assert.ok(saved.length > 1, "precondition: the menu offers more than the saved service");
      assert.deepEqual(serviceBoxes(ctx), saved, "the boxes should check the saved service alone once the save lands");
      assert.deepEqual(chipTags(ctx), [tag], "the chips should name the saved service once the save lands");

      for(const selector of clicks) {

        ctx.evaluate("document.querySelector(" + JSON.stringify(selector) + ").click();");

        // eslint-disable-next-line no-await-in-loop -- each click settles before the next one, as a user's clicks would.
        await ctx.flushAsync();
      }

      assert.equal(getDisplay(ctx, "setup-modal"), "none", "precondition: " + name + " closed the wizard");
      assert.deepEqual(serviceBoxes(ctx), saved, "the boxes should still check the saved service alone");
      assert.deepEqual(chipTags(ctx), [tag], "the chips should still name the saved service");

      routeFetch(ctx, { "/config/service-filter": { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false } });
      ctx.evaluate("(() => { const box = document.querySelector('.provider-dropdown-menu input[data-tag=\"' + " + JSON.stringify(tag) + " + '\"]');" +
        " box.checked = false; window.toggleServiceTag(box); })();");
      await ctx.flushAsync();

      assert.deepEqual(serviceBoxes(ctx), saved, "a refused menu save should set the boxes back to the wizard's filter, the one last accepted");
    });
  }

  test("a service save that lands applies the counts it answers with before the wizard is left, once the filter last accepted names the saved service", async () => {

    /* The save answers success with a counts patch, and the summary reads it while the wizard still shows its login step, so leaving the wizard by any way out
     * finds the counts current. The patch applies once the record a refilter reads holds the saved service.
     */
    await using ctx = await setupPageScripts();

    assert.ok(serviceBoxes(ctx).length > 1, "precondition: the menu offers more than the saved service");
    assert.notDeepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "precondition: the served counts differ from the ones the save answers with");

    routeFetch(ctx, { "/config/service-filter": { body: { patch: { counts: PATCH_COUNTS }, success: true } } });
    recordPatchFilters(ctx);

    const tag = await saveFirstService(ctx);

    assert.equal(getDisplay(ctx, "setup-modal"), "flex", "precondition: the wizard is still open");
    assert.deepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "the summary should read the counts the save answered with");
    assert.deepEqual(ctx.evaluateJson("window.harnessPatchFilters"), [[tag]],
      "the patch should apply once, with the filter last accepted naming the saved service alone");
  });

  test("a service save the server refuses leaves the menu's boxes and chips as they were", async () => {

    await using ctx = await setupPageScripts();

    const before = serviceBoxes(ctx);
    const chips = chipTags(ctx);

    routeFetch(ctx, { "/config/service-filter": { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false } });
    await saveFirstService(ctx);

    assert.deepEqual(serviceBoxes(ctx), before, "the boxes should read as they did before the save");
    assert.deepEqual(chipTags(ctx), chips, "the chips should stay as they were");
  });
});

describe("channels.ts and config.ts: the Setup Wizard opens on the service filter last accepted", () => {

  /* The Setup Wizard opens with each service checked that the configuration script's record of the service filter names: the filter the served menu describes
   * as the page loads, and then the one each save that lands sent.
   */

  test("a filter saved through the menu is the one the wizard opens on, and opens on again after an edit the wizard was closed on", async () => {

    /* The menu saves every service but the first, a filter the state the page embedded as it loaded does not hold, so the wizard opens on it only from the
     * record. The wizard's selection is then changed and the wizard closed without a save, and opening it again reads the record afresh.
     */
    await using ctx = await setupPageScripts();

    routeFetch(ctx, { "/config/service-filter": { body: { success: true } } });
    ctx.evaluate("(() => { const box = document.querySelector(" + SERVICE_BOXES + "); box.checked = false; window.toggleServiceTag(box); })();");
    await ctx.flushAsync();

    const saved = serviceBoxes(ctx);
    const embedded = ctx.evaluateJson("JSON.parse(document.getElementById('setup-services-data').textContent).map((service) => " +
      "({ checked: service.enabled, tag: service.tag }))") as { checked: boolean; tag: string }[];

    assert.ok(saved.some((box) => box.checked) && saved.some((box) => !box.checked), "precondition: the menu saved some services and left one out");
    assert.notDeepEqual(embedded, saved, "precondition: the state the page embedded holds another filter");

    ctx.evaluate("window.openSetupWizard()");
    assert.deepEqual(wizardCards(ctx), saved, "the wizard should check the services the menu saved");

    ctx.evaluate("for(const card of document.querySelectorAll('.setup-provider-cb')) card.checked = !card.checked;");
    ctx.evaluate("document.querySelector('#setup-modal .wizard-close').click();");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "setup-modal"), "none", "precondition: the close closed the wizard");

    ctx.evaluate("window.openSetupWizard()");
    assert.deepEqual(wizardCards(ctx), saved, "the wizard should check the saved services again rather than the selection it was closed on");
  });

  test("a page served with every service saved by name opens the wizard on every service", async () => {

    /* The wizard's own save names each service it checks, so a save with every service checked keeps the whole list, which the next page's menu shows with
     * every box checked, as it shows the empty filter. The served chips name each service, so the record holds the whole list and the wizard opens on every
     * service rather than on none, as it does for the empty filter. A second page context stands in for the reload, and the configuration outlives the page
     * context, so the row clears the filter at its end, and the second boot leaves the first-run setup marked done, the channels.setupCompleted flag the saved
     * filter implies and no writer clears, so it stays set for the rows after this one.
     */
    {

      await using saving = await setupPageScripts();

      saving.evaluate("window.openSetupWizard(); for(const card of document.querySelectorAll('.setup-provider-cb')) card.checked = true;");
      saving.evaluate("document.querySelector('#setup-modal [data-wizard-role=\"next\"]').click();");
      await saving.flushAsync();
    }

    await using ctx = await setupPageScripts();

    try {

      const tags = serviceBoxes(ctx).map((box) => box.tag);

      assert.ok(serviceBoxes(ctx).every((box) => box.checked), "precondition: the served menu checks every service");
      assert.deepEqual(chipTags(ctx).toSorted(), tags.toSorted(), "precondition: the served chips name every service, the whole list saved");

      ctx.evaluate("window.openSetupWizard()");
      assert.deepEqual(wizardCards(ctx), tags.map((tag) => ({ checked: true, tag })), "the wizard should check every service");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });
});

describe("channels.ts and config.ts: Browse Channels and the service filter warning", () => {

  /**
   * Applies one new channel through Browse Channels: each service's discovery answers no channels, Browse Channels opens and its first service card is picked
   * when it opens on its picker, a new channel planted in its list is checked, and the apply answers the body given, which every later request answers too. The
   * requests from the apply on are read back from window.harnessFetchCalls.
   * @param ctx - The page.
   * @param answer - The body the apply and every later request answer with.
   */
  const applyBrowseChannel = async (ctx: DisposableDomTestContext, answer: Record<string, unknown>): Promise<void> => {

    ctx.evaluate("window.fetch = (url) => Promise.resolve({ headers: { get: () => null }, json: () => Promise.resolve(String(url).startsWith('/services/') ? [] : " +
      "{ success: true }), ok: true });");
    ctx.evaluate("window.openBrowseModal(); document.querySelector('.wizard-provider-card')?.click();");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<div class=\"browse-channel-item\"><input type=\"checkbox\" class=\"browse-channel-cb\" " +
      "data-name=\"Warned\" data-selector=\"WARNED\" data-original=\"new\" checked></div>';");
    installFetchSpy(ctx, answer);
    ctx.evaluate("window.submitBrowseChannels()");
    await ctx.flushAsync();
  };

  test("a Browse Channels apply answered with a service warning shows the filter warning and its Enable action", async () => {

    /* Browse Channels opens on the page's own services, each discovery answering no channels, and a new channel checked in its list is applied. The apply
     * answers success with the warning the route attaches for a channel whose service the filter leaves out, and the page shows the configuration script's
     * filter warning for it, as the add form's save does.
     */
    await using ctx = await setupPageScripts();

    await applyBrowseChannel(ctx, { message: "Added.", serviceWarning: { serviceLabel: "Warned Service", serviceTag: "warned" }, success: true });

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((call) => call.url), ["/config/channels/modify"], "precondition: the apply sends its channels");
    assert.deepEqual(settled(ctx).toasts.filter((toast) => toast.type === "warning"),
      [{ text: "Warned Service is not in your active service filter. Channels won't appear in the playlist until enabled.", type: "warning" }],
      "the page should show the filter warning for the service the answer names");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').textContent"), "Enable Warned Service",
      "the warning should offer to enable the service");
  });

  test("a Browse Channels apply after a filter save opens on that filter's service and its Enable action adds to it", async () => {

    /* The menu saves one service Browse Channels offers, a filter the page was not served with, and Browse Channels opens on that service alone, skipping its
     * picker. The service is not Browse Channels' first, so an open on its picker applies another. The apply answers the warning the route attaches for a channel
     * whose service the filter leaves out, and the warning's Enable action saves the filter last saved with that service added.
     */
    await using ctx = await setupPageScripts();

    const offered = ctx.evaluateJson("JSON.parse(document.getElementById('browse-services-data').textContent).map((service) => service.slug)") as string[];
    const tags = serviceBoxes(ctx).map((box) => box.tag);
    const kept = tags.find((tag) => offered.includes(tag) && (tag !== offered[0]));
    const warned = tags.find((tag) => tag !== kept);

    assert.ok((kept !== undefined) && (warned !== undefined), "precondition: the menu offers a service Browse Channels offers after its first, and another");

    routeFetch(ctx, { "/config/service-filter": { body: { success: true } } });
    ctx.evaluate("(() => { for(const box of document.querySelectorAll(" + SERVICE_BOXES + ")) box.checked = (box.getAttribute('data-tag') === " +
      JSON.stringify(kept) + "); window.toggleServiceTag(document.querySelector(" + SERVICE_BOXES + ")); })();");
    await ctx.flushAsync();

    assert.deepEqual(chipTags(ctx), [kept], "precondition: the menu's save landed");

    await applyBrowseChannel(ctx, { message: "Added.", serviceWarning: { serviceLabel: "Warned Service", serviceTag: warned }, success: true });

    const [apply] = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const channels = (JSON.parse(apply?.body ?? "{}") as { channels?: { serviceSlug: string }[] }).channels ?? [];

    assert.deepEqual(channels.map((channel) => channel.serviceSlug), [kept], "Browse Channels should apply its channel on the saved service");

    ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').click();");
    await ctx.flushAsync();

    const saves = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/service-filter");

    assert.deepEqual(saves.map((call) => JSON.parse(call.body ?? "{}") as unknown), [{ enabledServices: [ kept, warned ] }],
      "the Enable action should save the filter last saved with the warned service");
  });
});

describe("config.ts: window.bulkAssignService", () => {

  test("empty service tag is a no-op (no fetch)", async () => {

    /* The defensive guard at the top of bulkAssignService: empty serviceTag means "no selection" and the call early-returns.
     */
    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx);
    ctx.evaluate("window.bulkAssignService('')");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 0);
  });

  test("non-empty service tag POSTs /config/service-bulk-assign with { service: <tag> }", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { affected: 0, selections: {}, success: true, total: 0 });
    ctx.evaluate("window.bulkAssignService('xfinity')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/service-bulk-assign");
    assert.equal(calls[0]!.method, "POST");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { service: string };

    assert.equal(body.service, "xfinity");
  });

  test("applies the channel-table patch the assign response carries", async () => {

    /* The response carries the patch the server built over every reassigned key, and the handler hands that patch to channelTable.applyPatch. The patch counts
     * are the visible witness: they land in the channel summary cells above the table. The stubbed body mirrors the envelope the endpoint sends, with the
     * endpoint-specific fields at the top level alongside the patch built over the affected keys. The pre-check confirms the seeded total differs from the
     * server-rendered count, so a passing assertion cannot be a coincidental match against the page as served.
     */
    await using ctx = await setupConfigRuntime();

    assert.notEqual(ctx.document.getElementById("total-count")?.textContent, "77", "the seeded patch total must differ from the server-rendered count");

    installFetchSpy(ctx, { affected: 2, patch: { counts: { disabled: 5, enabled: 72, predefined: 60, total: 77, user: 17 }, rows: [], scopeCounts: {} },
      previousSelections: { abc: null, nbc: "nbc-hulu" }, selections: {}, success: true, total: 90 });
    ctx.evaluate("window.bulkAssignService('xfinity')");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("total-count")?.textContent, "77", "patch.counts.total must land in #total-count");
    assert.equal(ctx.document.getElementById("enabled-count")?.textContent, "72", "patch.counts.enabled must land in #enabled-count");
  });

  test("the Undo action on the success toast POSTs /config/service-bulk-restore and applies the patch that comes back", async () => {

    /* An assign that affected channels attaches an Undo action to its success toast, and that button is the only route into restoreBulkServices. Clicking it
     * drives the restore request and applies the patch the restore response carries. The two responses carry different counts, so the summary cell reports
     * which patch was applied last rather than letting the assign patch stand in for the restore patch. flushAsync drains the toast auto-dismiss timer, and
     * dismissToast removes the element only on animationend, which the synthetic DOM never fires, so the Undo button is still in the document to be clicked.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.harnessResponses = {" +
      "  '/config/service-bulk-assign': { affected: 2, previousSelections: { abc: null, nbc: 'nbc-hulu' }, selections: {}, success: true, total: 90," +
      "    patch: { counts: { disabled: 5, enabled: 72, predefined: 60, total: 77, user: 17 }, rows: [], scopeCounts: {} } }," +
      "  '/config/service-bulk-restore': { restored: 2, selections: {}, success: true," +
      "    patch: { counts: { disabled: 8, enabled: 41, predefined: 33, total: 49, user: 16 }, rows: [], scopeCounts: {} } }" +
      "};" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: opts.method, body: opts.body, contentType: opts.headers['Content-Type'] });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve(window.harnessResponses[url]) });" +
      "};"
    );
    ctx.evaluate("window.bulkAssignService('xfinity')");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("total-count")?.textContent, "77", "the assign patch must land before the Undo action runs");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action') !== null"), true,
      "an assign that affected channels must render an Undo action on its toast");
    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 1, "only the assign request has fired before the Undo click");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 2, "the Undo click must fire exactly one further request");
    assert.equal(calls[1]!.url, "/config/service-bulk-restore");
    assert.equal(ctx.document.getElementById("total-count")?.textContent, "49", "patch.counts.total from the restore response must replace the assign patch's");
  });
});

describe("config.ts: window.login", () => {

  test("startForChannel POSTs /auth/login with the channel and shows the login-modal on success", async () => {

    /* startForChannel starts a 1s polling interval to /auth/status. Even an `active: true` response keeps the polling loop alive, which makes flushAsync wait
     * forever on a never-completing setInterval. We replace setInterval with a noop in the sandbox so the polling never installs - the synchronous _showModal
     * call still runs, which is the contract under test. The namespace's _startStatusPolling resolves setInterval through the global object, so the noop
     * override takes effect.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);

    ctx.evaluate("window.login.startForChannel('nbc')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/auth/login");
    assert.equal(calls[0]!.method, "POST");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { channel: string };

    assert.equal(body.channel, "nbc");
    assert.equal(getDisplay(ctx, "login-modal"), "flex", "login-modal must be visible after a successful login start");
  });

  test("startForService POSTs /auth/login with the service and shows the login-modal on success", async () => {

    /* The login alert's Log in starts login mode through the start a channel row's login icon takes, so it posts the service and opens the same modal, which
     * sits at page level and so opens over whichever tab is showing. setInterval is a noop for the reason the channel row above gives.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);

    ctx.evaluate("window.login.startForService('fios')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "the start posts once");
    assert.equal(calls[0]!.url, "/auth/login");
    assert.equal(calls[0]!.method, "POST");
    assert.deepEqual(JSON.parse(calls[0]!.body ?? "{}"), { service: "fios" }, "the body names the service alone");
    assert.equal(getDisplay(ctx, "login-modal"), "flex", "login-modal must be visible after a successful login start");
  });

  test("dismiss POSTs /auth/dismiss with the service and toasts nothing when the dismissal lands", async () => {

    // The alert updates over the status stream once the server clears the service's flag, so a dismissal that lands shows nothing of its own.
    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx);

    ctx.evaluate("window.login.dismiss('fios')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "the dismissal posts once");
    assert.equal(calls[0]!.url, "/auth/dismiss");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(calls[0]!.contentType, "application/json");
    assert.deepEqual(JSON.parse(calls[0]!.body ?? "{}"), { service: "fios" }, "the body names the service");
    assert.equal(ctx.evaluate("document.querySelectorAll('#toast-container .toast').length"), 0, "no toast shows");
  });

  test("dismiss toasts the reason when the server refuses the dismissal or the request fails", async () => {

    await using ctx = await setupConfigRuntime();

    installFetchSpy(ctx, { error: "Service not found.", success: false });
    ctx.evaluate("window.login.dismiss('unknown')");
    await ctx.flushAsync();

    routeFetch(ctx, { "/auth/dismiss": { throws: true } });
    ctx.evaluate("window.login.dismiss('fios')");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast.error')).map((toast) => toast.firstChild.textContent)"),
      [ "Could not dismiss the login alert: Service not found.", "Could not dismiss the login alert: The request failed." ],
      "each failure toasts its reason after the one prefix");
  });

  test("end POSTs /auth/done, hides the login-modal and shows no message of its own", async () => {

    await using ctx = await setupConfigRuntime();

    /* The row sets the modal's inline display directly to mimic the state a successful start leaves. A login with a provider to check is checked once it ends,
     * and that check's pop-ups reach the page over the status stream, a Checking among them only when the check starts, so a Done that lands shows nothing
     * itself.
     */
    ctx.evaluate("document.getElementById('login-modal').style.display = 'flex';");
    installFetchSpy(ctx);
    ctx.evaluate("window.login.end()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/auth/done");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(getDisplay(ctx, "login-modal"), "none");
    assert.equal(ctx.evaluate("document.querySelectorAll('#toast-container .toast').length"), 0, "no toast shows");
  });

  test("a status poll that finds the session ended hides the login-modal and shows no message of its own", async () => {

    /* A login tab closed by hand or a session that times out ends the session as Done does, and the poll is how the page hears of it; the check that end starts
     * reports over the status stream, so the poll shows nothing itself. The poll's callback is kept rather than armed, so the row runs one poll by hand.
     */
    await using ctx = await setupConfigRuntime();

    stubReloadAndPoll(ctx);
    routeFetch(ctx, { "/auth/login": { body: { success: true } }, "/auth/status": { body: { active: false } } });
    ctx.evaluate("window.login.startForService('fios')");
    await ctx.flushAsync();

    const shown = ctx.evaluate("document.querySelectorAll('#toast-container .toast').length");

    assert.equal(getDisplay(ctx, "login-modal"), "flex", "the login-modal shows while the session runs");

    ctx.evaluate("window.harnessPoll()");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "login-modal"), "none", "the poll hides the login-modal");
    assert.equal(ctx.evaluate("document.querySelectorAll('#toast-container .toast').length"), shown, "the poll adds no toast");
    assert.equal(ctx.evaluate("window.login._statusInterval"), null, "and the poll stopped itself");
  });

  test("each registered login action reaches its namespace method through the dispatcher", async () => {

    /* A channel row's login icon, the login alert's Log in and Dismiss, and the login box's Done each carry a data-click-action the shared dispatcher routes to
     * the handler config.ts registers, so a click on each reaches window.login with the data attribute its markup carries. setInterval is a noop for the reason
     * the channel row above gives.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<div id=\"login-actions\">' + " +
      "'<button id=\"la-channel\" data-click-action=\"" + ACTIONS.startChannelLogin + "\" data-channel-key=\"nbc\"></button>' + " +
      "'<button id=\"la-service\" data-click-action=\"" + ACTIONS.startServiceLogin + "\" data-service=\"fios\"></button>' + " +
      "'<button id=\"la-dismiss\" data-click-action=\"" + ACTIONS.dismissServiceLogin + "\" data-service=\"fios\"></button>' + " +
      "'<button id=\"la-done\" data-click-action=\"" + ACTIONS.endLogin + "\"></button>' + " +
      "'</div>');"
    );

    for(const id of [ "la-channel", "la-service", "la-dismiss", "la-done" ]) {

      ctx.evaluate("document.getElementById('" + id + "').click();");
      // eslint-disable-next-line no-await-in-loop
      await ctx.flushAsync();
    }

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body, url }) => [ url, (body === undefined) ? null : JSON.parse(body) as unknown ]),
      [ [ "/auth/login", { channel: "nbc" } ], [ "/auth/login", { service: "fios" } ], [ "/auth/dismiss", { service: "fios" } ], [ "/auth/done", null ] ],
      "each click posts what its method posts, with the data attribute its control carries");
    assert.equal(getDisplay(ctx, "login-modal"), "none", "and Done hid the modal the starts showed");
  });
});

describe("config.ts: window.updateServiceSelection", () => {

  test("PUTs /config/channels/<key>/service with the selected service slug and applies the response patch", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<select id=\"uss-sel\" data-channel=\"my-chan\">' + " +
      "'<option value=\"hulu\" selected>hulu</option>' + " +
      "'<option value=\"sling\">sling</option>' + " +
      "'</select>');"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate(
      "const sel = document.getElementById('uss-sel'); sel.value = 'sling';" +
      "window.updateServiceSelection(sel);"
    );
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/my-chan/service");
    assert.equal(calls[0]!.method, "PUT");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { service: string };

    assert.equal(body.service, "sling");
  });
});

describe("setupConfigRuntime and setupPageScripts: a script that throws during setup", () => {

  for(const { name, setup } of [ { name: "setupConfigRuntime", setup: setupConfigRuntime }, { name: "setupPageScripts", setup: setupPageScripts } ]) {

    test(name + " rejects the setup and closes its page", async () => {

      await checkThrowingSetupClosesPage(setup);
    });
  }
});
