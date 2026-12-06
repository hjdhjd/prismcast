/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services-and-login.test.ts: DOM-runtime coverage for the services and login of the page's Services and login modules (src/webui/services/, src/webui/system/):
 * the service pills, the service list's saves and the link above the channel table, a channel's service selection, and the login. The harness and the guidance for
 * adding tests sit in config-runtime.helpers.ts. The rows where an action of the Setup Wizard or Browse lands in the service list run those modules beside them, as
 * the page does, and a describe of its own holds that each harness this suite boots closes its page when a script throws during setup.
 */

import type { CapturedFetchCall, HeldRequest } from "./config-runtime.helpers.ts";
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { SERVICE_BOXES, answerListSaves, dialogOpen, excludeFromHdhr, failHeld, holdActionDismissal, holdRequests, installFetchSpy, installSettleRig, openEditForm,
  releaseHeld, routeFetch, rowHdhrRendered, runSettle, settled, showChannelsTab } = await import("./config-runtime.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/kit/clientActions.shared.ts");
const { UNKNOWN_SERVICE_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/service.ts");
const { checkThrowingSetupClosesPage, openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { postJson } = await import("../../../helpers/integration.helpers.ts");
const { renderLoginAlert } = await import("../../../../src/routes/root/loginAlert.ts");

// The counts a row's list save answers with in its patch, and the summary line's text for each count once the patch applies, keyed by the element's id.
const PATCH_COUNTS = { disabled: 3, enabled: 4, predefined: 5, total: 7, user: 2 };
const PATCHED_SUMMARY = { "disabled-count": "3", "enabled-count": "4", "predefined-count": "5", "total-count": "7", "user-count": ", 2 user" };

// The link's icons and the warning toast's action, as script expressions.
const LINK_ICONS = "document.querySelector('#services-link-row .services-link-icons')";
const WARNING_ACTION = "document.querySelector('#toast-container .toast.warning .toast-action')";

/**
 * Reads the Services tab's service boxes, each as its tag and whether it is checked, in the tab's order.
 * @param ctx - The page.
 * @returns The boxes.
 */
function serviceBoxes(ctx: DisposableDomTestContext): { checked: boolean; tag: string }[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll(" + SERVICE_BOXES + "), (box) => ({ checked: box.checked, tag: box.closest('.service-row')" +
    ".getAttribute('data-tag') }))") as { checked: boolean; tag: string }[];
}

/**
 * Checks or unchecks a service's box on the Services tab through the page's delegated dispatcher.
 * @param ctx - The page.
 * @param tag - The service tag.
 * @param checked - Whether the box ends checked.
 */
function setServiceBox(ctx: DisposableDomTestContext, tag: string, checked: boolean): void {

  ctx.evaluate("(() => { const box = document.querySelector('#channels-subtab-services .service-row[data-tag=\"" + tag + "\"] .service-box'); box.checked = " +
    String(checked) + "; box.dispatchEvent(new Event('change', { bubbles: true })); })();");
}

/**
 * Presses Save My Order on the Services tab, which a page served with no list shows.
 * @param ctx - The page.
 */
function saveMyOrder(ctx: DisposableDomTestContext): void {

  ctx.evaluate("document.querySelector('#channels-subtab-services .services-save').click();");
}

/**
 * Reads each channel row as the page shows it, keyed by the row's id: whether it hides or dims, what its Sources cell says, and the cell's label, which names each source
 * the walk holds. The cell reads as its head's name, then "›" and each icon's name in order, comma-joined, and any count past them, each icon named by its title, which
 * the icon pass draws, or by its text before the pass runs. A cell with no source reads its words for that, and a badge's text follows.
 * @param ctx - The page.
 * @returns Each row's state.
 */
function rowSources(ctx: DisposableDomTestContext): Record<string, { cell: string; dimmed: boolean; hidden: boolean; label: string }> {

  return ctx.evaluateJson("Object.fromEntries(Array.from(document.querySelectorAll('tr[id^=\"display-row-\"]'), (row) => { " +
    "const cell = row.querySelector('.sources-cell'); " +
    "const nameOf = (span) => { const titled = span.querySelector('[title]'); return titled ? titled.getAttribute('title') : span.textContent; }; " +
    "const names = Array.from(cell.querySelectorAll('.provider-display'), nameOf); " +
    "const count = cell.querySelector('.sources-cell-icons > .sources-cell-more'); const badge = cell.querySelector('.badge'); " +
    "const text = ((names.length > 0) ? names[0] : (cell.querySelector('.no-provider-label')?.textContent ?? '')) + " +
    "((names.length > 1) ? ' › ' + names.slice(1).join(', ') : '') + " +
    "(count ? ' ' + count.textContent : '') + (badge ? ' ' + badge.textContent : ''); " +
    "return [ row.id, { cell: text, dimmed: row.classList.contains('channel-sources-off'), " +
    "hidden: row.classList.contains('channel-unavailable'), label: cell.getAttribute('aria-label') } ]; }))") as
    Record<string, { cell: string; dimmed: boolean; hidden: boolean; label: string }>;
}

/**
 * Reads the Setup Wizard's service rows but Channel Website's, each as its tag and whether it is checked, the ranked rows first in their order.
 * @param ctx - The page.
 * @returns The cards.
 */
function wizardCards(ctx: DisposableDomTestContext): { checked: boolean; tag: string }[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll('#setup-service-list .service-row:not([data-tag=\"direct\"])'), (row) => " +
    "({ checked: row.querySelector('.service-box').checked, tag: row.getAttribute('data-tag') }))") as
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
 * Records, each time a patch applies, the list last accepted as the Services tab's reader answers it at that moment, which shows the patch applied after the
 * record took the list its answer holds. The lists are read back from window.harnessPatchFilters.
 * @param ctx - The page.
 */
function recordPatchFilters(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const applyPatch = window.harnessExports.channelTable.applyPatch; window.harnessPatchFilters = [];" +
    " window.harnessExports.channelTable.applyPatch = (patch) => { window.harnessPatchFilters.push(window.harnessExports.readSavedServiceOrder());" +
    " applyPatch.call(window.harnessExports.channelTable, patch); };" +
    " })();");
}

/**
 * Saves a service list through the booted server's own route, from the test process. The configuration outlives a page context, so the next page boots served
 * with the list, and a row that saves one saves the empty list again at its end.
 * @param ctx - A page on the booted server.
 * @param services - The list to save.
 */
async function saveFilterOnServer(ctx: DisposableDomTestContext, services: readonly string[]): Promise<void> {

  await postJson(ctx, "/config/service-order", { services });
}

/**
 * Saves a list of the services a first page offers first, ahead of the page a row boots, which is then served with it.
 * @param count - How many of the offered services the list names, after Channel Website.
 * @returns The tag of the first service it names.
 */
async function saveFirstOffered(count: number): Promise<string> {

  await using saving = await openLandingPage();

  const tags = serviceBoxes(saving).map((box) => box.tag).slice(0, count);

  await saveFilterOnServer(saving, [ "direct", ...tags ]);

  return tags[0] ?? "";
}

describe("channels/addForm: selectServicePill", () => {

  test("clicking an inactive pill activates it, fills #add-url with the pill's data-url, and disables #add-profile", async () => {

    /* selectServicePill operates on a pill within an add-channel form. We synthesize the structure and call the handler. The contract: pill.active toggles on,
     * url input gets the pill's data-url, profile select disables.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"provider-pills\">' + " +
      "'<button id=\"sp-1\" class=\"provider-pill\" data-url=\"https://example.test\"></button>' + " +
      "'<button id=\"sp-2\" class=\"provider-pill\" data-url=\"https://other.test\"></button>' + " +
      "'</div>' + " +
      "'<input id=\"add-url\" value=\"\">' + " +
      "'<select id=\"add-profile\"><option value=\"\"></option><option value=\"x\"></option></select>');"
    );

    ctx.evaluate("window.harnessExports.selectServicePill(document.getElementById('sp-1'))");

    assert.equal(ctx.document.getElementById("sp-1")?.classList.contains("active"), true, "clicked pill must become active");
    assert.equal(ctx.evaluate("document.getElementById('add-url').value"), "https://example.test", "URL input must take the pill's data-url");
    assert.equal((ctx.document.getElementById("add-profile") as unknown as { disabled: boolean }).disabled, true,
      "profile select must be disabled when a service pill is active");
  });

  test("clicking the active pill deselects it, clears the URL, and re-enables #add-profile", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"provider-pills\">' + " +
      "'<button id=\"sp-1\" class=\"provider-pill active\" data-url=\"https://example.test\"></button>' + " +
      "'</div>' + " +
      "'<input id=\"add-url\" value=\"https://example.test\">' + " +
      "'<select id=\"add-profile\" disabled></select>');"
    );

    ctx.evaluate("window.harnessExports.selectServicePill(document.getElementById('sp-1'))");

    assert.equal(ctx.document.getElementById("sp-1")?.classList.contains("active"), false, "second click on active pill must deactivate");
    assert.equal(ctx.evaluate("document.getElementById('add-url').value"), "", "URL input must clear on deselection");
    assert.equal((ctx.document.getElementById("add-profile") as unknown as { disabled: boolean }).disabled, false,
      "profile select must re-enable when no pill is active");
  });
});

describe("services/saveQueue: the service list's saves through the Services tab", () => {

  test("taking the last service off a saved list saves the channel websites alone, and the link shows the globe alone", async () => {

    /* A list holds Channel Website whatever else it names, so unchecking the one other service it names saves ['direct'] rather than the empty list, which means a
     * user has not chosen, and the link the answer carries draws the one icon the channel websites have.
     */
    const tag = await saveFirstOffered(1);

    await using ctx = await openLandingPage();

    try {

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag ], "precondition: the page is served with the list");

      setServiceBox(ctx, tag, false);
      await ctx.flushAsync();

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), ["direct"], "the save leaves the channel websites alone on the list");
      assert.equal(ctx.evaluate(LINK_ICONS + ".querySelectorAll('.provider-display').length"), 0, "the link shows no service's icon");
      assert.equal(ctx.evaluate(LINK_ICONS + ".querySelectorAll('.provider-generic-icon svg').length"), 1, "and the globe");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  /* A save that does not land leaves the page showing the list it held before: the link stays as it was, and every service box reads as it did, the one the click
   * unchecked among them, so the next save starts from that list. The refusal answers UNKNOWN_SERVICE_MESSAGE, the sentence the server sends for a service it does not
   * offer, and a request that fails answers the routed stub's own error.
   */
  for(const { answer, outcome, toast } of [
    { answer: { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false }, outcome: "the server refuses",
      toast: "Failed to save your services: " + UNKNOWN_SERVICE_MESSAGE },
    { answer: { throws: true }, outcome: "whose request fails", toast: "Failed to save your services: The request failed." }
  ]) {

    test("a list save " + outcome + " shows why and leaves every service box and the link as they were", async () => {

      const tag = await saveFirstOffered(1);

      await using ctx = await openLandingPage();

      try {

        // The icons' start-up runs this pass as the page loads, and a failed save runs it again over the panel it puts back.
        ctx.evaluate("window.harnessExports.processServiceDisplays();");

        const before = serviceBoxes(ctx);
        const link = ctx.evaluate("document.getElementById('services-link-row').innerHTML") as string;

        assert.ok(before.some((box) => box.checked), "precondition: the served list checks a service");

        routeFetch(ctx, { "/config/service-order": answer });
        setServiceBox(ctx, tag, false);
        await ctx.flushAsync();

        assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }], "the failure should show as an error toast");
        assert.deepEqual(serviceBoxes(ctx), before, "every service box should read as it did before the save");
        assert.equal(ctx.evaluate("document.getElementById('services-link-row').innerHTML"), link, "the link should stay as it was");
        assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag ], "the record should keep the list last accepted");
      } finally {

        await saveFilterOnServer(ctx, []);
      }
    });
  }

  /* A row patch that applies while a list save is out, as an update from outside the tab delivers one, refilters the rows by the list last saved, the one the
   * Services tab's record holds, rather than the one the tab's rows compose for the save. The page is served with no list, and Save My Order saves one service
   * beside the channel websites. Each request goes through the held-answer harness, which sends it on at once and keeps its answer until the row releases it: the row
   * patch comes through the abc row's HDHomeRun checkbox, sent before the save so the server renders the row under the list last saved, and the server takes the save
   * as it is made, so each row clears the list at its end.
   */
  const rowEdit: HeldRequest = { method: "PATCH", urlEnd: "/config/channels/abc" };
  const filterSave: HeldRequest = { method: "POST", urlEnd: "/config/service-order" };

  /**
   * Holds a Save My Order of the first service beside the channel websites, then applies the abc row's HDHomeRun patch while the save is out.
   * @param ctx - The page, served with no list.
   * @returns Each row as the page served it.
   */
  const patchWhileSaveIsOut = async (ctx: DisposableDomTestContext): Promise<ReturnType<typeof rowSources>> => {

    const served = rowSources(ctx);
    const kept = serviceBoxes(ctx)[0]?.tag ?? "";

    holdRequests(ctx, [ rowEdit, filterSave ]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    setServiceBox(ctx, kept, true);
    saveMyOrder(ctx);
    await ctx.flushAsync();
    await releaseHeld(ctx, rowEdit);

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: the row patch applied");
    assert.deepEqual(ctx.evaluateJson("window.harnessHeld.map((held) => held.id)"), ["POST /config/service-order"], "precondition: the list save is still out");

    return served;
  };

  /* A save that does not land, whether the server refuses it or its request fails, leaves each row as the server last rendered it, while the save is out and once it
   * ends, because the rows move only with an answer's patch. The refusal answers UNKNOWN_SERVICE_MESSAGE, and the request that fails rejects with a routed stub's own
   * error.
   */
  for(const { after, outcome, release } of [
    { after: "once the save is refused", outcome: "the save's refusal",
      release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, filterSave, UNKNOWN_SERVICE_MESSAGE) },
    { after: "once the save's request fails", outcome: "the save's failed request",
      release: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, filterSave) }
  ]) {

    test("a row patch applied while a list save is out, and " + outcome + ", leave each row as the list last saved renders it", async () => {

      await using ctx = await openLandingPage();

      try {

        const served = await patchWhileSaveIsOut(ctx);

        assert.deepEqual(rowSources(ctx), served, "while the save is out each row should read as the list last saved renders it");

        await release(ctx);

        assert.deepEqual(rowSources(ctx), served, after + " each row should still read as the list last saved renders it");
      } finally {

        await saveFilterOnServer(ctx, []);
      }
    });
  }

  test("a list save that lands after a row patch applied while it was out leaves each row as a page served with that list renders it", async () => {

    // The page holds no pass over the rows, so what a save's patch carries is all that moves them, and a reload is what they have to read as.
    await using ctx = await openLandingPage();

    try {

      const served = await patchWhileSaveIsOut(ctx);

      await releaseHeld(ctx, filterSave);

      const landed = rowSources(ctx);

      assert.notDeepEqual(landed, served, "precondition: the save moved rows");

      await using reloaded = await openLandingPage();

      assert.deepEqual(landed, rowSources(reloaded), "each row should read as the server renders it for the list saved");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  test("an added channel's warning says the service is off the list, and its Add action appends it to the list's end, keeping the rest in their order", async () => {

    /* An added channel whose service the list leaves out answers a service warning, and its toast's action saves the list with that service at its end, Channel Website
     * in its place. The page is served with the list, the add's answer is stubbed, and the save goes to the server, so its panel and link land as a real save's do.
     */
    const tag = await saveFirstOffered(1);

    await using ctx = await openLandingPage();

    try {

      const warned = serviceBoxes(ctx).find((box) => !box.checked)?.tag;

      assert.ok(warned !== undefined, "precondition: the list leaves a service out");

      ctx.evaluate("(() => { const real = window.fetch; window.fetch = (url, opts) => ((url === '/config/channels') && (opts?.method === 'POST')) ? " +
        "Promise.resolve({ ok: true, json: () => Promise.resolve({ message: 'Added.', serviceWarning: { serviceLabel: 'Warned Service', serviceTag: " +
        JSON.stringify(warned) + " }, success: true }) }) : real(url, opts); })();");
      ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<form id=\"harness-add-form\"><input name=\"name\" value=\"Warned\"></form>');");
      holdActionDismissal(ctx);
      ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('harness-add-form') }, 'add');");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts.filter((toast) => toast.type === "warning"),
        [{ text: "Warned Service is not on your list, so PrismCast does not use it for this channel until you add it.", type: "warning" }]);
      assert.equal(ctx.evaluate(WARNING_ACTION + ".textContent"), "Add Warned Service", "the warning offers to add the service");

      ctx.evaluate(WARNING_ACTION + ".click();");
      await ctx.flushAsync();

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag, warned ],
        "the list ends on the warned service, the rest as they were");
      assert.equal(serviceBoxes(ctx).find((box) => box.tag === warned)?.checked, true, "the service's box is checked in the panel the answer placed");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  test("an edit save's warning says the service is off the list, as an add's does, once the editor has closed", async () => {

    // A save setting a custom source's URL on a service the list leaves out answers a service warning. The save's answer is stubbed and the page's own save reads it.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("(() => { const real = window.fetch; window.fetch = (url, opts) => ((url === '/config/channels/abc') && (opts?.method === 'PUT')) ? " +
      "Promise.resolve({ ok: true, json: () => Promise.resolve({ key: 'abc', message: 'Saved.', serviceWarning: { serviceLabel: 'Warned Service', " +
      "serviceTag: 'warned' }, success: true }) }) : real(url, opts); })();");
    ctx.evaluate("window.harnessExports.submitChannelForm({ preventDefault: () => {}, target: document.getElementById('edit-channel-form-abc') }, 'edit');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('edit-channel-form-abc') !== null"), false, "the save closes the editor");
    assert.deepEqual(settled(ctx).toasts.filter((toast) => toast.type === "warning"),
      [{ text: "Warned Service is not on your list, so PrismCast does not use it for this channel until you add it.", type: "warning" }]);
    assert.equal(ctx.evaluate(WARNING_ACTION + ".textContent"), "Add Warned Service", "the warning offers to add the service");
  });

  test("a list save that lands applies the counts it answers with once the list last accepted is the one it saved", async () => {

    /* The warning's action saves from outside the tab's rows, so the list it saves becomes the one last accepted when the save lands, and the patch the save answers with
     * applies after that, once the record holds the saved list. The list is first set through the function a landed save calls, and the save answers success with a
     * counts patch.
     */
    await using ctx = await openLandingPage();

    const [ kept, enabled ] = serviceBoxes(ctx).map((box) => box.tag);

    assert.ok((kept !== undefined) && (enabled !== undefined), "precondition: the tab offers a second service");
    assert.notDeepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "precondition: the served counts differ from the ones the save answers with");

    setServiceBox(ctx, kept, true);
    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ services: " + JSON.stringify([ "direct", kept ]) + " });");
    routeFetch(ctx, { "/config/service-order": { body: { patch: { counts: PATCH_COUNTS }, success: true } } });
    answerListSaves(ctx);
    recordPatchFilters(ctx);
    ctx.evaluate("window.harnessExports.showServiceOrderWarning({ serviceWarning: { serviceLabel: 'Enabled Service', serviceTag: " + JSON.stringify(enabled) + " } });");
    ctx.evaluate(WARNING_ACTION + ".click();");
    await ctx.flushAsync();

    assert.deepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "the summary should read the counts the save answered with");
    assert.deepEqual(ctx.evaluateJson("window.harnessPatchFilters"), [[ "direct", kept, enabled ]],
      "the patch should apply once, with the list last accepted naming the kept and the enabled service");
  });

  test("a page served with the channel websites alone saved shows the globe alone in the link, and each row its website alone", async () => {

    /* The save writes the list to the configuration, which the next page's boot applies, so a second page context stands in for the reload. Its link draws the globe for
     * ['direct'] with every service box unchecked, the record of the list last accepted seeds from the served panel as ['direct'], and each row reads as the server
     * rendered it, naming its website alone, since each channel of the page catalog has one. The configuration outlives the page context, so the row clears the list at
     * its end, and the second boot leaves the first-run setup marked done, the channels.setupCompleted flag the saved list implies and no writer clears, so it stays set
     * for the rows after this one.
     */
    {

      await using saving = await openLandingPage();

      await saveFilterOnServer(saving, ["direct"]);
    }

    await using ctx = await openLandingPage();

    try {

      assert.equal(ctx.evaluate(LINK_ICONS + ".querySelectorAll('.provider-generic-icon svg').length"), 1, "the link draws the globe");
      assert.equal(ctx.evaluate(LINK_ICONS + ".querySelectorAll('.provider-display').length"), 0, "and no service's icon");

      const rows = Object.entries(rowSources(ctx));

      assert.ok(rows.length > 0, "precondition: the page renders a row");
      assert.deepEqual(rows.filter(([ , { cell, hidden, label } ]) => hidden || cell.includes("›") || label.includes(", ")), [], "each row names its website alone");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  // The refusal answers UNKNOWN_SERVICE_MESSAGE, the sentence the server sends for a service it does not offer, and a request that fails answers the routed stub's
  // own error.
  for(const { answer, outcome } of [
    { answer: { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false }, outcome: "a list save is refused" },
    { answer: { throws: true }, outcome: "a list save's request fails" }
  ]) {

    test("a page served with the channel websites alone saved sets every service box back to unchecked when " + outcome, async () => {

      /* The served tab checks no service box, and the record of the list last accepted seeds from the served panel, which tells the channel websites alone from no list.
       * A save that checks one box is refused, or its request fails, and the panel is set back to that record. The list is saved before a second page context boots,
       * which stands in for the reload. The configuration outlives the page context, so the row clears the list at its end, and the second boot leaves the first-run
       * setup marked done, the channels.setupCompleted flag the saved list implies and no writer clears, so it stays set for the rows after this one.
       */
      {

        await using saving = await openLandingPage();

        await saveFilterOnServer(saving, ["direct"]);
      }

      await using ctx = await openLandingPage();

      try {

        const served = serviceBoxes(ctx);

        assert.ok((served.length > 0) && served.every((box) => !box.checked), "precondition: the served tab renders its service boxes unchecked");

        routeFetch(ctx, { "/config/service-order": answer });
        setServiceBox(ctx, served[0]?.tag ?? "", true);
        await ctx.flushAsync();

        assert.ok(serviceBoxes(ctx).every((box) => !box.checked), "every service box should read unchecked again");
      } finally {

        await saveFilterOnServer(ctx, []);
      }
    });
  }

  test("a page served with the channel websites alone saved has the warning's Add action keep them on the list beside its service", async () => {

    /* The served panel ranks the list as ['direct'], the channel websites alone, and the action appends its service to the list the rows show. The list is saved before a
     * second page context boots, which stands in for the reload. The configuration outlives the page context, so the row clears the list at its end, and the second boot
     * leaves the first-run setup marked done, the channels.setupCompleted flag the saved list implies and no writer clears, so it stays set for the rows after this one.
     */
    {

      await using saving = await openLandingPage();

      await saveFilterOnServer(saving, ["direct"]);
    }

    await using ctx = await openLandingPage();

    try {

      const served = serviceBoxes(ctx);
      const tag = served[0]?.tag;

      assert.ok((tag !== undefined) && served.every((box) => !box.checked), "precondition: the served tab renders its service boxes unchecked");

      installFetchSpy(ctx, { success: true });
      answerListSaves(ctx);
      ctx.evaluate("window.harnessExports.showServiceOrderWarning({ serviceWarning: { serviceLabel: 'Warned Service', serviceTag: " + JSON.stringify(tag) + " } });");
      ctx.evaluate(WARNING_ACTION + ".click();");
      await ctx.flushAsync();

      const saves = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/service-order");

      assert.deepEqual(saves.map((call) => JSON.parse(call.body ?? "{}") as unknown), [{ services: [ "direct", tag ] }], "the action should add the service to the list");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });
});

describe("the Services link above the channel table", () => {

  test("a list save's answer places the link, and the icon pass draws its services' icons alone", async () => {

    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate(LINK_ICONS + ".children.length"), 0, "precondition: with no list saved the link shows no icon");

    try {

      const [ first, second ] = serviceBoxes(ctx).map((box) => box.tag);

      setServiceBox(ctx, first ?? "", true);
      setServiceBox(ctx, second ?? "", true);
      saveMyOrder(ctx);
      await ctx.flushAsync();

      const icons = ctx.evaluateJson("Array.from(" + LINK_ICONS + ".querySelectorAll('.provider-display'), (span) => ({ logo: span.hasAttribute('data-logo-only'), " +
        "processed: span.getAttribute('data-processed'), tile: span.querySelector('.provider-icon-tile')?.hidden }))") as
        { logo: boolean; processed: string; tile: boolean }[];

      assert.equal(ctx.evaluate(LINK_ICONS + ".querySelectorAll('.provider-generic-icon svg').length"), 1, "Channel Website leads with the globe");
      assert.equal(icons.length, 2, "and each listed service follows");
      assert.ok(icons.every(({ logo, processed, tile }) => logo && (processed === "1") && tile),
        "each span has had the pass, its initial tile hidden behind its icon");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  test("a landing behind which a list waits still places its link, and the last landing's stands", async () => {

    /* A box saves at once once a list is held, so two checks in one go send the first list and queue the second. The first answer lands while the second list waits, and
     * its panel holds back so as not to undo the second check, but its link has nothing to undo, so it places.
     */
    await using ctx = await openLandingPage();

    const [ first, second ] = serviceBoxes(ctx).map((box) => box.tag);

    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ services: [ 'direct' ] });");
    ctx.evaluate("window.harnessLinks = [ 'First', 'Second' ]; window.fetch = (url, opts) => { const linkHtml = window.harnessLinks.shift(); " +
      "const answer = { ok: true, json: () => Promise.resolve({ linkHtml, services: JSON.parse(opts.body).services, success: true }) }; " +
      "return (linkHtml === 'First') ? Promise.resolve(answer) : new Promise((resolve) => { window.harnessRelease = () => resolve(answer); }); };");
    installSettleRig(ctx);
    setServiceBox(ctx, first ?? "", true);
    runSettle(ctx);
    setServiceBox(ctx, second ?? "", true);
    runSettle(ctx);
    await ctx.flushAsync();

    const linkText = (): unknown => ctx.evaluate("document.getElementById('services-link-row').textContent");

    assert.equal(linkText(), "First", "the first landing places its link while the second list is out");

    ctx.evaluate("window.harnessRelease();");
    await ctx.flushAsync();

    assert.equal(linkText(), "Second", "and the last landing's stands");
  });

  test("the one landing function places an answer's link and leaves it for an answer with none", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ linkHtml: '<a class=\"btn btn-secondary btn-sm toolbar-icon-btn\">Placed</a>' });");

    assert.equal(ctx.evaluate("document.getElementById('services-link-row').textContent"), "Placed", "the one function places an answer's link");

    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ patch: {} });");

    assert.equal(ctx.evaluate("document.getElementById('services-link-row').textContent"), "Placed", "an answer with no link leaves it");
  });

  test("the own-order note follows each patch's count beside the card, and hides at zero", async () => {

    await using ctx = await openLandingPage();

    const note = "document.getElementById('own-order-note')";

    assert.equal(ctx.evaluate(note + ".hidden"), true, "precondition: no channel holds an order of its own");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ counts: { disabled: 0, enabled: 1, ownOrders: 2, predefined: 1, total: 1, user: 0 } });");

    assert.equal(ctx.evaluate(note + ".hidden"), false);
    assert.equal(ctx.evaluate(note + ".textContent"), "2 channels have their own order");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ counts: { disabled: 0, enabled: 1, ownOrders: 1, predefined: 1, total: 1, user: 0 } });");

    assert.equal(ctx.evaluate(note + ".textContent"), "1 channel has its own order");

    ctx.evaluate("window.harnessExports.channelTable.applyPatch({ counts: { disabled: 0, enabled: 1, ownOrders: 0, predefined: 1, total: 1, user: 0 } });");

    assert.equal(ctx.evaluate(note + ".hidden"), true, "the note hides at zero");
  });
});

describe("channels/setup: the Setup Wizard's service save and the service list", () => {

  /* The Setup Wizard's service step saves the list itself, so a save that lands becomes the record the Services tab keeps, which a refused save on the Services
   * tab leaves in place. The wizard offers the services the page embeds, the first alone left checked, and every request answers the routed stub.
   */

  /**
   * Opens the Setup Wizard over the Channels tab, as a user's open shows it, leaves its first service alone checked, and saves the service step through its Next
   * button.
   * @param ctx - The page.
   * @returns The tag of the service the step saved.
   */
  const saveFirstService = async (ctx: DisposableDomTestContext): Promise<string> => {

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openSetupWizard()");

    const tag = ctx.evaluate("(() => { const rows = Array.from(document.querySelectorAll('#setup-service-list .service-row:not([data-tag=\"direct\"])')); " +
      "for(const row of rows) { const box = row.querySelector('.service-box'); if(box.checked !== (row === rows[0])) box.click(); } " +
      "return rows[0].getAttribute('data-tag'); })()") as string;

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

    test("a service save that lands becomes the record and places its link, which stay once " + name + " closes the wizard", async () => {

      await using ctx = await openLandingPage();

      routeFetch(ctx, { "/auth/done": { body: { success: true } }, "/config/channels/setup-completed": { body: { success: true } },
        "/config/service-order": { body: { linkHtml: "<a class=\"btn btn-secondary btn-sm toolbar-icon-btn\">Landed</a>", success: true } } });
      answerListSaves(ctx);

      const tag = await saveFirstService(ctx);
      const linkText = (): unknown => ctx.evaluate("document.getElementById('services-link-row').textContent");

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag ], "the record should hold the whole list once the save lands");
      assert.equal(linkText(), "Landed", "the link should be the one the answer carried");

      for(const selector of clicks) {

        ctx.evaluate("document.querySelector(" + JSON.stringify(selector) + ").click();");

        // eslint-disable-next-line no-await-in-loop -- each click settles before the next one, as a user's clicks would.
        await ctx.flushAsync();
      }

      assert.equal(dialogOpen(ctx, "setup-modal"), false, "precondition: " + name + " closed the wizard");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag ], "the record should still hold it");
      assert.equal(linkText(), "Landed", "the link should stay");

      routeFetch(ctx, { "/config/service-order": { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false } });
      saveMyOrder(ctx);
      await ctx.flushAsync();

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag ],
        "a refused save on the tab should leave the wizard's list, the one last accepted");
      assert.equal(linkText(), "Landed", "and the link it placed");
    });
  }

  test("a service save that lands applies the counts it answers with before the wizard is left, once the list last accepted names the saved service", async () => {

    /* The save answers success with a counts patch, and the summary reads it while the wizard still shows its login step, so leaving the wizard by any way out
     * finds the counts current. The patch applies once the record a refilter reads holds the saved service.
     */
    await using ctx = await openLandingPage();

    assert.ok(serviceBoxes(ctx).length > 1, "precondition: the tab offers more than the saved service");
    assert.notDeepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "precondition: the served counts differ from the ones the save answers with");

    routeFetch(ctx, { "/config/service-order": { body: { patch: { counts: PATCH_COUNTS }, success: true } } });
    answerListSaves(ctx);
    recordPatchFilters(ctx);

    const tag = await saveFirstService(ctx);

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "precondition: the wizard is still open");
    assert.deepEqual(summaryCounts(ctx), PATCHED_SUMMARY, "the summary should read the counts the save answered with");
    assert.deepEqual(ctx.evaluateJson("window.harnessPatchFilters"), [[ "direct", tag ]],
      "the patch should apply once, with the list last accepted naming the saved service and Channel Website alone");
  });

  test("a service save the server refuses leaves the tab's boxes, the link and the record as they were", async () => {

    await using ctx = await openLandingPage();

    const before = serviceBoxes(ctx);
    const link = ctx.evaluate("document.getElementById('services-link-row').innerHTML") as string;

    routeFetch(ctx, { "/config/service-order": { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false } });
    await saveFirstService(ctx);

    assert.deepEqual(serviceBoxes(ctx), before, "the boxes should read as they did before the save");
    assert.equal(ctx.evaluate("document.getElementById('services-link-row').innerHTML"), link, "the link should stay as it was");
    assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [], "the record should still hold no list");
  });
});

describe("channels/setup: the Setup Wizard opens on the service list last accepted", () => {

  /* The Setup Wizard opens with each service checked that the Services tab's record of the list names: the list the served panel carries as the page loads, and
   * then the one each save that lands sent.
   */

  test("a list saved through the tab is the one the wizard opens on, and opens on again after an edit the wizard was closed on", async () => {

    /* The tab saves every service but the first, a list the rows as the page loaded do not read, so the wizard opens on it only from the record. The wizard's rows are
     * then changed and the wizard closed without a save, and opening it again reads the record afresh.
     */
    await using ctx = await openLandingPage();

    routeFetch(ctx, { "/config/service-order": { body: { success: true } } });
    answerListSaves(ctx);

    const [ left, ...kept ] = serviceBoxes(ctx).map((box) => box.tag);

    for(const tag of kept) {

      setServiceBox(ctx, tag, true);
    }

    saveMyOrder(ctx);
    await ctx.flushAsync();

    const saved = [ ...kept.map((tag) => ({ checked: true, tag })), { checked: false, tag: left } ];

    assert.ok(kept.length > 0, "precondition: the tab saved some services and left one out");
    assert.notDeepEqual(wizardCards(ctx), saved, "precondition: the rows as the page loaded read another list");

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    assert.deepEqual(wizardCards(ctx), saved, "the wizard should rank the services the tab saved, in their order");

    ctx.evaluate("document.querySelector('#setup-service-list .service-list-other .service-box').click();");
    ctx.evaluate("Array.from(document.querySelectorAll('#setup-service-list .service-list-ranked [data-service-control=\"grip\"]')).at(-1).dispatchEvent(" +
      "new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowUp' }));");
    assert.notDeepEqual(wizardCards(ctx), saved, "precondition: the wizard's rows moved");
    ctx.evaluate("document.querySelector('#setup-modal .wizard-close').click();");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "precondition: the close closed the wizard");

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    assert.deepEqual(wizardCards(ctx), saved, "the wizard should rank the saved services again rather than the rows it was closed on");
  });

  test("a page served with every service saved by name opens the wizard on every service", async () => {

    /* The wizard's own save names each service it checks, so a save with every service checked keeps the whole list, which the next page's tab shows with every box
     * checked. The served panel names each service, so the record holds the whole list and the wizard opens on every service rather than on none, as it does for no list.
     * A second page context stands in for the reload, and the configuration outlives the page context, so the row clears the list at its end, and the second boot leaves
     * the first-run setup marked done, the channels.setupCompleted flag the saved list implies and no writer clears, so it stays set for the rows after this one.
     */
    {

      await using saving = await openLandingPage();

      saving.evaluate("window.harnessExports.openSetupWizard(); " +
        "for(const box of document.querySelectorAll('#setup-service-list .service-box:not(:checked)')) box.click();");
      saving.evaluate("document.querySelector('#setup-modal [data-wizard-role=\"next\"]').click();");
      await saving.flushAsync();
    }

    await using ctx = await openLandingPage();

    try {

      const tags = serviceBoxes(ctx).map((box) => box.tag);

      assert.ok(serviceBoxes(ctx).every((box) => box.checked), "precondition: the served tab checks every service");
      assert.deepEqual((ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()") as string[]).filter((tag) => tag !== "direct").toSorted(), tags.toSorted(),
        "precondition: the record names every service, the whole list saved");

      ctx.evaluate("window.harnessExports.openSetupWizard()");
      assert.deepEqual(wizardCards(ctx).map(({ checked }) => checked), tags.map(() => true), "the wizard should check every service");
      assert.deepEqual(wizardCards(ctx).map(({ tag }) => tag).toSorted(), tags.toSorted(), "over every service");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });
});

describe("channels/browse: Browse Channels and the service warning", () => {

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
    ctx.evaluate("window.harnessExports.openBrowseModal(); document.querySelector('.wizard-provider-card')?.click();");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<div class=\"browse-channel-item\"><input type=\"checkbox\" class=\"browse-channel-cb\" " +
      "data-name=\"Warned\" data-selector=\"WARNED\" data-original=\"new\" checked></div>';");
    installFetchSpy(ctx, answer);
    answerListSaves(ctx);
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();
  };

  test("a Browse Channels apply answered with a service warning shows the warning and its Add action", async () => {

    /* Browse Channels opens on the page's own services, each discovery answering no channels, and a new channel checked in its list is applied. The apply
     * answers success with the warning the route attaches for a channel whose service the list leaves out, and the page shows the Services tab's warning
     * for it, as the add form's save does.
     */
    await using ctx = await openLandingPage();

    await applyBrowseChannel(ctx, { message: "Added.", serviceWarning: { serviceLabel: "Warned Service", serviceTag: "warned" }, success: true });

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((call) => call.url), ["/config/channels/modify"], "precondition: the apply sends its channels");
    assert.deepEqual(settled(ctx).toasts.filter((toast) => toast.type === "warning"),
      [{ text: "Warned Service is not on your list, so PrismCast does not use it for this channel until you add it.", type: "warning" }],
      "the page should show the warning for the service the answer names");
    assert.equal(ctx.evaluate(WARNING_ACTION + ".textContent"), "Add Warned Service", "the warning should offer to add the service");
  });

  test("a Browse Channels apply after a list save opens on that list's service and its Add action appends to it", async () => {

    /* The tab saves one service Browse Channels offers, a list the page was not served with, and Browse Channels opens on that service alone, skipping its picker. The
     * service is not Browse Channels' first, so an open on its picker applies another. The apply answers the warning the route attaches for a channel whose service the
     * list leaves out, and the warning's action saves the list last saved with that service at its end.
     */
    await using ctx = await openLandingPage();

    const offered = ctx.evaluateJson("JSON.parse(document.getElementById('browse-services-data').textContent).map((service) => service.slug)") as string[];
    const tags = serviceBoxes(ctx).map((box) => box.tag);
    const kept = tags.find((tag) => offered.includes(tag) && (tag !== offered[0]));
    const warned = tags.find((tag) => tag !== kept);

    assert.ok((kept !== undefined) && (warned !== undefined), "precondition: the tab offers a service Browse Channels offers after its first, and another");

    routeFetch(ctx, { "/config/service-order": { body: { success: true } } });
    answerListSaves(ctx);
    setServiceBox(ctx, kept, true);
    saveMyOrder(ctx);
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", kept ], "precondition: the tab's save landed");

    holdActionDismissal(ctx);
    await applyBrowseChannel(ctx, { message: "Added.", serviceWarning: { serviceLabel: "Warned Service", serviceTag: warned }, success: true });

    const [apply] = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const channels = (JSON.parse(apply?.body ?? "{}") as { channels?: { serviceSlug: string }[] }).channels ?? [];

    assert.deepEqual(channels.map((channel) => channel.serviceSlug), [kept], "Browse Channels should apply its channel on the saved service");

    ctx.evaluate(WARNING_ACTION + ".click();");
    await ctx.flushAsync();

    const saves = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/service-order");

    assert.deepEqual(saves.map((call) => JSON.parse(call.body ?? "{}") as unknown), [{ services: [ "direct", kept, warned ] }],
      "the Add action should save the list last saved with the warned service at its end");
  });
});

describe("system/login: the login client", () => {

  /* A planted fetch for the status poll's rows: /auth/login and /auth/done answer success, and each /auth/status request is recorded with its signal and held,
   * rejecting with its signal's reason once the signal aborts, as a request to a server that never replies does. The page's console.warn records the name of
   * the error each call carries.
   */
  const HELD_STATUS = "window.harnessStatus = []; window.harnessWarned = []; console.warn = (message, error) => { window.harnessWarned.push(error?.name ?? null); }; " +
    "window.fetch = (url, options) => { if(url !== '/auth/status') { return Promise.resolve({ json: () => Promise.resolve({ success: true }), ok: true }); } " +
    "const answer = Promise.withResolvers(); window.harnessStatus.push({ answer, signal: options?.signal }); " +
    "options?.signal?.addEventListener('abort', () => { answer.reject(options.signal.reason); }); return answer.promise; };";

  // The handles the interval recorder holds armed.
  const armedPolls = (ctx: DisposableDomTestContext): number[] => ctx.evaluateJson("Array.from(window.harnessIntervals.keys())") as number[];

  // Runs one tick of the poll the handle names, as its interval would, and reads how many status requests the page has sent.
  const tickPoll = async (ctx: DisposableDomTestContext, handle: number | undefined): Promise<number> => {

    ctx.evaluate("window.harnessIntervals.get(" + String(handle) + ")?.callback()");
    await ctx.flushAsync();

    return ctx.evaluate("window.harnessStatus.length") as number;
  };

  test("startForUrl POSTs /auth/login with the URL and shows the login-modal on success", async () => {

    /* startForUrl starts a 1s polling interval to /auth/status. Even an `active: true` response keeps the polling loop alive, which makes flushAsync wait
     * forever on a never-completing setInterval. We replace setInterval with a noop in the sandbox so the polling never installs - the synchronous open of the
     * login box still runs, which is the contract under test. The client's status poll resolves setInterval through the global object, so the noop override
     * takes effect.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);

    ctx.evaluate("window.harnessExports.login.startForUrl('https://www.nbc.com/live')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/auth/login");
    assert.equal(calls[0]!.method, "POST");

    assert.deepEqual(JSON.parse(calls[0]!.body ?? "{}"), { url: "https://www.nbc.com/live" }, "the body names the URL alone");
    assert.equal(dialogOpen(ctx, "login-modal"), true, "login-modal must be visible after a successful login start");
    assert.deepEqual(settled(ctx).toasts, [{ text: "Chrome window opened. Finish logging in.", type: "info" }]);
  });

  test("startForService POSTs /auth/login with the service and shows the login-modal on success", async () => {

    /* The login alert's Log in starts login mode through the start a source's Log in takes, so it posts the service and opens the same modal, which sits at page
     * level and so opens over whichever tab is showing. setInterval is a noop for the reason the row above gives.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);

    ctx.evaluate("window.harnessExports.login.startForService('fios')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "the start posts once");
    assert.equal(calls[0]!.url, "/auth/login");
    assert.equal(calls[0]!.method, "POST");
    assert.deepEqual(JSON.parse(calls[0]!.body ?? "{}"), { service: "fios" }, "the body names the service alone");
    assert.equal(dialogOpen(ctx, "login-modal"), true, "login-modal must be visible after a successful login start");
  });

  test("dismiss POSTs /auth/dismiss with the service and toasts nothing when the dismissal lands", async () => {

    // The alert updates over the status stream once the server clears the service's flag, so a dismissal that lands shows nothing of its own.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx);

    ctx.evaluate("window.harnessExports.login.dismiss('fios')");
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

    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { error: "Service not found.", success: false });
    ctx.evaluate("window.harnessExports.login.dismiss('unknown')");
    await ctx.flushAsync();

    routeFetch(ctx, { "/auth/dismiss": { throws: true } });
    ctx.evaluate("window.harnessExports.login.dismiss('fios')");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast.error')).map((toast) => toast.firstChild.textContent)"),
      [ "Could not dismiss the login alert: Service not found.", "Could not dismiss the login alert: The request failed." ],
      "each failure toasts its reason after the one prefix");
  });

  test("a login started over Browse serves the box above it: Escape leaves both open, and hiding it gives the focus to its opener", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);
    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('browse-modal'));");
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<button id=\"la-card\" type=\"button\">Log in</button>';");
    ctx.evaluate("window.harnessExports.login.startForService('fios', document.getElementById('la-card'));");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "login-modal"), true, "the box shows over Browse");

    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(dialogOpen(ctx, "login-modal"), true, "a box with no X keeps Escape to itself");
    assert.equal(dialogOpen(ctx, "browse-modal"), true, "and Escape never reaches Browse beneath it");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('login-modal'));");

    assert.equal(dialogOpen(ctx, "login-modal"), false);
    assert.equal(ctx.evaluate("document.activeElement.id"), "la-card", "the focus returns to the button that started the login");
  });

  test("a login box a menu's control opens gives the focus on its close to the control the menu's opener answers", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"lm-opener\">Opener</button><div class=\"dropdown\"><button id=\"lm-btn\">Menu</button>" +
      "<div class=\"dropdown-menu\" id=\"lm-menu\" popover><button id=\"lm-item\">Log in</button></div></div>');");
    ctx.evaluate("(() => { const button = document.getElementById('lm-btn'); button.addEventListener('click', (event) => { " +
      "window.harnessExports.dropdowns.press(button, event, { draw: () => {}, here: false, menu: document.getElementById('lm-menu'), " +
      "opener: () => document.getElementById('lm-opener') }); }); button.click(); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('lm-menu').matches(':popover-open')"), true, "precondition: the press opens the menu");

    ctx.evaluate("window.harnessExports.dropdowns.close();");
    ctx.evaluate("window.harnessExports.login.startForService('fios', document.getElementById('lm-item'));");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "login-modal"), true, "precondition: the box shows");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('login-modal'));");

    assert.equal(ctx.evaluate("document.activeElement.id"), "lm-opener", "the box's close lands on the menu's opener rather than the hidden control");
  });

  test("a panel's Log in resolves its box's opener at the press, so a second row's panel opened while the login request runs leaves the first row's icon", async () => {

    // The login request's answer is a stub the row holds, so no login starts, and the second row's panel opens while it is held.
    await using ctx = await openLandingPage();

    const icon = (key: string): string => "document.querySelector('#display-row-" + key + " .btn-icon-login')";

    ctx.evaluate("window.setInterval = () => 0;");
    ctx.evaluate("(() => { const passThrough = window.fetch; window.fetch = (url, opts) => String(url).endsWith('/auth/login') ? new Promise((resolve) => { " +
      "window.harnessLoginAnswer = () => resolve({ json: () => Promise.resolve({ success: true }), ok: true }); }) : passThrough(url, opts); })();");
    ctx.evaluate("(() => { const icon = " + icon("cnn") + "; icon.focus(); icon.click(); })();");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#channel-source-panel .source-panel-login button').click();");
    await ctx.flushAsync();
    ctx.evaluate("(() => { const icon = " + icon("abc") + "; icon.focus(); icon.click(); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('channel-source-panel').matches(':popover-open')"), true, "precondition: the second row's panel is open");

    ctx.evaluate("window.harnessLoginAnswer();");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "login-modal"), true, "precondition: the box shows once the login answers");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('login-modal'));");

    assert.equal(ctx.evaluate("document.activeElement === " + icon("cnn")), true, "the box's close lands on the icon of the row whose Log in was pressed");
  });

  test("end POSTs /auth/done, hides the login-modal and shows no message of its own", async () => {

    await using ctx = await openLandingPage();

    /* The row opens the modal on the stack to stand in for the state a successful start leaves. A login with a provider to check is checked once it ends,
     * and that check's pop-ups reach the page over the status stream, a Checking among them only when the check starts, so a Done that lands shows nothing
     * itself.
     */
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('login-modal'));");
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.login.end()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/auth/done");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(dialogOpen(ctx, "login-modal"), false);
    assert.equal(ctx.evaluate("document.querySelectorAll('#toast-container .toast').length"), 0, "no toast shows");
  });

  test("a status poll that finds the session ended hides the login-modal and shows no message of its own", async () => {

    /* A login tab closed by hand or a session that times out ends the session as Done does, and the poll is how the page hears of it; the check that end starts
     * reports over the status stream, so the poll shows nothing itself. The interval recorder keeps the poll's callback under the handle the start armed it with,
     * so the row runs one poll by hand and reads whether that handle is still armed.
     */
    await using ctx = await openLandingPage();

    const armed = (): number[] => ctx.evaluateJson("Array.from(window.harnessIntervals.keys())") as number[];
    const before = armed();

    routeFetch(ctx, { "/auth/login": { body: { success: true } }, "/auth/status": { body: { active: false } } });
    ctx.evaluate("window.harnessExports.login.startForService('fios')");
    await ctx.flushAsync();

    const [poll] = armed().filter((handle) => !before.includes(handle));

    // Each toast standing before the poll is marked, so a toast the poll added is one with no mark, whatever toast left the page meanwhile.
    ctx.evaluate("for(const toast of document.querySelectorAll('#toast-container .toast')) { toast.setAttribute('data-harness-before', ''); }");

    assert.equal(dialogOpen(ctx, "login-modal"), true, "the login-modal shows while the session runs");

    ctx.evaluate("window.harnessIntervals.get(" + String(poll) + ").callback()");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "login-modal"), false, "the poll hides the login-modal");
    assert.equal(ctx.evaluate("document.querySelectorAll('#toast-container .toast:not([data-harness-before])').length"), 0, "the poll adds no toast");
    assert.deepEqual(armed(), before, "and the poll stopped itself");
  });

  test("a status request that never answers fails at its time limit, logged once a run, and the next tick sends another, whose inactive answer closes the box",
    async () => {

      await using ctx = await openLandingPage();

      const before = armedPolls(ctx);

      ctx.evaluate(HELD_STATUS);
      ctx.evaluate("window.harnessExports.login.startForService('fios')");
      await ctx.flushAsync();

      const [poll] = armedPolls(ctx).filter((handle) => !before.includes(handle));

      assert.deepEqual([ await tickPoll(ctx, poll), await tickPoll(ctx, poll) ], [ 1, 1 ], "a tick while the request is out sends none");
      assert.deepEqual(ctx.runTimeLimits(), [5000], "the request went with its five-second limit");
      await ctx.flushAsync();
      assert.deepEqual(ctx.evaluateJson("window.harnessWarned"), ["TimeoutError"], "its run-out logs as a failure, carrying the limit's error");
      assert.equal(await tickPoll(ctx, poll), 2, "and the next tick sends the next request");
      assert.deepEqual(ctx.runTimeLimits(), [5000], "which goes with a limit of its own");
      await ctx.flushAsync();
      assert.deepEqual(ctx.evaluateJson("window.harnessWarned"), ["TimeoutError"], "a second run-out in the same run of failures logs nothing more");
      assert.equal(await tickPoll(ctx, poll), 3, "precondition: the next tick sends a third request");

      ctx.evaluate("window.harnessStatus[2].answer.resolve({ json: () => Promise.resolve({ active: false }), ok: true });");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, "login-modal"), false, "its inactive answer hides the login-modal");
      assert.deepEqual(armedPolls(ctx), before, "and stops the poll");
    });

  test("a stop aborts the status request still out, so its late inactive answer neither stops a new start's poll nor hides its box, and logs nothing",
    async () => {

      await using ctx = await openLandingPage();

      const before = armedPolls(ctx);

      ctx.evaluate(HELD_STATUS);
      ctx.evaluate("window.harnessExports.login.startForService('fios')");
      await ctx.flushAsync();

      const [first] = armedPolls(ctx).filter((handle) => !before.includes(handle));

      assert.equal(await tickPoll(ctx, first), 1, "precondition: a tick sends a request, which stays out");

      ctx.evaluate("window.harnessExports.login.end()");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.harnessStatus[0].signal?.aborted === true"), true, "Done aborts the request still out");

      const afterEnd = armedPolls(ctx);

      ctx.evaluate("window.harnessExports.login.startForService('fios')");
      await ctx.flushAsync();

      const [second] = armedPolls(ctx).filter((handle) => !afterEnd.includes(handle));

      assert.equal(await tickPoll(ctx, second), 2, "precondition: the new start's poll sends its own request");

      ctx.evaluate("window.harnessStatus[0].answer.resolve({ json: () => Promise.resolve({ active: false }), ok: true });");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, "login-modal"), true, "the first request's late inactive answer leaves the new start's box open");
      assert.equal(armedPolls(ctx).includes(second ?? -1), true, "and its poll armed");
      assert.deepEqual(ctx.evaluateJson("window.harnessWarned"), [], "and the stop logs nothing");
    });

  test("each registered login action reaches its namespace method through the dispatcher", async () => {

    /* A login panel's Log in, the login alert's Log in and Dismiss, and the login box's Done each carry a data-click-action the shared dispatcher routes to the
     * handler the login client's start-up registers, so a click on each reaches the login client with the data attribute its markup carries. setInterval is a
     * noop for the reason the row above gives.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<div id=\"login-actions\">' + " +
      "'<button id=\"la-source\" data-click-action=\"" + ACTIONS.startSourceLogin + "\" data-url=\"https://www.nbc.com/live\"></button>' + " +
      "'<button id=\"la-service\" data-click-action=\"" + ACTIONS.startServiceLogin + "\" data-service=\"fios\"></button>' + " +
      "'<button id=\"la-dismiss\" data-click-action=\"" + ACTIONS.dismissServiceLogin + "\" data-service=\"fios\"></button>' + " +
      "'<button id=\"la-done\" data-click-action=\"" + ACTIONS.endLogin + "\"></button>' + " +
      "'</div>');"
    );

    for(const id of [ "la-source", "la-service", "la-dismiss", "la-done" ]) {

      ctx.evaluate("document.getElementById('" + id + "').click();");
      // eslint-disable-next-line no-await-in-loop
      await ctx.flushAsync();
    }

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body, url }) => [ url, (body === undefined) ? null : JSON.parse(body) as unknown ]),
      [ [ "/auth/login", { url: "https://www.nbc.com/live" } ], [ "/auth/login", { service: "fios" } ], [ "/auth/dismiss", { service: "fios" } ],
        [ "/auth/done", null ] ],
      "each click posts what its method posts, with the data attribute its control carries");
    assert.equal(dialogOpen(ctx, "login-modal"), false, "and Done hid the modal the starts showed");
  });

  test("a site row's Dismiss, as the server renders it, posts the site's domain", async () => {

    // A site no provider owns carries its domain rather than a service tag, so its Dismiss reaches the dismissal with the domain the flag is kept under.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"site-alert\">' + " +
      JSON.stringify(renderLoginAlert([{ domain: "usanetwork.com", name: "USA Network" }]).lines) + " + '</div>');");
    ctx.evaluate("document.querySelector('#site-alert [data-click-action=\"" + ACTIONS.dismissServiceLogin + "\"]').click();");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ body, url }) => [ url, (body === undefined) ? null : JSON.parse(body) as unknown ]),
      [[ "/auth/dismiss", { domain: "usanetwork.com" } ]], "the dismissal names the site's domain alone");
  });
});

describe("the Sources cell on the page", () => {

  test("a click on the cell opens the channel's editor", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelector('#display-row-abc .sources-cell').click();");
    await ctx.flushAsync();

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "the channel's form should open");
  });

  test("a row a patch rebuilds draws its Sources cell's icon", async () => {

    await using ctx = await openLandingPage();

    const span = "document.querySelector('#display-row-abc .sources-cell .provider-display')";

    // The page draws the served span as it loads, so the row marks it, and the span read after the patch is the rebuilt row's own, drawn by the patch's pass.
    ctx.evaluate(span + ".setAttribute('data-harness-served', '')");

    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(rowHdhrRendered(ctx, "abc"), false, "precondition: the patch rebuilt the row");
    assert.equal(ctx.evaluate(span + ".hasAttribute('data-harness-served')"), false, "precondition: the span read is the rebuilt row's, not the served one");
    assert.equal(ctx.evaluate(span + ".getAttribute('data-processed')"), "1", "the rebuilt row's span should be drawn");
    assert.equal(ctx.evaluate(span + ".querySelectorAll('img').length"), 1, "with its icon");
  });

  test("a first Save My Order grows each cell from its head alone to what the list walks", async () => {

    await using ctx = await openLandingPage();

    try {

      assert.doesNotMatch(rowSources(ctx)["display-row-cnn"]?.cell ?? "", /›/, "precondition: with no list the cell names the head alone");

      setServiceBox(ctx, "hulu", true);
      saveMyOrder(ctx);
      await ctx.flushAsync();

      assert.match(rowSources(ctx)["display-row-cnn"]?.cell ?? "", /› Hulu\b/, "with a list saved the cell names what follows the head");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });

  test("an arrow press moving only a channel's second source rewrites its cell, with the head standing", async () => {

    {

      await using saving = await openLandingPage();

      await saveFilterOnServer(saving, [ "direct", "cox", "hulu" ]);
    }

    await using ctx = await openLandingPage();

    try {

      const cell = (): string => rowSources(ctx)["display-row-cnn"]?.cell ?? "";
      const head = cell().split("›")[0];

      assert.match(cell(), /› Cox Contour TV, [^,]+$/, "precondition: Cox follows the channel's website, one source behind it");

      ctx.evaluate("document.querySelector('#channels-subtab-services .service-row[data-tag=\"cox\"] [data-service-control=\"grip\"]').dispatchEvent(" +
        "new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowDown' }));");
      await ctx.flushAsync();

      assert.match(cell(), /› Hulu, [^,]+$/, "the cell should name the source that took second");
      assert.equal(cell().split("›")[0], head, "and the head should stand");
    } finally {

      await saveFilterOnServer(ctx, []);
    }
  });
});

/* The login alert's link to a switch, followed on the page: the tabs start in the page's order, so the tabs' handler of a followed link and the row step the
 * entry runs last at a first load reach the row, and each line is the server's render of an entry carrying the switch's tag, inserted into the Overview's
 * lines. The DOM runtime fires no animation event, so a located row keeps its class after the flush and a row dispatches the event a browser would. Each row
 * records the scrolls the page asks for, which the runtime does not perform, and the options of each focus a switch takes, so the rows read where and how the
 * row was scrolled to and that the switch's focus leaves that scroll standing.
 */
describe("the login alert's link to a switch", () => {

  // The switch a located row's focus lands on, Channel Website's, whose row the ranked list shows whether or not a list is saved.
  const SWITCH = "document.querySelector('#channels-subtab-services .service-row[data-tag=\"direct\"] [data-service-control=\"login\"]')";
  const ROW = "document.querySelector('#channels-subtab-services .service-row[data-tag=\"direct\"]')";

  /**
   * Boots the page, recording each scroll an element asks for and the options of each focus a switch takes.
   * @param hash - The address the page loads at, none by default.
   * @returns The page.
   */
  async function bootPage(hash?: string): Promise<DisposableDomTestContext> {

    return openLandingPage({ beforeScripts: (ctx) => {

      ctx.evaluate("window.harnessScrolls = []; Element.prototype.scrollIntoView = function(options) { window.harnessScrolls.push({ options, " +
        "tag: this.getAttribute('data-tag') }); };");
      ctx.evaluate("(() => { const focus = HTMLElement.prototype.focus; window.harnessSwitchFocuses = []; HTMLElement.prototype.focus = function(options) { " +
        "if(this.matches('[data-service-control=\"login\"]')) window.harnessSwitchFocuses.push(options ?? null); return focus.call(this, options); }; })();");
    }, hash });
  }

  /**
   * Inserts a line of the login alert into the Overview's lines, as the server renders it for a site whose line links to Channel Website's switch, or to the
   * switch of the tag given.
   * @param ctx - The page.
   * @param setUpTag - The tag the line links to.
   */
  function insertLine(ctx: DisposableDomTestContext, setUpTag = "direct"): void {

    ctx.evaluate("document.getElementById('login-alert-lines').insertAdjacentHTML('beforeend', " +
      JSON.stringify(renderLoginAlert([{ domain: "usanetwork.com", name: "USA Network", setUpTag }]).lines) + ");");
  }

  /**
   * Follows the line's link with a click, as a person does, and lets the page settle.
   * @param ctx - The page.
   */
  async function followLink(ctx: DisposableDomTestContext): Promise<void> {

    ctx.evaluate("document.querySelector('#login-alert-lines .login-alert-setup').click();");
    await ctx.flushAsync();
  }

  // Where the page stands, as readPage reads it.
  interface PageReading {

    readonly focused: boolean;
    readonly focuses: unknown[];
    readonly hash: string;
    readonly located: string[];
    readonly scrolls: unknown[];
    readonly subtab: string;
    readonly tab: string;
  }

  /**
   * Reads where the page stands: whether the focus rests on Channel Website's switch, the options of each focus a switch took, the address, the rows marked
   * located, the scrolls asked for, and the channels subtab and the main tab its root attributes select.
   * @param ctx - The page.
   * @returns The reading.
   */
  function readPage(ctx: DisposableDomTestContext): PageReading {

    return ctx.evaluateJson("({ focused: document.activeElement === " + SWITCH + ", focuses: window.harnessSwitchFocuses, hash: window.location.hash, " +
      "located: Array.from(document.querySelectorAll('.service-row-located'), (row) => row.getAttribute('data-tag')), scrolls: window.harnessScrolls, " +
      "subtab: document.documentElement.getAttribute('data-active-channels-subtab'), tab: document.documentElement.getAttribute('data-active-tab') })") as PageReading;
  }

  // The scroll a located row asks for: to the middle of the view, smoothly, since the runtime reads no reduced-motion preference. The focus its switch then takes
  // leaves that scroll standing.
  const CENTERED = { options: { behavior: "smooth", block: "center" }, tag: "direct" };
  const KEPT_SCROLL = { preventScroll: true };

  test("following a line's link opens the Services tab at the row, marks it located, focuses its switch and leaves the address without the row, " +
    "and following it again from the Overview does the same", async () => {

    await using ctx = await bootPage();

    insertLine(ctx);

    assert.equal(readPage(ctx).tab, "overview", "precondition: the page opens on the Overview");

    await followLink(ctx);

    assert.deepEqual(readPage(ctx), { focused: true, focuses: [KEPT_SCROLL], hash: "#channels/services", located: ["direct"], scrolls: [CENTERED], subtab: "services",
      tab: "channels" }, "the link opens the tab and subtab, locates the row once and leaves the address less its row");

    // The highlight's end, which a browser fires, takes the class off, so the second link's own mark reads apart from the first's.
    ctx.evaluate(ROW + ".dispatchEvent(new Event('animationend', { bubbles: true }));");
    ctx.evaluate("document.querySelector('.tab-btn[data-category=\"overview\"]').click();");
    ctx.evaluate("document.activeElement.blur();");
    await ctx.flushAsync();

    assert.equal(readPage(ctx).tab, "overview", "precondition: the page is back on the Overview");

    await followLink(ctx);

    assert.deepEqual(readPage(ctx), { focused: true, focuses: [ KEPT_SCROLL, KEPT_SCROLL ], hash: "#channels/services", located: ["direct"],
      scrolls: [ CENTERED, CENTERED ], subtab: "services", tab: "channels" }, "the second link locates the row again");
  });

  test("Back from a followed link returns to the Overview it was followed from", async () => {

    await using ctx = await bootPage();

    insertLine(ctx);
    await followLink(ctx);

    assert.equal(readPage(ctx).hash, "#channels/services", "precondition: the link was followed");

    ctx.window.history.back();
    await ctx.flushAsync();

    assert.deepEqual([ readPage(ctx).hash, readPage(ctx).tab ], [ "#overview", "overview" ], "Back lands on the Overview, never on the row address");
  });

  test("a first load at a row address opens the tab and subtab, locates the row once, focuses its switch and leaves the address without the row",
    async () => {

      await using ctx = await bootPage("#channels/services/direct");

      assert.deepEqual(readPage(ctx), { focused: true, focuses: [KEPT_SCROLL], hash: "#channels/services", located: ["direct"], scrolls: [CENTERED],
        subtab: "services", tab: "channels" }, "the selection script opened the tab and subtab, and the step at the page's load located the row");
    });

  test("a link to a tag with no row opens the tab and subtab, locates and focuses nothing, and leaves the address without the row", async () => {

    await using ctx = await bootPage();

    insertLine(ctx, "nosuchservice");
    await followLink(ctx);

    const page = readPage(ctx);

    assert.deepEqual(page, { focused: false, focuses: [], hash: "#channels/services", located: [], scrolls: [], subtab: "services", tab: "channels" },
      "nothing is located, scrolled to or focused");
    assert.equal(ctx.evaluate("document.querySelector('#channels-subtab-services .section').contains(document.activeElement)"), false,
      "and no control of the Services tab holds the focus");
  });

  for(const type of [ "animationend", "animationcancel" ]) {

    test("a located row's " + type + " takes its highlight's class off", async () => {

      await using ctx = await bootPage();

      insertLine(ctx);
      await followLink(ctx);

      assert.deepEqual(readPage(ctx).located, ["direct"], "precondition: the row reads located after the flush");

      ctx.evaluate(ROW + ".dispatchEvent(new Event('" + type + "', { bubbles: true }));");

      assert.deepEqual(readPage(ctx).located, [], "the event a browser fires takes the class off");
    });
  }

  test("a link followed while the modal stack serves the Service Login modal locates the row and leaves the focus in the modal", async () => {

    await using ctx = await bootPage();

    insertLine(ctx);
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('login-modal'));");

    assert.equal(ctx.evaluate("window.harnessExports.modalDialog.isServing() && document.getElementById('login-modal').contains(document.activeElement)"), true,
      "precondition: the modal is served and holds the focus");

    await followLink(ctx);

    const page = readPage(ctx);

    assert.deepEqual([ page.located, page.scrolls, page.focused, page.focuses ], [ ["direct"], [CENTERED], false, [] ],
      "the row is located and scrolled to, its switch never focused");
    assert.equal(ctx.evaluate("document.getElementById('login-modal').contains(document.activeElement)"), true, "and the focus stays in the modal");
  });
});

describe("openLandingPage: a page that fails during its setup", () => {

  // The landing page fails alike at a bare address and at a row address, whose first load also runs the tabs' row step.
  const atRow = async (options: { readonly beforeScripts: (ctx: DisposableDomTestContext) => void }): Promise<DisposableDomTestContext> => {

    return openLandingPage({ ...options, hash: "#channels/services/direct" });
  };

  for(const { name, setup } of [ { name: "openLandingPage", setup: openLandingPage }, { name: "openLandingPage at a row address", setup: atRow } ]) {

    test(name + " rejects the setup and closes its page", async () => {

      await checkThrowingSetupClosesPage(setup);
    });
  }
});
