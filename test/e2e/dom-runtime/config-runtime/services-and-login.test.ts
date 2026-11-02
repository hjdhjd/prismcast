/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services-and-login.test.ts: DOM-runtime coverage for the services and login of the configuration-tab client-side script (src/routes/root/scripts/config.ts):
 * the service pills, the service filter, the bulk service assignment, a channel's service selection, and the login. The harness and the guidance for adding
 * tests sit in config-runtime.helpers.ts.
 */
import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { getDisplay, installFetchSpy, routeFetch, setupConfigRuntime, stubReloadAndPoll } = await import("./config-runtime.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.ts");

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
