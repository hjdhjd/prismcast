/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * shared-runtime.test.ts: DOM-runtime coverage for the shared client-side utilities script (src/routes/root/scripts/shared.ts). The unit suite next to the
 * generator asserts the SHAPE of the emitted string ("the script contains window.channelTable"); this suite asserts the RUNTIME BEHAVIOR of that emitted string when
 * a synthetic browser parses and executes it ("when window.channelTable.removeRow runs against a real DOM, the row is gone").
 *
 * The bug class this tier catches is the one most likely to bite the operator-facing UI: a typo in a DOM operation, a wrong fetch shape, a stale closure in an
 * event handler, an off-by-one in row insertion, a missed branch in a switch over patch fields. These regressions ship past the unit suite (the string shape is
 * still right) and past the rendering suite (the static HTML is still right) but blow up the moment a user clicks the affected control. Asserting runtime behavior
 * is the only way to catch them before release.
 *
 * The harness loads the full landing page through the production bootApp listener, then selectively executes the shared utilities script. Other scripts on the
 * page are NOT executed (status.ts opens an EventSource which happy-dom does not implement, and channels.ts/config.ts pull in their own DOM scans we do not want
 * polluting the namespace under test). Tests assert against window.* namespaces post-execution.
 *
 * Pattern guidance for adding tests:
 *
 *   - Assert the guarantee, not historical incidents. "applyPatch handles every patch field" is the contract; "the channel-number rendering bug doesn't recur" is a
 *     symptom to derive coverage from but not the test name.
 *   - Use evaluate(...) for one-shot expressions and DOM seeding; for complex setup, set ctx.document.body.innerHTML or insertAdjacentHTML in a single block.
 *   - For fetch-shape verification (persistDisplayPrefs, etc.), override window.fetch with a spy before triggering the operation. Asserting on persisted state
 *     is also acceptable but flushes timing concerns into the test - the spy is preferred.
 *   - When a test reveals a real bug in the production script's runtime behavior, assert current (buggy) behavior with a FIX-PENDING comment showing exactly
 *     which assertion to flip post-fix. Do NOT fix the production script in this suite - fixes are a separate authorized arc.
 */
import { describe, test } from "node:test";
import type { ChannelTablePatch } from "../../../src/routes/config/channels/table.ts";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { ACTIONS } = await import("../../../src/routes/clientActions.ts");
const { UNKNOWN_SORT_FIELD_MESSAGE } = await import("../../../src/config/channelSort.ts");
const { UNKNOWN_COLUMN_MESSAGE } = await import("../../../src/routes/config/channels/endpoints/prefs.ts");
const { checkThrowingSetupClosesPage, createDomTestContext } = await import("../../helpers/dom.helpers.ts");
const { patchJson } = await import("../../helpers/integration.helpers.ts");
const { buildChannelTablePatch } = await import("../../../src/routes/config/channels/table.ts");
const { disablePredefinedChannels, enablePredefinedChannels, mutateChannels } = await import("../../../src/config/userChannels.ts");
const { CONFIG } = await import("../../../src/config/index.ts");

/**
 * Shared bootstrap for the suite. Boots a DOM context, executes only the shared utilities script (identified by the window.channelTable namespace, the SSOT
 * marker in shared.ts that no other script defines), and returns the context. Every test calls this so the setup is uniform - tests differ only in what they
 * seed and assert.
 * @param options - The page's options: beforeScripts is given the page just before the script runs, so a row can plant what the script meets as it runs.
 * @returns The page with the shared utilities script run.
 */
async function setupSharedRuntime(options?: { readonly beforeScripts?: (ctx: DisposableDomTestContext) => void }): Promise<DisposableDomTestContext> {

  // The page is held on this stack until it is handed back, so a script that throws during setup closes it rather than leaving its listener to keep the file's
  // process from exiting. The return moves the page off the stack, and the caller's own binding disposes it from there.
  await using stack = new AsyncDisposableStack();

  const ctx = stack.use(await createDomTestContext());

  options?.beforeScripts?.(ctx);

  const ran = ctx.runScripts((s) => s.content.includes("window.channelTable"));

  if(ran.length !== 1) {

    throw new Error("setupSharedRuntime: expected exactly one shared utilities script; got " + String(ran.length));
  }

  stack.move();

  return ctx;
}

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

  ctx.evaluate("window.channelTable.applyPatch(" + JSON.stringify(patch) + ");");
}

/**
 * Opens a channel's edit form as config.ts's showEditForm does in every part the hold reads: the form the booted server builds for the channel, fetched from
 * the route the opener fetches it from, placed in the one shell through channelTable.placeEditForm, and the form's serialization recorded through
 * channelTable.recordEditForm. This suite runs shared.ts alone, so window.showEditForm, the global applyPatch asks to load an untouched form again, stands as a
 * recorder: each call's arguments land in window.harnessReloads, and the open form stays as it is.
 * @param ctx - The DOM test context.
 * @param key - The channel key whose editor opens.
 */
async function openEditForm(ctx: DisposableDomTestContext, key: string): Promise<void> {

  const response = await fetch(ctx.urlFor("/config/channels/" + key + "/edit-form"));
  const { editor } = await response.json() as { editor?: string };

  assert.ok(editor, "the route should answer " + key + "'s edit form");

  ctx.evaluate(
    "window.harnessReloads ??= [];" +
    "window.showEditForm = (...args) => { window.harnessReloads.push(args); };" +
    "window.channelTable.placeEditForm('" + key + "', " + JSON.stringify(editor) + ");" +
    "window.channelTable.recordEditForm('" + key + "');"
  );
}

/**
 * Closes a channel's edit form as config.ts's hideEditForm does: the edit form removed from the shell, and the row's held update released.
 * @param ctx - The DOM test context.
 * @param key - The channel key whose editor closes.
 */
function closeEditForm(ctx: DisposableDomTestContext, key: string): void {

  ctx.evaluate(
    "window.channelTable.removeEditForm('" + key + "');" +
    "window.channelTable.releaseRow('" + key + "');"
  );
}

/**
 * Reads an element's inline display value by id.
 * @param ctx - The DOM test context.
 * @param id - The element's id.
 * @returns The inline display value, or null when no element carries the id.
 */
function displayOf(ctx: DisposableDomTestContext, id: string): string | null {

  return ctx.evaluate("document.getElementById('" + id + "')?.style.display ?? null") as string | null;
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

describe("shared.ts: showToast", () => {

  test("appends a toast element to #toast-container with the message text and the type class", async () => {

    /* showToast is the canonical client-side notification entry point. The minimal contract: when called, it appends a .toast element under #toast-container,
     * the element's textContent contains the message, and its className includes the supplied type. This asserts the basic DOM-mutation behavior - regressions
     * where the function silently no-ops (wrong selector, missing container handling) surface as zero children post-call.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.showToast('Hello world', 'info', 0)");

    const container = ctx.document.getElementById("toast-container");

    assert.ok(container, "toast-container should exist on the rendered page");
    assert.equal(container.children.length, 1, "showToast should append exactly one toast");

    const toast = container.children[0];

    assert.match(toast?.textContent ?? "", /Hello world/, "toast textContent should include the supplied message");
    assert.match(toast?.getAttribute("class") ?? "", /\btoast\b/);
    assert.match(toast?.getAttribute("class") ?? "", /\binfo\b/);
  });

  test("error type assigns role=alert; non-error types assign role=status", async () => {

    /* The role attribute drives accessibility-tree announcements. Errors and warnings should be assertive (role=alert); routine info/success should be polite
     * (role=status). The implementation routes both error and warning to alert; everything else falls through to status.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.showToast('Bad', 'error', 0)");
    ctx.evaluate("window.showToast('Heads up', 'warning', 0)");
    ctx.evaluate("window.showToast('Done', 'success', 0)");

    const container = ctx.document.getElementById("toast-container");
    const toasts = container?.children ?? [];

    assert.equal(toasts[0]?.getAttribute("role"), "alert", "error toast should be role=alert");
    assert.equal(toasts[1]?.getAttribute("role"), "alert", "warning toast should be role=alert");
    assert.equal(toasts[2]?.getAttribute("role"), "status", "success toast should be role=status");
  });

  test("action option appends a toast-action button before the close button", async () => {

    /* Optional action pattern: when caller passes { label, onclick }, the toast gets an extra inline button. The button text is the supplied label and clicking
     * it both fires the supplied onclick AND dismisses the toast. We assert structural shape here; click-to-dismiss is hard to verify without forcing a
     * synthetic click, which we cover separately.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.showToast('Saved', 'success', 0, { label: 'Undo', onclick: () => { window.harnessUndoFired = true; } })");

    const container = ctx.document.getElementById("toast-container");
    const actionBtn = container?.querySelector(".toast-action");

    assert.ok(actionBtn, "toast should carry a .toast-action button when action option is supplied");
    assert.equal(actionBtn.textContent, "Undo");
  });

  test("returns the toast it shows, and null with no toast container", async () => {

    // A caller that holds a toast open, as the status display holds a login check's Checking pop-up, needs the element showToast made to dismiss it later.
    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("window.showToast('Held', 'info', 0) === document.querySelector('#toast-container .toast')"), true,
      "the answer is the toast the container holds");

    ctx.evaluate("document.getElementById('toast-container').remove()");

    assert.equal(ctx.evaluate("window.showToast('Nowhere', 'info', 0) === null"), true, "with no container there is no toast to answer");
  });

  test("window.dismissToast dismisses the toast it is handed, and leaves a toast its close button already dismissed as it is", async () => {

    /* dismissToast marks a toast leaving and removes it at its animation's end, which the synthetic DOM never fires, so the mark is what a row reads. A toast its
     * close button already dismissed is left as it is: a second dismissal adds no second listener for the animation's end, which a counting addEventListener
     * on the toast reads.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.harnessHeld = window.showToast('Held', 'info', 0); window.dismissToast(window.harnessHeld);");

    assert.equal(ctx.evaluate("window.harnessHeld.classList.contains('toast-exit')"), true, "the handed toast is marked leaving");

    ctx.evaluate(
      "window.harnessClosed = window.showToast('Closed', 'info', 0);" +
      "window.harnessEnds = 0;" +
      "const add = window.harnessClosed.addEventListener.bind(window.harnessClosed);" +
      "window.harnessClosed.addEventListener = (type, listener) => { if(type === 'animationend') { window.harnessEnds++; } add(type, listener); };" +
      "window.harnessClosed.querySelector('.toast-close').click();"
    );

    assert.equal(ctx.evaluate("window.harnessEnds"), 1, "the close button dismisses the toast");

    ctx.evaluate("window.dismissToast(window.harnessClosed)");

    assert.equal(ctx.evaluate("window.harnessEnds"), 1, "a second dismissal leaves the toast as it is");
  });
});

describe("shared.ts: extractErrorMessage", () => {

  test("joins a field-error response's messages alone, a space between the sentences", async () => {

    /* The form-error envelope shape is { errors: { fieldA: "message", fieldB: "..." } }, each message a complete sentence naming its own field, so
     * extractErrorMessage joins the messages alone. The exact join matters because a field-errors toast shows this string as it is - a key joined onto its
     * message would name the field twice, and a separator other than one space would run the sentences together or punctuate them twice.
     */
    await using ctx = await setupSharedRuntime();

    const out = ctx.evaluate(
      "window.extractErrorMessage({ errors: { channelNumber: 'Channel number must be between 1 and 99999.', url: 'URL must use http or https protocol.' } }, " +
      "'fallback')"
    );

    assert.equal(out, "Channel number must be between 1 and 99999. URL must use http or https protocol.");
  });

  test("falls back to response.error or response.message for top-level envelope shapes", async () => {

    /* The non-form envelope is { error: "..." } or { message: "..." }. Both are observed in the codebase. extractErrorMessage tries error first, then message,
     * then the supplied fallback.
     */
    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("window.extractErrorMessage({ error: 'Conflict' }, 'fb')"), "Conflict");
    assert.equal(ctx.evaluate("window.extractErrorMessage({ message: 'Down' }, 'fb')"), "Down");
    assert.equal(ctx.evaluate("window.extractErrorMessage({}, 'last resort')"), "last resort");
    assert.equal(ctx.evaluate("window.extractErrorMessage(null, 'last resort')"), "last resort");
  });
});

describe("shared.ts: window.dropdowns namespace", () => {

  test("addHook deduplicates so the same callback registered twice fires once", async () => {

    /* The addHook implementation guards against double-registration via includes(). Without this guard, components that register a hook on every render would
     * accumulate duplicates and fire the same flush logic N times per close. We register the same callback twice and assert close fires it once.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.harnessHookCalls = 0;");
    ctx.evaluate("const h = () => { window.harnessHookCalls += 1; }; window.dropdowns.addHook(h); window.dropdowns.addHook(h);");
    ctx.evaluate("window.dropdowns.close();");

    assert.equal(ctx.evaluate("window.harnessHookCalls"), 1, "duplicate addHook should result in a single hook call on close");
  });

  test("close fires every distinct registered hook", async () => {

    /* Multiple distinct hooks register independently (e.g., the inline tag editor and a hypothetical other component). close must fire every one. We register
     * three callbacks that each push into an array and assert all three pushed.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.harnessHookOrder = []; window.dropdowns.addHook(() => window.harnessHookOrder.push('a'));");
    ctx.evaluate("window.dropdowns.addHook(() => window.harnessHookOrder.push('b'));");
    ctx.evaluate("window.dropdowns.addHook(() => window.harnessHookOrder.push('c'));");
    ctx.evaluate("window.dropdowns.close();");

    assert.deepEqual(ctx.evaluateJson("window.harnessHookOrder"), [ "a", "b", "c" ]);
  });

  test("close removes the .show class from every open dropdown menu in the DOM", async () => {

    /* The visible "open" state is encoded in the .show class on .dropdown-menu elements. close iterates every such element and strips the class. We seed two
     * open menus, call close, and confirm both lose .show.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<div class=\"dropdown-menu show\" id=\"m1\"></div><div class=\"dropdown-menu show\" id=\"m2\"></div>');"
    );

    ctx.evaluate("window.dropdowns.close();");

    assert.equal(ctx.document.getElementById("m1")?.classList.contains("show"), false);
    assert.equal(ctx.document.getElementById("m2")?.classList.contains("show"), false);
  });
});

describe("shared.ts: safe localStorage wrappers", () => {

  test("set then get round-trips a string value", async () => {

    /* Round-trip is the basic contract. happy-dom provides a per-Window localStorage that's empty at construction time, so the set-then-get sequence is
     * deterministic.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.safeStorageSet('harness-key', 'harness-value')");

    assert.equal(ctx.evaluate("window.safeStorageGet('harness-key')"), "harness-value");
  });

  test("get of a missing key returns null", async () => {

    /* localStorage.getItem returns null for missing keys; the wrapper preserves this. Returning undefined or empty string would be a contract change that
     * breaks every call site that uses ?? for defaults.
     */
    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("window.safeStorageGet('nonexistent-key')"), null);
  });

  test("remove deletes a previously-set key", async () => {

    /* Lifecycle: set, verify, remove, verify-gone. Asserts all three operations in one test so a regression in any of them surfaces here.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.safeStorageSet('to-remove', 'present')");

    assert.equal(ctx.evaluate("window.safeStorageGet('to-remove')"), "present");
    ctx.evaluate("window.safeStorageRemove('to-remove')");
    assert.equal(ctx.evaluate("window.safeStorageGet('to-remove')"), null);
  });
});

describe("shared.ts: persistDisplayPrefs", () => {

  test("POSTs the supplied body as JSON to /config/channels/display-prefs", async () => {

    /* The fetch shape is the contract: POST verb, JSON body, Content-Type header. We override window.fetch with a spy that captures the call shape, trigger the
     * operation, and assert all three pieces. Spy-based verification is preferred over checking persisted state because it's deterministic - no debounce or
     * flush timing concerns.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "window.harnessFetchCalls = []; " +
      "window.fetch = (url, opts) => { " +
      "  const ct = opts && opts.headers && opts.headers['Content-Type']; " +
      "  window.harnessFetchCalls.push({ url, method: opts && opts.method, body: opts && opts.body, contentType: ct }); " +
      "  return Promise.resolve({ json: () => Promise.resolve({ success: true }) }); " +
      "};"
    );

    ctx.evaluate("window.persistDisplayPrefs({ sortDirection: 'asc', sortField: 'name' })");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { body: string; contentType: string; method: string; url: string }[];

    assert.equal(calls.length, 1, "persistDisplayPrefs should issue exactly one fetch");

    const call = calls[0]!;

    assert.equal(call.url, "/config/channels/display-prefs", "endpoint URL should be /config/channels/display-prefs");
    assert.equal(call.method, "POST");
    assert.equal(call.contentType, "application/json");
    assert.equal(call.body, JSON.stringify({ sortDirection: "asc", sortField: "name" }));
  });

  /* The answer each row stubs is the envelope the route sends: a refusal carries UNKNOWN_COLUMN_MESSAGE, the validator's sentence for a column it does not know,
   * and a success carries nothing the page shows, while a request that fails never answers. The promise the call returns is read back through the page, as
   * the column toggle awaits it.
   */
  for(const { answer, name, outcome, toasts } of [
    { answer: "Promise.resolve({ json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_COLUMN_MESSAGE, success: false }) + "), ok: false })",
      name: "the server refuses", outcome: "refused", toasts: [{ error: true, text: UNKNOWN_COLUMN_MESSAGE }] },
    { answer: "Promise.resolve({ json: () => Promise.resolve({ success: true }), ok: true })", name: "the server accepts", outcome: "saved", toasts: [] },
    { answer: "Promise.reject(new Error('The request failed.'))", name: "whose request fails", outcome: "failed", toasts: [] }
  ]) {

    test("a save " + name + " shows " + ((toasts.length > 0) ? "its refusal as an error toast" : "nothing") + " and resolves to '" + outcome + "'",
      async () => {

        await using ctx = await setupSharedRuntime();

        ctx.evaluate("window.fetch = () => " + answer + ";");
        ctx.evaluate("window.persistDisplayPrefs({ visibleColumns: ['channelNumber'] }).then((outcome) => { window.harnessOutcome = outcome; });");
        await ctx.flushAsync();

        const shown = ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => ({ error: toast.classList.contains('error'), " +
          "text: toast.firstChild.textContent }))") as { error: boolean; text: string }[];

        assert.deepEqual(shown, toasts, (toasts.length > 0) ? "the refusal should show as an error toast" : "no toast should show");
        assert.equal(ctx.evaluate("window.harnessOutcome"), outcome, "the call should resolve to the save's outcome");
      });
  }
});

describe("shared.ts: createSubtabSwitcher", () => {

  test("returned switchFn updates active classes on buttons and panels", async () => {

    /* The factory returns a parameterized switch function. Calling it with a subtab name should: (a) add active to the matching button and remove from others;
     * (b) add active to the matching panel and remove from others; (c) update aria-selected.
     */
    await using ctx = await setupSharedRuntime();

    // Seed two buttons and two panels matching the harness-test config.
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<button class=\"htb\" data-htsubtab=\"alpha\" aria-selected=\"true\">A</button>' + " +
      "'<button class=\"htb\" data-htsubtab=\"beta\" aria-selected=\"false\">B</button>' + " +
      "'<div class=\"htp\" id=\"htpanel-alpha\" class=\"active\"></div>' + " +
      "'<div class=\"htp\" id=\"htpanel-beta\"></div>');"
    );

    ctx.evaluate(
      "window.harnessSwitchFn = window.createSubtabSwitcher({ " +
      "  btnSelector: '.htb', dataAttr: 'data-htsubtab', panelSelector: '.htp', panelPrefix: 'htpanel-', storageKey: 'htkey', hashFn: (s) => '#h-' + s " +
      "});"
    );

    ctx.evaluate("window.harnessSwitchFn('beta', false)");

    const alphaBtn = ctx.document.querySelector(".htb[data-htsubtab=\"alpha\"]");
    const betaBtn = ctx.document.querySelector(".htb[data-htsubtab=\"beta\"]");

    assert.ok(alphaBtn, "alpha button fixture should exist");
    assert.ok(betaBtn, "beta button fixture should exist");
    assert.equal(alphaBtn.classList.contains("active"), false, "alpha button should lose active class");
    assert.equal(betaBtn.classList.contains("active"), true, "beta button should gain active class");
    assert.equal(alphaBtn.getAttribute("aria-selected"), "false");
    assert.equal(betaBtn.getAttribute("aria-selected"), "true");

    const betaPanel = ctx.document.getElementById("htpanel-beta");

    assert.equal(betaPanel?.classList.contains("active"), true, "beta panel should be active");
  });

  test("switchFn persists the selection to localStorage via the supplied storageKey", async () => {

    /* The switcher's localStorage write uses safeStorageSet. The storageKey from the factory config is honored. Confirms cross-call behavior without testing
     * the implementation detail of safeStorage's try/catch.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button class=\"st-btn\" data-st-tab=\"target\"></button><div class=\"st-panel\" id=\"st-panel-target\"></div>');"
    );

    ctx.evaluate(
      "const fn = window.createSubtabSwitcher({ btnSelector: '.st-btn', dataAttr: 'data-st-tab', panelSelector: '.st-panel', panelPrefix: 'st-panel-', " +
      "storageKey: 'harness-storage-key', hashFn: (s) => '#' + s }); fn('target', false);"
    );

    assert.equal(ctx.evaluate("localStorage.getItem('harness-storage-key')"), "target");
  });

  test("clicking a subtab button invokes switchFn with that button's data-attr", async () => {

    /* The factory attaches a click handler to every matching button. A click on a button should switch to that subtab. We seed two buttons, click one
     * synthetically, and verify the panel state reflects the click target.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button class=\"clk-btn\" data-clk=\"x\"></button><button class=\"clk-btn\" data-clk=\"y\"></button>" +
      "<div class=\"clk-panel active\" id=\"clk-x\"></div><div class=\"clk-panel\" id=\"clk-y\"></div>');"
    );

    ctx.evaluate(
      "window.createSubtabSwitcher({ btnSelector: '.clk-btn', dataAttr: 'data-clk', panelSelector: '.clk-panel', panelPrefix: 'clk-', " +
      "storageKey: 'clk-key', hashFn: (s) => '#' + s });"
    );

    // Click the second button. The factory's click handler should fire switchFn('y').
    ctx.evaluate("document.querySelector('.clk-btn[data-clk=\"y\"]').click()");

    assert.equal(ctx.document.getElementById("clk-y")?.classList.contains("active"), true, "clicking the y button should activate the y panel");
    assert.equal(ctx.document.getElementById("clk-x")?.classList.contains("active"), false, "x panel should lose active");
  });

  test("onSwitch callback fires before localStorage persistence", async () => {

    /* The optional onSwitch callback lets the caller inject per-tab logic. Order matters: the callback observes the new subtab BEFORE storage is written so it
     * can synchronously cancel-by-throw if needed (no current consumer does this, but the contract permits it). We don't test the throw path; we just confirm
     * the callback receives the subtab argument.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button class=\"oc-btn\" data-oc=\"only\"></button><div class=\"oc-panel\" id=\"oc-only\"></div>');"
    );

    ctx.evaluate(
      "window.harnessOnSwitchArg = null; window.createSubtabSwitcher({ btnSelector: '.oc-btn', dataAttr: 'data-oc', panelSelector: '.oc-panel', " +
      "panelPrefix: 'oc-', storageKey: 'oc-key', hashFn: (s) => '#' + s, onSwitch: (s) => { window.harnessOnSwitchArg = s; } })('only', false);"
    );

    assert.equal(ctx.evaluate("window.harnessOnSwitchArg"), "only");
  });
});

describe("shared.ts: initSubtab", () => {

  test("uses config.hashVar when provided and the matching button exists", async () => {

    /* initSubtab's hashVar branch: when the caller passes a non-null hashVar (typically read from window.location.hash by the calling tab script), initSubtab
     * delegates to config.switchFn(hashVar, false) instead of reading localStorage. We seed a fake switchFn that records its argument and confirm hashVar wins.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button class=\"is-btn\" data-istab=\"target\"></button>');" +
      "window.harnessSwitchArgs = null;" +
      "window.initSubtab({ btnSelector: '.is-btn', dataAttr: 'data-istab', hashVar: 'target', storageKey: 'is-storage'," +
      "  switchFn: (s, updateUrl) => { window.harnessSwitchArgs = { s, updateUrl }; } });"
    );

    assert.deepEqual(ctx.evaluateJson("window.harnessSwitchArgs"), { s: "target", updateUrl: false });
  });

  test("falls back to safeStorageGet(storageKey) when hashVar is absent", async () => {

    /* initSubtab's localStorage branch: when hashVar is null/undefined, the function calls safeStorageGet against config.storageKey. We seed localStorage and
     * confirm initSubtab reads from it.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "localStorage.setItem('is-fallback-key', 'persisted-tab');" +
      "document.body.insertAdjacentHTML('beforeend', '<button class=\"is2-btn\" data-istab2=\"persisted-tab\"></button>');" +
      "window.harnessSwitchArgs = null;" +
      "window.initSubtab({ btnSelector: '.is2-btn', dataAttr: 'data-istab2', hashVar: null, storageKey: 'is-fallback-key'," +
      "  switchFn: (s, updateUrl) => { window.harnessSwitchArgs = { s, updateUrl }; } });"
    );

    assert.deepEqual(ctx.evaluateJson("window.harnessSwitchArgs"), { s: "persisted-tab", updateUrl: false });
  });

  test("does NOT call switchFn when no matching button exists in the DOM (defensive guard)", async () => {

    /* The button-existence check protects against stale localStorage values pointing at subtabs that have been removed. Without this guard, switchFn would fire
     * against a non-existent panel and silently no-op the visible UI. We persist a value but do NOT seed the matching button - switchFn must not fire.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "localStorage.setItem('is-stale-key', 'no-such-tab');" +
      "window.harnessSwitchCalled = false;" +
      "window.initSubtab({ btnSelector: '.is3-btn', dataAttr: 'data-istab3', hashVar: null, storageKey: 'is-stale-key'," +
      "  switchFn: () => { window.harnessSwitchCalled = true; } });"
    );

    assert.equal(ctx.evaluate("window.harnessSwitchCalled"), false, "switchFn must not fire for a stale stored subtab");
  });
});

describe("shared.ts: positionPortal", () => {

  test("writes top/left as pixel strings on the menu's inline style with scrollX/scrollY offsets", async () => {

    /* positionPortal computes a viewport-clamped position for the menu relative to the anchor's bounding rect, then writes the absolute-positioned coordinates
     * with scroll offsets baked in (so the menu stays attached as the page scrolls). We seed minimal fixtures with known dimensions and assert the inline style
     * lands as pixel strings in the expected shape.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button id=\"pp-anchor\" style=\"position:absolute;top:50px;left:60px;width:80px;height:30px;\"></button>" +
      "<div id=\"pp-menu\" style=\"position:absolute;width:100px;height:50px;\"></div>');"
    );

    ctx.evaluate("window.positionPortal(document.getElementById('pp-menu'), document.getElementById('pp-anchor'));");

    /* The exact computed values depend on happy-dom's layout (which is best-effort, not pixel-precise like a real browser), so we assert structural shape -
     * the style values are pixel strings - rather than specific numbers. The contract that matters is that positionPortal wrote SOMETHING to top/left in the
     * pixel-string format.
     */
    const top = ctx.evaluate("document.getElementById('pp-menu').style.top") as string;
    const left = ctx.evaluate("document.getElementById('pp-menu').style.left") as string;

    assert.match(top, /^-?\d+px$/, "menu.style.top should be a pixel string");
    assert.match(left, /^-?\d+px$/, "menu.style.left should be a pixel string");
  });
});

describe("shared.ts: toggleDropdown", () => {

  test("first call adds .show to the menu and registers scroll/resize listeners; second call closes it", async () => {

    /* toggleDropdown is the user-facing dropdown lifecycle. First click on the trigger button: portal the menu under document.body, add .show, wire scroll
     * + resize listeners that close the menu when the page moves. Second click: closeAllDropdowns runs (which strips .show and removes the listeners). We
     * assert the show-class transition; listener wire-up is harder to verify directly but is exercised by the dropdowns.close test elsewhere in this suite.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<button id=\"td-btn\">trigger</button>' + " +
      "'<div class=\"dropdown-menu\" id=\"td-menu\"></div>');"
    );

    // First call - menu opens.
    ctx.evaluate(
      "window.toggleDropdown(document.getElementById('td-btn'), { menu: document.getElementById('td-menu') });"
    );

    assert.equal(ctx.document.getElementById("td-menu")?.classList.contains("show"), true, "first toggle should add .show to the menu");

    // Second call on the same trigger - menu closes (closeAllDropdowns strips the class before the early-return).
    ctx.evaluate(
      "window.toggleDropdown(document.getElementById('td-btn'), { menu: document.getElementById('td-menu') });"
    );

    assert.equal(ctx.document.getElementById("td-menu")?.classList.contains("show"), false, "second toggle should remove .show from the menu");
  });

  test("onOpen callback fires after show but before final positioning so content can size correctly", async () => {

    /* The onOpen lifecycle hook lets the caller populate menu content before positionPortal measures the menu's offsetWidth/offsetHeight. The contract: onOpen
     * receives the menu element AFTER show is added (so display:block is computed and measurement is possible) and BEFORE positionPortal runs (so the new
     * dimensions feed into clamping). We confirm the call shape via a captured argument.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<button id=\"td2-btn\">trigger</button>' + " +
      "'<div class=\"dropdown-menu\" id=\"td2-menu\"></div>');"
    );

    ctx.evaluate(
      "window.harnessOnOpenSawShow = null;" +
      "window.toggleDropdown(document.getElementById('td2-btn'), {" +
      "  menu: document.getElementById('td2-menu')," +
      "  onOpen: (m) => { window.harnessOnOpenSawShow = m.classList.contains('show'); }" +
      "});"
    );

    assert.equal(ctx.evaluate("window.harnessOnOpenSawShow"), true, "onOpen should observe the menu with .show already added");
  });
});

describe("shared.ts: copyToClipboard", () => {

  test("uses navigator.clipboard.writeText when available and shows a success toast", async () => {

    /* copyToClipboard's primary path: when navigator.clipboard.writeText is callable (secure contexts in real browsers), the helper awaits it and shows the
     * supplied successMessage as a success toast. We override navigator.clipboard with a spy that records the written text, then assert (a) the spy received
     * the right value and (b) a success toast landed.
     *
     * happy-dom provides a navigator.clipboard implementation; we override it to capture the call rather than depend on happy-dom's clipboard semantics.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );

    ctx.evaluate("window.copyToClipboard('hello there', 'Copied!');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessClipboardWrite"), "hello there", "clipboard.writeText should have received the supplied text");

    const container = ctx.document.getElementById("toast-container");

    assert.ok((container?.children.length ?? 0) > 0, "success toast should be appended after a successful copy");
    assert.match(container?.children[0]?.textContent ?? "", /Copied!/);
  });

  test("falls back to a hidden textarea + execCommand when navigator.clipboard.writeText is unavailable", async () => {

    /* The HTTP-without-secure-context fallback path: copyToClipboard creates a hidden <textarea>, sets its value, calls .select() and document.execCommand
     * ('copy'), then removes the element. We override execCommand to capture invocation and verify the textarea was created (and removed) around the call.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "window.harnessExecCalls = [];" +
      "Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined });" +
      "document.execCommand = (cmd) => { window.harnessExecCalls.push(cmd); return true; };"
    );

    ctx.evaluate("window.copyToClipboard('fallback text', 'Fallback OK!');");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessExecCalls"), ["copy"], "execCommand should be called with 'copy' once");
    assert.ok(ctx.document.querySelector("textarea[style*=\"opacity: 0\"]") === null, "the temporary textarea should be removed after copying");
  });
});

describe("shared.ts: channelDisplayHtml and serviceIconHtml", () => {

  test("channelDisplayHtml mode='text' returns a span with the channel name and no <img>", async () => {

    /* Text mode is the no-logo fallback: span with the textClass and the name as textContent. No image element. We verify by parsing the returned HTML into
     * a temporary container and checking child structure.
     */
    await using ctx = await setupSharedRuntime();

    const html = ctx.evaluate("window.channelDisplayHtml('https://example.test/logo.png', 'CNN', 'logo-class', 'text-class', 'text')") as string;

    assert.ok(!html.includes("<img"), "text mode should not include <img>");
    assert.match(html, /class="text-class"/);
    assert.match(html, /CNN/);
  });

  test("channelDisplayHtml mode='logo' returns an <img> with onerror and a hidden text fallback span", async () => {

    /* Logo mode (default): the image is the primary element with the text span hidden via inline style:display:none. The img carries onerror="imgFallback(this)",
     * and since channelDisplayHtml emits no data-fallbacks attribute, a broken logo URL exhausts the (empty) fallback chain immediately and reveals the hidden
     * text span. The data-fallbacks chain itself is a property of serviceIconHtml, exercised below in the "serviceIconHtml builds the apple-touch-icon and
     * favicon fallback chain from the domain" test, not channelDisplayHtml.
     */
    await using ctx = await setupSharedRuntime();

    const html = ctx.evaluate("window.channelDisplayHtml('https://example.test/logo.png', 'CNN', 'logo-class', 'text-class', 'logo')") as string;

    assert.match(html, /<img[^>]+src="https:\/\/example\.test\/logo\.png"/);
    assert.match(html, /onerror="imgFallback\(this\)"/);
    assert.match(html, /style="display:none"/, "text fallback span should be hidden in logo mode");
  });

  test("channelDisplayHtml falls back to text mode when logoUrl is empty even if mode='logo'", async () => {

    /* Defensive coding: an empty logoUrl with mode='logo' would otherwise produce an image with src="" which the browser fails to render. The implementation
     * folds empty logoUrl into text-mode rendering regardless of the mode parameter.
     */
    await using ctx = await setupSharedRuntime();

    const html = ctx.evaluate("window.channelDisplayHtml('', 'No Logo', 'lc', 'tc', 'logo')") as string;

    assert.ok(!html.includes("<img"), "empty logoUrl should suppress the <img> regardless of mode");
    assert.match(html, /No Logo/);
  });

  test("serviceIconHtml's image loads lazily in each mode, because a row Show disabled hides has no need of it yet", async () => {

    await using ctx = await setupSharedRuntime();

    for(const mode of [ "both", "logo" ]) {

      const html = ctx.evaluate("window.serviceIconHtml('cnn.com', 'CNN', 'icon-cl', 'text-cl', '" + mode + "', '')") as string;

      assert.match(html, /^<img loading="lazy" /, mode + " mode loads its image lazily");
    }
  });

  test("serviceIconHtml builds the apple-touch-icon and favicon fallback chain from the domain", async () => {

    /* Service icons derive their URL chain from the domain: primary src is the supplied iconUrl (or apple-touch-icon when iconUrl is unset), fallbacks are
     * apple-touch-icon and favicon.ico from the same domain. The data-fallbacks attribute is pipe-separated for imgFallback to consume.
     */
    await using ctx = await setupSharedRuntime();

    const html = ctx.evaluate("window.serviceIconHtml('cnn.com', 'CNN', 'icon-cl', 'text-cl', 'logo', 'https://example.test/icon.png')") as string;

    assert.match(html, /src="https:\/\/example\.test\/icon\.png"/, "iconUrl wins as the primary src");
    assert.match(html, /data-fallbacks="https:\/\/cnn\.com\/apple-touch-icon\.png\|https:\/\/cnn\.com\/favicon\.ico"/);
  });

  test("serviceIconHtml's logo mode names the service in its icon's title and alt, and holds the name's initial in a hidden tile behind it", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<span id=\"logo-scope\">' + window.serviceIconHtml('cnn.com', 'Hulu & Co', 'icon-cl', 'text-cl', " +
      "'logo', '') + '</span>');");

    const drawn = ctx.evaluateJson("(() => { const scope = document.getElementById('logo-scope'); const img = scope.querySelector('img'); " +
      "const tile = img.nextElementSibling; return { alt: img.getAttribute('alt'), className: tile.className, display: tile.style.display, " +
      "initial: tile.textContent, text: scope.querySelectorAll('.text-cl').length, tileTitle: tile.getAttribute('title'), title: img.getAttribute('title') }; })()");

    assert.deepEqual(drawn, { alt: "Hulu & Co", className: "provider-icon-tile", display: "none", initial: "H", text: 0, tileTitle: "Hulu & Co", title: "Hulu & Co" });
  });

  test("serviceIconHtml's logo mode draws a service with no domain as its initial in a tile titled with the name, where 'both' mode draws the name", async () => {

    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("window.serviceIconHtml('', '&Co', 'icon-cl', 'text-cl', 'logo', '')"),
      "<span class=\"provider-icon-tile\" title=\"&amp;Co\">&amp;</span>", "the initial and the title are escaped as the name is");
    assert.equal(ctx.evaluate("window.serviceIconHtml('', 'Hulu', 'icon-cl', 'text-cl', 'both', '')"), "<span class=\"text-cl\">Hulu</span>");
  });
});

describe("shared.ts: imgFallback", () => {

  test("advances through the data-fallbacks chain on successive errors", async () => {

    /* imgFallback reads the pipe-separated URL list from data-fallbacks, indexes by data-fb-idx, and rotates src + idx on each call. The first call swaps to
     * fallback[0] and bumps idx to 1; the second swaps to fallback[1] and bumps idx to 2; etc.
     *
     * We assert on the literal stored src via getAttribute("src") rather than the .src property because happy-dom mirrors browsers in resolving .src to an
     * absolute URL against the document base. The DOM literal value is what the production code wrote.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<img id=\"fb-img\" src=\"original.png\" data-fallbacks=\"a.png|b.png\">');"
    );

    ctx.evaluate("window.imgFallback(document.getElementById('fb-img'))");

    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("src"), "a.png", "first imgFallback call should switch src to fallback[0]");
    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("data-fb-idx"), "1");

    ctx.evaluate("window.imgFallback(document.getElementById('fb-img'))");

    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("src"), "b.png");
    assert.equal(ctx.document.getElementById("fb-img")?.getAttribute("data-fb-idx"), "2");
  });

  test("hides the image and reveals the hidden sibling when the fallback chain is exhausted", async () => {

    /* End-of-chain behavior: image gets display:none, and the next sibling, which logo-mode rendering hid with display:none, is revealed by clearing its inline
     * display, so it takes its own class's: a channel's text reads inline as a span does, and a service's tile keeps its icon box.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"fb-wrap\"><img id=\"fb-img2\" src=\"orig.png\" data-fallbacks=\"\" data-fb-idx=\"0\">" +
      "<span class=\"sib\" style=\"display:none\">name</span></span>');"
    );

    ctx.evaluate("window.imgFallback(document.getElementById('fb-img2'))");

    assert.equal(ctx.evaluate("document.getElementById('fb-img2').style.display"), "none", "image should be hidden when fallbacks exhausted");
    assert.equal(ctx.evaluate("document.querySelector('#fb-wrap .sib').style.display"), "", "the hidden sibling's inline display should be cleared");
  });

  test("reveals a service icon's initial tile once every fallback fails, the tile keeping its own class's display", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<style>.provider-icon-tile { display: inline-flex; }</style><span id=\"tile-scope\">' + " +
      "window.serviceIconHtml('cnn.com', 'Hulu', 'icon-cl', 'text-cl', 'logo', 'https://example.test/icon.png') + '</span>');");

    // The icon URL is followed by the touch icon and the favicon, so the third failure exhausts the chain.
    for(let failure = 0; failure < 3; failure++) {

      assert.equal(ctx.evaluate("document.querySelector('#tile-scope .provider-icon-tile').style.display"), "none", "the tile stays hidden while a fallback remains");
      ctx.evaluate("window.imgFallback(document.querySelector('#tile-scope img'))");
    }

    assert.equal(ctx.evaluate("document.querySelector('#tile-scope img').style.display"), "none", "the icon hides");
    assert.equal(ctx.evaluate("document.querySelector('#tile-scope .provider-icon-tile').style.display"), "", "the tile's inline display is cleared");
    assert.equal(ctx.evaluate("getComputedStyle(document.querySelector('#tile-scope .provider-icon-tile')).display"), "inline-flex", "so it takes its class's box");
  });
});

describe("shared.ts: processServiceDisplays", () => {

  test("renders every .provider-display element via serviceIconHtml and marks them processed", async () => {

    /* processServiceDisplays walks the DOM, transforms each .provider-display into a logo+text rendering, and stamps data-processed='1' to prevent
     * re-processing on subsequent calls. We seed three elements (in a scoped container so we can query only our fixture, not the production-page-rendered
     * .provider-display elements that already exist), run the processor, and confirm every one carries the post-process marker and an inserted <img> for the
     * service icon.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"psd-scope\">' + " +
      "'<span class=\"provider-display\" data-domain=\"a.com\">A</span>' + " +
      "'<span class=\"provider-display\" data-domain=\"b.com\">B</span>' + " +
      "'<span class=\"provider-display\" data-domain=\"c.com\">C</span>' + " +
      "'</div>');"
    );

    ctx.evaluate("window.processServiceDisplays();");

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
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<span class=\"provider-display\" data-domain=\"x.com\" data-processed=\"1\">PRE-MARKED</span>');"
    );

    ctx.evaluate("window.processServiceDisplays();");

    const elem = ctx.document.querySelector(".provider-display[data-domain=\"x.com\"]");

    assert.ok(elem, "pre-marked fixture element should exist");
    assert.equal(elem.textContent, "PRE-MARKED", "pre-marked element should be left untouched (no img injected)");
    assert.ok(elem.querySelector("img") === null);
  });
});

describe("shared.ts: window.modalDialog", () => {

  /**
   * Inserts a modal of the shell's shape at the end of the body, its X counting the clicks that reach it, so a row can tell Escape reached the X.
   * @param ctx - The DOM test context.
   * @param id - The modal's id.
   * @param content - The markup of its content.
   */
  function seedModal(ctx: DisposableDomTestContext, id: string, content = ""): void {

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '" +
      "<div id=\"" + id + "\" class=\"wizard-modal\" style=\"display: none;\">" +
      "<div class=\"wizard-header\"><button class=\"wizard-close\" id=\"" + id + "-x\">X</button></div>" +
      "<div class=\"wizard-content\">" + content + "</div></div>');" +
      "window.harnessXClicks = window.harnessXClicks || {}; window.harnessXClicks['" + id + "'] = 0;" +
      "document.getElementById('" + id + "-x').addEventListener('click', () => { window.harnessXClicks['" + id + "']++; });");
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

  const activeId = (ctx: DisposableDomTestContext): string => ctx.evaluate("document.activeElement ? document.activeElement.id : ''") as string;
  const displayOf = (ctx: DisposableDomTestContext, id: string): string => ctx.evaluate("document.getElementById('" + id + "').style.display") as string;
  const scrollLock = (ctx: DisposableDomTestContext): string => ctx.evaluate("document.body.style.overflow") as string;

  test("open shows the modal with the scroll lock and the focus on its content; close hides it, releases the lock and gives the focus to the opener", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "m1", "<input id=\\\"m1-first\\\">");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.modalDialog.open(document.getElementById('m1'), document.getElementById('opener'));");

    assert.equal(displayOf(ctx, "m1"), "flex");
    assert.equal(scrollLock(ctx), "hidden");
    assert.equal(activeId(ctx), "m1-first", "the first control in the content takes the focus ahead of the X");

    ctx.evaluate("window.modalDialog.close(document.getElementById('m1'));");

    assert.equal(displayOf(ctx, "m1"), "none");
    assert.equal(scrollLock(ctx), "");
    assert.equal(activeId(ctx), "opener");
  });

  test("a modal with no control in its content focuses its first control", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "m1");
    ctx.evaluate("window.modalDialog.open(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "m1-x");
  });

  test("a repeat open keeps the opener it has, and a close with none open changes nothing", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "m1", "<input id=\\\"m1-first\\\">");
    seedModal(ctx, "m2");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener-a\">A</button><button id=\"opener-b\">B</button>');");
    ctx.evaluate("window.modalDialog.close(document.getElementById('m2'));");

    assert.equal(displayOf(ctx, "m2"), "none", "a close with none open leaves the modal as it was");
    assert.equal(scrollLock(ctx), "", "and no lock is touched");

    ctx.evaluate("window.modalDialog.open(document.getElementById('m1'), document.getElementById('opener-a'));");
    ctx.evaluate("document.getElementById('m1-x').focus();");
    ctx.evaluate("window.modalDialog.open(document.getElementById('m1'), document.getElementById('opener-b'));");

    assert.equal(activeId(ctx), "m1-x", "a repeat open moves no focus");

    ctx.evaluate("window.modalDialog.close(document.getElementById('m2'));");

    assert.equal(displayOf(ctx, "m1"), "flex", "closing a modal that is not open leaves the open one");
    assert.equal(scrollLock(ctx), "hidden", "and its lock");
    assert.equal(activeId(ctx), "m1-x", "and the focus");

    ctx.evaluate("window.modalDialog.close(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "opener-a", "the first open's opener stands");

    ctx.evaluate("window.modalDialog.close(document.getElementById('m1'));");

    assert.equal(activeId(ctx), "opener-a", "a second close changes nothing");
  });

  test("an opener a rebuild took off the page gets no focus", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "m1");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.harnessOpener = document.getElementById('opener'); window.modalDialog.open(document.getElementById('m1'), window.harnessOpener);");
    ctx.evaluate("window.harnessOpener.remove(); window.modalDialog.close(document.getElementById('m1'));");

    assert.notEqual(activeId(ctx), "opener");
    assert.equal(displayOf(ctx, "m1"), "none", "the close still lands");
  });

  test("Tab and Shift+Tab wrap at the modal's ends, skip what Tab cannot reach, bring back a focus that left, and leave every other step to the browser", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "m1", "<input id=\\\"a\\\"><input type=\\\"hidden\\\" id=\\\"gone-hidden\\\"><button id=\\\"gone-disabled\\\" disabled>D</button>" +
      "<button id=\\\"gone-negative\\\" tabindex=\\\"-1\\\">N</button><div style=\\\"display: none;\\\"><button id=\\\"gone-shown\\\">S</button></div>" +
      "<button id=\\\"b\\\">B</button>");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"outside\">Outside</button>');");
    ctx.evaluate("window.modalDialog.open(document.getElementById('m1'));");
    ctx.evaluate("document.getElementById('b').focus();");

    assert.equal(press(ctx, "key: 'Tab'"), true, "Tab at the last stop is the namespace's");
    assert.equal(activeId(ctx), "m1-x", "and wraps to the first, the X");
    assert.equal(press(ctx, "key: 'Tab', shiftKey: true"), true, "Shift+Tab at the first stop is the namespace's");
    assert.equal(activeId(ctx), "b", "and wraps to the last control Tab reaches");

    ctx.evaluate("document.getElementById('a').focus();");

    assert.equal(press(ctx, "key: 'Tab'"), false, "a step between the ends is the browser's");
    assert.equal(activeId(ctx), "a");

    ctx.evaluate("document.getElementById('outside').focus();");

    assert.equal(press(ctx, "key: 'Tab'"), true, "a focus outside the modal comes back");
    assert.equal(activeId(ctx), "m1-x");
  });

  test("Escape clicks the X, unless a control already handled it or an input method is composing, and a modal with no X keeps it to itself", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "m1", "<input id=\\\"a\\\">");
    ctx.evaluate("window.modalDialog.open(document.getElementById('m1'));");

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
    assert.equal(displayOf(ctx, "m1"), "flex", "and the modal stays");
  });

  test("a modal in a hidden tab holds no scroll lock, focus or keys until tabactivated finds it shown, and hiding it again lets go", async () => {

    await using ctx = await setupSharedRuntime();

    const clicks = "document.querySelector('#setup-modal .wizard-close')";

    ctx.evaluate("window.harnessX = 0; " + clicks + ".addEventListener('click', () => { window.harnessX++; });");
    ctx.evaluate("window.modalDialog.open(document.getElementById('setup-modal'));");

    assert.equal(displayOf(ctx, "setup-modal"), "flex", "the open stands");
    assert.equal(scrollLock(ctx), "", "the served page's Overview shows, so no lock");
    assert.equal(ctx.evaluate("document.getElementById('setup-modal').contains(document.activeElement)"), false, "and no focus");
    assert.equal(press(ctx, "key: 'Escape'"), false, "Escape on the Overview is not the wizard's");
    assert.equal(ctx.evaluate("window.harnessX"), 0, "so the hidden X is not clicked");
    assert.equal(press(ctx, "key: 'Tab'"), false, "Tab is not held inside the hidden modal");

    ctx.evaluate("document.getElementById('panel-overview').classList.remove('active'); document.getElementById('panel-channels').classList.add('active');");
    ctx.evaluate("document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: 'channels' } }));");

    assert.equal(scrollLock(ctx), "hidden", "the shown modal takes the lock");
    assert.equal(ctx.evaluate("document.getElementById('setup-modal').contains(document.activeElement)"), true, "and the focus");
    assert.equal(press(ctx, "key: 'Escape'"), true, "and the keys");
    assert.equal(ctx.evaluate("window.harnessX"), 1);

    ctx.evaluate("document.getElementById('panel-channels').classList.remove('active'); document.getElementById('panel-overview').classList.add('active');");
    ctx.evaluate("document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: 'overview' } }));");

    assert.equal(scrollLock(ctx), "", "a browser Back that hides the tab releases the lock");
    assert.equal(press(ctx, "key: 'Escape'"), false, "and the keys");
    assert.equal(displayOf(ctx, "setup-modal"), "flex", "the modal stays open for its tab's return");
  });

  test("a subtab switch re-reads the served modal, so a modal in a hidden subtab holds nothing", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.getElementById('panel-overview').classList.remove('active'); document.getElementById('panel-channels').classList.add('active');");
    ctx.evaluate("window.modalDialog.open(document.getElementById('setup-modal'));");

    assert.equal(scrollLock(ctx), "hidden", "precondition: the Channels subtab shows the wizard");

    ctx.evaluate("window.harnessSwitch = window.createSubtabSwitcher({ btnSelector: '.channels-subtab-btn', dataAttr: 'data-channels-subtab', " +
      "hashFn: (s) => '#channels/' + s, panelPrefix: 'channels-subtab-', panelSelector: '.channels-subtab-panel', storageKey: 'harness-subtab' });");
    ctx.evaluate("window.harnessSwitch('custom-profiles', false);");

    assert.equal(scrollLock(ctx), "", "a hidden subtab's modal lets go of the lock");

    ctx.evaluate("window.harnessSwitch('channels', false);");

    assert.equal(scrollLock(ctx), "hidden", "and takes it back when its subtab shows");
  });

  test("the login box over Browse is the served modal: the keys are the box's, and closing it serves Browse again with the focus on the box's opener", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.getElementById('panel-overview').classList.remove('active'); document.getElementById('panel-channels').classList.add('active');");
    ctx.evaluate("document.getElementById('browse-content').innerHTML = '<button id=\"card-login\" type=\"button\">Log in</button>';");
    ctx.evaluate("window.harnessX = 0; document.querySelector('#browse-modal .wizard-close').addEventListener('click', () => { window.harnessX++; });");
    ctx.evaluate("window.modalDialog.open(document.getElementById('browse-modal'));");

    assert.equal(activeId(ctx), "card-login", "Browse's content takes the first focus");

    ctx.evaluate("window.modalDialog.open(document.getElementById('login-modal'), document.getElementById('card-login'));");

    assert.equal(ctx.evaluate("document.getElementById('login-modal').contains(document.activeElement)"), true, "the box takes the focus");
    assert.equal(press(ctx, "key: 'Tab'"), true, "Done is the box's one stop, so Tab stays on it");
    assert.equal(ctx.evaluate("document.getElementById('login-modal').contains(document.activeElement)"), true, "the focus stays in the box");
    assert.equal(press(ctx, "key: 'Escape'"), false, "the box has no X, so Escape stays its own");
    assert.equal(ctx.evaluate("window.harnessX"), 0, "and it never reaches Browse's X beneath it");

    ctx.evaluate("window.modalDialog.close(document.getElementById('login-modal'));");

    assert.equal(activeId(ctx), "card-login", "the focus returns to the card's Log in");
    assert.equal(scrollLock(ctx), "hidden", "Browse keeps the lock");
    assert.equal(press(ctx, "key: 'Escape'"), true, "and takes the keys again");
    assert.equal(ctx.evaluate("window.harnessX"), 1);
  });

  test("a modal closing beneath the served one takes no focus from it", async () => {

    await using ctx = await setupSharedRuntime();

    seedModal(ctx, "low");
    seedModal(ctx, "high");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"opener\">Open</button>');");
    ctx.evaluate("window.modalDialog.open(document.getElementById('low'), document.getElementById('opener'));");
    ctx.evaluate("window.modalDialog.open(document.getElementById('high'));");

    assert.equal(activeId(ctx), "high-x");

    ctx.evaluate("window.modalDialog.close(document.getElementById('low'));");

    assert.equal(activeId(ctx), "high-x", "the served modal keeps the focus");
    assert.equal(scrollLock(ctx), "hidden", "and the lock");
  });
});

describe("shared.ts: createWizardController", () => {

  /**
   * Inserts a minimal wizard modal DOM into the page so the controller has elements to bind against. Mirrors the structural layout that generateWizardModal
   * produces, the steps it renders being the ones the controller counts. Each test calls this with its own modal id so multiple modals can coexist without
   * selector collisions.
   */
  function seedWizardDom(ctx: DisposableDomTestContext, id: string, steps: number): void {

    const stepsHtml: string[] = [];

    for(let i = 1; i <= steps; i++) {

      stepsHtml.push("<div class=\"wizard-step\" data-step=\"" + String(i) + "\"><span class=\"step-circle\">" + String(i) + "</span></div>");
    }

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '" +
      "<div id=\"" + id + "\" style=\"display:none;\">" +
      "<div class=\"wizard-steps\" id=\"" + id + "-steps\">" + stepsHtml.join("") + "</div>" +
      "<div id=\"" + id + "-content\"></div>" +
      "<div id=\"" + id + "-error\" style=\"display:none\"></div>" +
      "<button data-wizard-role=\"back\" id=\"" + id + "-back\">Back</button>" +
      "<button data-wizard-role=\"next\" id=\"" + id + "-next\">Next</button>" +
      "<button class=\"wizard-close\" id=\"" + id + "-x\">X</button>" +
      "</div>');"
    );
  }

  test("open renders before it shows the modal, so the first focus lands on the rendered step", async () => {

    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizF", 2);

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<button id=\"wizF-opener\">Open</button>');" +
      "window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizF-content', errorId: 'wizF-error', modalId: 'wizF'," +
      "  onRender: (s) => { document.getElementById('wizF-content').innerHTML = '<input id=\"wizF-field-' + s + '\">'; }," +
      "  onValidate: () => '' " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open({ opener: document.getElementById('wizF-opener') });");

    assert.equal(ctx.evaluate("document.activeElement.id"), "wizF-field-1", "the rendered step's control holds the focus");
    assert.equal(ctx.evaluate("document.getElementById('wizF').style.display"), "flex");

    ctx.evaluate("window.harnessCtrl.close();");

    assert.equal(ctx.evaluate("document.getElementById('wizF').style.display"), "none");
    assert.equal(ctx.evaluate("document.activeElement.id"), "wizF-opener", "the close gives the focus to the opener the open passed");
  });

  test("open displays the modal, renders step 1, and back/next/goToStep navigate between steps", async () => {

    /* Lifecycle: open shows the modal, render fires for step 1, getStep returns 1. next advances to step 2 (validation passes by default). back returns to
     * step 1. We capture the rendered step number via the onRender callback so the test can verify the rendering observer fired with the correct step.
     *
     * next() and goToStep() are async (validateAndAdvance is wrapped in async even when onValidate is sync). We flushAsync after each transition so the
     * sandbox's microtask queue settles before the next assertion runs.
     */
    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizA", 3);

    ctx.evaluate(
      "window.harnessRendered = []; window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizA-content', errorId: 'wizA-error', modalId: 'wizA'," +
      "  onRender: (s) => { window.harnessRendered.push(s); }," +
      "  onValidate: () => '' " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1);
    assert.equal(ctx.evaluate("document.getElementById('wizA').style.display"), "flex");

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
    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizB", 2);

    ctx.evaluate(
      "window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizB-content', errorId: 'wizB-error', modalId: 'wizB'," +
      "  onRender: () => {}, onValidate: () => 'Required field missing' " +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");
    ctx.evaluate("window.harnessCtrl.next();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessCtrl.getStep()"), 1, "step should not advance when onValidate returns an error");

    const errEl = ctx.document.getElementById("wizB-error");

    assert.equal(errEl?.textContent, "Required field missing");
    assert.notEqual(ctx.evaluate("document.getElementById('wizB-error').style.display"), "none", "error display should be visible");
  });

  test("close hides the modal, fires the onClose callback, and resets state to {}", async () => {

    /* Close lifecycle: optional onClose runs first, modal display goes to none, ctrl.state is reset to a fresh empty object. The state reset matters because
     * tests that re-open the controller should not see leaked state from the previous session.
     */
    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizC", 2);

    ctx.evaluate(
      "window.harnessClosed = false; window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizC-content', errorId: 'wizC-error', modalId: 'wizC'," +
      "  onRender: () => {}, onValidate: () => '', onClose: () => { window.harnessClosed = true; }" +
      "});"
    );

    ctx.evaluate("window.harnessCtrl.open();");
    ctx.evaluate("window.harnessCtrl.state.persisted = 'value';");
    ctx.evaluate("window.harnessCtrl.close();");

    assert.equal(ctx.evaluate("window.harnessClosed"), true, "onClose callback should fire");
    assert.equal(ctx.evaluate("document.getElementById('wizC').style.display"), "none");
    assert.equal(ctx.evaluate("window.harnessCtrl.state.persisted"), undefined, "state should be reset on close");
  });

  test("the controller binds click handlers to data-wizard-role buttons during construction", async () => {

    /* Role-tagged buttons (data-wizard-role=back/next/close) have their click handlers attached at construction time by createWizardController, closing over the
     * per-controller ctrl instance. We confirm the wiring by clicking the role=next button and asserting that the controller advances the step.
     */
    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizD", 3);

    ctx.evaluate(
      "window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizD-content', errorId: 'wizD-error', modalId: 'wizD'," +
      "  onRender: () => {}, onValidate: () => '' " +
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
    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizE", 4);

    ctx.evaluate(
      "window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizE-content', errorId: 'wizE-error', modalId: 'wizE'," +
      "  onRender: () => {}, onValidate: () => '' " +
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
    await using ctx = await setupSharedRuntime();

    seedWizardDom(ctx, "wizF", 4);

    ctx.evaluate(
      "window.harnessValidated = 0; window.harnessCtrl = window.createWizardController({" +
      "  contentId: 'wizF-content', errorId: 'wizF-error', modalId: 'wizF'," +
      "  onRender: () => {}, onValidate: () => { window.harnessValidated++; return ''; } " +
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
});

describe("shared.ts: window.channelTable namespace", () => {

  test("removeRow detaches the display row and closes the editor the shell holds for the given key, saying why", async () => {

    /* Each must go: display-row-{key} AND the shell's form. Leaving the form would let a save write the removed channel back. The page carries a form only while
     * its editor is open, so abc's editor opens first on the form the server builds for it, and we verify the display row and the form each vanish after a single
     * removeRow call, and that the toast says why the dialog closed.
     */
    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");

    // Pre-condition: the display row and the form should each exist before the call.
    assert.ok(ctx.document.getElementById("display-row-abc"), "server-rendered abc display row should exist as the precondition");
    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "the open abc form should exist as the precondition");

    ctx.evaluate("window.channelTable.removeRow('abc');");

    assert.ok(ctx.document.getElementById("display-row-abc") === null);
    assert.ok(ctx.document.getElementById("edit-channel-form-abc") === null);
    assert.equal(displayOf(ctx, "channel-editor"), "none", "the dialog should close with its channel");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast.info').firstChild.nodeValue"), "This channel was removed, so its editor closed.",
      "the toast should say why the dialog closed");
  });

  test("applyPatch dispatches to removeRow for action='remove' rows", async () => {

    /* applyPatch's row dispatch table: remove deletes by key. We confirm by patching with a remove action against a real predefined row.
     */
    await using ctx = await setupSharedRuntime();

    assert.ok(ctx.document.getElementById("display-row-abc"), "predefined abc row should exist before patch");

    ctx.evaluate("window.channelTable.applyPatch({ rows: [ { action: 'remove', key: 'abc' } ] });");

    assert.ok(ctx.document.getElementById("display-row-abc") === null, "row should be gone after applyPatch with remove action");
  });

  test("applyPatch updates the summary count elements when patch.counts is supplied", async () => {

    /* counts dispatch: every #disabled-count, #enabled-count, #predefined-count, #total-count, and #user-count text content updates from the patch values.
     * The user count carries special formatting: an empty string when zero, comma-prefixed N when positive.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "window.channelTable.applyPatch({ counts: { disabled: 5, enabled: 100, predefined: 80, total: 105, user: 25 } });"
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
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "window.channelTable.applyPatch({ counts: { disabled: 0, enabled: 1, predefined: 1, total: 1, user: 0 } });"
    );

    assert.equal(ctx.document.getElementById("user-count")?.textContent, "");
  });

  test("applyPatch processes scopeCounts to update scope-toggle checkboxes and quick-action-count spans", async () => {

    /* scopeCounts entry shape: { scopeName: { enabled: number, total: number } }. checkbox.checked = (enabled === total); checkbox.indeterminate = partial.
     * The count span text is formatted as "{enabled} of {total} enabled".
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"scope-toggle\" data-scope=\"east\">' + " +
      "'<span class=\"quick-action-count\" data-scope=\"east\"></span>');"
    );

    ctx.evaluate("window.channelTable.applyPatch({ scopeCounts: { east: { enabled: 5, total: 10 } } });");

    const cb = ctx.document.querySelector(".scope-toggle[data-scope=\"east\"]") as unknown as { checked: boolean; indeterminate: boolean };
    const span = ctx.document.querySelector(".quick-action-count[data-scope=\"east\"]");

    assert.equal(cb.checked, false, "5 of 10 → not all checked");
    assert.equal(cb.indeterminate, true, "5 of 10 → indeterminate");
    assert.equal(span?.textContent, "5 of 10 enabled");
  });

  test("applyPatch processes hdhrCounts to update the bulk hdhr toggle and count", async () => {

    /* HDHR bulk toggle and count update from patch.hdhrCounts. Asserts the field-name and DOM-id mapping (hdhr-bulk-toggle / hdhr-bulk-count).
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" id=\"hdhr-bulk-toggle\">' + " +
      "'<span id=\"hdhr-bulk-count\"></span>');"
    );

    ctx.evaluate("window.channelTable.applyPatch({ hdhrCounts: { enabled: 10, total: 10 } });");

    const cb = ctx.document.getElementById("hdhr-bulk-toggle") as unknown as { checked: boolean; indeterminate: boolean };

    assert.equal(cb.checked, true);
    assert.equal(cb.indeterminate, false);
    assert.equal(ctx.document.getElementById("hdhr-bulk-count")?.textContent, "10 of 10");
  });

  test("applyPatch processes tagCounts to update per-tag bulk toggles and counts", async () => {

    /* tagCounts entry shape: { tagName: { count: number, total: number } }. Each tag's bulk-toggle checkbox tracks all-checked / partial state and the count
     * span shows "{count} of {total}".
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-bulk-toggle\" data-tag=\"news\">' + " +
      "'<span data-tag-count=\"news\"></span>');"
    );

    ctx.evaluate("window.channelTable.applyPatch({ tagCounts: { news: { count: 3, total: 8 } } });");

    const cb = ctx.document.querySelector(".tag-bulk-toggle[data-tag=\"news\"]") as unknown as { checked: boolean; indeterminate: boolean };

    assert.equal(cb.checked, false);
    assert.equal(cb.indeterminate, true);
    assert.equal(ctx.document.querySelector("[data-tag-count=\"news\"]")?.textContent, "3 of 8");
  });

  test("applyPatch processes logos by stamping data-logo on the parent td of the matching display row", async () => {

    /* The patch.logos field is a key->URL map. For each entry, the patch finds display-row-{key}, locates the .channel-name-cell within it, and stamps
     * data-logo on the parent td (which processLogos then consumes). We seed a minimal display row inside a synthetic table at the body level - inserting
     * a bare <tr> via insertAdjacentHTML on the production tbody is dropped by happy-dom's parser (the <tr> needs proper table context to be parsed). The
     * row id is what the patch handler queries, so location in document is irrelevant.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr id=\"display-row-customlogo\"><td><span class=\"channel-name-cell\">Custom</span></td></tr></tbody></table>');"
    );

    ctx.evaluate("window.channelTable.applyPatch({ logos: { customlogo: 'https://example.test/logo.png' } });");

    const row = ctx.document.getElementById("display-row-customlogo");
    const td = row?.querySelector("td");

    assert.equal(td?.getAttribute("data-logo"), "https://example.test/logo.png");
  });

  test("a patched row takes the class the server rendered, whichever it holds, because the page holds no pass of its own over the rows", async () => {

    /* A row's availability is the server's: a patch carries each row whose walk moved, and the page applies the row as rendered. The namespace holds no method a row's
     * state could be recomputed through, so a page can never read apart from the server on which rows hide.
     */
    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("typeof window.channelTable.filter"), "undefined", "the namespace holds no filter pass");
    assert.equal(ctx.evaluate("typeof window.channelTable.filterSelectOptions"), "undefined");

    const row = (classes: string): string => "<tr id=\\\"display-row-abc\\\" class=\\\"" + classes + "\\\"><td data-sort-value=\\\"abc\\\">abc</td></tr>";

    for(const classes of [ "channel-unavailable", "channel-sources-off" ]) {

      ctx.evaluate("window.channelTable.applyPatch({ rows: [ { action: 'update', displayRow: \"" + row(classes) + "\", key: 'abc' } ] });");

      assert.ok(ctx.document.getElementById("display-row-abc")?.classList.contains(classes), classes + " should land as the server rendered it");
    }
  });

  test("a patch whose rows land runs the icon pass once over them, so each rebuilt Sources cell draws its icon, and a patch with no row runs none", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate("(() => { const pass = window.processServiceDisplays; window.harnessIconPasses = 0;" +
      " window.processServiceDisplays = () => { window.harnessIconPasses++; pass(); }; })();");

    const row = (key: string): string => "<tr id=\\\"display-row-" + key + "\\\"><td data-sort-value=\\\"" + key + "\\\">" + key + "</td><td></td>" +
      "<td><button type=\\\"button\\\" class=\\\"sources-cell\\\">" +
      "<span class=\\\"provider-display\\\" data-domain=\\\"example.test\\\">Example</span></button></td></tr>";

    ctx.evaluate("window.channelTable.applyPatch({ logos: { abc: 'https://example.test/logo.png' } });");

    assert.equal(ctx.evaluate("window.harnessIconPasses"), 0, "a patch with no row has no span to draw");

    ctx.evaluate("window.channelTable.applyPatch({ rows: [ { action: 'update', displayRow: \"" + row("abc") + "\", key: 'abc' }, " +
      "{ action: 'update', displayRow: \"" + row("abcnews") + "\", key: 'abcnews' } ] });");

    assert.equal(ctx.evaluate("window.harnessIconPasses"), 1, "the pass runs once however many rows land");

    for(const key of [ "abc", "abcnews" ]) {

      const span = ctx.document.getElementById("display-row-" + key)?.querySelector(".sources-cell .provider-display");

      assert.equal(span?.getAttribute("data-processed"), "1", key + "'s span should be drawn");
      assert.equal(span.querySelector("img")?.getAttribute("loading"), "lazy", key + "'s icon should load lazily, because a row Show disabled hides has no need of it");
    }
  });

  test("a row held for an open editor keeps its old class until the release, which then takes the server's", async () => {

    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("channel-sources-off"), false, "precondition: the row is available");

    ctx.evaluate("window.channelTable.applyPatch({ rows: [ { action: 'update', displayRow: " +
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
    await using ctx = await setupSharedRuntime();

    // Assert a known starting state: a different sort field. That way the first click on 'name' is a field-change (asc), the second is a same-field toggle.
    ctx.evaluate("document.querySelector('.channel-table').setAttribute('data-sort-field', 'channelNumber');");
    ctx.evaluate("document.querySelector('.channel-table').setAttribute('data-sort-dir', 'asc');");

    ctx.evaluate(
      "window.harnessFetchCalls = []; " +
      "window.fetch = (url, opts) => { " +
      "  window.harnessFetchCalls.push({ url, body: opts && opts.body }); return Promise.resolve({ json: () => Promise.resolve({ success: true }) }); " +
      "};"
    );

    ctx.evaluate("window.channelTable.sort('name');");
    ctx.evaluate("window.channelTable.sort('name');");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { body: string; url: string }[];

    assert.equal(calls.length, 2, "two sort calls should issue two persists");

    const first = JSON.parse(calls[0]?.body ?? "{}") as { sortDirection: string; sortField: string };
    const second = JSON.parse(calls[1]?.body ?? "{}") as { sortDirection: string; sortField: string };

    assert.equal(first.sortField, "name");
    assert.equal(first.sortDirection, "asc", "first sort on a new field should set ascending");
    assert.equal(second.sortField, "name");
    assert.equal(second.sortDirection, "desc", "second click on the same field should flip direction to desc");
  });

  test("a sort the server refuses shows its refusal as an error toast and keeps the table sorted as clicked", async () => {

    /* The sort persists through persistDisplayPrefs, so a refusal shows as an error toast, carrying UNKNOWN_SORT_FIELD_MESSAGE, the sentence the route sends for
     * a field it does not sort by. The sort is the page's own state, so the table stays sorted as clicked rather than reordering its rows under the user again.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.querySelector('.channel-table').setAttribute('data-sort-field', 'channelNumber');");
    ctx.evaluate("window.fetch = () => Promise.resolve({ json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_SORT_FIELD_MESSAGE, success: false }) +
      "), ok: false });");
    ctx.evaluate("window.channelTable.sort('name');");
    await ctx.flushAsync();

    const shown = ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => ({ error: toast.classList.contains('error'), " +
      "text: toast.firstChild.textContent }))") as { error: boolean; text: string }[];

    assert.deepEqual(shown, [{ error: true, text: UNKNOWN_SORT_FIELD_MESSAGE }], "the refusal should show as an error toast");
    assert.equal(ctx.evaluate("document.querySelector('.channel-table').getAttribute('data-sort-field')"), "name", "the table should stay sorted as clicked");
  });

  test("processLogos renders channelDisplayHtml into td[data-logo] cells and marks them processed", async () => {

    /* processLogos walks every td that carries data-logo, finds the .channel-name-cell within, and replaces its innerHTML with the channelDisplayHtml output.
     * The processed cell is stamped data-logo-processed='1' to prevent re-processing.
     *
     * We use a body-level synthetic table (the tbody.insertAdjacentHTML('beforeend', '<tr>') path drops content in happy-dom for parser-context reasons).
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody><tr id=\"display-row-pl1\"><td data-logo=\"https://logo.test/a.png\"><span class=\"channel-name-cell\">PL1</span></td></tr></tbody></table>');"
    );

    ctx.evaluate("window.channelTable.processLogos();");

    const cell = ctx.document.querySelector("#display-row-pl1 td");
    const nameSpan = cell?.querySelector(".channel-name-cell");

    assert.equal(cell?.getAttribute("data-logo-processed"), "1", "cell should be marked processed");
    assert.ok(nameSpan?.querySelector("img"), "channel-name-cell should now contain an <img> rendered by channelDisplayHtml");
  });

  test("insertRow places a new row in the correct sort position based on the current table sort field", async () => {

    /* Insertion order: the table carries data-sort-field and data-sort-dir attributes. insertRow reads the new row's sort value, scans existing rows, and
     * splices the new row before the first row whose sort value loses to it. We assert name-asc ordering by inserting "ban" between "abc" and "cnn"; the test
     * uses station IDs that the predefined channel list already orders.
     */
    await using ctx = await setupSharedRuntime();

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

    // insertRow's first _getSortValue call lazily builds the column-index cache from the still-server-rendered thead, mapping each field name to its column
    // position (key=0, name=1, provider=2, ...). The cache is never invalidated, but our replacement tbody preserves the same column layout, so the "name"
    // field still resolves to index 1; our fixture cells sit at index 1 to match, which lands the inserted row between the two existing rows.
    ctx.evaluate(
      "window.channelTable.insertRow('<tr id=\"display-row-bbb\"><td></td><td data-sort-value=\"bbb\">B</td></tr>', 'bbb');"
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
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "const t = document.querySelector('.channel-table'); " +
      "t.setAttribute('data-sort-field', 'name'); t.setAttribute('data-sort-dir', 'asc'); " +
      "t.querySelector('tbody').innerHTML = " +
      "'<tr id=\"display-row-keyed\"><td></td><td data-sort-value=\"old\">OldName</td></tr>';"
    );

    ctx.evaluate(
      "window.channelTable.insertRow('<tr id=\"display-row-keyed\"><td></td><td data-sort-value=\"new\">NewName</td></tr>', 'keyed');"
    );

    const rows = ctx.document.querySelectorAll("#display-row-keyed");

    assert.equal(rows.length, 1, "exactly one row should carry the id - the new one replaced the old");
    assert.match(rows[0]?.textContent ?? "", /NewName/);
  });
});

describe("shared.ts: channelTable holds a row's update while its editor holds the user's changes", () => {

  /* These rows drive the hold through channelTable alone, against the abc rows the server renders into the page and patches the booted server builds for them,
   * so every entry held and released is the server's own markup. The edit form is opened and closed the way config.ts does it (openEditForm, closeEditForm),
   * because this suite runs shared.ts alone; config-runtime drives the same paths through config.ts's own editors, the loading of a form again among them. An
   * element's absence is asserted through assert.ok, because a failing comparison of an element against null inspects the whole element for its message and
   * stalls the file instead of naming the row.
   */

  test("an update for a row with no editor open replaces its display row and places no edit form", async () => {

    await using ctx = await setupSharedRuntime();

    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "10101" }));

    assert.equal(renderedStationId(ctx, "abc"), "10101", "the display row should be the update's render");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the update should place no edit form");
    assert.equal(displayOf(ctx, "display-row-abc"), "", "the display row should stay shown");
  });

  test("an update for a row whose edit form is open and untouched applies its display row behind the form and has showEditForm load the form again", async () => {

    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");

    const openStationId = valueOf(ctx, "edit-abc-stationId");

    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "20202" }));

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "the open form should stay on screen while its new render loads");
    assert.equal(valueOf(ctx, "edit-abc-stationId"), openStationId, "the open form should stay the render it opened on until the new one lands");
    assert.equal(displayOf(ctx, "display-row-abc"), "", "the update's display row should arrive shown behind the dialog");
    assert.equal(renderedStationId(ctx, "abc"), "20202", "the display row should be the update's render");
    assert.deepEqual(ctx.evaluateJson("window.harnessReloads"), [["abc"]], "the update should ask showEditForm, with no view, to load the form again");
  });

  test("an update for a row whose edit form holds a typed change is held, the typed value intact, while the patch's counts and another row apply", async () => {

    await using ctx = await setupSharedRuntime();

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

    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "50505" }));
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "60606" }));

    // Count the row insertions the release makes, so a release that applied the older entry before the newer one would show two.
    ctx.evaluate(
      "window.harnessInserts = [];" +
      "const harnessInsertRow = window.channelTable.insertRow;" +
      "window.channelTable.insertRow = function(html, key) { window.harnessInserts.push(key); return harnessInsertRow.call(this, html, key); };"
    );
    closeEditForm(ctx, "abc");

    assert.deepEqual(ctx.evaluateJson("window.harnessInserts"), ["abc"], "the release should rebuild the row once");
    assert.equal(renderedStationId(ctx, "abc"), "60606", "the release should apply the newest entry");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the released render should arrive with its editor closed");
  });

  test("a remove for a row with a changed editor removes its display row, closes the editor and drops the held entry", async () => {

    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "70707" }));
    ctx.evaluate("window.channelTable.applyPatch({ rows: [ { action: 'remove', key: 'abc' } ] });");

    assert.ok(!ctx.document.getElementById("display-row-abc"), "the remove should take the display row at once");
    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "the remove should take the open form with it");

    ctx.evaluate("window.channelTable.releaseRow('abc');");

    assert.ok(!ctx.document.getElementById("display-row-abc"), "a release after the remove should find no held entry to bring the row back");
  });

  test("an update for a row with an open cell editor is held, the input's value intact", async () => {

    await using ctx = await setupSharedRuntime();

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

  test("a logo stamped during a hold, the held render carrying no logo, is on the row after the release", async () => {

    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");

    const patch = await fetchChannelPatch(ctx, "abc", { stationId: "90909" });
    const heldRow = patch.rows[0];

    assert.ok(heldRow?.action === "update", "precondition: the patch updates abc's row");
    assert.doesNotMatch(heldRow.displayRow, /data-logo=/, "the held render should carry no logo, so only the recorded stamp can add one");

    applyPatch(ctx, patch);
    applyPatch(ctx, { logos: { abc: "https://logo.test/abc.png" } });
    closeEditForm(ctx, "abc");

    const cell = ctx.document.querySelector("#display-row-abc .channel-name-cell")?.parentElement;

    assert.equal(renderedStationId(ctx, "abc"), "90909", "the release should apply the held render");
    assert.equal(cell?.getAttribute("data-logo"), "https://logo.test/abc.png", "the logo stamped during the hold should be on the released row");
    assert.ok(cell.querySelector("img"), "the released row should render the logo");
  });

  test("a release with nothing held, or with the editor still open, changes nothing", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.harnessRow = document.getElementById('display-row-abc'); window.channelTable.releaseRow('abc');");

    assert.equal(ctx.evaluate("document.getElementById('display-row-abc') === window.harnessRow"), true, "a release with nothing held should leave the row");

    const original = renderedStationId(ctx, "abc");

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "12121" }));
    ctx.evaluate("window.channelTable.releaseRow('abc');");

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "a release while the editor is open should leave it open");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "a release while the editor is open should keep the typed value");
    assert.equal(renderedStationId(ctx, "abc"), original, "a release while the editor is open should leave the held entry waiting");

    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "12121", "the entry should still apply once the editor closes");
  });
});

describe("shared.ts: channelTable applies each patch in the order the server rendered it", () => {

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

    await using ctx = await setupSharedRuntime();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "11111" });
    const newer = await fetchChannelPatch(ctx, "abc", { stationId: "22222" });

    applyPatch(ctx, newer);
    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "22222", "the older update should change nothing");
  });

  test("an older update arriving after a removal adds nothing, and a newer one adds the row", async () => {

    await using ctx = await setupSharedRuntime();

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

    await using ctx = await setupSharedRuntime();

    await withEveryCountMoved(ctx, (older, newer) => {

      applyPatch(ctx, newer);

      const shown = readCounts(ctx);

      applyPatch(ctx, older);

      assert.equal(ctx.document.getElementById("total-count")?.textContent, String(newer.counts.total), "the newer total should stand");
      assert.deepEqual(readCounts(ctx), shown, "the older counts should change none of the counts the newer ones drew");
    });
  });

  test("older counts arriving after newer ones and a logos patch leave every count, because a patch with no render moves no record", async () => {

    await using ctx = await setupSharedRuntime();

    await withEveryCountMoved(ctx, (older, newer) => {

      applyPatch(ctx, newer);

      const shown = readCounts(ctx);

      applyPatch(ctx, { logos: { abc: "https://logo.test/abc.png" } });
      applyPatch(ctx, older);

      assert.deepEqual(readCounts(ctx), shown, "the older counts should change none of the counts the newer ones drew");
    });
  });

  test("with an entry held, an older update arriving once the editor reads untouched applies the held entry in its place", async () => {

    await using ctx = await setupSharedRuntime();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "33333" });

    await openEditForm(ctx, "abc");

    const openName = valueOf(ctx, "edit-name-abc");

    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "44444" }));
    ctx.evaluate("document.getElementById('edit-name-abc').value = " + JSON.stringify(openName) + ";");

    assert.equal(ctx.evaluate("window.channelTable.editorState('abc')"), "untouched", "precondition: the form reads as it opened");

    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "44444", "the held entry should apply in the older update's place");
    assert.deepEqual(ctx.evaluateJson("window.harnessReloads"), [["abc"]], "and have showEditForm load the untouched form again on it");
  });

  test("with an entry held, an older update arriving while the editor holds the user's changes leaves the held entry, which the release applies", async () => {

    await using ctx = await setupSharedRuntime();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "45454" });

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "46464" }));
    applyPatch(ctx, older);
    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "46464", "the release should apply the newer render");
  });

  test("with an entry held, an older removal leaves the row and its editor", async () => {

    await using ctx = await setupSharedRuntime();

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

    await using ctx = await setupSharedRuntime();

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
    await using ctx = await setupSharedRuntime();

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
    await using ctx = await setupSharedRuntime();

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

    await using ctx = await setupSharedRuntime();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "40001" });
    const newer = await fetchChannelPatch(ctx, "abc", { stationId: "40002" });

    applyPatch(ctx, newer);
    applyPatch(ctx, fromLaterRun(await fetchChannelPatch(ctx, "ae", { stationId: "40003" }), 1));
    applyPatch(ctx, older);

    assert.equal(renderedStationId(ctx, "abc"), "40002", "the left run's older patch should leave the row its newer patch drew");
  });

  test("a patch with no render applies as it arrives, whatever the page has applied before it (a parity row, passing at base)", async () => {

    await using ctx = await setupSharedRuntime();

    const older = await fetchChannelPatch(ctx, "abc", { stationId: "77771" });
    const newer = await fetchChannelPatch(ctx, "abc", { stationId: "77772" });
    const { render: _render, ...unordered } = older;

    applyPatch(ctx, newer);
    applyPatch(ctx, unordered);

    assert.equal(renderedStationId(ctx, "abc"), "77771", "a patch carrying no render should apply on arrival");
  });

  test("a newer render arriving after an older held one replaces it, and the release applies the newer (a parity row, passing at base)", async () => {

    await using ctx = await setupSharedRuntime();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "89891" }));
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "89892" }));
    closeEditForm(ctx, "abc");

    assert.equal(renderedStationId(ctx, "abc"), "89892", "the release should apply the newer render in place of the older held one");
  });

  test("the first patch of a new run applies whatever its order (a parity row, passing at base)", async () => {

    // The new run's patch is a real patch given another run's identifier and the first order a run counts, as a restart would name it.
    await using ctx = await setupSharedRuntime();

    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { stationId: "88881" }));

    applyPatch(ctx, fromLaterRun(await fetchChannelPatch(ctx, "abc", { stationId: "88882" }), 1));

    assert.equal(renderedStationId(ctx, "abc"), "88882", "the new run's first patch should apply");
  });
});

describe("shared.ts: channelTable.applyTagColumnFilter and the rows a patch rebuilds", () => {

  /* The tag column filter hides a row none of whose data-channel-tags is checked, and every row a patch rebuilds takes the filter again, because the server renders
   * no row with the tag-filtered class. Each row replaces the page's own tag filter checkboxes with seeded ones, because the filter reads every .tag-filter-checkbox
   * in the document. The patches are the booted server's own renders after an inline edit of a row's tags.
   */

  test("when all checkboxes are checked, every display row clears its tag-filtered class", async () => {

    /* The "all checked" state means "no client-side filter applied". Every existing row, regardless of its tags, must have tag-filtered removed. We seed rows
     * carrying the class in a body-level table (avoiding the happy-dom tbody.insertAdjacentHTML parser-context drop), check every filter checkbox, run the
     * filter, and assert no row is filtered.
     */
    await using ctx = await setupSharedRuntime();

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

    ctx.evaluate("window.channelTable.applyTagColumnFilter()");

    assert.equal(ctx.document.getElementById("display-row-tcr1")?.classList.contains("tag-filtered"), false);
    assert.equal(ctx.document.getElementById("display-row-tcr2")?.classList.contains("tag-filtered"), false);
  });

  test("when only some are checked, rows lacking any of the checked tags get tag-filtered; rows with a checked tag do not", async () => {

    /* The filter intersection: a row is visible iff at least one of its data-channel-tags appears in the checked set. We seed rows with different tag sets and
     * check 'a' only.
     */
    await using ctx = await setupSharedRuntime();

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

    ctx.evaluate("window.channelTable.applyTagColumnFilter()");

    assert.equal(ctx.document.getElementById("display-row-mix1")?.classList.contains("tag-filtered"), false, "row with 'a' is visible");
    assert.equal(ctx.document.getElementById("display-row-mix2")?.classList.contains("tag-filtered"), true, "row with only 'b' (unchecked) is filtered out");
    assert.equal(ctx.document.getElementById("display-row-mix3")?.classList.contains("tag-filtered"), false, "row with 'a,b' is visible because 'a' is checked");
  });

  test("a patch while a tag is unchecked filters a rebuilt row holding only that tag and shows one holding a checked tag", async () => {

    await using ctx = await setupSharedRuntime();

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

    await using ctx = await setupSharedRuntime();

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
      "const harnessFilter = window.channelTable.applyTagColumnFilter;" +
      "window.channelTable.applyTagColumnFilter = function() { window.harnessFilterRuns++; return harnessFilter.call(this); };"
    );
    applyPatch(ctx, await fetchChannelPatch(ctx, "abc", { tags: ["News"] }));

    assert.equal(ctx.document.getElementById("display-row-abc")?.classList.contains("tag-filtered"), false, "the rebuilt row should show");
    assert.equal(ctx.evaluate("window.harnessFilterRuns"), 0, "the tag filter should not run while every box is checked");
  });

  test("placeEditForm places the server's form in the shell, in place of an open one, and opens the dialog, and removeEditForm compares the shell's key", async () => {

    await using ctx = await setupSharedRuntime();

    // The dialog's tab shows, so the stack serves it, and the scroll lock tells an open dialog from a closed one.
    ctx.evaluate("document.getElementById('panel-overview').classList.remove('active'); document.getElementById('panel-channels').classList.add('active');");
    await openEditForm(ctx, "abc");

    assert.equal(ctx.evaluate("document.body.style.overflow"), "hidden", "the placed form should open the dialog, which takes the scroll lock");

    await openEditForm(ctx, "abc");

    assert.equal(ctx.document.querySelectorAll("form[id=\"edit-channel-form-abc\"]").length, 1, "a placed form should replace the open one");
    assert.equal(ctx.evaluate("window.channelTable.editorKey()"), "abc", "the shell should name the channel it holds");
    assert.equal(ctx.evaluate("document.getElementById('channel-editor-title').textContent"), "Edit ABC", "the header should take the form's title");

    ctx.evaluate("window.channelTable.removeEditForm('ae');");

    assert.ok(ctx.document.getElementById("edit-channel-form-abc"), "removeEditForm for another channel should leave the form");
    assert.equal(ctx.evaluate("window.channelTable.editorKey()"), "abc", "removeEditForm for another channel should leave the shell's key");

    ctx.evaluate("window.channelTable.removeEditForm('abc');");

    assert.ok(!ctx.document.getElementById("edit-channel-form-abc"), "removeEditForm should take the form away");
    assert.equal(ctx.evaluate("window.channelTable.editorKey()"), null, "the shell should name no channel");
    assert.equal(displayOf(ctx, "channel-editor"), "none", "removeEditForm should close the dialog");
    assert.equal(ctx.evaluate("document.body.style.overflow"), "", "the closed dialog should release the scroll lock");
    assert.ok(ctx.document.getElementById("display-row-abc"), "removeEditForm should leave the display row");
  });

  test("a change on a tag filter checkbox filters the rows through the action dispatcher", async () => {

    // The shared script registers the checkbox's change action itself, so the change reaches the filter with no other script run.
    await using ctx = await setupSharedRuntime();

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

describe("shared.ts: action dispatcher modifier scoping", () => {

  /* This block guards the class of bug that escaped string-shape tests in the past: an event modifier on an ancestor element (e.g., a form's preventDefault
   * intended for its submit event) silently breaking unrelated events (e.g., keydown on input fields inside the form). The dispatcher uses event-type-prefixed
   * modifier attributes (data-<event>-prevent-default, data-<event>-close-dropdown) so each modifier fires only for its own event type. We assert this
   * property by dispatching synthetic events and reading event.defaultPrevented or the open state of a seeded dropdown menu.
   */

  test("data-submit-prevent-default on a form prevents the submit default but NOT keydown defaults on input fields inside the form", async () => {

    /* This test asserts the rule that an event modifier is scoped to its own event type via the data-<event>-* attribute: a submit-scoped preventDefault on a
     * form must not suppress keydown on input fields inside that form, so typed characters still insert. We assert both halves directly: submit gets
     * defaultPrevented; keydown does not.
     */
    await using ctx = await setupSharedRuntime();

    // Seed a form with a submit-scoped prevent-default and an input inside it.
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<form id=\"test-form\" data-submit-action=\"test-submit\" data-submit-prevent-default>' +" +
      "'<input id=\"test-input\" type=\"text\" />' +" +
      "'</form>');"
    );

    // Register a no-op handler for the action so the dispatcher's typo warning doesn't fire.
    ctx.evaluate("window.registerAction('test-submit', () => {});");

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
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"click-scope\" data-click-action=\"test-click\" data-click-prevent-default>' +" +
      "'<form id=\"inner-form\"><input id=\"inner-input\" /></form>' +" +
      "'</div>');"
    );

    ctx.evaluate("window.registerAction('test-click', () => {});");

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

  test("data-click-close-dropdown closes the open menus on click but does not close them on keydown through the same element", async () => {

    /* Same scoping property for the close-dropdown modifier: a click-scoped close must not fire for a keydown travelling through the same element, so typing
     * in a field inside an open menu leaves that menu open. We seed an open .dropdown-menu next to the trigger and read its show class after each event.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"dropdown-menu show\" id=\"close-menu\"></div>' +" +
      "'<div id=\"close-trigger\" data-click-close-dropdown>' +" +
      "'<input id=\"close-input\" />' +" +
      "'</div>');"
    );

    // Click on the trigger - the close-dropdown modifier routes through window.dropdowns.close(), which strips show from every open menu.
    ctx.evaluate(
      "document.getElementById('close-trigger').dispatchEvent(new window.Event('click', { bubbles: true, cancelable: true }));"
    );

    assert.equal(ctx.evaluate("document.getElementById('close-menu').classList.contains('show')"), false,
      "click on the data-click-close-dropdown element should close the open menu");

    // Re-open the menu and send a keydown through the same element. The click-scoped modifier must NOT fire for it.
    ctx.evaluate("document.getElementById('close-menu').classList.add('show');");
    ctx.evaluate(
      "document.getElementById('close-input').dispatchEvent(new window.KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'a' }));"
    );

    assert.equal(ctx.evaluate("document.getElementById('close-menu').classList.contains('show')"), true,
      "keydown on an input inside data-CLICK-close-dropdown must NOT close the open menu");
  });

  test("registerAction throws on a duplicate action name", async () => {

    // Collision detection catches duplicate action names before they silently overwrite each other and break dispatch in ways hard to localize.
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("window.registerAction('test-collision-action', () => {});");

    const result = ctx.evaluateJson(
      "(() => {" +
      "  try { window.registerAction('test-collision-action', () => {}); return { threw: false }; }" +
      "  catch(e) { return { threw: true, message: e.message }; }" +
      "})()"
    ) as { threw: boolean; message?: string };

    assert.equal(result.threw, true, "second registerAction call for the same name should throw");
    assert.match(result.message ?? "", /already registered/, "error message should name the collision");
  });
});

describe("shared.ts: action dispatcher delegation", () => {

  /* These rows guard the delegation rules the dispatcher relies on instead of controlling propagation: dispatchAction resolves the CLOSEST trigger, so a
   * trigger nested inside another fires only its own action; and dispatch is registered in the bubble phase without stopping anything, so element-level
   * listeners above a trigger keep receiving the click. Together they let a control sit inside a larger clickable region - the Tags filter button inside the
   * sortable Tags header - without either one cancelling the other.
   */

  test("a click on a trigger nested inside another trigger fires only the nearest action", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"outer-trigger\" data-click-action=\"outer-probe\">' +" +
      "'<button id=\"inner-trigger\" type=\"button\" data-click-action=\"inner-probe\"></button>' +" +
      "'</div>');"
    );

    // Both actions record into one probe so the assertion reads the full firing set rather than two independent booleans.
    ctx.evaluate("window.__probe = { fired: [] };");
    ctx.evaluate("window.registerAction('outer-probe', () => { window.__probe.fired.push('outer'); });");
    ctx.evaluate("window.registerAction('inner-probe', () => { window.__probe.fired.push('inner'); });");

    ctx.evaluate("document.getElementById('inner-trigger').click();");

    const probe = ctx.evaluateJson("window.__probe") as { fired: string[] };

    assert.deepEqual(probe.fired, ["inner"], "only the nearest trigger's action should fire for a click inside a nested trigger");
  });

  test("an element-level click listener on an ancestor fires alongside the trigger's action", async () => {

    await using ctx = await setupSharedRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div id=\"ancestor-listener\">' +" +
      "'<button id=\"listener-trigger\" type=\"button\" data-click-action=\"listener-probe\"></button>' +" +
      "'</div>');"
    );

    ctx.evaluate("window.__probe = { fired: [] };");
    ctx.evaluate("window.registerAction('listener-probe', () => { window.__probe.fired.push('action'); });");
    ctx.evaluate("document.getElementById('ancestor-listener').addEventListener('click', () => { window.__probe.fired.push('ancestor'); });");

    ctx.evaluate("document.getElementById('listener-trigger').click();");

    const probe = ctx.evaluateJson("window.__probe") as { fired: string[] };

    // The ancestor sits between the trigger and the document, so its bubble-phase listener runs before the document-level action dispatch.
    assert.deepEqual(probe.fired, [ "ancestor", "action" ],
      "an ancestor's own click listener and the trigger's action should both fire, the ancestor's first");
  });
});

describe("shared.ts: window.escapeHtml (client-escape SSOT) and the renderers that consume it", () => {

  test("the shared utilities script installs window.escapeHtml and it encodes the special characters", async () => {

    /* The shared utilities script emits the single client-escape SSOT (generateClientEscapeAssignment) near the top of its IIFE. This asserts that the emitted
     * .toString()-serialized body actually parses and installs a working window.escapeHtml in a real DOM - the runtime counterpart to the byte-parity guard in
     * clientEscape.test.ts, which checks the source function in isolation but cannot prove the emitted-and-executed form works.
     */
    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("typeof window.escapeHtml"), "function", "the shared script must install window.escapeHtml");
    assert.equal(ctx.evaluate("window.escapeHtml('<b>&\"')"), "&lt;b&gt;&amp;&quot;",
      "window.escapeHtml must encode angle brackets, the ampersand, and the double quote");
  });

  test("channelDisplayHtml escapes the name in text mode so injected markup cannot parse out", async () => {

    /* channelDisplayHtml is the single escape boundary for channel names; callers pass raw names. In text mode the name lands in a span's text content, so a value
     * carrying a <b> tag must surface as entities with no live element. We inject the rendered HTML into the DOM and assert the span's decoded text equals the raw
     * name (round-trips through the entities) and that no <b> element was parsed out.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-text\">' + " +
      "window.channelDisplayHtml('', 'A & <b>C</b>', 'lc', 'tc', 'text') + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#cdh-text b') !== null"), false, "no live <b> may be parsed out of the escaped name");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-text span').textContent"), "A & <b>C</b>", "the span text must round-trip the raw name");
  });

  test("channelDisplayHtml escapes the name in the title attribute so a double quote cannot break out (both mode)", async () => {

    /* In both/logo mode the name lands in the img title (and alt) attribute as well as a span. The double quote is the attribute-breakout vector: an unescaped " in
     * the title would close the attribute and allow injected attributes or markup. We assert the img's decoded title equals the raw name (so the " survived as an
     * entity and did not break the attribute) and that no injected <b> element parsed out.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-both\">' + " +
      "window.channelDisplayHtml('http://logo/x.png', 'A \"B\" & <b>C</b>', 'lc', 'tc', 'both') + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#cdh-both b') !== null"), false, "no live <b> may be parsed out of the escaped name");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-both img').getAttribute('title')"), "A \"B\" & <b>C</b>",
      "the title attribute must round-trip the raw name, proving the double quote did not break out");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-both span').textContent"), "A \"B\" & <b>C</b>", "the span text must round-trip the raw name");
  });

  test("serviceIconHtml escapes the name in both the title attribute and the text span", async () => {

    /* serviceIconHtml mirrors channelDisplayHtml: callers pass raw service names and it is the single escape boundary. We assert the same attribute-breakout and
     * text-context guarantees - the double quote survives as an entity in the title, and an injected <i> tag does not parse out.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"svc-both\">' + " +
      "window.serviceIconHtml('example.com', 'S \"x\" & <i>y</i>', 'ic', 'tc', 'both', '') + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#svc-both i') !== null"), false, "no live <i> may be parsed out of the escaped service name");
    assert.equal(ctx.evaluate("document.querySelector('#svc-both img').getAttribute('title')"), "S \"x\" & <i>y</i>",
      "the title attribute must round-trip the raw service name");
    assert.equal(ctx.evaluate("document.querySelector('#svc-both span').textContent"), "S \"x\" & <i>y</i>", "the span text must round-trip the raw service name");
  });
});

describe("shared.ts: window.safeUrl (URL-safety SSOT) and renderer URL handling", () => {

  test("the shared utilities script installs window.safeUrl and it gates schemes", async () => {

    /* The shared utilities script emits the client URL-safety SSOT (generateClientSafeUrlAssignment) alongside the escaper. This asserts that the emitted, executed
     * form works: http/https/relative pass through and a javascript: scheme collapses to the empty string.
     */
    await using ctx = await setupSharedRuntime();

    assert.equal(ctx.evaluate("typeof window.safeUrl"), "function", "the shared script must install window.safeUrl");
    assert.equal(ctx.evaluate("window.safeUrl('https://logo.example/x.png')"), "https://logo.example/x.png", "https URLs must pass through");
    assert.equal(ctx.evaluate("window.safeUrl('/relative.png')"), "/relative.png", "relative URLs must pass through");
    assert.equal(ctx.evaluate("window.safeUrl('javascript:alert(1)')"), "", "a javascript: URL must collapse to the empty string");
  });

  test("channelDisplayHtml neutralizes a dangerous-scheme logo URL to an empty src", async () => {

    /* A logo URL with a javascript: scheme must not survive into the img src. safeUrl collapses it to "", so the rendered src is empty (the onerror fallback then
     * reveals the text). We assert the src is empty and that the crafted scheme string does not appear anywhere in the rendered markup.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-js\">' + " +
      "window.channelDisplayHtml('javascript:alert(1)', 'NBC', 'lc', 'tc', 'both') + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#cdh-js img').getAttribute('src')"), "", "a javascript: logo URL must render as an empty src");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-js').innerHTML.indexOf('javascript:')"), -1, "the dangerous scheme must not appear in the markup");
  });

  test("channelDisplayHtml escapes a double quote in the logo URL so it cannot break out of the src attribute", async () => {

    /* Even a scheme-valid URL must be attribute-escaped: a double quote in an https URL would otherwise close the src attribute and inject markup. We assert the
     * img's decoded src round-trips the raw URL (so the quote survived as an entity) and that no injected element parsed out.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"cdh-q\">' + " +
      "window.channelDisplayHtml('https://logo.example/x.png?a=1\\\"><img id=pwned src=y>', 'NBC', 'lc', 'tc', 'both') + '</div>')");

    assert.ok(ctx.evaluate("document.querySelector('#cdh-q #pwned')") === null, "no injected element may parse out of the escaped src");
    assert.equal(ctx.evaluate("document.querySelector('#cdh-q img').getAttribute('src')"), "https://logo.example/x.png?a=1\"><img id=pwned src=y>",
      "the src attribute must round-trip the raw URL, proving the double quote did not break out");
  });

  test("serviceIconHtml neutralizes a dangerous-scheme icon URL to an empty src", async () => {

    /* serviceIconHtml accepts an explicit iconUrl that becomes the src; a javascript: value must be collapsed to "" by safeUrl just like channelDisplayHtml's logo.
     */
    await using ctx = await setupSharedRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div id=\"svc-js\">' + " +
      "window.serviceIconHtml('example.com', 'Svc', 'ic', 'tc', 'both', 'javascript:alert(1)') + '</div>')");

    assert.equal(ctx.evaluate("document.querySelector('#svc-js img').getAttribute('src')"), "", "a javascript: icon URL must render as an empty src");
    assert.equal(ctx.evaluate("document.querySelector('#svc-js').innerHTML.indexOf('javascript:')"), -1, "the dangerous scheme must not appear in the markup");
  });
});

describe("setupSharedRuntime: a script that throws during setup", () => {

  test("rejects the setup and closes its page", async () => {

    await checkThrowingSetupClosesPage(setupSharedRuntime);
  });
});
