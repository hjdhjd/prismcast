/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config-runtime.helpers.ts: The shared harness of the config-runtime suites in this folder, one suite per subject, which together are the DOM-runtime
 * coverage for the configuration-tab client-side script (src/routes/root/scripts/config.ts). The unit suite next to the generator asserts the SHAPE of the
 * emitted string ("the script defines window.submitSettingsForm"); these suites assert the RUNTIME BEHAVIOR of that emitted string when a synthetic browser
 * parses and executes it ("when window.submitSettingsForm runs against a real DOM, it POSTs the right body and toggles the right controls").
 *
 * The bug class this tier catches is the one most likely to bite the operator-facing UI: a typo in a fetch URL, a stale closure capturing the wrong field key,
 * a wrong dot-path-to-id substitution in field-error rendering, a missed branch in willRestart vs deferred restart routing. These regressions ship past the unit
 * suite (the string shape is still right) and past the rendering suite (the static HTML is still right) but blow up the moment a user clicks Save Settings or
 * imports a config file. config.ts owns the entire configuration tab - settings form, presets, import/export, channel CRUD, service list, restart dialog,
 * changelog modal, login mode - so these suites' coverage is the structural complement to channels.ts: between the two, almost every interactive control on the
 * page is exercised end-to-end at the runtime layer.
 *
 * The harness loads the full landing page through the production bootApp listener, then selectively executes shared.ts (because config.ts depends on its
 * window.* utilities like channelTable, showToast, dropdowns, createSubtabSwitcher, copyToClipboard, persistDisplayPrefs), the channelSelectorsByDomain data
 * script (so updateSelectorSuggestions resolves real provider entries instead of degrading to its no-suggestions fallback; the lookup is typeof-guarded, so this
 * block aids fidelity rather than averting a throw), and config.ts itself. status.ts is NOT executed because happy-dom
 * does not implement EventSource; channels.ts is also skipped to keep the namespace under test focused on config.ts. config.ts's restart dialog and upgrade flow
 * read the active stream count from `activeStreamCount`, the channel status.ts publishes onto window over its own live stream state, so we seed
 * window.activeStreamCount BEFORE running scripts to stand in for the absent producer. Both reads are guarded, so the seed establishes a known count rather
 * than averting a throw, and a test that wants the unavailable case deletes the property instead.
 *
 * Pattern guidance for adding tests:
 *
 *   - Assert the guarantee the test enforces, not the historical incident that motivated it. "submitSettingsForm builds the dot-path config object" is the
 *     contract; "the d2ee7be Save flow regression doesn't recur" is a symptom to derive coverage from but not the test name.
 *   - Use evaluate(...) for one-shot expressions and DOM seeding; for complex setup, set ctx.document.body.innerHTML or insertAdjacentHTML in a single block.
 *   - For fetch-shape verification (POST bodies, URL paths, methods), override window.fetch with a spy before triggering the operation. Asserting on persisted
 *     state via the bootApp listener is also acceptable but couples the test to the server response shape - the spy is preferred when only the call shape matters.
 *   - When a runtime guarantee one of these suites asserts reveals a real bug, assert current (buggy) behavior with a FIX-PENDING comment showing exactly which
 *     assertion to flip post-fix.
 *     Do NOT fix the production script in these suites - fixes are a separate authorized arc.
 */
import type { DisposableDomTestContext, DomTestContextOptions } from "../../../helpers/dom.helpers.ts";
import type { SettingsSaveData } from "../../../../src/routes/config/settings.ts";
import { createDomTestContext } from "../../../helpers/dom.helpers.ts";

/**
 * The selector of the Services tab's service boxes: every box but Channel Website's own, which the server renders checked and disabled.
 */
export const SERVICE_BOX_SELECTOR = "#channels-subtab-services .service-box:not(:disabled)";

/**
 * The service boxes' selector as a script literal, for the selector a row's evaluated script passes to querySelectorAll.
 */
export const SERVICE_BOXES = JSON.stringify(SERVICE_BOX_SELECTOR);

/**
 * Shared bootstrap for the config-runtime suites in this folder. Boots a DOM context, seeds the active stream count (config.ts reads it as a free identifier
 * expecting status.ts to have published it), runs shared.ts (config.ts depends on its window.* utilities), the channelSelectorsByDomain data script (so
 * updateSelectorSuggestions resolves real provider entries instead of degrading to its no-suggestions fallback; the lookup is typeof-guarded, so this block aids
 * fidelity rather than averting a throw), and config.ts. Tests differ only in what they seed and assert post-init.
 * @param options - The DOM context options, plus beforeScripts, which is given the page just before the scripts run, so a row can plant what a script meets as
 *   it runs.
 * @returns The page with its scripts run.
 */
export async function setupConfigRuntime(options?: DomTestContextOptions & {
  readonly beforeScripts?: (ctx: DisposableDomTestContext) => void;
}): Promise<DisposableDomTestContext> {

  // The page is held on this stack until it is handed back, so a script that throws during setup closes it rather than leaving its listener to keep the file's
  // process from exiting. The return moves the page off the stack, and the caller's own binding disposes it from there.
  await using stack = new AsyncDisposableStack();

  const ctx = stack.use(await createDomTestContext(options));

  // status.ts publishes activeStreamCount in production and is not executed here, so the suite plays that part. Seeding at window level before scripts run means
  // the unqualified read inside config.ts resolves up the scope chain to the global object exactly as it does on a real page. Tests drive restart and upgrade
  // counts by re-seeding this value rather than through the SSE stream-add handler.
  ctx.evaluate("window.activeStreamCount = 0;");

  options?.beforeScripts?.(ctx);

  /* Three scripts are loaded together:
   *   1. shared.ts (marker: "window.channelTable = {") - the namespace and utilities config.ts depends on (channelTable, showToast, dropdowns, etc.).
   *   2. The provider data block (marker: "var channelSelectorsByDomain") - planted by generateChannelSelectorData so updateSelectorSuggestions resolves real
   *      provider entries instead of degrading to its no-suggestions fallback. The lookup is typeof-guarded, so the script does not throw without it; like the
   *      stream-count seed above, this block is loaded for behavioral fidelity rather than to avert an exception.
   *   3. config.ts (marker: "window.submitSettingsForm") - the script under test.
   *
   * The runScripts harness executes selected scripts in their source order regardless of predicate iteration, so shared.ts -> provider-data -> config.ts is the
   * established document order.
   */
  const ran = ctx.runScripts((s) => s.content.includes("window.channelTable = {") ||
    s.content.includes("var channelSelectorsByDomain") || s.content.includes("window.submitSettingsForm"));

  if(ran.length !== 3) {

    throw new Error("setupConfigRuntime: expected exactly three scripts (shared.ts + provider-data + config.ts); got " + String(ran.length));
  }

  stack.move();

  return ctx;
}

/**
 * Has the page's stubbed fetch answer a list save with the list it was sent, as the route answers the list it wrote, so the record a save lands takes from the answer
 * holds what the row posted. The stub keeps recording each call and answering its other fields.
 * @param ctx - A page whose fetch is stubbed.
 */
export function answerListSaves(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const stub = window.fetch; window.fetch = (url, options) => (url === '/config/service-order') ? stub(url, options).then((answer) => " +
    "answer.json()" +
    ".then((body) => ({ ok: answer.ok, json: () => Promise.resolve({ ...body, services: JSON.parse(options.body).services }) }))) : stub(url, options); })();");
}

/**
 * Boots the page with the channels script running beside the configuration script, each with the shared and data scripts it reads, in the page's own order,
 * for the rows where an action of the channels script lands in the service list. The Setup Wizard is marked complete first, so it does not open as the
 * channels script loads, and the active stream count is seeded as setupConfigRuntime seeds it.
 * @param options - The page's options, each off by default.
 * @param options.beforeScripts - Given the page just before the scripts run, so a row can plant what a script meets as it runs.
 * @param options.hash - The address hash the page is built at, which createDomTestContext hands to the Window.
 * @param options.tabScript - Whether the tab script runs too, in the page's order ahead of the channels and configuration scripts, with DOMContentLoaded then
 *   dispatched on the document in the parser's place, since the harness writes the page before any script runs and a listener a script adds hears no load of
 *   its own.
 * @returns The page with its scripts run.
 */
export async function setupPageScripts(options?: { readonly beforeScripts?: (ctx: DisposableDomTestContext) => void; readonly hash?: string;
  readonly tabScript?: boolean; }): Promise<DisposableDomTestContext> {

  // The page is held on this stack until it is handed back, so a script that throws during setup closes it rather than leaving its listener to keep the file's
  // process from exiting. The return moves the page off the stack, and the caller's own binding disposes it from there.
  await using stack = new AsyncDisposableStack();

  const ctx = stack.use(await createDomTestContext({ hash: options?.hash }));
  const markers = [ "window.channelTable = {", "var channelSelectorsByDomain", "window.__wizardStrategies", "window.openTagManager", "window.submitSettingsForm",
    ...(options?.tabScript ? ["window.switchMainTab = switchTab"] : []) ];

  ctx.evaluate("window.activeStreamCount = 0; document.getElementById('setup-modal').setAttribute('data-setup-completed', 'true');");

  options?.beforeScripts?.(ctx);

  const ran = ctx.runScripts((script) => markers.some((marker) => script.content.includes(marker)));

  if(ran.length !== markers.length) {

    throw new Error("setupPageScripts: expected the shared, data, channels and configuration scripts, and the tab script when asked for; got " + String(ran.length));
  }

  if(options?.tabScript) {

    ctx.evaluate("document.dispatchEvent(new Event('DOMContentLoaded'));");
  }

  stack.move();

  return ctx;
}

/**
 * Installs a fetch spy on the Window. Captured calls are JSON-introspectable via ctx.evaluateJson("window.harnessFetchCalls"). The default response is the
 * supplied responseBody serialized as JSON. Use the spy whenever a test cares only about the call shape (URL, method, body) and not about the server response.
 */
export function installFetchSpy(ctx: DisposableDomTestContext, responseBody: Record<string, unknown> = { success: true }): void {

  ctx.evaluate(
    "window.harnessFetchCalls = []; " +
    "window.fetch = (url, opts) => { " +
    "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET', body: opts && opts.body, " +
    "    contentType: opts && opts.headers && opts.headers['Content-Type'], keepalive: opts && opts.keepalive }); " +
    "  return Promise.resolve({ ok: true, json: () => Promise.resolve(" + JSON.stringify(responseBody) + ") }); " +
    "};"
  );
}

/**
 * Captured fetch call shape used by tests reading window.harnessFetchCalls back through evaluateJson.
 */
export interface CapturedFetchCall {

  body?: string;
  contentType?: string;
  keepalive?: boolean;
  method: string;
  url: string;
}

/**
 * Reads style.display from a synthetic-DOM element by id. happy-dom's Element type does not surface .style on the Node side (only HTMLElement does), so direct
 * property access via ctx.document.getElementById(id)?.style.display fails TypeScript on Element. Evaluating the expression inside the sandbox sidesteps the
 * cross-realm type lift - happy-dom's getElementById returns its own HTMLElement, on which .style.display is a string. Returns the literal value (e.g., "none",
 * "flex", "") - empty string when the element is missing or carries no inline display value.
 */
export function getDisplay(ctx: DisposableDomTestContext, id: string): string {

  return ctx.evaluate("(document.getElementById('" + id + "') && document.getElementById('" + id + "').style.display) || ''") as string;
}

/**
 * Reads the text of every style element the page holds, in document order, for a row that asserts a rule's text where happy-dom resolves no light-dark() or
 * color-mix() color for the computed style to show.
 * @param ctx - The DOM test context.
 * @returns The page's style text, one element's after another.
 */
export function readSheets(ctx: DisposableDomTestContext): string {

  return ctx.evaluate("Array.from(document.querySelectorAll('style'), (style) => style.textContent).join('\\n')") as string;
}

/**
 * Turns a channel's HDHomeRun inclusion off through its row's own checkbox, which PATCHes the booted server and applies the answered patch through
 * channelTable.applyPatch: an update for the row from outside its editors, as a bulk action or an SSE update delivers one. The server's render after it carries
 * the HDHomeRun box unchecked, on the display row and in the edit form built from it, which tells that render from the one before it.
 * @param ctx - The DOM test context.
 * @param key - The channel key to exclude.
 */
export function excludeFromHdhr(ctx: DisposableDomTestContext, key: string): void {

  ctx.evaluate("(() => { const cb = document.querySelector('#display-row-" + key + " .col-hdhr input'); cb.checked = false; window.toggleHdhr(cb); })();");
}

/**
 * Reads whether a channel's edit form shows its HDHomeRun box checked, the field excludeFromHdhr changes.
 * @param ctx - The DOM test context.
 * @param key - The channel key.
 * @returns Whether the box is checked.
 */
export function hdhrBoxChecked(ctx: DisposableDomTestContext, key: string): boolean {

  return ctx.evaluate("document.getElementById('edit-" + key + "-hdhrEnabled').checked") as boolean;
}

/**
 * Reads whether a channel's display row renders its HDHomeRun box checked: the box's default state, which the server's render sets and a click on the box
 * leaves alone, so it tells the render a patch applied from the row excludeFromHdhr clicked.
 * @param ctx - The DOM test context.
 * @param key - The channel key.
 * @returns Whether the row's render carries the box checked.
 */
export function rowHdhrRendered(ctx: DisposableDomTestContext, key: string): boolean {

  return ctx.evaluate("document.querySelector('#display-row-" + key + " .col-hdhr input').defaultChecked") as boolean;
}

/**
 * Shows the Channels tab, which the page's stack reads as rendered, so a modal its Channels subtab holds takes the focus and the keys. A page opens on the Overview.
 * @param ctx - The DOM test context.
 */
export function showChannelsTab(ctx: DisposableDomTestContext): void {

  ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels'); " +
    "window.modalDialog.refresh();");
}

/**
 * Opens a channel's edit form through the page's own showEditForm and settles, on the Channels tab, where a user opens one, so the form the server built for the
 * channel is in the dialog when this returns.
 * @param ctx - The DOM test context.
 * @param key - The channel key.
 */
export async function openEditForm(ctx: DisposableDomTestContext, key: string): Promise<void> {

  showChannelsTab(ctx);
  ctx.evaluate("window.showEditForm('" + key + "');");
  await ctx.flushAsync();
}

/**
 * Reads the channel whose form the open channel editor holds: the shell shown, naming a channel, and holding that channel's form.
 * @param ctx - The DOM test context.
 * @returns The channel key, or null while the dialog is closed.
 */
export function openEditor(ctx: DisposableDomTestContext): string | null {

  return ctx.evaluate("(() => { const shell = document.getElementById('channel-editor'); const key = shell.dataset.channelKey ?? null; " +
    "return ((shell.style.display === 'flex') && document.getElementById('edit-channel-form-' + key)) ? key : null; })()") as string | null;
}

/**
 * A request the held-answer harness holds, named by its method and the end of its URL.
 */
export interface HeldRequest {

  // The request's method.
  readonly method: string;

  // The end of the request's URL.
  readonly urlEnd: string;
}

/**
 * The request showEditForm makes for a channel's edit form.
 */
export const EDIT_FORM_REQUEST: HeldRequest = { method: "GET", urlEnd: "/edit-form" };

/**
 * How a held answer is released, the value each held entry's release takes: null for the answer the server gave, an error sentence for a refusal carrying it,
 * or { throws: true } for a request that fails, the mark a routed stub's route carries for one.
 */
type HeldOutcome = string | { readonly throws: true } | null;

/**
 * Installs the held-answer harness: every request a hold names goes through the page's own fetch at once, so the server answers it from the state it holds when
 * it is made, and its answer waits until the row releases it, as the server answered it, as a refusal or as a request that fails; every other request passes
 * through. With the real fetch an answer lands at the first event-loop turn the row yields, so a row reading the page during a wait holds the answer to read
 * it. The harness counts the requests each hold names.
 * @param ctx - The DOM test context.
 * @param holds - The requests to hold.
 */
export function holdRequests(ctx: DisposableDomTestContext, holds: readonly HeldRequest[]): void {

  ctx.evaluate(
    "(() => {" +
    "  const passThrough = window.fetch;" +
    "  window.harnessHolds = " + JSON.stringify(holds) + ";" +
    "  window.harnessHeld = [];" +
    "  window.harnessHeldCounts = {};" +
    "  window.fetch = (url, opts) => {" +
    "    const method = (opts && opts.method) || 'GET';" +
    "    const hold = window.harnessHolds.find((h) => (h.method === method) && String(url).endsWith(h.urlEnd));" +
    "    if(!hold) return passThrough(url, opts);" +
    "    const id = hold.method + ' ' + hold.urlEnd;" +
    "    window.harnessHeldCounts[id] = (window.harnessHeldCounts[id] || 0) + 1;" +
    "    const answer = passThrough(url, opts);" +
    "    return new Promise((resolve, reject) => {" +
    "      window.harnessHeld.push({ id, release: (outcome) => {" +
    "        if(outcome && outcome.throws) reject(new Error('The request failed.'));" +
    "        else if(outcome) resolve({ json: () => Promise.resolve({ error: outcome, success: false }), ok: false });" +
    "        else answer.then(resolve, reject);" +
    "      } });" +
    "    });" +
    "  };" +
    "})();"
  );
}

/**
 * Releases every answer the harness holds for a hold with one outcome, handed to each held entry's own release, and settles: the one release releaseHeld and
 * failHeld share.
 * @param ctx - The DOM test context.
 * @param hold - The hold whose answers to release.
 * @param outcome - How each answer is released.
 */
async function releaseHeldAs(ctx: DisposableDomTestContext, hold: HeldRequest, outcome: HeldOutcome): Promise<void> {

  ctx.evaluate(
    "(() => {" +
    "  const id = " + JSON.stringify(hold.method + " " + hold.urlEnd) + ";" +
    "  const released = window.harnessHeld.filter((held) => held.id === id);" +
    "  window.harnessHeld = window.harnessHeld.filter((held) => held.id !== id);" +
    "  for(const held of released) held.release(" + JSON.stringify(outcome) + ");" +
    "})();"
  );
  await ctx.flushAsync();
}

/**
 * Releases every answer the harness holds for a hold, each as the server answered it, or each as a refusal carrying the sentence given, and settles.
 * @param ctx - The DOM test context.
 * @param hold - The hold whose answers to release.
 * @param refusal - The error sentence a refusal answers with, or undefined to release the server's own answers.
 */
export async function releaseHeld(ctx: DisposableDomTestContext, hold: HeldRequest, refusal?: string): Promise<void> {

  await releaseHeldAs(ctx, hold, refusal ?? null);
}

/**
 * Fails every request the harness holds for a hold, each rejecting with the error a routed stub fails a request with, "The request failed.", in place of the
 * answer the server gave, and settles.
 * @param ctx - The DOM test context.
 * @param hold - The hold whose requests to fail.
 */
export async function failHeld(ctx: DisposableDomTestContext, hold: HeldRequest): Promise<void> {

  await releaseHeldAs(ctx, hold, { throws: true });
}

/**
 * Reads how many requests a hold has named since the harness was installed.
 * @param ctx - The DOM test context.
 * @param hold - The hold.
 * @returns The request count.
 */
export function heldRequestCount(ctx: DisposableDomTestContext, hold: HeldRequest): number {

  return ctx.evaluate("window.harnessHeldCounts[" + JSON.stringify(hold.method + " " + hold.urlEnd) + "] || 0") as number;
}

/**
 * Reads the value of a form control by id.
 * @param ctx - The DOM test context.
 * @param id - The control's id.
 * @returns The control's value.
 */
export function valueOf(ctx: DisposableDomTestContext, id: string): string {

  return ctx.evaluate("document.getElementById('" + id + "').value") as string;
}

/**
 * Clicks the control a row carries for an action, through the page's delegated dispatcher.
 * @param ctx - The DOM test context.
 * @param rowId - The id of the row holding the control.
 * @param action - The control's click action.
 */
export function clickRowAction(ctx: DisposableDomTestContext, rowId: string, action: string): void {

  ctx.evaluate("document.querySelector('#" + rowId + " [data-click-action=\"" + action + "\"]').click();");
}

/**
 * Types a value into a channel's open cell editor and presses Enter, which starts the editor's save.
 * @param ctx - The DOM test context.
 * @param key - The channel key whose display row holds the cell editor.
 * @param value - The value to type.
 */
export function saveCellEditor(ctx: DisposableDomTestContext, key: string, value: string): void {

  ctx.evaluate(
    "(() => { const input = document.querySelector('#display-row-" + key + " input.inline-edit'); input.value = '" + value + "';" +
    " input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' })); })();"
  );
}

/**
 * Reads whether the add form shows its Show Advanced Options section open.
 * @param ctx - The DOM test context.
 * @returns Whether the section carries its open class.
 */
export function advancedOpen(ctx: DisposableDomTestContext): boolean {

  return ctx.evaluate("document.getElementById('add-advanced').classList.contains('show')") as boolean;
}

/**
 * Reads the label of the add form's Show Advanced Options toggle.
 * @param ctx - The DOM test context.
 * @returns The toggle's text.
 */
export function advancedLabel(ctx: DisposableDomTestContext): string {

  return ctx.evaluate("document.querySelector('#add-channel-form .advanced-toggle').textContent") as string;
}

/**
 * Reads whether the add form's Show Advanced Options toggle says its section is open.
 * @param ctx - The DOM test context.
 * @returns The toggle's aria-expanded, or null when it carries none.
 */
export function advancedExpanded(ctx: DisposableDomTestContext): null | string {

  return ctx.evaluate("document.querySelector('#add-channel-form .advanced-toggle').getAttribute('aria-expanded')") as null | string;
}

/**
 * Reads whether the element an id names in the document holds the focus, so a focused element the page has since detached reads false.
 * @param ctx - The DOM test context.
 * @param id - The element's id.
 * @returns Whether the document's focused element is the one the id names.
 */
export function isFocused(ctx: DisposableDomTestContext, id: string): boolean {

  return ctx.evaluate("document.activeElement === document.getElementById('" + id + "')") as boolean;
}

/**
 * Seeds the settings form with a single synthetic input that participates in submitSettingsForm's dot-path collection. The helper inserts one field at the end
 * of the production-rendered #settings-form element and leaves every production-rendered input in place, so FormData still collects those inputs. A caller
 * that wants a controlled FormData set clears the form's innerHTML first; a caller that appends beside the production inputs gets both.
 */
export function appendFormField(ctx: DisposableDomTestContext, html: string): void {

  ctx.evaluate(
    "const f = document.getElementById('settings-form');" +
    "if(f) f.insertAdjacentHTML('beforeend', " + JSON.stringify(html) + ");"
  );
}

/**
 * Builds the body a settings save or import answers on success: every member the client reads, at the value a save that changed nothing carries, with the
 * row's own members laid over them. A member a row sets to undefined is dropped by JSON, which is how a row answers a body without a message.
 * @param members - The members the row answers with.
 * @returns The complete response body.
 */
export function saveResponse(members: Partial<SettingsSaveData & { message: string }> = {}): Record<string, unknown> {

  const complete: SettingsSaveData & { message: string; success: boolean } = {

    activeStreams: 0,
    changes: { applied: [], deferred: [], nextStream: [], rejected: [] },
    deferred: false,
    message: "Configuration saved.",
    pending: [],
    success: true,
    willRestart: false
  };

  return { ...complete, ...members };
}

/**
 * One URL's answer in a routed fetch stub.
 */
interface FetchRoute {

  // The JSON body the answer carries.
  readonly body?: unknown;

  // False for a refused answer.
  readonly ok?: boolean;

  // True for a request that fails rather than answers.
  readonly throws?: boolean;
}

/**
 * What a row's page left behind once an outcome settled.
 */
interface SettledPage {

  // The number of page reloads the row requested.
  readonly reloads: number;

  // The toast stored for the page after a reload, or null when none was stored.
  readonly stored: { readonly message: string; readonly type: string } | null;

  // Every toast showing in place, as its message text, read apart from its buttons, and its type.
  readonly toasts: readonly { readonly text: string; readonly type: string }[];
}

/**
 * Installs a fetch stub that answers by URL. Each route answers its body, a refused answer when ok is false, or a failed request when throws is set; a URL no
 * route names fails the request, so a row sees every request it did not plan for.
 * @param ctx - The DOM context.
 * @param routes - The answers keyed by URL.
 */
export function routeFetch(ctx: DisposableDomTestContext, routes: Readonly<Record<string, FetchRoute>>): void {

  ctx.evaluate(
    "window.harnessRoutes = " + JSON.stringify(routes) + ";" +
    "window.fetch = (url) => {" +
    "  const route = window.harnessRoutes[url];" +
    "  if(!route || route.throws) return Promise.reject(new Error('The request failed.'));" +
    "  return Promise.resolve({ ok: route.ok !== false, json: () => Promise.resolve(route.body || {}) });" +
    "};"
  );
}

/**
 * Replaces location.reload with a counter and setInterval with a stub that keeps the poll callback, so a row observes a requested reload without leaving the
 * page and drives the restart wait one poll at a time.
 * @param ctx - The DOM context.
 */
export function stubReloadAndPoll(ctx: DisposableDomTestContext): void {

  ctx.evaluate(
    "window.harnessReloads = 0;" +
    "Object.defineProperty(window.location, 'reload', { configurable: true, value: () => { window.harnessReloads++; } });" +
    "window.harnessPoll = null;" +
    "window.setInterval = (callback) => { window.harnessPoll = callback; return 1; };" +
    "window.clearInterval = () => {};"
  );
}

/**
 * Runs the restart wait's poll callback a number of times, letting each run settle before the next.
 * @param ctx - The DOM context.
 * @param times - How many polls to drive.
 */
export async function drivePolls(ctx: DisposableDomTestContext, times: number): Promise<void> {

  for(let poll = 0; poll < times; poll++) {

    ctx.evaluate("window.harnessPoll()");

    // eslint-disable-next-line no-await-in-loop -- each poll settles before the next one runs, as the browser's one-second interval would have it.
    await ctx.flushAsync();
  }
}

/**
 * Reads what a row's page left behind: the toast stored for after a reload, the reloads requested, and every toast showing, as text and type.
 * @param ctx - The DOM context.
 * @returns The stored toast or null, the reload count, and the toasts in place.
 */
export function settled(ctx: DisposableDomTestContext): SettledPage {

  return {

    reloads: ctx.evaluate("window.harnessReloads") as number,
    stored: JSON.parse((ctx.evaluate("sessionStorage.getItem('pendingToast')") as string | null) ?? "null") as SettledPage["stored"],
    toasts: ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast')).map((toast) => ({ text: toast.firstChild.textContent, " +
      "type: ['error', 'info', 'success', 'warning'].find((type) => toast.classList.contains(type)) || '' }))") as SettledPage["toasts"]
  };
}

/**
 * Sends a settings save or a settings import through the page's own handler, the response answered by the routes the row installed.
 * @param ctx - The DOM context.
 * @param flow - Which flow to drive.
 */
export async function sendThrough(ctx: DisposableDomTestContext, flow: "import" | "save"): Promise<void> {

  if(flow === "save") {

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");
    ctx.evaluate("window.submitSettingsForm({ preventDefault: () => {} })");
  } else {

    ctx.evaluate("window.confirm = () => true;");
    ctx.evaluate("window.importConfig({ files: [ new File(['{}'], 'cfg.json', { type: 'application/json' }) ], value: 'unset' });");
  }

  await ctx.flushAsync();
}

/**
 * Renders the page with the service flag set to a value, or unset, then runs resetAllToDefaults with a confirm stub that records its question and agrees. The
 * caller's flag is restored once the page is disposed, so no later row inherits it.
 * @param service - The PRISMCAST_SERVICE value to render with, or undefined to render with the flag unset.
 * @returns The questions the reset asked and the toasts it left showing.
 */
export async function resetAllWithService(service: string | undefined): Promise<{ asked: readonly string[]; toasts: SettledPage["toasts"] }> {

  const original = process.env["PRISMCAST_SERVICE"];
  const assign = (value: string | undefined): void => {

    if(value === undefined) {

      Reflect.deleteProperty(process.env, "PRISMCAST_SERVICE");

      return;
    }

    process.env["PRISMCAST_SERVICE"] = value;
  };

  assign(service);

  try {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.harnessAsked = []; window.confirm = (question) => { window.harnessAsked.push(question); return true; };");
    ctx.evaluate("window.resetAllToDefaults()");

    return { asked: ctx.evaluateJson("window.harnessAsked") as string[], toasts: settled(ctx).toasts };
  } finally {

    assign(original);
  }
}

/**
 * Stands in for what the synthetic DOM does not compute, for a row that holds a list row by its grip. Every tab panel shows, because a hold reads whether its row is
 * shown. Each list row reads a rect by its place among its shown siblings, 40 tall from 100 down, 200 with its Settings open, or what its data-harness-height says, less
 * the scroll of whatever holds it and plus what its inline transform and any running glide draw. A list reads the same way around its rows, with their sum its
 * clientHeight and a 1-pixel border around them, as a real list has, and anything else, whatever scrolls among it, reads from 0 to 800. A glide stands at its first
 * keyframe until something cancels it and is recorded for readGlides, window.harnessOnGlide hears each one as it starts, and window.harnessReducedMotion answers the
 * preference. The frames are the row's to run, through window.harnessRunFrame, so a held row's loop neither outlasts the row nor races it, and
 * window.harnessPendingFrames reads what a hold has left waiting.
 * @param ctx - The page.
 */
export function installHoldRig(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const frames = new Map(); let nextFrame = 1;" +
    " document.head.insertAdjacentHTML('beforeend', '<style>.tab-panel, .channels-subtab-panel { display: block; }</style>');" +
    " window.requestAnimationFrame = (callback) => { frames.set(nextFrame, callback); return nextFrame++; };" +
    " window.cancelAnimationFrame = (id) => { frames.delete(id); };" +
    " window.harnessPendingFrames = () => frames.size;" +
    " window.harnessRunFrame = () => { const due = Array.from(frames.values()); frames.clear(); for(const callback of due) callback(0); };" +
    " window.harnessGlides = [];" +
    " window.harnessOnGlide = () => {};" +
    " window.harnessReducedMotion = false;" +
    " const matchMedia = window.matchMedia.bind(window);" +
    " window.matchMedia = (query) => query.includes('prefers-reduced-motion') ? { matches: window.harnessReducedMotion } : matchMedia(query);" +
    " Element.prototype.animate = function(keyframes, timing) {" +
    "   window.harnessOnGlide(this);" +
    "   const glide = { cancel() { glide.running = false; }, keyframes, row: this, running: true, timing };" +
    "   window.harnessGlides.push(glide);" +
    "   return glide;" +
    " };" +
    " Element.prototype.getAnimations = function() { return window.harnessGlides.filter((glide) => glide.running && (glide.row === this)); };" +
    " const shiftOf = (transform) => Number(/translateY\\((-?[0-9.]+)px\\)/.exec(transform)?.[1] ?? 0);" +
    " const scrollOf = (element) => {" +
    "   let scroll = 0;" +
    "   for(let node = element.parentElement; node; node = node.parentElement) scroll += node.scrollTop;" +
    "   return scroll;" +
    " };" +
    " const shownRows = (list) => Array.from(list.children).filter((row) => !row.classList.contains('source-row-removed'));" +
    " const heightOf = (row) => Number(row.dataset.harnessHeight ?? (row.classList.contains('source-row-expanded') ? 200 : 40));" +
    " const listHeight = (list) => shownRows(list).reduce((total, row) => total + heightOf(row), 0);" +
    " const isList = (element) => element.matches('.service-list-ranked, .source-rows');" +
    " Object.defineProperty(HTMLElement.prototype, 'clientHeight', { configurable: true, get() { return isList(this) ? listHeight(this) : 0; } });" +
    " Object.defineProperty(HTMLElement.prototype, 'clientTop', { configurable: true, get() { return isList(this) ? 1 : 0; } });" +
    " Element.prototype.getBoundingClientRect = function() {" +
    "   if(isList(this)) { const height = listHeight(this) + 2; const top = 99 - scrollOf(this); return { bottom: top + height, height, top }; }" +
    "   if(!this.matches('.service-row, .source-row')) return { bottom: 800, height: 800, top: 0 };" +
    "   let top = 100 - scrollOf(this);" +
    "   for(const sibling of shownRows(this.parentElement)) {" +
    "     const height = heightOf(sibling);" +
    "     if(sibling === this) {" +
    "       const drawn = top + shiftOf(this.style.transform) + this.getAnimations().reduce((sum, glide) => sum + shiftOf(glide.keyframes[0].transform), 0);" +
    "       return { bottom: drawn + height, height, top: drawn };" +
    "     }" +
    "     top += height;" +
    "   }" +
    " }; })();");
}

// How long the Services tab's list stands unchanged before it saves, as the page's script names it.
const ORDER_SETTLE_MS = 750;

/**
 * Plants the timer of the Services tab's settling list, as installHoldRig plants frames, so a row runs the delay out itself. A page's every other timeout stays the
 * harness's, which a flush runs at once, and so does this one on a page with no rig, for a row that only reads what a change ends in.
 * @param ctx - The page.
 */
export function installSettleRig(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const timers = new Map();" +
    " const setTimer = window.setTimeout.bind(window);" +
    " const clearTimer = window.clearTimeout.bind(window);" +
    " window.setTimeout = (callback, delay, ...rest) => {" +
    "   if(delay !== " + String(ORDER_SETTLE_MS) + ") return setTimer(callback, delay, ...rest);" +
    "   const id = {};" +
    "   timers.set(id, { callback, left: delay });" +
    "   return id;" +
    " };" +
    " window.clearTimeout = (id) => { if(!timers.delete(id)) clearTimer(id); };" +
    " window.harnessSettleTimers = () => timers.size;" +
    " window.harnessRunSettle = (ms) => {" +
    "   for(const [ id, timer ] of Array.from(timers)) {" +
    "     timer.left -= ms;" +
    "     if(timer.left > 0) continue;" +
    "     timers.delete(id);" +
    "     timer.callback();" +
    "   }" +
    " }; })();");
}

/**
 * Runs a planted settle timer's delay out, or part of it.
 * @param ctx - The page, with the settle rig installed.
 * @param ms - How long passes, the whole delay by default.
 */
export function runSettle(ctx: DisposableDomTestContext, ms = ORDER_SETTLE_MS): void {

  ctx.evaluate("window.harnessRunSettle(" + String(ms) + ");");
}

/**
 * Reads how many settle timers stand.
 * @param ctx - The page, with the settle rig installed.
 * @returns The count.
 */
export function settleTimers(ctx: DisposableDomTestContext): number {

  return ctx.evaluate("window.harnessSettleTimers()") as number;
}

/**
 * One glide a row has started under installHoldRig.
 */
export interface RowGlide {

  // The pixels the row starts from where it stands, negative for above.
  readonly distance: number;

  // The row's service tag or source key.
  readonly key: string;

  // Whether its keyframes carry the lift, which marks the row that moved.
  readonly lifted: boolean;

  // Whether nothing has cancelled it.
  readonly running: boolean;
}

/**
 * Reads every glide a row has started under installHoldRig, in the order they started.
 * @param ctx - The page.
 * @returns The glides.
 */
export function readGlides(ctx: DisposableDomTestContext): readonly RowGlide[] {

  return ctx.evaluateJson("window.harnessGlides.map((glide) => ({ distance: Number(/translateY\\((-?[0-9.]+)px\\)/.exec(glide.keyframes[0].transform)[1]), " +
    "key: glide.row.dataset.tag ?? glide.row.dataset.sourceKey, lifted: [ 'backgroundColor', 'boxShadow', 'zIndex' ].every((name) => name in glide.keyframes[0]), " +
    "running: glide.running }))") as RowGlide[];
}

/**
 * Dispatches a pointer event as a hold takes it. A real capture sends a held pointer's events to the grip, which bubble to the document, and to whatever is under the
 * pointer once the grip has left the page, so the document is where every event but the press lands.
 * @param ctx - The page.
 * @param type - The event.
 * @param y - The pointer's height.
 * @param options - What the event differs by.
 * @param options.button - The button, the primary one by default.
 * @param options.buttons - The buttons down, the primary one on a move and none on anything else by default.
 * @param options.ctrlKey - Whether Control is down, as it is not by default.
 * @param options.isPrimary - Whether the pointer is the primary one, as it is by default.
 * @param options.pointerId - The pointer, the one a hold's press uses by default.
 * @param options.target - The script expression of what takes the event, the document by default.
 */
export function pointerEvent(ctx: DisposableDomTestContext, type: string, y: number,
  { button = 0, buttons = (type === "pointermove") ? 1 : 0, ctrlKey = false, isPrimary = true, pointerId = 1, target = "document" }: {
    readonly button?: number; readonly buttons?: number; readonly ctrlKey?: boolean; readonly isPrimary?: boolean; readonly pointerId?: number;
    readonly target?: string; } = {}): void {

  ctx.evaluate(target + ".dispatchEvent(new PointerEvent(" + JSON.stringify(type) + ", { bubbles: true, button: " + String(button) + ", buttons: " + String(buttons) +
    ", cancelable: true, clientY: " + String(y) + ", ctrlKey: " + String(ctrlKey) + ", isPrimary: " + String(isPrimary) + ", pointerId: " + String(pointerId) + " }));");
}

/**
 * The height a hold's pointer takes to land on a row's top half under installHoldRig, for lists whose rows all stand closed.
 * @param place - The row's place, counted from zero.
 * @returns The height.
 */
export function rowTop(place: number): number {

  return 105 + (place * 40);
}
