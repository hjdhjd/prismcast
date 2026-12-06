/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config-runtime.helpers.ts: The shared harness of the config-runtime suites in this folder, one suite per subject, which together are the DOM-runtime
 * coverage for the Settings tab and the page's own flows: the settings form, the presets, the imports and exports, the channel table's controls and the
 * channel editor, the Services tab, the restart dialog, the changelog and the login (src/webui/settings/, src/webui/system/, src/webui/channels/ and
 * src/webui/services/). These suites assert what the page's modules do when a synthetic browser runs them ("when submitSettingsForm runs against a real DOM, it
 * POSTs the right body and toggles the right controls").
 *
 * The bug class this tier catches is the one most likely to bite the operator-facing UI: a typo in a fetch URL, a stale closure capturing the wrong field key,
 * a wrong dot-path-to-id substitution in field-error rendering, a missed branch in willRestart vs deferred restart routing. These regressions ship past the
 * compiler and past the rendering suite (the static HTML is still right) but blow up the moment a user clicks Save Settings or imports a config file, so these
 * suites' coverage is the structural complement to the channel and profile modules' suite: between the two, almost every interactive control on the page is
 * exercised end-to-end at the runtime layer.
 *
 * Each row opens the full landing page through the landing loader (test/helpers/dom.helpers.ts § openLandingPage), which runs the page's real entry and every
 * start-up it holds, as a browser loads it, so the modules a suite covers run beside the kit, the data blocks' readers, the channel and profile modules and the
 * status display. The status display's stream count is the page's own, so a row that needs streams running
 * sends the page the stream events a real stream sends, through the EventSource double the loader plants.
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
 *     Do NOT fix the production module in these suites - fixes are a separate authorized arc.
 */

import { Element, HTMLElement } from "happy-dom";
import { ACTION_TOAST_MS } from "../../../../src/webui/kit/toast.ts";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import type { Document } from "happy-dom";
import { ORDER_SETTLE_MS } from "../../../../src/webui/services/saveQueue.ts";
import { QUESTION_IDS } from "../../../../src/routes/root/question.shared.ts";
import type { SettingsSaveData } from "../../../../src/routes/config/settings/settings.ts";
import assert from "node:assert/strict";
import { openLandingPage } from "../../../helpers/dom.helpers.ts";
import { postJson } from "../../../helpers/integration.helpers.ts";
import { readTopLayer } from "../../../../src/testing.helpers.ts";

/**
 * The selector of the Services tab's service boxes: every box but Channel Website's own, which the server renders checked and disabled.
 */
export const SERVICE_BOX_SELECTOR = "#channels-subtab-services .service-box:not(:disabled)";

/**
 * The service boxes' selector as a script literal, for the selector a row's evaluated script passes to querySelectorAll.
 */
export const SERVICE_BOXES = JSON.stringify(SERVICE_BOX_SELECTOR);

/**
 * Writes the script that moves the count of streams the page's status display tracks to a number, as the server's stream moves it: the script's first run on a
 * page sends one snapshot with no streams ahead of any stream event, as the server's stream opens on its snapshot, so the count is known from it, a count of
 * zero among them; then a stream is added for each one the count is short of, and the last one added removed for each one it is over, each delivered through
 * the EventSource double the landing loader plants. A removal reaches the restart dialog's status as a real one does.
 * @param count - The number of streams the display ends tracking.
 * @returns The script, for a row that runs it as one step of its own.
 */
export function streamCountScript(count: number): string {

  return "(() => { if(!window.harnessStreamIds) { window.harnessStreamIds = []; window.harnessDispatch('snapshot', { streams: [], system: { browser: { " +
    "captureImpaired: false, connected: true, pageCount: 0 }, memory: 0, streams: { active: 0, limit: 10 } } }); } const ids = window.harnessStreamIds; " +
    "while(ids.length < " + String(count) + ") { const id = 'harness-stream-' + String(ids.length + 1); " +
    "ids.push(id); window.harnessDispatch('streamAdded', { clientCount: 0, clients: [], duration: 0, health: 'healthy', id, memoryBytes: 0, " +
    "pageReloadsInWindow: 0, recoveryAttempts: 0, startTime: new Date().toISOString(), url: 'https://example.test/watch' }); } " +
    "while(ids.length > " + String(count) + ") { window.harnessDispatch('streamRemoved', { id: ids.pop() }); } })();";
}

/**
 * Has the page's status display fail to start, its status stream refused as the display opens it, so the stream count the restart dialog and the upgrade read
 * stays unknown. The page reports the throw and starts on, so the plant hears each report in window.harnessReports in place of the landing loader, which would
 * fail the setup on it. A row hands this to the landing loader as its beforeScripts.
 * @param page - The page, before its entry runs.
 */
export function failStatusStart(page: DisposableDomTestContext): void {

  page.evaluate("window.harnessReports = []; window.reportError = (error) => { window.harnessReports.push(String(error.message)); };");
  page.evaluate("window.EventSource = function() { throw new Error('The planted status display failed.'); };");
}

/**
 * Rewrites the channel selector data block the page reads its suggestions from, as the server would have written it, by statements over its parsed data, for a
 * row that plants what a site offers before the page first reads the block.
 * @param ctx - The page.
 * @param statements - The statements, which read and write the parsed block as data.
 */
export function editSelectorData(ctx: DisposableDomTestContext, statements: string): void {

  ctx.evaluate("(() => { const block = document.getElementById('channel-selector-data'); const data = JSON.parse(block.textContent); " + statements +
    " block.textContent = JSON.stringify(data); })();");
}

/**
 * The hosts an address can carry whose reads of the selector data name a member every object inherits: constructor and __proto__, the lowercase names every
 * object inherits, since the address parser lowercases a host, and www.constructor, whose www variant is constructor. A table read by one of them answers the
 * inherited member unless the read takes only the table's own entries.
 */
export const INHERITED_HOSTS = [ "constructor", "www.constructor", "__proto__" ] as const;

/**
 * Moves the count of streams the page's status display tracks to a number, through the snapshot and the stream events streamCountScript delivers.
 * @param ctx - The page.
 * @param count - The number of streams the display ends tracking.
 */
export function setStreamCount(ctx: DisposableDomTestContext, count: number): void {

  ctx.evaluate(streamCountScript(count));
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
 * Installs the page-failure recorder, which hears every error the page reports from here on: each error event the window raises, as its error or else its
 * message, and with consoleErrors on, each console.error line, its arguments joined. A row whose page writes a console line by design leaves the console capture
 * out: a pack file the import refuses writes why to the console beside its toast, so the pack rows hear only the window's errors.
 * @param ctx - The page.
 * @param options - What the recorder hears.
 * @param options.consoleErrors - Whether console.error lines are recorded, as they are by default.
 */
export function recordPageFailures(ctx: DisposableDomTestContext, { consoleErrors = true }: { readonly consoleErrors?: boolean } = {}): void {

  ctx.evaluate("window.harnessFailures = []; window.addEventListener('error', (event) => { window.harnessFailures.push(String(event.error ?? event.message)); });" +
    (consoleErrors ? " console.error = (...args) => { window.harnessFailures.push(args.map(String).join(' ')); };" : ""));
}

/**
 * Reads every failure the page-failure recorder has heard since recordPageFailures installed it.
 * @param ctx - The page, with the recorder installed.
 * @returns The failures, in the order the page reported them.
 */
export function readPageFailures(ctx: DisposableDomTestContext): string[] {

  return ctx.evaluateJson("window.harnessFailures") as string[];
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
 * Reads whether a synthetic-DOM element carries the hidden attribute, by id, which is how the page shows and hides an element: its writer sets the attribute and
 * the harness supplies the browser's rule that computes such an element as not displayed. happy-dom's Element type does not surface .hidden on the Node side
 * (only HTMLElement does), so the read is evaluated inside the sandbox, where getElementById returns happy-dom's own HTMLElement.
 * @param ctx - The DOM test context.
 * @param id - The element's id.
 * @returns Whether the element carries the attribute, null when the page holds no element under the id, so a missing element reads neither shown nor hidden.
 */
export function hiddenOf(ctx: DisposableDomTestContext, id: string): boolean | null {

  return ctx.evaluate("document.getElementById('" + id + "')?.hidden ?? null") as boolean | null;
}

/**
 * Reads whether a dialog is open, from the dialog's own open state, which the page's dialog stack sets by showing it and clears by closing it.
 * @param ctx - The DOM test context.
 * @param id - The dialog's id.
 * @returns Whether the dialog is open, false when the page holds no element under the id.
 */
export function dialogOpen(ctx: DisposableDomTestContext, id: string): boolean {

  return ctx.evaluate("document.getElementById(" + JSON.stringify(id) + ")?.open === true") as boolean;
}

/**
 * Reads the dialog the page serves: the topmost modal dialog in the top layer, which stands above every other dialog the page shows and holds the keys.
 * @param ctx - The DOM test context.
 * @returns The dialog's id, or null while no modal dialog shows.
 */
export function servedDialog(ctx: DisposableDomTestContext): string | null {

  return readTopLayer(ctx.document).elements.findLast((element) => element.matches(":modal"))?.id ?? null;
}

/**
 * One announcement the page made, as a row reads it: its words, its priority, and the key of the element it was made on.
 */
export interface HeardAnnouncement {

  readonly on: string | null;
  readonly priority: string;
  readonly words: string;
}

/**
 * Reads every announcement the page has made, in order, each with the key of the element it was made on among the elements a row names: the attribute those
 * elements are keyed by, read off the element the announcement was made on where it is one of them, and null for an announcement made on anything else.
 * @param ctx - The DOM test context.
 * @param elements - The elements.
 * @param elements.key - The attribute each element is keyed by.
 * @param elements.selector - The elements' selector.
 * @returns The announcements.
 */
export function readAnnouncements(ctx: DisposableDomTestContext, { key, selector }: { readonly key: string; readonly selector: string }): HeardAnnouncement[] {

  return readTopLayer(ctx.document).announcements.map(({ message, priority, target }) => ({ on: (("matches" in target) && target.matches(selector)) ?
    target.getAttribute(key) : null, priority, words: message }));
}

/**
 * Creates a user channel through the booted server's create route, which the add form's save posts to, and answers the patch the route answers with, which carries
 * the server's render of the channel's row for a row to land through channelTable.applyPatch.
 * @param ctx - The DOM test context.
 * @param channel - The channel.
 * @param channel.channelNumber - The channel's number, none by default.
 * @param channel.key - The channel's key, which its address on the test domain also names.
 * @param channel.name - The channel's name.
 * @returns The answered patch.
 */
export async function createUserChannel(ctx: DisposableDomTestContext, { channelNumber = "", key, name }: { readonly channelNumber?: string; readonly key: string;
  readonly name: string; }): Promise<unknown> {

  const { body: { patch } } = await postJson(ctx, "/config/channels", { channelNumber, channelSelector: "", guideTitle: "", hdhrEnabled: "true", key, logoUrl: "",
    name, profile: "", stationId: "", tags: "", url: "https://example.test/" + key });

  assert.ok(patch, "precondition: the create of " + key + " answers a patch");

  return patch;
}

/**
 * Turns a channel's HDHomeRun inclusion off through its row's own checkbox, which PATCHes the booted server and applies the answered patch through
 * channelTable.applyPatch: an update for the row from outside its editors, as a bulk action or an SSE update delivers one. The server's render after it carries
 * the HDHomeRun box unchecked, on the display row and in the edit form built from it, which tells that render from the one before it.
 * @param ctx - The DOM test context.
 * @param key - The channel key to exclude.
 */
export function excludeFromHdhr(ctx: DisposableDomTestContext, key: string): void {

  ctx.evaluate("(() => { const cb = document.querySelector('#display-row-" + key + " .col-hdhr input'); cb.checked = false; window.harnessExports.toggleHdhr(cb); })();");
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
    "window.harnessExports.modalDialog.refresh();");
}

/**
 * Opens a channel's edit form through the page's own showEditForm and settles, on the Channels tab, where a user opens one, so the form the server built for the
 * channel is in the dialog when this returns.
 * @param ctx - The DOM test context.
 * @param key - The channel key.
 */
export async function openEditForm(ctx: DisposableDomTestContext, key: string): Promise<void> {

  showChannelsTab(ctx);
  ctx.evaluate("window.harnessExports.showEditForm('" + key + "');");
  await ctx.flushAsync();
}

/**
 * Reads the channel whose form the open channel editor holds: the shell open, naming a channel, and holding that channel's form.
 * @param ctx - The DOM test context.
 * @returns The channel key, or null while the dialog is closed.
 */
export function openEditor(ctx: DisposableDomTestContext): string | null {

  return ctx.evaluate("(() => { const shell = document.getElementById('channel-editor'); const key = shell.dataset.channelKey ?? null; " +
    "return (shell.open && document.getElementById('edit-channel-form-' + key)) ? key : null; })()") as string | null;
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
    message: "Settings saved.",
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

  // False for an answer that fails: a refusal where the route names no status, and a server failure where it names one of 500 or above.
  readonly ok?: boolean;

  // The status the stub answers, which the page reads to tell a server failure from a refusal.
  readonly status?: number;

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
 * Installs a fetch stub that answers by URL. Each route answers its body at the status it names; with ok false the answer fails, as a refusal where the route
 * names no status and as a server failure where it names one of 500 or above; and with throws set the request itself fails. A URL no route names fails the
 * request, so a row sees every request it did not plan for.
 * @param ctx - The DOM context.
 * @param routes - The answers keyed by URL.
 */
export function routeFetch(ctx: DisposableDomTestContext, routes: Readonly<Record<string, FetchRoute>>): void {

  ctx.evaluate(
    "window.harnessRoutes = " + JSON.stringify(routes) + ";" +
    "window.fetch = (url) => {" +
    "  const route = window.harnessRoutes[url];" +
    "  if(!route || route.throws) return Promise.reject(new Error('The request failed.'));" +
    "  return Promise.resolve({ ok: route.ok !== false, status: route.status, json: () => Promise.resolve(route.body || {}) });" +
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
 * Holds the dismissal of each toast offering an action, an Undo or an Add, that the page shows from here on, so a row presses the action as a person does within
 * its time: the tier fires every timer at its first flush, and a toast runs no action it offers once it is leaving. The timer is still armed, with its delay, so a
 * spy on the page's timers reads it, and every other timer, another toast's dismissal among them, runs as before.
 * @param ctx - The DOM context.
 */
export function holdActionDismissal(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const arm = window.setTimeout; window.setTimeout = (callback, delay, ...rest) => arm(((delay === " + String(ACTION_TOAST_MS) + ") && " +
    "(document.querySelector('#toast-container .toast:last-child .toast-action') !== null)) ? () => undefined : callback, delay, ...rest); })();");
}

/**
 * The page's question dialog as a person reads it: whether it is open, its title, the sentence it is described by and the words of its way out and its act's button.
 */
export interface QuestionView {

  readonly act: string;
  readonly open: boolean;
  readonly sentence: string;
  readonly title: string;
  readonly wayOut: string;
}

/**
 * Reads the page's question dialog.
 * @param ctx - The DOM context.
 * @returns What it shows.
 */
export function readQuestion(ctx: DisposableDomTestContext): QuestionView {

  const text = (id: string): string => ctx.document.getElementById(id)?.textContent ?? "";

  return { act: text(QUESTION_IDS.act), open: dialogOpen(ctx, QUESTION_IDS.dialog), sentence: text(QUESTION_IDS.sentence), title: text(QUESTION_IDS.title),
    wayOut: text(QUESTION_IDS.wayOut) };
}

/**
 * Answers the page's question dialog as a person does, through a press on its act's button or on its way out, and lets the answer's work settle.
 * @param ctx - The DOM context.
 * @param answer - The button pressed.
 */
export async function answerQuestion(ctx: DisposableDomTestContext, answer: "act" | "wayOut"): Promise<void> {

  ctx.evaluate("document.getElementById(" + JSON.stringify(QUESTION_IDS[answer]) + ").click();");
  await ctx.flushAsync();
}

/**
 * Sends a settings save or a settings import through the page's own handler, the response answered by the routes the row installed, an import answering the
 * question dialog's Import.
 * @param ctx - The DOM context.
 * @param flow - Which flow to drive.
 */
export async function sendThrough(ctx: DisposableDomTestContext, flow: "import" | "save"): Promise<void> {

  if(flow === "save") {

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
  } else {

    ctx.evaluate("window.harnessExports.importConfig({ files: [ new File(['{}'], 'cfg.json', { type: 'application/json' }) ], value: 'unset' });");
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");

    return;
  }

  await ctx.flushAsync();
}

/**
 * Renders the page with the service flag set to a value, or unset, then runs resetAllToDefaults, which asks nothing. The caller's flag is restored once the page
 * is disposed, so no later row inherits it.
 * @param service - The PRISMCAST_SERVICE value to render with, or undefined to render with the flag unset.
 * @returns The toasts the reset left showing, and the label of each one's button.
 */
export async function resetAllWithService(service: string | undefined): Promise<{ actions: readonly string[]; toasts: SettledPage["toasts"] }> {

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

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.resetAllToDefaults()");

    return { actions: ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast-action'), (button) => button.textContent)") as string[],
      toasts: settled(ctx).toasts };
  } finally {

    assign(original);
  }
}

/**
 * A glide a row has started under installHoldRig, standing at its first keyframe until something cancels it.
 */
interface RigGlide {

  readonly cancel: () => void;
  readonly keyframes: readonly { readonly transform?: string }[];
  readonly row: Element;
  running: boolean;
  readonly timing: unknown;
}

/**
 * A rigged page's window as the rig's prototype stand-ins read it at each call: the glides its rows have started, which readGlides lists, and the hook a row hears
 * each start through, which a row may replace.
 */
interface HoldRigWindow {

  readonly harnessGlides: RigGlide[];
  readonly harnessOnGlide: (row: Element) => void;
}

/**
 * A box as the rig answers getBoundingClientRect, its top, its height and its bottom.
 */
interface RigBox {

  readonly bottom: number;
  readonly height: number;
  readonly top: number;
}

// Each page the hold rig stands in for, by its document, with its window, whose harness members the prototype stand-ins read.
const holdRigPages = new WeakMap<Document, HoldRigWindow>();

// Whether this process has patched happy-dom's prototypes for the hold rig, which every window of the process shares.
let holdRigPatched = false;

// The height a transform's translateY draws an element down, or none for a transform holding none.
function shiftOf(transform: string | undefined): number {

  return Number(/translateY\((-?[0-9.]+)px\)/.exec(transform ?? "")?.[1] ?? 0);
}

// The scroll of everything that holds an element.
function scrollOf(element: Element): number {

  let scroll = 0;

  for(let node = element.parentElement; node; node = node.parentElement) {

    scroll += node.scrollTop;
  }

  return scroll;
}

// A list's rows that stand shown.
function shownRows(list: Element): HTMLElement[] {

  return Array.from(list.children as Iterable<HTMLElement>).filter((row) => !row.classList.contains("source-row-removed"));
}

// A list row's height: what its data-harness-height says, else 200 while the row's Settings stand open, and 40 otherwise.
function heightOf(row: HTMLElement): number {

  return Number(row.dataset["harnessHeight"] ?? (row.classList.contains("source-row-expanded") ? 200 : 40));
}

// A list's height, the sum of its shown rows'.
function listHeight(list: Element): number {

  return shownRows(list).reduce((total, row) => total + heightOf(row), 0);
}

// Whether an element is a list whose rows a hold moves.
function isList(element: Element): boolean {

  return element.matches(".service-list-ranked, .source-rows");
}

// The rigged page's window an element belongs to, or undefined for an element of a page the rig holds no state for.
function rigOf(element: Element): HoldRigWindow | undefined {

  return holdRigPages.get(element.ownerDocument);
}

// The running glides a row has started on its rigged page.
function glidesOf(page: HoldRigWindow, element: Element): RigGlide[] {

  return page.harnessGlides.filter((glide) => glide.running && (glide.row === element));
}

// An element's box on a rigged page: a list around its rows, a list row by its place among its shown siblings, and anything else from 0 to 800.
function rigBoxOf(page: HoldRigWindow, element: Element): RigBox | undefined {

  if(isList(element)) {

    const height = listHeight(element) + 2;
    const top = 99 - scrollOf(element);

    return { bottom: top + height, height, top };
  }

  if(!element.matches(".service-row, .source-row")) {

    return { bottom: 800, height: 800, top: 0 };
  }

  let top = 100 - scrollOf(element);

  for(const sibling of element.parentElement ? shownRows(element.parentElement) : []) {

    const height = heightOf(sibling);

    if(sibling === element) {

      const drawn = top + shiftOf(sibling.style.transform) + glidesOf(page, element).reduce((sum, glide) => sum + shiftOf(glide.keyframes[0]?.transform), 0);

      return { bottom: drawn + height, height, top: drawn };
    }

    top += height;
  }

  return undefined;
}

// Reads the getter happy-dom defines for a property on a prototype it owns, so a stand-in answers through it for a page the rig holds no state for.
function ownGetter(prototype: object, name: string): () => unknown {

  const getter = Reflect.getOwnPropertyDescriptor(prototype, name)?.get;

  if(!getter) {

    throw new Error("The synthetic DOM defines no " + name + " accessor where the hold rig stands in for it.");
  }

  return getter;
}

/**
 * Patches happy-dom's prototypes for the hold rig, once for the process. Every window of the process shares those prototypes, so each stand-in acts only for an
 * element of a page the rig holds state for and answers through what it replaces for any other, as the toast motion's and the top layer's stand-ins do, and no
 * page meets another's rig, whichever rows ran before it.
 */
function patchHoldRig(): void {

  if(holdRigPatched) {

    return;
  }

  holdRigPatched = true;

  const animate = Reflect.get(Element.prototype, "animate") as (...args: unknown[]) => unknown;
  const box = Reflect.get(Element.prototype, "getBoundingClientRect") as () => unknown;
  const clientHeight = ownGetter(HTMLElement.prototype, "clientHeight");
  const clientTop = ownGetter(HTMLElement.prototype, "clientTop");
  const listed = Reflect.get(Element.prototype, "getAnimations") as (...options: unknown[]) => unknown[];

  Object.defineProperties(Element.prototype, {

    animate: { configurable: true, value: function(this: Element, ...args: unknown[]): unknown {

      const page = rigOf(this);

      if(!page) {

        return Reflect.apply(animate, this, args);
      }

      const [ keyframes, timing ] = args;
      const glide: RigGlide = { cancel: (): void => { glide.running = false; }, keyframes: keyframes as RigGlide["keyframes"], row: this, running: true, timing };

      page.harnessOnGlide(this);
      page.harnessGlides.push(glide);

      return glide;
    }, writable: true },

    // A rigged page's glides follow what the method it stands in for lists, so a dismissed toast's held motion still stands under the rig.
    getAnimations: { configurable: true, value: function(this: Element, ...options: unknown[]): unknown[] {

      const own = Reflect.apply(listed, this, options);
      const page = rigOf(this);

      return page ? [ ...own, ...glidesOf(page, this) ] : own;
    }, writable: true },

    getBoundingClientRect: { configurable: true, value: function(this: Element): unknown {

      const page = rigOf(this);

      return page ? rigBoxOf(page, this) : Reflect.apply(box, this, []);
    }, writable: true }
  });

  // A list reads the sum of its rows as its height, inside a 1-pixel border, as a real list has.
  Object.defineProperties(HTMLElement.prototype, {

    clientHeight: { configurable: true, get(this: HTMLElement): unknown {

      return rigOf(this) ? (isList(this) ? listHeight(this) : 0) : Reflect.apply(clientHeight, this, []);
    } },

    clientTop: { configurable: true, get(this: HTMLElement): unknown {

      return rigOf(this) ? (isList(this) ? 1 : 0) : Reflect.apply(clientTop, this, []);
    } }
  });
}

/**
 * Stands in for what the synthetic DOM does not compute, for a row that holds a list row by its grip. Every tab panel shows, because a hold reads whether its row is
 * shown. Each list row reads a rect by its place among its shown siblings, 40 tall from 100 down, 200 with its Settings open, or what its data-harness-height says, less
 * the scroll of whatever holds it and plus what its inline transform and any running glide draw. A list reads the same way around its rows, with their sum its
 * clientHeight and a 1-pixel border around them, as a real list has, and anything else, whatever scrolls among it, reads from 0 to 800. A glide stands at its first
 * keyframe until something cancels it and is recorded for readGlides, an element's animations list its running glides after what the page's own method lists,
 * so a dismissed toast's held motion still stands under the rig, window.harnessOnGlide hears each glide as it starts, and window.harnessReducedMotion answers the
 * preference. The frames are the row's to run, through window.harnessRunFrame, so a held row's loop neither outlasts the row nor races it, and
 * window.harnessPendingFrames reads what a hold has left waiting. The window's members are the page's own, and the geometry and the glides are stand-ins on the
 * prototypes every window of the process shares, patched once for the process and acting only for a page the rig is installed on, so a page with no rig meets
 * the synthetic DOM's own answers whichever rows ran before it.
 * @param ctx - The page.
 */
export function installHoldRig(ctx: DisposableDomTestContext): void {

  patchHoldRig();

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
    " window.matchMedia = (query) => query.includes('prefers-reduced-motion') ? { matches: window.harnessReducedMotion } : matchMedia(query); })();");

  holdRigPages.set(ctx.document, ctx.window as unknown as HoldRigWindow);
}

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
