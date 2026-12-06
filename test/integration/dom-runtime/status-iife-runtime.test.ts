/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * status-iife-runtime.test.ts: DOM-runtime coverage for the status display's start-up (src/webui/status/stream.ts), the wiring between the handlers its sibling
 * suite calls over a context of its own and the page: the status stream it opens and reads, the actions of the header's controls and the stream table, which
 * the project-wide dispatcher routes a press to, and the stream count the restart dialog and the upgrade read.
 *
 * Each row opens the landing page through the landing loader (test/helpers/dom.helpers.ts § openLandingPage), which stubs EventSource on the synthetic Window
 * (happy-dom does not implement it) and runs the page's real entry, so the status display starts over the kit's collaborators in the page's own start-up order.
 * Rows press the page's controls, which the dispatcher routes to the handlers the start-up registered, reach the page's modules through the harness's exports,
 * and deliver status events through the stub.
 */

import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { ACTIONS } = await import("../../../src/routes/kit/clientActions.shared.ts");
const { renderLoginAlert, renderLoginCheck } = await import("../../../src/routes/root/loginAlert.ts");
const { checkThrowingSetupClosesPage, openLandingPage } = await import("../../helpers/dom.helpers.ts");
const { TOAST_EXIT_CLASS, generateBadge } = await import("../../../src/routes/kit/components.shared.ts");

/**
 * Builds a stream's status payload as a JSON literal for embedding in an evaluate() expression. Only the fields the render path reads are populated; the count
 * assertions care about how many entries reach the state map, not what those entries hold.
 * @param id - The stream id, which is the key the handlers file the entry under.
 * @param overrides - Fields a row sets beyond the defaults, such as the streaming mode a badge reads.
 * @returns The payload serialized as a JSON literal.
 */
function streamPayload(id: string, overrides: Readonly<Record<string, unknown>> = {}): string {

  return JSON.stringify({

    clientCount: 0,
    clients: [],
    duration: 0,
    health: "healthy",
    id,
    memoryBytes: 0,
    pageReloadsInWindow: 0,
    recoveryAttempts: 0,
    startTime: new Date().toISOString(),
    url: "https://example.test/watch",
    ...overrides
  });
}

describe("status/stream: the actions the status display registers", () => {

  test("a click on the health indicator opens its panel through the button that names it, and a second click closes it", async () => {

    /* The click lands on the indicator's dot, inside the button that names the panel, and travels the page's own path: the button invokes the panel, a popover,
     * and the second click closes it, so the row shows the panel open and closed by the page's real markup and the browser's invoker rather than by stubs.
     */
    await using ctx = await openLandingPage();
    const isOpen = (): unknown => ctx.evaluate("document.getElementById('health-popover-menu').matches(':popover-open')");

    assert.equal(ctx.evaluate("document.getElementById('health-popover-toggle').getAttribute('popovertarget')"), "health-popover-menu",
      "the indicator names its panel");
    assert.equal(isOpen(), false, "precondition: the panel starts closed");

    ctx.evaluate("document.querySelector('#system-health .status-dot').click()");

    assert.equal(isOpen(), true, "the first click opens the panel");

    ctx.evaluate("document.querySelector('#system-health .status-dot').click()");

    assert.equal(isOpen(), false, "the second click closes it");
  });

  test("the login alert's menu, which opens beside its badge, closes on Escape with the focus on the badge", async () => {

    // Every menu takes the kit's keys, the header's among them, so Escape closes the login alert's menu and the focus stands on the badge that opened it.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(renderLoginAlert([{ name: "Fios TV", tag: "fios" }])) + ")");
    ctx.evaluate("document.getElementById('login-alert-badge').focus(); document.getElementById('login-alert-badge').click();");

    assert.equal(ctx.evaluate("document.getElementById('login-alert-menu').matches(':popover-open')"), true, "precondition: the badge opened its menu");

    ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(ctx.evaluate("document.getElementById('login-alert-menu').matches(':popover-open')"), false, "Escape closes the menu");
    assert.equal(ctx.evaluate("document.activeElement === document.getElementById('login-alert-badge')"), true, "with the focus on the badge");
  });

  test("a stream's focused button opens the stream's details once at Enter and the click a browser makes of it, and keeps the focus", async () => {

    /* A browser turns Enter on a focused button into a click on it. The keydown meets no keydown action, and the click reaches the row's action once through
     * the dispatcher, whose registration reads the row's stream id through Number, so the stream carries a numeric id as the server's do. The rebuild then
     * hands the focus to the stream's new button.
     */
    await using ctx = await openLandingPage();
    const button = "document.querySelector('.stream-row[data-stream-id=\"7\"] .stream-details-toggle')";

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("7", { id: 7 }) + ")");
    ctx.evaluate(button + ".focus();");
    ctx.evaluate(button + ".dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, key: 'Enter' }));");
    ctx.evaluate(button + ".click();");

    assert.deepEqual(ctx.evaluateJson("({ details: document.querySelectorAll('.stream-details[data-id=\"7\"]').length, expanded: " + button +
      ".getAttribute('aria-expanded'), focused: document.activeElement === " + button + " })"), { details: 1, expanded: "true", focused: true });
  });

  test("a press of Connect a player's Copy reaches copyOverviewAddress and delegates to ctx.externals.copyToClipboard", async () => {

    /* A press of the Overview's Copy button reaches copyOverviewAddress through the dispatcher, and the handler must hand the address its button names to the
     * kit's copyToClipboard the status display wired as its collaborator.
     *
     * The page's own copyToClipboard runs under the double of the clipboard it writes to, which records each write, so the row reads the text the handler handed
     * it and the success message it showed for that text.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessClipboardWrites = []; Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: (text) => { " +
      "window.harnessClipboardWrites.push(text); return Promise.resolve(); } } });");

    // Seed the DOM with a #overview-playlist-url element so the handler body has something to read. The rendered landing page provides this, but we install
    // an explicit value here so the assertion below has a known textContent to compare against.
    ctx.evaluate([

      "var existing = document.getElementById('overview-playlist-url');",
      "if(!existing) {",
      "  existing = document.createElement('span');",
      "  existing.id = 'overview-playlist-url';",
      "  document.body.appendChild(existing);",
      "}",
      "existing.textContent = 'http://example.test/playlist.m3u';"
    ].join("\n"));

    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.copyOverviewAddress + "\"][data-address=\"playlist\"]').click()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessClipboardWrites") as string[];

    assert.equal(calls.length, 1, "copyOverviewAddress should delegate exactly once to copyToClipboard");

    const [firstCall] = calls;

    assert.ok(firstCall, "first recorded call must exist after the length assertion above");
    assert.equal(firstCall, "http://example.test/playlist.m3u", "copyToClipboard should receive the textContent of #overview-playlist-url");
    assert.match(String(ctx.evaluate("document.querySelector('#toast-container .toast')?.firstChild.textContent")), /Playlist URL copied/,
      "copyToClipboard should receive the operator-facing success message");
  });
});

describe("status/stream: the header's menus, each a popover its button names", () => {

  // The system status the header's count reads, with the number of streams running.
  const systemStatus = (active: number): string => JSON.stringify({ browser: { captureImpaired: false, connected: true }, streams: { active, limit: 5 } });

  // Whether a header menu reads open.
  const isOpen = (ctx: DisposableDomTestContext, id: string): boolean => ctx.evaluate("document.getElementById('" + id + "').matches(':popover-open')") as boolean;

  test("does nothing when streamData is empty", async () => {

    // The stream count names its list only while a stream runs, so a press on it with none opens nothing.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(0) + ")");
    ctx.evaluate("document.getElementById('stream-count').click();");

    assert.equal(isOpen(ctx, "stream-popover-menu"), false, "no streams means no popover");
    assert.equal(ctx.evaluate("document.getElementById('stream-popover-menu').innerHTML"), "", "and no rows are drawn");
  });

  test("once the last stream ends, the count names no list, so a press on it opens nothing", async () => {

    // The server's stream opens on its snapshot, which names every stream running, so the stream's arrival and its end follow one.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('snapshot', { streams: [], system: " + systemStatus(0) + " })");
    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("x", { channel: "NBC" }) + ")");
    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(1) + ")");

    assert.equal(ctx.evaluate("document.getElementById('stream-count').getAttribute('popovertarget')"), "stream-popover-menu",
      "precondition: a running stream names the list");

    ctx.evaluate("window.harnessDispatch('streamRemoved', { id: 'x' })");
    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(0) + ")");
    ctx.evaluate("document.getElementById('stream-count').click();");

    assert.equal(isOpen(ctx, "stream-popover-menu"), false, "a press on the count opens no list");
  });

  test("opens the popover when closed: closes other dropdowns first, then builds content and shows it", async () => {

    // The health panel stands in for any other open menu: the stream list's show closes it, as one menu's show closes another, and the list's rows are drawn as
    // it shows.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("x", { channel: "NBC" }) + ")");
    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(1) + ")");
    ctx.evaluate("document.getElementById('health-popover-toggle').click();");

    assert.equal(isOpen(ctx, "health-popover-menu"), true, "precondition: another menu is open");

    ctx.evaluate("document.getElementById('stream-count').click();");

    assert.equal(isOpen(ctx, "health-popover-menu"), false, "the other menu closes");
    assert.equal(isOpen(ctx, "stream-popover-menu"), true, "the popover opens");
    assert.match(String(ctx.evaluate("document.getElementById('stream-popover-menu').innerHTML")), /NBC/, "with its rows drawn");
  });

  test("closes the popover when already open, and does not re-open it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("x", { channel: "NBC" }) + ")");
    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(1) + ")");
    ctx.evaluate("document.getElementById('stream-count').click();");

    assert.equal(isOpen(ctx, "stream-popover-menu"), true, "precondition: the first press opens it");

    ctx.evaluate("document.getElementById('stream-popover-menu').innerHTML = ''; document.getElementById('stream-count').click();");

    assert.equal(isOpen(ctx, "stream-popover-menu"), false, "the second press closes it");
    assert.equal(ctx.evaluate("document.getElementById('stream-popover-menu').innerHTML"), "", "and its rows are not drawn again");
  });

  test("opens the panel when closed, after closing the stream popover with every other dropdown", async () => {

    // The panel always holds its state line and the colors' meaning, so it opens in every state, the stream popover closing as it opens.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("x") + ")");
    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(1) + ")");
    ctx.evaluate("document.getElementById('stream-count').click();");
    ctx.evaluate("document.getElementById('health-popover-toggle').click();");

    assert.equal(isOpen(ctx, "stream-popover-menu"), false, "the stream popover is closed");
    assert.equal(isOpen(ctx, "health-popover-menu"), true, "the health panel is open");
  });

  test("closes the panel when already open, and does not reopen it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('health-popover-toggle').click(); document.getElementById('health-popover-toggle').click();");

    assert.equal(isOpen(ctx, "health-popover-menu"), false, "the second press leaves the panel closed");
  });

  test("does nothing while the badge is empty", async () => {

    // An empty badge means the alert names no service, so the badge names no menu and a press on it opens nothing.
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('login-alert-badge').click();");

    assert.equal(isOpen(ctx, "login-alert-menu"), false, "an empty badge opens nothing");
  });

  test("opens the menu when closed, after closing every other dropdown", async () => {

    // The stream popover stands in for any other open dropdown: the login alert's menu closes it as it opens.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(renderLoginAlert([{ name: "Fios TV", tag: "fios" }])) + ")");
    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("x") + ")");
    ctx.evaluate("window.harnessDispatch('systemStatusChanged', " + systemStatus(1) + ")");
    ctx.evaluate("document.getElementById('stream-count').click(); document.getElementById('login-alert-badge').click();");

    assert.equal(isOpen(ctx, "stream-popover-menu"), false, "the other dropdown is closed");
    assert.equal(isOpen(ctx, "login-alert-menu"), true, "the login alert's menu is open");
  });

  test("closes the menu when already open, and does not reopen it", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(renderLoginAlert([{ name: "Fios TV", tag: "fios" }])) + ")");
    ctx.evaluate("document.getElementById('login-alert-badge').click(); document.getElementById('login-alert-badge').click();");

    assert.equal(isOpen(ctx, "login-alert-menu"), false, "the menu stays closed");
  });

  test("an open records the badge as the menu's opener, so a close or a login box an item opens gives the focus back to the badge", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(renderLoginAlert([{ name: "Fios TV", tag: "fios" }])) + ")");
    ctx.evaluate("document.getElementById('login-alert-badge').click(); document.querySelector('#login-alert-menu button').focus();");

    assert.equal(ctx.evaluate("window.harnessExports.dropdowns.openerOf(document.querySelector('#login-alert-menu button')) === " +
      "document.getElementById('login-alert-badge')"), true, "a login box an item opens takes the badge as its opener");

    ctx.evaluate("window.harnessExports.dropdowns.close();");

    assert.equal(ctx.evaluate("document.activeElement === document.getElementById('login-alert-badge')"), true, "and a close gives the focus to the badge");
  });
});

describe("status/stream: the active stream count", () => {

  test("window.activeStreamCount reports the live stream count and tracks it as streams come and go", async () => {

    /* The restart dialog and the upgrade read the stream count through the reader the status display registers, and neither can be trusted further than the
     * reader itself. The row reaches the count the only way available: the state the reader counts is the status display's own, so the test drives it through
     * the stream events the display hears rather than reaching around them, a snapshot with no streams first, as the server's stream opens on its snapshot.
     *
     * Tracking matters as much as the initial reading. The reader counts the live state rather than a value captured as the display started, so a snapshot
     * taken once would satisfy the first assertion and still be wrong for every later one. Adding and then removing streams is what separates the two.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('snapshot', { streams: [], system: { browser: { captureImpaired: false, connected: true }, memory: 0, " +
      "streams: { active: 0, limit: 10 } } })");

    assert.equal(ctx.evaluate("typeof window.harnessExports.readStreamCount()"), "number", "the count reads as a number");
    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 0, "a page with no streams reports zero");

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("s1") + ")");

    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 1, "the count follows the first stream added");

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("s2") + ")");

    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 2, "the count follows a second stream added");

    ctx.evaluate("window.harnessDispatch('streamRemoved', { id: 's1' })");

    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 1, "the count follows a stream removed");

    ctx.evaluate("window.harnessDispatch('streamRemoved', { id: 's2' })");

    // Reaching zero is the reading that authorizes a deferred restart in the restart dialog, so it is worth asserting outright rather than inferring from the decrements.
    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 0, "the count returns to zero once the last stream is gone");
  });
});

describe("status/stream: the login alert event", () => {

  test("a loginAlert event delivered through the IIFE's listener writes the header badge", async () => {

    /* The server sends the login alert's view as a loginAlert event whenever the alert changes. The status display has to listen for the event by that name and
     * view to its handler, which the handler suite cannot show, since it calls the handler directly. Delivering the event through the stub and reading the
     * badge shows the listener and the handler working together.
     */
    await using ctx = await openLandingPage();
    const view = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(view) + ")");

    assert.equal(ctx.evaluate("document.getElementById('login-alert-badge').textContent"), view.badge, "the event's view reaches the badge");
  });

  test("a loginAlert event's menu row and line draw the service's icon through the shared service-display pass", async () => {

    /* The view names each service through a service display span, and the kit's pass, the one that draws the Services link's icons, turns each span
     * into the service's icon and name. The event reaches the pass through the status display's collaborators, so the menu row and the line each show the small icon the
     * entry's icon URL names, beside the name.
     */
    await using ctx = await openLandingPage();
    const view = renderLoginAlert([{ domain: "tv.example.test", iconUrl: "https://tv.example.test/icon.png", name: "Fios TV", tag: "fios" }]);

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(view) + ")");

    for(const place of [ "#login-alert-menu .login-alert-row", "#login-alert-lines .login-alert-row" ]) {

      const drawn = ctx.evaluateJson("(() => { const span = document.querySelector('" + place + " .provider-display'); const img = span.querySelector('img'); " +
        "return { icon: img.getAttribute('src'), iconClass: img.className, name: span.querySelector('.provider-icon-text-sm').textContent, " +
        "processed: span.getAttribute('data-processed') }; })()");

      assert.deepEqual(drawn, { icon: "https://tv.example.test/icon.png", iconClass: "provider-icon-sm", name: "Fios TV", processed: "1" },
        "the small icon is drawn beside the name in the " + place);
    }
  });
});

describe("status/stream: the login check event", () => {

  /**
   * Reads the pop-ups a page shows, each with whether it is leaving and its text.
   * @param ctx - The page's context.
   * @returns The pop-ups in the toast container, in order.
   */
  function toastsOn(ctx: DisposableDomTestContext): { leaving: boolean; text: string }[] {

    return ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'))" +
      ".map((toast) => ({ leaving: toast.classList.contains('" + TOAST_EXIT_CLASS + "'), text: toast.firstChild.textContent }))") as
      { leaving: boolean; text: string }[];
  }

  test("a loginCheck event shows Checking through the shared toast owner, and the check's result dismisses it and shows in its place", async () => {

    /* The status display listens for loginCheck and hands each view to its handler, which shows and dismisses its pop-ups through the showToast and
     * dismissToast collaborators the display wires from the kit. Delivering a check's Checking and then its result through the stub reads the listener and the
     * toast collaborators working together: the Checking pop-up shows, and the result marks it leaving and shows its own beside it.
     */
    await using ctx = await openLandingPage();
    const checking = renderLoginCheck({ service: "fios", state: "checking" });
    const result = renderLoginCheck({ service: "fios", state: "confirmed" });

    ctx.evaluate("window.harnessDispatch('loginCheck', " + JSON.stringify(checking) + ")");

    assert.deepEqual(toastsOn(ctx), [{ leaving: false, text: checking.message }], "the Checking pop-up shows");

    ctx.evaluate("window.harnessDispatch('loginCheck', " + JSON.stringify(result) + ")");

    assert.deepEqual(toastsOn(ctx), [ { leaving: true, text: checking.message }, { leaving: false, text: result.message } ],
      "the result dismisses the Checking pop-up and shows its own");
  });

  test("a snapshot listing a login check shows its Checking, and a later snapshot without it dismisses it", async () => {

    /* The snapshot a page receives as it connects lists the login checks in progress, and the display's reconcile shows a Checking for each the page holds
     * nothing for and dismisses each it holds that the list leaves out, through the same toast collaborators. The snapshots carry the streams and the system state
     * the snapshot handler renders beside them.
     */
    await using ctx = await openLandingPage();
    const checking = renderLoginCheck({ service: "fios", state: "checking" });
    const snapshot = (loginChecks: readonly unknown[]): string => JSON.stringify({ loginChecks, streams: [],
      system: { browser: { captureImpaired: false, connected: true }, streams: { active: 0, limit: 5 } } });

    ctx.evaluate("window.harnessDispatch('snapshot', " + snapshot([checking]) + ")");

    assert.deepEqual(toastsOn(ctx), [{ leaving: false, text: checking.message }], "the listed check's Checking shows");

    ctx.evaluate("window.harnessDispatch('snapshot', " + snapshot([]) + ")");

    assert.deepEqual(toastsOn(ctx), [{ leaving: true, text: checking.message }], "and a later snapshot that leaves it out dismisses it");
  });
});

describe("status/handlers: the badge builder", () => {

  test("a native stream added over the status stream renders the builder's native badge in its stream-info cell", async () => {

    /* The stream table draws its badge through the server's own builder, which the status display imports. Delivering a native stream through the display's
     * own listener exercises that path end to end, from the event's data to the badge in the stream-info cell.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("n1", { streamingMode: "native" }) + ")");

    const cell = ctx.document.querySelector(".stream-row[data-id=\"n1\"] .stream-info");

    assert.ok(cell, "the native stream's row renders");
    assert.ok(cell.innerHTML.includes(generateBadge("Native", { title: "Native HLS", variant: "flag" })), "the stream-info cell carries the builder's native badge");
  });
});

describe("openLandingPage: a page that fails during its setup", () => {

  test("rejects the setup and closes its page", async () => {

    await checkThrowingSetupClosesPage(openLandingPage);
  });
});
