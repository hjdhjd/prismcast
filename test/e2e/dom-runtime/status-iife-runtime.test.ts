/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * status-iife-runtime.test.ts: DOM-runtime coverage for the IIFE wiring layer of status.ts - the boundary between the pure handler module and the window.*
 * trampolines that the project-wide action dispatcher invokes via its registerAction handlers. The sibling suites cover the surface around this boundary but not
 * the boundary itself:
 *
 *   - status.test.ts (next to status.ts) asserts the SHAPE of the emitted string: "the script contains window.toggleStreamPopover = ...". It never executes the
 *     script, so any runtime collision is invisible to it.
 *   - status-handlers-runtime.test.ts imports the handlers as TypeScript free-standing functions and calls them with a synthetic HandlerContext literal. It never
 *     goes through window.toggleStreamPopover, so the trampoline binding pattern is never exercised.
 *
 * The bug class this suite catches lives in that gap. In particular: when the emitted script is parsed as a classic <script> block, function declarations at top
 * level become properties of the global object. A naive assignment window.toggleStreamPopover = () => toggleStreamPopover(ctx) would shadow that global, so the
 * arrow body's bare-identifier lookup would resolve back to the arrow and call itself instead of the underlying handler...a single click on the header button
 * would blow the stack with RangeError. The IIFE avoids this by capturing each handler in a local before binding the trampoline. Neither sibling suite
 * reproduces the hazard because neither evaluates the emitted script in a classic-script context with the function declarations and the window assignments
 * living in the same global scope.
 *
 * The harness loads the served landing-page HTML, stubs EventSource on the synthetic Window (happy-dom does not implement it), runs the shared utilities
 * script to install the externals (channelDisplayHtml, channelTable, copyToClipboard, dismissToast, dropdowns, processServiceDisplays, showToast) that the
 * status IIFE captures at init time, then runs the status script. Tests call window.toggleStreamPopover, window.toggleLoginAlert, window.toggleStreamDetails,
 * and window.copyOverviewPlaylistUrl directly - the same trampolines the project-wide dispatcher invokes when a click matches a data-click-action attribute in
 * the rendered page - reach window.toggleHealthPopover through a click the dispatcher routes, and deliver status events through the stub.
 */
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import type { StreamSummary } from "../../../src/routes/root/scripts/status.handlers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { renderLoginAlert, renderLoginCheck } = await import("../../../src/routes/root/loginAlert.ts");
const { HANDLER_FUNCTIONS } = await import("../../../src/routes/root/scripts/status.handlers.ts");
const { clientEscapeHtml } = await import("../../../src/routes/root/scripts/clientEscape.ts");
const { EVENT_SOURCE_STUB, checkThrowingSetupClosesPage, createDomTestContext } = await import("../../helpers/dom.helpers.ts");
const { generateBadge } = await import("../../../src/routes/components.ts");

/**
 * The global the shipped renderers read the client escaper through. The browser holds it on window, and the row that calls a renderer's TypeScript source in
 * Node lends it the same function for the length of that call.
 */
interface EscapeHtmlGlobal {

  escapeHtml?: (value: string) => string;
}

/* The stream the renderer row draws: a hardware-accelerated capture whose rate, frame rate, source and capture sizes and size reason are known, recovering with
 * clients attached, so each renderer runs its fullest branch, the codec line's reason label among them.
 */
const RENDERER_STREAM: StreamSummary = {

  captureBitrate: 8000000,
  captureBitrateMode: "variable",
  captureCodec: "H264",
  captureFrameRate: 30,
  captureResolution: "1280x720",
  captureSurfaceReason: "fitted",
  channel: "NBC",
  clientCount: 2,
  clients: [ { count: 1, type: "hls" }, { count: 1, type: "mpegts" } ],
  duration: 125,
  escalationLevel: 1,
  hardwareAccelerated: true,
  health: "recovering",
  id: "r1",
  lastIssueTime: "2026-10-23T12:00:00.000Z",
  lastIssueType: "stall",
  memoryBytes: 2048,
  pageReloadsInWindow: 0,
  recoveryAttempts: 1,
  sourceFrameRate: 60,
  sourceResolution: "1920x1080",
  startTime: "2026-10-23T12:00:00.000Z",
  streamingMode: "capture",
  url: "https://example.test/watch"
};

// The fixture each string renderer HANDLER_FUNCTIONS ships is called with, by the renderer's name. A renderer the registry ships with no entry here fails the row.
const STRING_RENDERER_FIXTURES: Readonly<Record<string, StreamSummary>> = {

  renderDetailCodec: RENDERER_STREAM,
  renderDetailStarted: RENDERER_STREAM,
  renderHealthCellContent: RENDERER_STREAM
};

/**
 * Boot a DOM context, stub EventSource, run the shared utilities script, then run the status script. Returns the context with window.toggleStreamPopover,
 * window.toggleHealthPopover, window.toggleLoginAlert, window.toggleStreamDetails, and window.copyOverviewPlaylistUrl wired up exactly as a real browser would
 * see them after the page finishes loading, and window.harnessDispatch delivering status events.
 *
 * Script execution order matters: the status IIFE captures the externals namespace by evaluating bare identifiers (channelDisplayHtml, channelTable,
 * copyToClipboard, dismissToast, dropdowns, processServiceDisplays, showToast) at init time. Running shared.ts first installs those globals so the capture sees
 * the real values. Reversing the order would crash the IIFE with ReferenceError before the trampolines are bound.
 * @param options - The page's options: beforeScripts is given the page just before the scripts run, so a row can plant what a script meets as it runs.
 * @returns The page with the shared utilities and status scripts run.
 */
async function setupStatusIifeRuntime(options?: { readonly beforeScripts?: (ctx: DisposableDomTestContext) => void }): Promise<DisposableDomTestContext> {

  // The page is held on this stack until it is handed back, so a script that throws during setup closes it rather than leaving its listener to keep the file's
  // process from exiting. The return moves the page off the stack, and the caller's own binding disposes it from there.
  await using stack = new AsyncDisposableStack();

  const ctx = stack.use(await createDomTestContext());

  ctx.evaluate(EVENT_SOURCE_STUB);

  options?.beforeScripts?.(ctx);

  // Run the shared utilities script. The window.channelTable assignment is unique to shared.ts, so the predicate selects it without ambiguity.
  const sharedRan = ctx.runScripts((s) => s.content.includes("window.channelTable"));

  if(sharedRan.length !== 1) {

    throw new Error("setupStatusIifeRuntime: expected exactly one shared utilities script; got " + String(sharedRan.length));
  }

  // Run the status script. The window.toggleStreamPopover assignment is unique to status.ts, so the predicate selects it without ambiguity.
  const statusRan = ctx.runScripts((s) => s.content.includes("window.toggleStreamPopover"));

  if(statusRan.length !== 1) {

    throw new Error("setupStatusIifeRuntime: expected exactly one status script; got " + String(statusRan.length));
  }

  stack.move();

  return ctx;
}

/**
 * Builds a StreamSummary payload as a JSON literal for embedding in an evaluate() expression. Only the fields the render path reads are populated; the count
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

describe("status.ts: emitted IIFE wiring (script-tag runtime)", () => {

  test("window.toggleStreamPopover invokes the underlying handler without infinite recursion", async () => {

    /* This test asserts the trampoline-wiring rule for window.toggleStreamPopover. Because classic-script top-level function declarations create properties on the
     * global object, a naive window.toggleStreamPopover = () => toggleStreamPopover(ctx) would shadow the global binding for toggleStreamPopover; the arrow's
     * bare-identifier lookup would then resolve back to the arrow itself, blowing the stack with RangeError on the first invocation. The IIFE avoids this by capturing
     * the original function reference in an IIFE-local const before reassigning the global. This test calls window.toggleStreamPopover and asserts that no
     * RangeError (or any other error) propagates - if the trampoline ever recurses on itself, the assertion catches it before release.
     */
    await using ctx = await setupStatusIifeRuntime();

    assert.equal(ctx.evaluate("typeof window.toggleStreamPopover"), "function", "toggleStreamPopover must be wired as a function on window");
    assert.doesNotThrow(() => ctx.evaluate("window.toggleStreamPopover()"), "toggleStreamPopover must not throw - empty streamData bails the body without error");
  });

  test("a click on the health indicator opens its panel through the dispatcher, and a second click closes it", async () => {

    /* The click lands on the indicator's dot, inside the button that carries the action, and travels the page's own path: the shared dispatcher finds the
     * button's action, the registration hands it to window.toggleHealthPopover, the same trampoline pattern as toggleStreamPopover with the same
     * shadow-the-global risk, and the handler toggles the panel. The second click closes it through the shared dropdowns.close, so the row shows the panel
     * open and closed by the page's real collaborators rather than by stubs.
     */
    await using ctx = await setupStatusIifeRuntime();
    const isOpen = (): unknown => ctx.evaluate("document.getElementById('health-popover-menu').classList.contains('show')");

    assert.equal(ctx.evaluate("typeof window.toggleHealthPopover"), "function", "toggleHealthPopover must be wired as a function on window");
    assert.equal(isOpen(), false, "precondition: the panel starts closed");

    ctx.evaluate("document.querySelector('#system-health .status-dot').click()");

    assert.equal(isOpen(), true, "the first click opens the panel");

    ctx.evaluate("document.querySelector('#system-health .status-dot').click()");

    assert.equal(isOpen(), false, "the second click closes it");
  });

  test("window.toggleLoginAlert reaches the underlying handler without infinite recursion", async () => {

    /* Same trampoline pattern as toggleStreamPopover, same shadow-the-global risk. The badge is given text first, so the call passes the handler's empty-badge
     * guard and opens the menu: an open menu shows the trampoline reached the handler's body rather than returning early or recursing on itself.
     */
    await using ctx = await setupStatusIifeRuntime();

    assert.equal(ctx.evaluate("typeof window.toggleLoginAlert"), "function", "toggleLoginAlert must be wired as a function on window");

    ctx.evaluate("document.getElementById('login-alert-badge').textContent = " + JSON.stringify(renderLoginAlert([{ name: "Fios TV", tag: "fios" }]).badge));

    assert.doesNotThrow(() => ctx.evaluate("window.toggleLoginAlert()"), "toggleLoginAlert must not throw");
    assert.equal(ctx.evaluate("document.getElementById('login-alert-menu').classList.contains('show')"), true, "the handler opened the menu");
  });

  test("the login alert's menu, which opens in place beside its badge, stays open through Escape", async () => {

    // The shared keys serve only the menus toggleDropdown places at the end of the page. A header menu opens in place, where Tab reaches it, so Escape leaves it be.
    await using ctx = await setupStatusIifeRuntime();

    ctx.evaluate("document.getElementById('login-alert-badge').textContent = " + JSON.stringify(renderLoginAlert([{ name: "Fios TV", tag: "fios" }]).badge));
    ctx.evaluate("document.getElementById('login-alert-badge').focus(); window.toggleLoginAlert();");
    ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(ctx.evaluate("document.getElementById('login-alert-menu').classList.contains('show')"), true, "Escape leaves the menu open");
  });

  test("window.toggleStreamDetails invokes the underlying handler without infinite recursion", async () => {

    /* Same trampoline pattern as toggleStreamPopover, same shadow-the-global risk. The test asserts the rule for the sibling trampoline so a future refactor
     * cannot reintroduce the bug for toggleStreamDetails alone.
     */
    await using ctx = await setupStatusIifeRuntime();

    assert.equal(ctx.evaluate("typeof window.toggleStreamDetails"), "function", "toggleStreamDetails must be wired as a function on window");

    // Unknown id is fine - the underlying renderStreamsTable iterates the (empty) streamData and no-ops without consulting the id.
    assert.doesNotThrow(() => ctx.evaluate("window.toggleStreamDetails('nonexistent-id')"), "toggleStreamDetails must not throw on an unknown id");
  });

  test("a stream's focused button opens the stream's details once at Enter and the click a browser makes of it, and keeps the focus", async () => {

    /* A browser turns Enter on a focused button into a click on it. The keydown meets no keydown action, and the click reaches the row's action once through
     * the dispatcher, whose registration reads the row's stream id through Number, so the stream carries a numeric id as the server's do. The rebuild then
     * hands the focus to the stream's new button.
     */
    await using ctx = await setupStatusIifeRuntime();
    const button = "document.querySelector('.stream-row[data-stream-id=\"7\"] .stream-details-toggle')";

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("7", { id: 7 }) + ")");
    ctx.evaluate(button + ".focus();");
    ctx.evaluate(button + ".dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, key: 'Enter' }));");
    ctx.evaluate(button + ".click();");

    assert.deepEqual(ctx.evaluateJson("({ details: document.querySelectorAll('.stream-details[data-id=\"7\"]').length, expanded: " + button +
      ".getAttribute('aria-expanded'), focused: document.activeElement === " + button + " })"), { details: 1, expanded: "true", focused: true });
  });

  test("window.copyOverviewPlaylistUrl invokes the underlying handler without infinite recursion", async () => {

    /* Same trampoline pattern again. Each trampoline the IIFE binds has a row here; adding another should extend this suite alongside the IIFE change.
     */
    await using ctx = await setupStatusIifeRuntime();

    assert.equal(ctx.evaluate("typeof window.copyOverviewPlaylistUrl"), "function", "copyOverviewPlaylistUrl must be wired as a function on window");

    // The served page renders #overview-playlist-url, so this call delegates to the real copyToClipboard from shared.ts; the test checks only that the
    // trampoline does not recurse.
    assert.doesNotThrow(() => ctx.evaluate("window.copyOverviewPlaylistUrl()"), "copyOverviewPlaylistUrl must not throw when the playlist url element is present");
  });

  test("window.copyOverviewPlaylistUrl reaches the handler body and delegates to ctx.externals.copyToClipboard", async () => {

    /* The recursion checks above prove the trampolines don't loop on themselves, but they cannot distinguish "trampoline correctly delegates to handler" from
     * "trampoline silently no-ops in a way that swallows the bug". This test asserts the positive case: when called with a populated DOM, copyOverviewPlaylistUrl
     * must actually invoke the externals.copyToClipboard surface the IIFE captured at init time.
     *
     * We install a recording spy on window.copyToClipboard between the shared-utilities script and the status script. The IIFE captures the bare identifier
     * copyToClipboard at construction time, so the spy must be planted after shared.ts installs the real implementation but before the status IIFE runs. We do
     * that inline below instead of through the shared setup helper because this is the only test that needs the spy.
     */
    await using ctx = await createDomTestContext();

    ctx.evaluate(EVENT_SOURCE_STUB);

    const sharedRan = ctx.runScripts((s) => s.content.includes("window.channelTable"));

    assert.equal(sharedRan.length, 1, "exactly one shared utilities script should run");

    // Install the spy AFTER shared.ts (which set the real copyToClipboard) but BEFORE the status IIFE (which captures the reference). The IIFE's externals
    // object reads the bare identifier copyToClipboard at construction time, so replacing window.copyToClipboard between the two scripts is what plants the
    // spy inside ctx.externals.
    ctx.evaluate([

      "window.copyToClipboardCalls = [];",
      "window.copyToClipboard = function(text, message) {",
      "  window.copyToClipboardCalls.push({ text: text, message: message });",
      "};"
    ].join("\n"));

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

    const statusRan = ctx.runScripts((s) => s.content.includes("window.toggleStreamPopover"));

    assert.equal(statusRan.length, 1, "exactly one status script should run");

    ctx.evaluate("window.copyOverviewPlaylistUrl()");

    const calls = ctx.evaluateJson("window.copyToClipboardCalls") as { text: string; message: string }[];

    assert.equal(calls.length, 1, "copyOverviewPlaylistUrl should delegate exactly once to copyToClipboard");

    const [firstCall] = calls;

    assert.ok(firstCall, "first recorded call must exist after the length assertion above");
    assert.equal(firstCall.text, "http://example.test/playlist.m3u", "copyToClipboard should receive the textContent of #overview-playlist-url");
    assert.match(firstCall.message, /Playlist URL copied/, "copyToClipboard should receive the operator-facing success message");
  });
});

describe("status.ts: the active stream count channel (script-tag runtime)", () => {

  test("window.activeStreamCount reports the live stream count and tracks it as streams come and go", async () => {

    /* config.ts's restart dialog and upgrade flow read the stream count from this channel, and neither can be trusted further than the channel itself. The
     * sibling assertion in status.test.ts asserts that the assignment is emitted; it cannot say what number the getter yields, because it never runs the script.
     * This test does, and it reaches the count the only way available: the state object the getter closes over is IIFE-local by design, so the test drives it
     * through the SSE handlers the IIFE registers rather than reaching around them.
     *
     * Tracking matters as much as the initial reading. The channel is a getter over live state rather than a value captured at definition time, so a snapshot
     * taken once would satisfy the first assertion and still be wrong for every later one. Adding and then removing streams is what separates the two.
     */
    await using ctx = await setupStatusIifeRuntime();

    assert.equal(ctx.evaluate("typeof window.activeStreamCount"), "number", "the channel must read as a number, which is what config.ts's typeof guard tests");
    assert.equal(ctx.evaluate("window.activeStreamCount"), 0, "a page with no streams reports zero");

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("s1") + ")");

    assert.equal(ctx.evaluate("window.activeStreamCount"), 1, "the count follows the first stream added");

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("s2") + ")");

    assert.equal(ctx.evaluate("window.activeStreamCount"), 2, "the count follows a second stream added");

    ctx.evaluate("window.harnessDispatch('streamRemoved', { id: 's1' })");

    assert.equal(ctx.evaluate("window.activeStreamCount"), 1, "the count follows a stream removed");

    ctx.evaluate("window.harnessDispatch('streamRemoved', { id: 's2' })");

    // Reaching zero is the reading that authorizes a deferred restart in config.ts, so it is worth asserting outright rather than inferring from the decrements.
    assert.equal(ctx.evaluate("window.activeStreamCount"), 0, "the count returns to zero once the last stream is gone");
  });
});

describe("status.ts: the login alert event (script-tag runtime)", () => {

  test("a loginAlert event delivered through the IIFE's listener writes the header badge", async () => {

    /* The server sends the login alert's view as a loginAlert event whenever the alert changes. The IIFE has to listen for the event by that name and hand the
     * view to the shipped handler, which neither sibling suite can show: the unit suite reads the listener as text and the handler suite calls the handler
     * directly. Delivering the event through the stub and reading the badge shows the listener and the handler working together.
     */
    await using ctx = await setupStatusIifeRuntime();
    const view = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);

    ctx.evaluate("window.harnessDispatch('loginAlert', " + JSON.stringify(view) + ")");

    assert.equal(ctx.evaluate("document.getElementById('login-alert-badge').textContent"), view.badge, "the event's view reaches the badge");
  });

  test("a loginAlert event's menu row and line draw the service's icon through the shared service-display pass", async () => {

    /* The view names each service through a service display span, and the shared script's pass, the one that draws the Services link's icons, turns each span
     * into the service's icon and name. The event reaches the pass through the IIFE's externals, so the menu row and the line each show the small icon the
     * entry's icon URL names, beside the name.
     */
    await using ctx = await setupStatusIifeRuntime();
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

describe("status.ts: the login check event (script-tag runtime)", () => {

  /**
   * Reads the pop-ups a page shows, each with whether it is leaving and its text.
   * @param ctx - The page's context.
   * @returns The pop-ups in the toast container, in order.
   */
  function toastsOn(ctx: DisposableDomTestContext): { leaving: boolean; text: string }[] {

    return ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'))" +
      ".map((toast) => ({ leaving: toast.classList.contains('toast-exit'), text: toast.firstChild.textContent }))") as { leaving: boolean; text: string }[];
  }

  test("a loginCheck event shows Checking through the shared toast owner, and the check's result dismisses it and shows in its place", async () => {

    /* The IIFE listens for loginCheck and hands each view to the shipped handler, which shows and dismisses its pop-ups through the showToast and dismissToast
     * externals the IIFE wires from shared.ts. Delivering a check's Checking and then its result through the stub reads the listener and the toast externals
     * working together: the Checking pop-up shows, and the result marks it leaving and shows its own beside it.
     */
    await using ctx = await setupStatusIifeRuntime();
    const checking = renderLoginCheck({ service: "fios", state: "checking" });
    const result = renderLoginCheck({ service: "fios", state: "confirmed" });

    ctx.evaluate("window.harnessDispatch('loginCheck', " + JSON.stringify(checking) + ")");

    assert.deepEqual(toastsOn(ctx), [{ leaving: false, text: checking.message }], "the Checking pop-up shows");

    ctx.evaluate("window.harnessDispatch('loginCheck', " + JSON.stringify(result) + ")");

    assert.deepEqual(toastsOn(ctx), [ { leaving: true, text: checking.message }, { leaving: false, text: result.message } ],
      "the result dismisses the Checking pop-up and shows its own");
  });

  test("a snapshot listing a login check shows its Checking, and a later snapshot without it dismisses it", async () => {

    /* The snapshot a page receives as it connects lists the login checks in progress, and the shipped reconcile shows a Checking for each the page holds
     * nothing for and dismisses each it holds that the list leaves out, through the same toast externals. The snapshots carry the streams and the system state
     * the snapshot handler renders beside them.
     */
    await using ctx = await setupStatusIifeRuntime();
    const checking = renderLoginCheck({ service: "fios", state: "checking" });
    const snapshot = (loginChecks: readonly unknown[]): string => JSON.stringify({ loginChecks, streams: [],
      system: { browser: { captureImpaired: false, connected: true }, streams: { active: 0, limit: 5 } } });

    ctx.evaluate("window.harnessDispatch('snapshot', " + snapshot([checking]) + ")");

    assert.deepEqual(toastsOn(ctx), [{ leaving: false, text: checking.message }], "the listed check's Checking shows");

    ctx.evaluate("window.harnessDispatch('snapshot', " + snapshot([]) + ")");

    assert.deepEqual(toastsOn(ctx), [{ leaving: true, text: checking.message }], "and a later snapshot that leaves it out dismisses it");
  });
});

describe("status.ts: the shipped badge builder (script-tag runtime)", () => {

  test("a native stream added over the status stream renders the builder's native badge in its stream-info cell", async () => {

    /* The registry ships the badge builder and its serializer as top-level declarations beside every handler, so the stream table draws its badge through the
     * server's own builder. Running the whole emitted script as a classic script and delivering a native stream through the IIFE's own listener exercises that
     * path end to end: a builder or serializer the script failed to declare, or one reaching for a binding the browser lacks, throws inside the render.
     */
    await using ctx = await setupStatusIifeRuntime();

    ctx.evaluate("window.harnessDispatch('streamAdded', " + streamPayload("n1", { streamingMode: "native" }) + ")");

    const cell = ctx.document.querySelector(".stream-row[data-id=\"n1\"] .stream-info");

    assert.ok(cell, "the native stream's row renders");
    assert.ok(cell.innerHTML.includes(generateBadge("Native", { title: "Native HLS", variant: "flag" })), "the stream-info cell carries the builder's native badge");
  });
});

describe("status.ts: the shipped renderers (script-tag runtime)", () => {

  test("each renderer the registry ships runs in the page's realm and renders what its TypeScript source renders", async () => {

    /* The handler suite calls each renderer as TypeScript, where every module binding exists, so a body reading a binding the script never emits passes there
     * and throws at the browser's first render. This row calls each renderer HANDLER_FUNCTIONS ships, by the name the script declares it under, in the
     * classic-script realm the page runs it in. Its list is the registry's render names, so a renderer added to the registry fails the row until it has a
     * fixture above. A string renderer runs through window with its fixture and must equal its TypeScript source's result for the same fixture.
     * renderStreamsTable writes the table rather than returning a string, so it runs through the script's own render path, as the badge builder's row reaches
     * it: the stream added over the status stream, then its details expanded through the trampoline.
     *
     * The positive control shows the realm refuses what this row exists to catch: a body reading a binding the TypeScript module holds and the script does
     * not emit, HANDLER_FUNCTIONS itself, throws a ReferenceError there.
     */
    await using ctx = await setupStatusIifeRuntime();
    const renderers = HANDLER_FUNCTIONS.map(({ name }) => name).filter((name) => name.startsWith("render"));

    assert.ok(renderers.includes("renderStreamsTable"), "the registry ships the table renderer");

    (globalThis as EscapeHtmlGlobal).escapeHtml = clientEscapeHtml;

    try {

      for(const name of renderers.filter((candidate) => candidate !== "renderStreamsTable")) {

        const fixture = STRING_RENDERER_FIXTURES[name];
        const source = HANDLER_FUNCTIONS.find((candidate) => candidate.name === name) as ((stream: StreamSummary) => string) | undefined;

        assert.ok(fixture, "the renderer " + name + " has a fixture");
        assert.ok(source, "the registry ships " + name);
        assert.equal(ctx.evaluate("window." + name + "(" + JSON.stringify(fixture) + ")"), source(fixture), "the shipped " + name + " renders as its source does");
      }
    } finally {

      delete (globalThis as EscapeHtmlGlobal).escapeHtml;
    }

    ctx.evaluate("window.harnessDispatch('streamAdded', " + JSON.stringify(RENDERER_STREAM) + ")");
    ctx.evaluate("window.toggleStreamDetails(" + JSON.stringify(RENDERER_STREAM.id) + ")");

    assert.ok(ctx.document.querySelector(".stream-row[data-id=\"r1\"]"), "the shipped table renders the stream's row");
    assert.ok(ctx.document.querySelector(".stream-details[data-id=\"r1\"] .details-codec"), "and its expanded details");

    assert.equal(ctx.evaluate("typeof HANDLER_FUNCTIONS"), "undefined", "the script declares no HANDLER_FUNCTIONS binding");
    assert.throws(() => ctx.evaluate("(function readsUnshippedBinding() { return HANDLER_FUNCTIONS.length; })()"), { name: "ReferenceError" },
      "a body reading a binding the script does not emit throws in the realm");
  });
});

describe("setupStatusIifeRuntime: a script that throws during setup", () => {

  test("rejects the setup and closes its page", async () => {

    await checkThrowingSetupClosesPage(setupStatusIifeRuntime);
  });
});
