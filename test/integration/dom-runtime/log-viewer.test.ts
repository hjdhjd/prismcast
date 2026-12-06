/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * log-viewer.test.ts: DOM-runtime coverage for the Logs tab's log viewer (src/webui/logs/logs.ts), run through the landing page's real entry: the history it
 * draws and escapes, the level filter and a later history load ending the one before it, console mode, a history load that fails, a streamed entry and where it
 * leaves the view, the connection that follows the tab that shows, the staleness check that reconnects a quiet stream and its lifetime, the connection's close as
 * the page is left and its reopen as the browser restores the page, and the actions of its controls.
 *
 * Each row stands in for the logs route with a planted answer, recording each history request, so the rows read what the viewer draws from a known history
 * rather than from the test process's own log. The landing loader's EventSource double keeps every stream apart in window.harnessStreams, with its address,
 * whether it was closed and an emitter of its own events, so each row delivers a stream's open, error and events through that stream alone.
 */

import type { DisposableDomTestContext, DisposableLandingPage } from "../../helpers/dom.helpers.ts";
import { describe, test } from "node:test";
import type { LogEntry } from "../../../src/utils/logging/logEmitter.shared.ts";
import type { LogsResponse } from "../../../src/routes/endpoints/logs.shared.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { ACTIONS } = await import("../../../src/routes/kit/clientActions.shared.ts");
const { dispatchPageTransition, openLandingPage, setPageHidden } = await import("../../helpers/dom.helpers.ts");

// The Reload History button, by the action it runs.
const RELOAD_BUTTON = "[data-click-action=\"" + ACTIONS.reloadLogs + "\"]";

// The log stream's address, which the viewer opens each time it connects.
const LOG_STREAM = "/logs/stream";

// The history the planted logs route answers with by default: an info line whose message holds markup, and an error line with a category tag.
const HISTORY: LogEntry[] = [

  { level: "info", message: "Tuned <b>Channel One</b> & ready.", timestamp: "2026/01/02 03:04:05.006 PM" },
  { categoryTag: "tuning", level: "error", message: "The guide answered <script>nothing</script>.", timestamp: "2026/01/02 03:04:06.007 PM" }
];

// The planted answer's file mode, with the history above.
const FILE_ANSWER: LogsResponse = { entries: HISTORY, filtered: HISTORY.length, mode: "file", total: HISTORY.length };

// What the stream double records for each stream the page opens, as the rows read it.
interface StreamReading {

  readonly closed: boolean;
  readonly url: string;
}

/**
 * Plants the rows' logs route before the page's entry runs, which answers each history request with the answer window.harnessLogsAnswer makes, recording each
 * request's address.
 * @param page - The page.
 */
function plantLogsRoute(page: DisposableDomTestContext): void {

  page.evaluate("window.harnessLogRequests = []; window.harnessLogsAnswer = () => Promise.resolve({ json: () => Promise.resolve(" + JSON.stringify(FILE_ANSWER) +
    ") }); (() => { const send = window.fetch; window.fetch = (url, options) => { if(String(url).startsWith('/logs?')) { " +
    "window.harnessLogRequests.push(String(url)); return window.harnessLogsAnswer(); } return send(url, options); }; })();");
}

/**
 * Opens the landing page with the rows' logs route planted ahead of its entry, as plantLogsRoute plants it.
 * @param hash - The address the page loads at, none by default.
 * @returns The page.
 */
async function openLogsPage(hash?: string): Promise<DisposableLandingPage> {

  return openLandingPage({ beforeScripts: (page) => { plantLogsRoute(page); }, hash });
}

/**
 * Reads each log stream the page has opened, in the order it opened them.
 * @param ctx - The page.
 * @returns Each stream's address and whether it was closed.
 */
function logStreams(ctx: DisposableLandingPage): StreamReading[] {

  return ctx.evaluateJson("window.harnessStreams.filter((stream) => stream.url === " + JSON.stringify(LOG_STREAM) +
    ").map((stream) => ({ closed: stream.closed, url: stream.url }))") as StreamReading[];
}

/**
 * Runs an expression against the last log stream the page opened, bound as stream.
 * @param ctx - The page.
 * @param expression - The expression.
 */
function onLastStream(ctx: DisposableLandingPage, expression: string): void {

  ctx.evaluate("(() => { const stream = window.harnessStreams.filter((each) => each.url === " + JSON.stringify(LOG_STREAM) + ").at(-1); " + expression + "; })();");
}

/**
 * Presses a main tab's button, as a person's click does.
 * @param ctx - The page.
 * @param tab - The tab's id.
 */
function pressTab(ctx: DisposableLandingPage, tab: string): void {

  ctx.evaluate("document.querySelector('.tab-btn[data-category=\"" + tab + "\"]').click();");
}

/**
 * Chooses a level in the level filter as a person's press does: checks the level's radio and dispatches the change the browser sends for it.
 * @param ctx - The page.
 * @param level - The level's value, empty for All.
 */
function chooseLevel(ctx: DisposableLandingPage, level: string): void {

  ctx.evaluate("(() => { const radio = document.querySelector('#log-level input[value=\"" + level + "\"]'); radio.checked = true; " +
    "radio.dispatchEvent(new Event('change', { bubbles: true })); })();");
}

/**
 * Reads the lines the viewer shows, each its class and its text.
 * @param ctx - The page.
 * @returns The lines.
 */
function viewLines(ctx: DisposableLandingPage): { cls: string; text: string }[] {

  return ctx.evaluateJson("Array.from(document.getElementById('log-container').children, (line) => ({ cls: line.className, text: line.textContent }))") as
    { cls: string; text: string }[];
}

/**
 * Reads the stream's state the viewer shows beside its controls: its text and the health state its dot names, from which the stylesheet colors the dot, or
 * nulls when it shows none.
 * @param ctx - The page.
 * @returns The state.
 */
function streamState(ctx: DisposableLandingPage): { health: unknown; text: unknown } {

  return {

    health: ctx.evaluate("document.querySelector('#sse-status .status-dot')?.getAttribute('data-health') ?? null"),
    text: ctx.evaluate("document.getElementById('sse-status').textContent")
  };
}

/**
 * Reads the handle of each live interval the page holds armed at 45 seconds.
 * @param ctx - The page.
 * @returns The handles, in the order they were armed.
 */
function stalenessChecks(ctx: DisposableLandingPage): number[] {

  return ctx.evaluateJson("Array.from(window.harnessIntervals).filter(([ , { delay } ]) => delay === 45000).map(([ handle ]) => handle)") as number[];
}

/**
 * Opens the history by the log stream's open, as the browser reports a stream that opened, and lets the history load settle.
 * @param ctx - The page.
 */
async function openStream(ctx: DisposableLandingPage): Promise<void> {

  onLastStream(ctx, "stream.onopen()");
  await ctx.flushAsync();
}

describe("the log viewer", () => {

  test("draws the history the logs route answers when its stream opens, each line's markup escaped and each level but info named with its category", async () => {

    await using ctx = await openLogsPage("#logs");

    assert.deepEqual(logStreams(ctx), [{ closed: false, url: LOG_STREAM }], "precondition: a load at the Logs address opens the stream");
    assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), [], "no history loads before the stream opens");

    await openStream(ctx);

    assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), ["/logs?lines=500"], "the open loads the most recent history at every level");
    assert.deepEqual(viewLines(ctx), [

      { cls: "log-entry", text: "[2026/01/02 03:04:05.006 PM] Tuned <b>Channel One</b> & ready." },
      { cls: "log-entry log-error", text: "[2026/01/02 03:04:06.007 PM] [ERROR:tuning] The guide answered <script>nothing</script>." }
    ], "each line reads its timestamp, its level and category where it is not info, and its message as text");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.getElementById('log-container').children, (line) => ({ cls: line.firstChild.className ?? null, " +
      "text: line.firstChild.textContent }))"), HISTORY.map(({ timestamp }) => ({ cls: "log-time", text: "[" + timestamp + "]" })),
    "each line opens with its time in an element of its own, which the sheet draws in the quiet color");
    assert.equal(ctx.evaluate("document.querySelectorAll('#log-container b, #log-container script').length"), 0, "no markup in an entry becomes an element");
    assert.deepEqual(streamState(ctx), { health: "healthy", text: "● Live" }, "the stream's state reads Live in the healthy color");
  });

  test("the level filter names its level in the history request and draws a streamed entry of that level alone, and All draws every level", async () => {

    await using ctx = await openLogsPage("#logs");

    await openStream(ctx);
    chooseLevel(ctx, "warn");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), [ "/logs?lines=500", "/logs?lines=500&level=warn" ], "the change loads the history at its level");

    onLastStream(ctx, "stream.emit('message', { level: 'info', message: 'An info line.', timestamp: 't1' }); " +
      "stream.emit('message', { level: 'warn', message: 'A warning line.', timestamp: 't2' })");

    assert.deepEqual(viewLines(ctx).slice(HISTORY.length).map(({ text }) => text), ["[t2] [WARN] A warning line."], "only the filter's level draws");

    ctx.evaluate("document.querySelector('#log-level input[value=\"\"]').checked = true;");
    onLastStream(ctx, "stream.emit('message', { level: 'info', message: 'Another info line.', timestamp: 't3' })");

    assert.deepEqual(viewLines(ctx).at(-1), { cls: "log-entry", text: "[t3] Another info line." }, "All draws every level");
  });

  test("two changes of the level in a row, the first one's answer arriving last, leave the second level's history showing", async () => {

    // Each history request from here on waits for the row to answer it, so the row answers the second change's request first and the first change's after it.
    await using ctx = await openLogsPage("#logs");

    await openStream(ctx);
    ctx.evaluate("window.harnessLogAnswers = []; window.harnessLogsAnswer = () => { const { promise, resolve } = Promise.withResolvers(); " +
      "window.harnessLogAnswers.push(resolve); return promise; };");
    chooseLevel(ctx, "error");
    chooseLevel(ctx, "warn");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), [ "/logs?lines=500", "/logs?lines=500&level=error", "/logs?lines=500&level=warn" ],
      "precondition: each change loads the history at its level");

    const answer = async (index: number, entry: LogEntry): Promise<void> => {

      ctx.evaluate("window.harnessLogAnswers[" + String(index) + "]({ json: () => Promise.resolve(" + JSON.stringify({ entries: [entry], filtered: 1, mode: "file",
        total: 1 }) + ") });");
      await ctx.flushAsync();
    };

    await answer(1, { level: "warn", message: "A warning line.", timestamp: "t2" });
    await answer(0, { level: "error", message: "An error line.", timestamp: "t1" });

    assert.deepEqual(viewLines(ctx), [{ cls: "log-entry log-warn", text: "[t2] [WARN] A warning line." }], "the history of the level chosen last shows");
  });

  test("a log written to the console shows its notice and draws no streamed entry until a history load finds the file again", async () => {

    await using ctx = await openLogsPage("#logs");

    ctx.evaluate("window.harnessLogsAnswer = () => Promise.resolve({ json: () => Promise.resolve({ entries: [], filtered: 0, mode: 'console', total: 0 }) });");
    await openStream(ctx);

    assert.deepEqual(viewLines(ctx), [{ cls: "log-warn", text: "File logging is disabled. Logs are being written to the console." }], "the notice shows");

    onLastStream(ctx, "stream.emit('message', { level: 'info', message: 'A streamed line.', timestamp: 't1' })");

    assert.equal(viewLines(ctx).length, 1, "a streamed entry draws nothing in console mode");

    ctx.evaluate("window.harnessLogsAnswer = () => Promise.resolve({ json: () => Promise.resolve({ entries: [], filtered: 0, mode: 'file', total: 0 }) });");
    ctx.evaluate("document.querySelector('" + RELOAD_BUTTON + "').click();");
    await ctx.flushAsync();

    assert.deepEqual(viewLines(ctx), [{ cls: "log-muted", text: "No log entries found." }], "an empty history says so");

    onLastStream(ctx, "stream.emit('message', { level: 'info', message: 'A streamed line.', timestamp: 't2' })");

    assert.equal(viewLines(ctx).at(-1)?.text, "[t2] A streamed line.", "and a streamed entry draws again once the file is back");
  });

  test("a history load that fails shows why, escaped, and a stream error reads Disconnected", async () => {

    await using ctx = await openLogsPage("#logs");

    ctx.evaluate("window.harnessLogsAnswer = () => Promise.reject(new Error('The network is <down>.'));");
    await openStream(ctx);

    assert.deepEqual(viewLines(ctx), [{ cls: "log-error", text: "Error loading logs: The network is <down>." }], "the failure's sentence shows as text");

    onLastStream(ctx, "stream.onerror()");

    assert.deepEqual(streamState(ctx), { health: "error", text: "● Disconnected" }, "the stream's state reads Disconnected in the error color");
  });

  test("a streamed entry draws at the end of the view and keeps the view at its end only when it stood there", async () => {

    await using ctx = await openLogsPage("#logs");

    await openStream(ctx);

    // The DOM runtime lays nothing out, so the row gives the view a height, a scroll height that grows with each line, and a scroll position it can set.
    ctx.evaluate("(() => { const view = document.getElementById('log-container'); let top = 0; " +
      "Object.defineProperty(view, 'clientHeight', { configurable: true, get: () => 200 }); " +
      "Object.defineProperty(view, 'scrollHeight', { configurable: true, get: () => 1000 + (view.children.length * 100) }); " +
      "Object.defineProperty(view, 'scrollTop', { configurable: true, get: () => top, set: (value) => { top = value; } }); })();");

    ctx.evaluate("document.getElementById('log-container').scrollTop = 0;");
    onLastStream(ctx, "stream.emit('message', { level: 'warn', message: 'Read from the top.', timestamp: 't1' })");

    assert.equal(viewLines(ctx).at(-1)?.text, "[t1] [WARN] Read from the top.", "the entry draws last");
    assert.equal(ctx.evaluate("document.getElementById('log-container').scrollTop"), 0, "a view scrolled away from its end stays where it was");

    ctx.evaluate("(() => { const view = document.getElementById('log-container'); view.scrollTop = view.scrollHeight - view.clientHeight; })();");
    onLastStream(ctx, "stream.emit('message', { level: 'info', message: 'Read at the end.', timestamp: 't2' })");

    assert.equal(ctx.evaluate("document.getElementById('log-container').scrollTop"), 1400, "a view at its end moves to its new end");
  });

  test("connects to the log stream when its tab shows, at load or by a switch, and disconnects when another tab shows", async () => {

    {

      await using ctx = await openLogsPage("#logs");

      assert.deepEqual(logStreams(ctx), [{ closed: false, url: LOG_STREAM }], "a load at the Logs address connects");
      assert.deepEqual(streamState(ctx), { health: "buffering", text: "● Connecting..." }, "and reads Connecting in the buffering color");
    }

    await using ctx = await openLogsPage();

    assert.deepEqual(logStreams(ctx), [], "a load at another tab connects nothing");

    pressTab(ctx, "logs");

    assert.deepEqual(logStreams(ctx), [{ closed: false, url: LOG_STREAM }], "a switch to Logs connects");

    pressTab(ctx, "overview");

    assert.deepEqual(logStreams(ctx), [{ closed: true, url: LOG_STREAM }], "a switch away closes the stream");
    assert.deepEqual(streamState(ctx), { health: null, text: "" }, "and clears its state");

    pressTab(ctx, "logs");

    assert.deepEqual(logStreams(ctx), [ { closed: true, url: LOG_STREAM }, { closed: false, url: LOG_STREAM } ], "a switch back opens a stream of its own");
  });

  test("the staleness check reconnects a stream quiet for 45 seconds, any event holding it off, and the reconnect leaves one check armed", async () => {

    await using ctx = await openLogsPage();

    const before = stalenessChecks(ctx);

    pressTab(ctx, "logs");

    const [check] = stalenessChecks(ctx).filter((handle) => !before.includes(handle));
    const runCheck = (handle: number | undefined): void => {

      ctx.evaluate("window.harnessIntervals.get(" + String(handle) + ").callback();");
    };

    assert.equal(typeof check, "number", "precondition: the connection armed its check");

    runCheck(check);

    assert.equal(logStreams(ctx).length, 1, "a stream heard from within the window stays");

    ctx.evaluate("(() => { const now = Date.now; Date.now = () => now() + 46000; })();");
    onLastStream(ctx, "stream.emit('heartbeat', {})");
    runCheck(check);

    assert.equal(logStreams(ctx).length, 1, "a heartbeat holds the check off");

    ctx.evaluate("(() => { const now = Date.now; Date.now = () => now() + 46000; })();");
    runCheck(check);

    assert.deepEqual(logStreams(ctx), [ { closed: true, url: LOG_STREAM }, { closed: false, url: LOG_STREAM } ], "a stream quiet past the window reconnects");
    assert.equal(stalenessChecks(ctx).filter((handle) => !before.includes(handle)).length, 1, "and the reconnect leaves one check armed for its stream");
  });

  test("no staleness check is armed before the Logs tab opens, one is armed at its connection, and leaving the tab clears it", async () => {

    await using ctx = await openLogsPage();

    assert.equal(stalenessChecks(ctx).length, 1, "a load away from Logs holds the status stream's check alone");

    pressTab(ctx, "logs");

    assert.equal(stalenessChecks(ctx).length, 2, "the connection arms the log stream's check");

    pressTab(ctx, "overview");

    assert.equal(stalenessChecks(ctx).length, 1, "leaving the tab clears it");
  });

  for(const order of [ "the pageshow first", "the visibility change first" ] as const) {

    test("a restore on Logs after more than 30 seconds away connects one log stream that loads the history once, " + order, async () => {

      // The row runs no interval while the page is left, because a browser freezes a page it keeps, and moves the clock rather than waiting.
      await using ctx = await openLogsPage("#logs");

      await openStream(ctx);

      dispatchPageTransition(ctx, "pagehide", true);
      setPageHidden(ctx, true);
      ctx.evaluate("(() => { const now = Date.now; Date.now = () => now() + 31000; })();");

      if(order === "the pageshow first") {

        dispatchPageTransition(ctx, "pageshow", true);
        setPageHidden(ctx, false);
      } else {

        setPageHidden(ctx, false);
        dispatchPageTransition(ctx, "pageshow", true);
      }

      // Each log stream opened since the leave opens, as the browser reports a stream that opened, and loads the history it loads.
      ctx.evaluate("(() => { for(const stream of window.harnessStreams.filter((each) => each.url === " + JSON.stringify(LOG_STREAM) + ").slice(1)) { " +
        "stream.onopen(); } })();");
      await ctx.flushAsync();

      assert.deepEqual(logStreams(ctx), [ { closed: true, url: LOG_STREAM }, { closed: false, url: LOG_STREAM } ], "the restore connects one log stream");
      assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), [ "/logs?lines=500", "/logs?lines=500" ], "whose open loads the history once");
    });
  }

  test("on Logs a pagehide disconnects the viewer and clears its staleness check and a restore connects it once, and on another tab a restore opens no log " +
    "stream", async () => {

    {

      await using ctx = await openLogsPage("#logs");

      assert.equal(stalenessChecks(ctx).length, 2, "precondition: the status stream's check and the log stream's are armed");

      dispatchPageTransition(ctx, "pagehide", true);

      assert.deepEqual(logStreams(ctx), [{ closed: true, url: LOG_STREAM }], "the leave closes the log stream");
      assert.deepEqual(streamState(ctx), { health: null, text: "" }, "and clears its state");
      assert.equal(stalenessChecks(ctx).length, 1, "and its staleness check");

      dispatchPageTransition(ctx, "pageshow", true);

      assert.deepEqual(logStreams(ctx), [ { closed: true, url: LOG_STREAM }, { closed: false, url: LOG_STREAM } ], "the restore connects once");
      assert.equal(stalenessChecks(ctx).length, 2, "arming the new stream's check");
    }

    await using ctx = await openLogsPage();

    dispatchPageTransition(ctx, "pagehide", true);
    dispatchPageTransition(ctx, "pageshow", true);

    assert.deepEqual(logStreams(ctx), [], "a restore on another tab opens no log stream");
  });

  test("the Reload History button and a change of the level filter each load the history again through their actions", async () => {

    await using ctx = await openLogsPage("#logs");

    ctx.evaluate("document.querySelector('" + RELOAD_BUTTON + "').click();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), ["/logs?lines=500"], "the button loads the history");
    assert.equal(viewLines(ctx).length, HISTORY.length, "and draws it");

    chooseLevel(ctx, "error");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessLogRequests"), [ "/logs?lines=500", "/logs?lines=500&level=error" ], "the filter's change loads it at its level");
  });
});
