/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview-runtime.test.ts: DOM-runtime coverage for the Overview's live cards (src/webui/status/overview.ts), which the status display writes again from each
 * event through the builders the server renders them with. Each row opens the landing page through the landing loader, delivers status events through its
 * EventSource double, and reads the cards the page wrote.
 */

import { describe, test } from "node:test";
import type { DisposableLandingPage } from "../../helpers/dom.helpers.ts";
import type { OverviewFacts } from "../../../src/routes/root/overview/overviewFacts.shared.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { renderLoginAlert } = await import("../../../src/routes/root/loginAlert.ts");
const { openLandingPage } = await import("../../helpers/dom.helpers.ts");
const { answerQuestion, dialogOpen, installFetchSpy, readQuestion, routeFetch, setStreamCount } = await import("./config-runtime/config-runtime.helpers.ts");

// The facts of a first run: nothing chosen, nothing tuned, nothing waiting.
const FIRST_RUN: OverviewFacts = { channels: 12, channelsFileError: false, chrome: null, getStartedDone: false, hdhrPort: 5004, restartPending: [], runsAsService: false,
  services: [], setupCompleted: false, sitesNeedingLogin: [], tunes: { made: false, played: false }, unlistedServicesNeedingLogin: [], update: null,
  upgradeRestartOwed: false, version: "1.0.0" };

// The facts of a server whose saved Port waits on a restart, Get started done so its card stays out of the way.
const WAITING: OverviewFacts = { ...FIRST_RUN, getStartedDone: true, restartPending: [{ label: "Port", path: "server.port" }] };

// A system status with Chrome ready and nothing playing.
const SYSTEM = { browser: { captureImpaired: false, connected: true, pageCount: 1 }, memory: 412, streams: { active: 0, limit: 10 }, uptime: 600 };

/**
 * Builds a healthy stream's status as the status stream carries it, named by its service and serving no client unless the overrides say otherwise.
 * @param id - The stream's id.
 * @param overrides - The fields that differ.
 * @returns The status.
 */
function streamStatus(id: number, overrides: Readonly<Record<string, unknown>> = {}): Record<string, unknown> {

  return { clientCount: 0, clients: [], duration: 0, health: "healthy", id, memoryBytes: 0, pageReloadsInWindow: 0, recoveryAttempts: 0,
    serviceName: "News " + String(id), startTime: new Date().toISOString(), url: "https://example.test/" + String(id), ...overrides };
}

/**
 * Builds the expression that delivers a status event to the page through its EventSource double.
 * @param type - The event's type.
 * @param data - The event's data.
 * @returns The expression.
 */
function dispatch(type: string, data: unknown): string {

  return "window.harnessDispatch(" + JSON.stringify(type) + ", " + JSON.stringify(data) + ")";
}

describe("the Overview's live cards", () => {

  test("Needs attention lists a setting waiting on a restart, an available update and a service that needs a login, and the status line counts them", async () => {

    await using ctx = await openLandingPage();
    const facts: OverviewFacts = { ...FIRST_RUN, getStartedDone: true, restartPending: [{ label: "Port", path: "server.port" }], update: "1.1.0" };

    ctx.evaluate(dispatch("snapshot", { loginAlert: renderLoginAlert([{ name: "Fios TV", tag: "fios" }]), loginChecks: [], overviewFacts: facts, streams: [],
      system: SYSTEM }));

    const rows = String(ctx.evaluate("document.getElementById('overview-attention-rows').textContent"));

    assert.match(rows, /1 saved setting takes effect after a restart/, "the restart-waiting setting has its row");
    assert.match(rows, /Port\./, "naming the setting by its label");
    assert.match(rows, /PrismCast v1\.1\.0 is available/, "the update has its row");
    assert.equal(ctx.evaluate("document.querySelectorAll('#login-alert-lines .login-alert-row').length"), 1, "the login has its line");
    assert.match(String(ctx.evaluate("document.getElementById('overview-status').textContent")), /3 things need your attention/, "the status line counts all three");
  });

  test("What's new opened from Needs attention's update row closes onto the row's new What's new after a facts event writes the row again, not onto the bar's " +
    "Update chip", async () => {

    /* The bar's Update chip carries the same act as the row's What's new and stands first in the document, so a close that looked in the document alone would
     * hand the keyboard to the bar. A facts event writes the rows again while What's new stands, which takes the button that opened it off the page, and the
     * close looks for its counterpart in the place that button stood in first.
     */
    await using ctx = await openLandingPage();
    const facts: OverviewFacts = { ...FIRST_RUN, getStartedDone: true, update: "1.1.0" };
    const whatsNew = "document.querySelector('.overview-attention-update [data-click-action=\"open-changelog-modal\"]')";

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: facts, streams: [], system: SYSTEM }));
    routeFetch(ctx, { "/version/changelog": { body: { displayVersion: "1.1.0", items: ["A change."], updateAvailable: true } } });
    ctx.evaluate("window.harnessOpener = " + whatsNew + "; window.harnessOpener.focus(); window.harnessOpener.click();");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: the row's What's new opens");
    assert.equal(ctx.evaluate("document.querySelectorAll('#header-fact-chips .header-chip-update').length"), 1,
      "precondition: the bar shows its Update chip, ahead of the row in the document");

    ctx.evaluate(dispatch("overviewFacts", { ...facts, restartPending: [{ label: "Port", path: "server.port" }] }));

    assert.equal(ctx.evaluate("window.harnessOpener.isConnected"), false, "precondition: the facts event wrote the row again");

    ctx.evaluate("document.querySelector('#changelog-modal .wizard-close').click()");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), false, "precondition: What's new closes");
    assert.equal(ctx.evaluate("document.activeElement === " + whatsNew), true, "the close hands the focus to the row's new What's new");
  });

  test("Get started ticks each step from the facts and leaves once they are done, and once its Hide was pressed", async () => {

    await using ctx = await openLandingPage();
    const progress = (): string => String(ctx.evaluate("document.querySelector('#overview-get-started .overview-progress')?.textContent ?? ''"));
    const done = (): unknown => ctx.evaluateJson("Array.from(document.querySelectorAll('#overview-get-started .overview-step-done .overview-row-title'), " +
      "(title) => title.textContent)");

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [], system: SYSTEM }));

    assert.match(progress(), /^0 of 4/, "a first run reads no step done");

    ctx.evaluate(dispatch("overviewFacts", { ...FIRST_RUN, setupCompleted: true, tunes: { made: true, played: false } }));

    assert.match(progress(), /^3 of 4/, "the steps tick as the facts move");
    assert.deepEqual(done(), [ "Choose your streaming services", "Log in to your services", "Add PrismCast to Channels DVR or Plex" ], "each ticked step is marked");

    ctx.evaluate(dispatch("overviewFacts", { ...FIRST_RUN, getStartedDone: true }));

    assert.equal(ctx.evaluate("document.getElementById('overview-get-started').childElementCount"), 0, "Get started leaves once the server keeps it done");

    ctx.evaluate(dispatch("overviewFacts", FIRST_RUN));
    assert.match(progress(), /^0 of 4/, "precondition: Get started shows again while it is not done");
    ctx.evaluate("document.querySelector('#overview-get-started [data-click-action=\"hide-get-started\"]').click()");

    assert.equal(ctx.evaluate("document.getElementById('overview-get-started').childElementCount"), 0, "Hide takes it away");

    ctx.evaluate(dispatch("overviewFacts", { ...FIRST_RUN, channels: 13 }));

    assert.equal(ctx.evaluate("document.getElementById('overview-get-started').childElementCount"), 0, "and the browser keeps it hidden");
  });

  test("Stop on a stream's row asks first, and only the question's act sends the stop", async () => {

    // The page's fetch is a spy that records each request and answers it landed, so the row reads every request the page sends, and the stream's details stay
    // closed, since a press on Stop runs its own action and never the row's.
    await using ctx = await openLandingPage();
    const stream = streamStatus(7, { clientCount: 2, serviceName: "News" });
    const stops = (): unknown => ctx.evaluateJson("window.harnessFetchCalls.filter((call) => call.method === 'DELETE').map((call) => call.url)");
    const press = async (): Promise<void> => {

      ctx.evaluate("document.querySelector('.stream-row[data-stream-id=\"7\"] .btn-icon-stop').click()");
      await ctx.flushAsync();
    };

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [stream], system: { ...SYSTEM, streams: { active: 1, limit: 10 } } }));
    installFetchSpy(ctx);
    await press();

    assert.deepEqual(readQuestion(ctx), { act: "Stop Stream", open: true, sentence: "2 clients are watching. Stopping the stream ends any recording that uses it, " +
      "and there is no Undo.", title: "Stop News?", wayOut: "Cancel" }, "Stop asks first, naming the stream and its clients");
    assert.equal(ctx.evaluate("document.querySelectorAll('.stream-details').length"), 0, "the press leaves the stream's details closed");

    await answerQuestion(ctx, "wayOut");

    assert.deepEqual(stops(), [], "Cancel sends nothing");

    await press();
    await answerQuestion(ctx, "act");

    assert.deepEqual(stops(), ["/streams/7"], "the question's act sends the stop once");
  });

  test("Cancel on Stop's question after the streams table was written again lands on the new Stop of the same stream", async () => {

    // A stream's arrival writes every row of the table again, the Stop that asked among them. The asking Stop is the second row's, so a counterpart read from its
    // action alone would land on the first row's Stop, another stream's.
    await using ctx = await openLandingPage();
    const stop = (id: number): string => "document.querySelector('.stream-row[data-stream-id=\"" + String(id) + "\"] .btn-icon-stop')";

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [ streamStatus(7), streamStatus(8) ], system: { ...SYSTEM,
      streams: { active: 2, limit: 10 } } }));
    ctx.evaluate("window.harnessStop = " + stop(8) + "; window.harnessStop.focus(); window.harnessStop.click();");
    await ctx.flushAsync();

    assert.equal(readQuestion(ctx).title, "Stop News 8?", "precondition: the second stream's Stop asks first");

    ctx.evaluate(dispatch("streamAdded", streamStatus(9)));

    assert.equal(ctx.evaluate("window.harnessStop.isConnected"), false, "precondition: the arrival wrote the asking Stop again");

    await answerQuestion(ctx, "wayOut");

    assert.equal(ctx.evaluate("document.activeElement === " + stop(8)), true, "Cancel hands the focus to the new Stop of the stream it asked about");
  });

  test("stopping a stream the server answers had already ended shows no failure", async () => {

    // A stream can end while its Stop's question stands, and the streams route then answers the stop as not found, which meets the person's aim as a landed stop
    // does. The page's fetch answers that and records each address it is sent.
    await using ctx = await openLandingPage();

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [streamStatus(7)], system: { ...SYSTEM,
      streams: { active: 1, limit: 10 } } }));
    routeFetch(ctx, { "/streams/7": { body: { error: "Stream not found.", success: false }, ok: false, status: 404 } });
    ctx.evaluate("(() => { const answer = window.fetch; window.harnessStops = []; window.fetch = (url, options) => { window.harnessStops.push(url); " +
      "return answer(url, options); }; })();");
    ctx.evaluate("document.querySelector('.stream-row[data-stream-id=\"7\"] .btn-icon-stop').click()");
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");

    assert.deepEqual(ctx.evaluateJson("window.harnessStops"), ["/streams/7"], "precondition: the question's act sends the stop");
    assert.equal(ctx.document.querySelectorAll("#toast-container .toast").length, 0, "the answer that the stream had ended shows no failure toast");
  });

  test("the bar's Restart needed chip shows while a saved setting waits on a restart or an upgrade left one owed, linking to the row that says so", async () => {

    await using ctx = await openLandingPage();
    const chips = (): unknown => ctx.evaluateJson("Array.from(document.querySelectorAll('#header-fact-chips .header-chip-restart'), (chip) => " +
      "chip.getAttribute('href'))");

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [], system: SYSTEM }));

    assert.deepEqual(chips(), [], "no chip while nothing waits on a restart");

    ctx.evaluate(dispatch("overviewFacts", WAITING));

    assert.deepEqual(chips(), ["#overview-attention-restart"], "a setting waiting on a restart shows the chip, linking to its row");
    assert.ok(ctx.document.getElementById("overview-attention-restart"), "which Needs attention holds");

    ctx.evaluate(dispatch("overviewFacts", { ...FIRST_RUN, upgradeRestartOwed: true }));

    assert.deepEqual(chips(), ["#overview-attention-upgrade"], "an upgrade's owed restart shows the chip, linking to its row");
    assert.match(String(ctx.evaluate("document.getElementById('overview-attention-upgrade')?.textContent ?? ''")), /Stop PrismCast and start it/,
      "whose row says how to restart");

    ctx.evaluate(dispatch("overviewFacts", { ...WAITING, upgradeRestartOwed: true }));

    assert.deepEqual(chips(), ["#overview-attention-restart"], "a setting waiting and an owed restart together show one chip");

    ctx.evaluate(dispatch("overviewFacts", FIRST_RUN));

    assert.deepEqual(chips(), [], "and the chip leaves once neither holds");
  });

  test("Restart shows on the row of settings waiting on a restart only where PrismCast runs as a service", async () => {

    await using ctx = await openLandingPage();
    const restarts = (): unknown => ctx.evaluate("document.querySelectorAll('#overview-attention-restart [data-click-action=\"restart-from-overview\"]').length");

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: WAITING, streams: [], system: SYSTEM }));

    assert.ok(ctx.document.getElementById("overview-attention-restart"), "precondition: the row shows");
    assert.equal(restarts(), 0, "no Restart outside a service, where nothing would start PrismCast again");

    ctx.evaluate(dispatch("overviewFacts", { ...WAITING, runsAsService: true }));

    assert.equal(restarts(), 1, "Restart as a service");
  });

  test("Restart with a stream running opens Restart Required and sends nothing until Restart Now, and with none it restarts at once", async () => {

    // The page's fetch is a spy that records each request and answers it landed, so each page reads every restart it sends. The restart wait's poll is a recorded
    // interval no row runs, so nothing past the restart's request reaches the spy.
    const facts: OverviewFacts = { ...WAITING, runsAsService: true };
    const press = async (ctx: DisposableLandingPage): Promise<void> => {

      ctx.evaluate("document.querySelector('[data-click-action=\"restart-from-overview\"]').click()");
      await ctx.flushAsync();
    };
    const restarts = (ctx: DisposableLandingPage): unknown => ctx.evaluate("window.harnessFetchCalls.filter((call) => call.url === '/config/restart-now').length");

    {

      await using ctx = await openLandingPage();

      ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: facts, streams: [], system: SYSTEM }));
      setStreamCount(ctx, 1);
      installFetchSpy(ctx);
      await press(ctx);

      assert.equal(dialogOpen(ctx, "restart-dialog"), true, "a running stream opens Restart Required");
      assert.equal(ctx.document.getElementById("restart-opening")?.textContent, "Saved settings are waiting on a restart.", "which opens on why the restart waits");
      assert.equal(ctx.document.getElementById("restart-stream-count")?.textContent, "1", "and counts the stream");
      assert.equal(restarts(ctx), 0, "nothing is sent while the dialog waits");

      ctx.evaluate("document.querySelector('[data-click-action=\"force-restart\"]').click()");
      await ctx.flushAsync();

      assert.equal(restarts(ctx), 1, "Restart Now sends the restart");
    }

    {

      await using ctx = await openLandingPage();

      ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: facts, streams: [], system: SYSTEM }));
      installFetchSpy(ctx);
      await press(ctx);

      assert.equal(dialogOpen(ctx, "restart-dialog"), false, "with no stream running no dialog opens");
      assert.equal(restarts(ctx), 1, "and the restart is sent at once");
    }
  });

  test("Restart pressed before the status stream's first snapshot asks first, since the count of the streams running is unknown, and only its Restart restarts",
    async () => {

      // The server renders no Restart, since the test process runs as no service, and the page writes none before a snapshot, so the row writes the cards from
      // a status and the facts alone, with no snapshot, which leaves the count unknown.
      await using ctx = await openLandingPage();
      const restarts = (): unknown => ctx.evaluate("window.harnessFetchCalls.filter((call) => call.url === '/config/restart-now').length");
      const press = async (): Promise<void> => {

        ctx.evaluate("document.querySelector('[data-click-action=\"restart-from-overview\"]').click()");
        await ctx.flushAsync();
      };

      ctx.evaluate(dispatch("systemStatusChanged", SYSTEM));
      ctx.evaluate(dispatch("overviewFacts", { ...WAITING, runsAsService: true }));
      installFetchSpy(ctx);
      await press();

      assert.deepEqual(readQuestion(ctx), { act: "Restart", open: true, sentence: "The active stream count is unavailable. Restarting will interrupt any streams " +
        "that are running.", title: "Restart PrismCast?", wayOut: "Cancel" }, "the press asks first, naming no number");

      await answerQuestion(ctx, "wayOut");

      assert.equal(restarts(), 0, "Cancel sends nothing");

      await press();
      await answerQuestion(ctx, "act");

      assert.equal(restarts(), 1, "the question's Restart sends one restart");
      assert.equal(dialogOpen(ctx, "restart-dialog"), false, "at once, with no Restart Required");
    });

  test("Restart pressed after the status stream is lost asks first, since a stream started while it was down goes uncounted until the next snapshot", async () => {

    // The snapshot names no stream, then the status stream's error fires on the last status stream the page opened, as the browser reports a lost connection,
    // through the EventSource double. A restart at once would interrupt a stream started in the gap, which no event has named.
    await using ctx = await openLandingPage();

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: { ...WAITING, runsAsService: true }, streams: [], system: SYSTEM }));
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessStreams.filter((each) => each.url === '/streams/status').at(-1).onerror();");
    ctx.evaluate("document.querySelector('[data-click-action=\"restart-from-overview\"]').click()");
    await ctx.flushAsync();

    assert.equal(readQuestion(ctx).open, true, "Restart asks first, the count unknown again");
    assert.equal(ctx.evaluate("window.harnessFetchCalls.filter((call) => call.url === '/config/restart-now').length"), 0, "and sends no restart before an answer");
  });

  test("a facts event carrying a changed HDHomeRun port writes the new Plex address, and its Copy copies it", async () => {

    // The page's own copyToClipboard runs under a double of the clipboard it writes to, which records each write. The page was reached at the loopback host, so
    // the Plex address names it.
    await using ctx = await openLandingPage();
    const address = (): unknown => ctx.document.getElementById("overview-plex-address")?.textContent;

    ctx.evaluate("window.harnessClipboardWrites = []; Object.defineProperty(navigator, 'clipboard', { configurable: true, value: { writeText: (text) => { " +
      "window.harnessClipboardWrites.push(text); return Promise.resolve(); } } });");
    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [], system: SYSTEM }));

    assert.equal(address(), "127.0.0.1:5004", "precondition: the Plex address names the port the facts carry");

    ctx.evaluate(dispatch("overviewFacts", { ...FIRST_RUN, hdhrPort: 5104 }));

    assert.equal(address(), "127.0.0.1:5104", "a changed port writes the new address");

    ctx.evaluate("document.querySelector('[data-click-action=\"copy-overview-address\"][data-address=\"plex\"]').click()");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessClipboardWrites"), ["127.0.0.1:5104"], "the entry's Copy copies the new address");
  });

  test("the System card shows its figures from the first paint, and a status moving only the memory writes it and leaves the card's controls in place", async () => {

    // The card's What's new, Check and links are kept on the page once the snapshot has written the card, so the row reads whether the status leaves each the
    // element it was, which a card written again would replace, closing What's new opened from it onto the page body.
    await using ctx = await openLandingPage();
    const figure = (name: string): string => ctx.document.querySelector("#overview-system .overview-" + name)?.textContent ?? "";

    assert.match(figure("memory"), /^\d+ MB$/, "the server renders the memory before the first event");
    assert.match(figure("uptime"), /^(under a minute|\d+ (minute|hour|day)s?)$/, "and how long PrismCast has run");

    ctx.evaluate(dispatch("snapshot", { loginChecks: [], overviewFacts: FIRST_RUN, streams: [], system: SYSTEM }));
    ctx.evaluate("window.harnessControls = Array.from(document.querySelectorAll('#overview-system a, #overview-system button'))");

    assert.equal(figure("memory"), "412 MB", "precondition: the snapshot's render writes its memory");

    ctx.evaluate(dispatch("systemStatusChanged", { ...SYSTEM, memory: 413 }));

    assert.equal(figure("memory"), "413 MB", "the card reads the new memory");
    assert.equal(ctx.evaluate("(window.harnessControls.length > 0) && window.harnessControls.every((control) => control.isConnected)"), true,
      "and its What's new, Check and links are the elements they were");
  });

  test("Running for counts the uptime the page heard on by the page's own time since it heard it", async () => {

    // Two hours of uptime heard an hour ago read as three hours, in every place the Overview shows Running for.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.tickOverview(document, { at: Date.now() - 3600000, seconds: 7200 })");

    const figures = ctx.evaluateJson("Array.from(document.querySelectorAll('.overview-uptime'), (figure) => figure.textContent)") as string[];

    assert.ok(figures.length > 0, "precondition: the Overview shows Running for");
    assert.deepEqual(figures.filter((figure) => figure !== "3 hours"), [], "each place reads the heard uptime counted on to now");
  });
});
