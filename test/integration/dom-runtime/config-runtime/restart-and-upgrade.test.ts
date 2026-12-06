/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restart-and-upgrade.test.ts: DOM-runtime coverage for the restart and upgrade flows of the page's own modules (src/webui/system/): the changelog modal, the
 * update check, the restart dialog, the upgrade, the toast a save or import outcome places from the server's response, and how each restart path settles. The
 * harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */

import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { answerQuestion, appendFormField, dialogOpen, drivePolls, failStatusStart, installFetchSpy, openEditForm, readAnnouncements, readQuestion, routeFetch,
  saveResponse, sendThrough, setStreamCount, settled, streamCountScript, stubReloadAndPoll } = await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { QUESTION_IDS } = await import("../../../../src/routes/root/question.shared.ts");
const { TOAST_EXIT_CLASS } = await import("../../../../src/routes/kit/components.shared.ts");

/**
 * Presses Escape where the focus stands, as a key reaches the page.
 * @param ctx - The DOM test context.
 * @returns Whether the page took the key, marking it handled.
 */
function pressEscape(ctx: DisposableDomTestContext): boolean {

  return ctx.evaluate("!(document.activeElement ?? document.body).dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, " +
    "key: 'Escape' }))") as boolean;
}

/**
 * Reads every toast the host holds as its message and whether a dismissal marked it leaving, which the tier holds on the page, since it holds a dismissed toast's
 * motion until a row settles it.
 * @param ctx - The DOM test context.
 * @returns Each toast's message and whether it is leaving, in the order shown.
 */
function readToastExits(ctx: DisposableDomTestContext): { leaving: boolean; text: string }[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => ({ leaving: toast.classList.contains('" +
    TOAST_EXIT_CLASS + "'), text: toast.firstChild.textContent }))") as { leaving: boolean; text: string }[];
}

/**
 * Runs out every time limit the page has asked for, the restart wait's among them, and lets what each run-out starts settle.
 * @param ctx - The DOM test context.
 * @returns The delay each limit run out was asked for, in the order the page asked.
 */
async function runOutLimits(ctx: DisposableDomTestContext): Promise<number[]> {

  const limits = ctx.runTimeLimits();

  await ctx.flushAsync();

  return limits;
}

describe("system/changelog: openChangelogModal and closeChangelogModal", () => {

  test("openChangelogModal shows the modal and fetches /version/changelog, populating the title and content", async () => {

    /* The handler shows the modal, fetches the changelog, and populates: .changelog-title, .changelog-content (via innerHTML when items are present). We
     * stub the fetch to return a known shape and confirm both endpoints.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  displayVersion: '1.5.0', items: [ 'New feature: foo.', 'Fix: bar.' ], updateAvailable: false" +
      "}) });"
    );
    ctx.evaluate("window.harnessExports.openChangelogModal()");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "openChangelogModal must show the modal");

    const title = ctx.document.querySelector(".changelog-title");

    assert.match(title?.textContent ?? "", /What's new in v1\.5\.0/, "title must reflect the displayVersion");

    const content = ctx.document.querySelector(".changelog-content");

    assert.match(content?.innerHTML ?? "", /New feature: foo/, "content must include each item from the response");
    assert.match(content?.innerHTML ?? "", /Fix: bar/);
  });

  test("What's new opened with items shows its list, its Loading and its error hidden, and the Upgrade button hidden with no update", async () => {

    // The dialog is served with its list, its error and its Upgrade button hidden and its Loading shown, so each part reads as the open leaves it once the
    // changelog has landed.
    await using ctx = await openLandingPage();

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ displayVersion: '1.5.0', items: [ 'New feature: foo.' ], " +
      "updateAvailable: false }) });");
    ctx.evaluate("window.harnessExports.openChangelogModal()");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: What's new opens");
    assert.deepEqual(ctx.evaluateJson("Object.fromEntries([ '.changelog-content', '.changelog-loading', '.changelog-error', '#changelog-upgrade-btn' ]" +
      ".map((selector) => [ selector, document.querySelector(selector).hidden ]))"),
    { "#changelog-upgrade-btn": true, ".changelog-content": false, ".changelog-error": true, ".changelog-loading": true },
    "the list shows, and the Loading, the error and the Upgrade button are hidden");
  });

  test("closeChangelogModal hides the modal", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('changelog-modal'));");

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: the stack shows the changelog");

    ctx.evaluate("window.harnessExports.closeChangelogModal()");

    assert.equal(dialogOpen(ctx, "changelog-modal"), false);
  });

  test("an empty items array shows the .changelog-error text instead of populating .changelog-content", async () => {

    /* Empty items -> error visible. We confirm the open takes from .changelog-error the hidden attribute it is served with.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  displayVersion: '1.5.0', items: [], updateAvailable: false" +
      "}) });"
    );
    ctx.evaluate("window.harnessExports.openChangelogModal()");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('.changelog-error').hidden"), false, "empty items must show the error message");
  });

  test("What's new speaks its failure sentence at high priority on its line as it shows, for a changelog holding nothing and for one that cannot be read, and a " +
    "changelog that loads says nothing", async () => {

    await using ctx = await openLandingPage();

    const sentence = ctx.document.querySelector(".changelog-error")?.textContent ?? "";

    // Opens What's new over a changelog request's answer and closes it, answering the announcements the open made on the failure line.
    const openOver = async (answer: string): Promise<{ priority: string; words: string }[]> => {

      const before = readAnnouncements(ctx, { key: "class", selector: ".changelog-error" }).length;

      ctx.evaluate("window.fetch = () => " + answer + ";");
      ctx.evaluate("window.harnessExports.openChangelogModal()");
      await ctx.flushAsync();
      ctx.evaluate("window.harnessExports.closeChangelogModal()");

      return readAnnouncements(ctx, { key: "class", selector: ".changelog-error" }).slice(before).filter(({ on }) => on === "changelog-error")
        .map(({ priority, words }) => ({ priority, words }));
    };
    const changelog = (items: string): string => "Promise.resolve({ ok: true, json: () => Promise.resolve({ displayVersion: '1.5.0', items: " + items + ", " +
      "updateAvailable: false }) })";

    assert.ok(sentence.length > 0, "precondition: the served failure line holds its sentence");
    assert.deepEqual({ empty: await openOver(changelog("[]")), failed: await openOver("Promise.reject(new Error('Network down.'))"),
      loaded: await openOver(changelog("[ 'New feature: foo.' ]")) }, { empty: [{ priority: "high", words: sentence }],
      failed: [{ priority: "high", words: sentence }], loaded: [] }, "the failure sentence is spoken at high priority on its line for an empty changelog and a " +
      "failed request, and a changelog that loads says nothing");
  });

  test("Escape on What's new presses its Close, and the version link that opened it takes the focus back", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ displayVersion: '1.5.0', items: [], updateAvailable: false }) });");
    ctx.evaluate("document.querySelector('.version-container .version').click();");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: the version link opens What's new");
    assert.equal(ctx.evaluate("document.getElementById('changelog-modal').contains(document.activeElement)"), true, "precondition: What's new holds the focus");
    assert.equal(pressEscape(ctx), true, "the page takes the key");
    assert.equal(dialogOpen(ctx, "changelog-modal"), false, "Escape closes What's new");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('.version-container .version')"), true, "the version link takes the focus");
  });

  test("What's new opened by the version link closes by its X, and the version link takes the focus back", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ displayVersion: '1.5.0', items: [], updateAvailable: false }) });");
    ctx.evaluate("document.querySelector('.version-container .version').click();");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: the version link opens What's new");

    ctx.evaluate("document.querySelector('#changelog-modal .wizard-close').click();");

    assert.equal(dialogOpen(ctx, "changelog-modal"), false, "the X closes What's new");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('.version-container .version')"), true, "the version link takes the focus");
  });
});

describe("system/changelog: checkForUpdates", () => {

  test("POSTs /version/check, and on an update found ends the Check's busy mark", async () => {

    /* The Overview's System card holds the Check, and a found update reaches every open page through the facts the check's result refreshes, so the handler
     * itself writes no version: it ends its busy mark and marks the Check up to date only when the check found nothing newer. The row reads the request and the
     * busy mark's end. It reads no up-to-date mark, because the tier runs every timer at its flush, the mark's own timed removal among them, so a found update
     * the page marked up to date reads the same as one it left unmarked.
     */
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, { currentVersion: "1.0.0", latestVersion: "1.1.0", updateAvailable: true });
    ctx.evaluate("window.harnessExports.checkForUpdates()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const check = ctx.document.querySelector(".version-check");

    assert.equal(calls[0]!.url, "/version/check");
    assert.equal(calls[0]!.method, "POST");
    assert.ok(check, "precondition: the System card renders the Check");
    assert.equal(check.classList.contains("checking"), false, "the busy mark ends");
  });
});

describe("system/restart: restart-dialog cancel and force flows", () => {

  test("cancelPendingRestart hides the restart-dialog after a deferred submit shows it", async () => {

    /* Drive through the public surface: do a deferred submit (showPendingRestartDialog runs internally), then cancelPendingRestart and assert the dialog hides.
     * Streams are seeded so updateRestartDialogStatus does NOT auto-collapse the dialog at submit time (count > 0 keeps pendingRestart pending).
     */
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 2);
    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 2, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();
    assert.equal(dialogOpen(ctx, "restart-dialog"), true);

    ctx.evaluate("window.harnessExports.cancelPendingRestart()");

    assert.equal(dialogOpen(ctx, "restart-dialog"), false, "cancelPendingRestart must hide the dialog");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an info toast must surface confirming the cancel");
    assert.match(toast.textContent, /Restart cancelled/);
  });

  test("Escape on Restart Required is its Cancel, which restarts nothing and says so", async () => {

    await using ctx = await openLandingPage();

    setStreamCount(ctx, 2);
    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");
    installFetchSpy(ctx, saveResponse({ activeStreams: 2, deferred: true, willRestart: true }));
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "restart-dialog"), true, "precondition: the deferred restart waits in its dialog");
    assert.equal(pressEscape(ctx), true, "the page takes the key");
    assert.equal(dialogOpen(ctx, "restart-dialog"), false, "Escape closes the dialog");
    assert.deepEqual((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).map(({ url }) => url), ["/config"], "and starts no restart");
    assert.match(ctx.document.querySelector("#toast-container .toast")?.textContent ?? "", /Restart cancelled/, "the cancel's sentence shows");
  });

  test("forceRestart hides the dialog and POSTs /config/restart-now", async () => {

    await using ctx = await openLandingPage();

    setStreamCount(ctx, 1);
    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    /* Open the dialog via the deferred-submit response. With one seeded stream the count stays > 0 so the dialog persists past updateRestartDialogStatus.
     */
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 1, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.forceRestart()");
    await ctx.flushAsync();

    /* forceRestart fires POST /config/restart-now; on success it calls waitForServerRestart which sets up a 1s polling interval that may have ticked once or
     * twice by the time flushAsync settles. We assert the POST is the FIRST call rather than the only call.
     */
    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.ok(calls.length >= 1, "forceRestart must fire at least one fetch");
    assert.equal(calls[0]!.url, "/config/restart-now", "the first call from forceRestart must be the restart POST");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(dialogOpen(ctx, "restart-dialog"), false, "forceRestart must hide the dialog before posting");
  });

  test("updateRestartDialogStatus auto-triggers restart when the stream count drops to zero with a pending restart", async () => {

    /* The contract: while restart is pending and streams reach 0, updateRestartDialogStatus calls triggerRestart (which POSTs /config/restart-now). We open the
     * dialog via deferred submit (with one stream so the dialog stays open), drop the published count to zero, then call updateRestartDialogStatus and confirm the
     * POST fires. waitForServerRestart's polling interval may produce additional /health calls; we locate the restart POST among the calls rather than asserting
     * its position.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    setStreamCount(ctx, 1);
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 1, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    /* Drop streams to zero and trigger the status update. The last stream's removal reaches updateRestartDialogStatus as a real one does, and the row's own call
     * after it finds no restart pending. updateRestartDialogStatus reads activeStreamCount by direct identifier resolution to the global object.
     */
    installFetchSpy(ctx, { success: true });
    setStreamCount(ctx, 0);
    ctx.evaluate("window.harnessExports.updateRestartDialogStatus()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const restartCall = calls.find((c) => c.url === "/config/restart-now");

    assert.ok(restartCall, "a POST /config/restart-now must fire when transitioning to 0 streams with pending restart");
    assert.equal(restartCall.method, "POST");
    assert.equal(dialogOpen(ctx, "restart-dialog"), false, "the auto-restart path must hide the dialog");
  });

  test("each stream's removal over the status stream advances a deferred restart, the last one starting it", async () => {

    // The status display hands each stream's removal to the restart dialog, so the dialog follows the streams the stream reports with no call of the row's own.
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    setStreamCount(ctx, 2);
    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 2, deferred: true, willRestart: true })) + ") });");
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "restart-dialog"), true, "precondition: the deferred restart waits in its dialog");

    installFetchSpy(ctx, { success: true });
    setStreamCount(ctx, 1);
    await ctx.flushAsync();

    const restarts = (): number => (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/restart-now").length;

    assert.equal(ctx.document.getElementById("restart-stream-count")?.textContent, "1", "a removal moves the dialog's count");
    assert.equal(restarts(), 0, "and starts nothing while a stream runs");

    setStreamCount(ctx, 0);
    await ctx.flushAsync();

    assert.equal(restarts(), 1, "the last removal starts the restart");
    assert.equal(dialogOpen(ctx, "restart-dialog"), false, "and hides the dialog");
  });

  test("with the status client failed to start, a deferred restart waits, and no failure toast shows for the save", async () => {

    /* An unknown stream count never reads as zero, which would start the restart over running streams: the dialog opens with the server's count and starts nothing,
     * so the restart waits for the user's own answer. The count's read throws as the save's outcome settles, outside the save's catch, so the throw reaches the save's
     * caller once and the save that landed shows no failure sentence.
     */
    await using ctx = await openLandingPage({ beforeScripts: failStatusStart });

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");
    installFetchSpy(ctx, saveResponse({ activeStreams: 2, deferred: true, willRestart: true }));
    ctx.evaluate("window.harnessRejections = []; window.harnessExports.submitSettingsForm({ preventDefault: () => {} }).catch((error) => { " +
      "window.harnessRejections.push(error.message); });");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "restart-dialog"), true, "the deferred restart waits in its dialog");
    assert.equal(ctx.document.getElementById("restart-stream-count")?.textContent, "2", "which shows the server's count");
    assert.deepEqual((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).map(({ url }) => url), ["/config"], "and starts no restart");
    assert.deepEqual(settled(ctx).toasts, [], "no toast shows, the save's failure sentence among them");
    assert.deepEqual(ctx.evaluateJson("window.harnessRejections"), ["The page holds no stream count reader."], "the count's throw reaches the save's caller once");
  });
});

describe("system/upgrade: startUpgrade", () => {

  test("not-upgradeable response closes the changelog modal and surfaces an info toast", async () => {

    /* When info.upgradeable is false, the handler closes the changelog modal and shows a toast describing the alternative path (manual command or Docker
     * recreate). We confirm the modal closes.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('changelog-modal'));");

    assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: the stack shows the changelog");

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  upgradeable: false, method: 'docker', upgradeCommand: 'docker pull foo'" +
      "}) });"
    );
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "changelog-modal"), false, "non-upgradeable path must close the changelog modal");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an info toast must surface the alternative upgrade path");
    assert.match(toast.textContent, /Docker containers cannot be upgraded in-place/);
  });

  test("active streams + the question's Cancel aborts the upgrade (no /upgrade POST)", async () => {

    /* When there are active streams, the handler asks in the page's question dialog and returns early on Cancel. We seed a count of three, return upgradeable
     * info, read the question's words and answer Cancel. Only the /upgrade/info GET should appear; no /upgrade POST.
     */
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 3);
    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "    upgradeable: true, method: 'npm'" +
      "  }) });" +
      "};"
    );
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.deepEqual(readQuestion(ctx), { act: "Upgrade", open: true, sentence: "There are 3 active streams. Upgrading will interrupt them.",
      title: "Upgrade PrismCast?", wayOut: "Cancel" }, "the upgrade asks, naming the streams it would interrupt");

    await answerQuestion(ctx, "wayOut");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { method: string; url: string }[];

    assert.equal(calls.length, 1, "only the /upgrade/info GET must fire when the question is answered Cancel");
    assert.equal(calls[0]!.url, "/upgrade/info");
  });

  test("one active stream asks in the words for one stream", async () => {

    await using ctx = await openLandingPage();

    setStreamCount(ctx, 1);
    routeFetch(ctx, { "/upgrade/info": { body: { upgradeable: true } } });
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.equal(readQuestion(ctx).sentence, "There is 1 active stream. Upgrading will interrupt it.", "the question names the one stream it would interrupt");
  });

  test("the question shows Upgrade in the success look, and a Discard asked after it on the same page in the danger look", async () => {

    // Each ask writes the act button's class whole, so the second question on the page takes its own look rather than the one the first left. The upgrade's
    // info is answered here and every other request reaches the app, which serves the channel editor's form.
    await using ctx = await openLandingPage();
    const look = (): string | undefined => ctx.document.getElementById(QUESTION_IDS.act)?.className;

    setStreamCount(ctx, 2);
    ctx.evaluate("(() => { const app = window.fetch; window.fetch = (url, options) => (url === '/upgrade/info') ? Promise.resolve({ ok: true, json: () => " +
      "Promise.resolve({ upgradeable: true }) }) : app(url, options); })();");
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.equal(look(), "btn btn-success", "Upgrade takes the success look");

    await answerQuestion(ctx, "wayOut");
    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name'; document.querySelector('#channel-editor .wizard-close').click();");

    assert.deepEqual({ act: readQuestion(ctx).act, look: look() }, { act: "Discard", look: "btn btn-danger" }, "Discard asked next takes the danger look");
  });

  test("upgradeable + zero streams POSTs /upgrade and toasts based on the response", async () => {

    /* No streams, no confirm, just go: GET /upgrade/info -> POST /upgrade. We confirm both calls fire.
     */
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 0);
    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  if(url === '/upgrade/info') return Promise.resolve({ ok: true, json: () => Promise.resolve({ upgradeable: true, method: 'npm' }) });" +
      "  if(url === '/upgrade') return Promise.resolve({ ok: true, json: () => Promise.resolve({ success: true, willRestart: true }) });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({}) });" +
      "};"
    );
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { method: string; url: string }[];

    assert.equal(calls.length >= 2, true, "must fire at least /upgrade/info and /upgrade");
    assert.equal(calls.some((c) => (c.url === "/upgrade") && (c.method === "POST")), true, "POST /upgrade must fire");
  });

  test("an unavailable stream-count channel still prompts before upgrading, with a count-free warning", async () => {

    /* The upgrade flow fails toward caution in the opposite direction from the restart dialog: an unknown count must not silently skip the prompt, because that
     * prompt is the only thing between the click and an interrupted recording. With the status display failed to start, the count stays unknown and the handler
     * must still ask, and the question it asks must not claim a number it does not have. Cancelling proves the prompt was reached and honored - only the info GET
     * fires, never the upgrade POST.
     */
    await using ctx = await openLandingPage({ beforeScripts: failStatusStart });

    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "    upgradeable: true, method: 'npm'" +
      "  }) });" +
      "};"
    );
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    const question = readQuestion(ctx);

    await answerQuestion(ctx, "wayOut");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { method: string; url: string }[];

    assert.equal(question.open, true, "the question must still be asked when the count is unknown");
    assert.equal(question.sentence, "The active stream count is unavailable. Upgrading will interrupt any streams that are running.",
      "the warning must say the count is unavailable rather than name a number");
    assert.doesNotMatch(question.sentence, /There are/, "the count-bearing wording belongs only to the known-count case");
    assert.equal(calls.length, 1, "only the /upgrade/info GET must fire when the prompt is cancelled");
    assert.equal(calls[0]!.url, "/upgrade/info");
  });

  test("the upgrade toast shows the server's wording, with the helper log's path and a longer duration for an upgrade a helper still runs", async () => {

    /* The upgrade route owns the wording. An upgrade handed to a detached helper is still running when its answer lands and names the helper's log, which the toast
     * appends and shows as an info that stays longer, the Upgrading toast standing beside it, while an upgrade that ran here is done and shows as a success, the
     * Upgrading toast dismissed as it shows.
     * The row reads how long each toast stays from the delay its dismissal asks of setTimeout.
     */
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 0);
    ctx.evaluate("window.harnessDelays = []; (() => { const set = window.setTimeout; window.setTimeout = (callback, delay, ...rest) => { " +
      "window.harnessDelays.push(delay); return set(callback, delay, ...rest); }; })();");

    const upgrade = async (answer: Record<string, unknown>): Promise<unknown> => {

      ctx.evaluate("document.getElementById('toast-container').innerHTML = ''; window.harnessDelays = [];");
      routeFetch(ctx, { "/upgrade": { body: answer }, "/upgrade/info": { body: { upgradeable: true } } });
      ctx.evaluate("window.harnessExports.startUpgrade()");
      await ctx.flushAsync();

      return { delays: ctx.evaluateJson("window.harnessDelays"), toasts: settled(ctx).toasts };
    };
    const upgrading = { text: "Upgrading PrismCast...", type: "info" };

    assert.deepEqual(await upgrade({ logPath: "upgrade-helper.log", message: "Running in the background.", success: true, willRestart: false }),
      { delays: [12000], toasts: [ upgrading, { text: "Running in the background. Helper log: upgrade-helper.log", type: "info" } ] },
      "a handed-off upgrade names its helper's log in an info that stays longer");
    assert.deepEqual(readToastExits(ctx)[0], { leaving: false, text: "Upgrading PrismCast..." }, "and leaves the Upgrading toast standing, since the helper " +
      "still runs the upgrade");
    assert.deepEqual(await upgrade({ message: "Upgraded here.", success: true, willRestart: false }),
      { delays: [8000], toasts: [ upgrading, { text: "Upgraded here.", type: "success" } ] }, "an upgrade that ran here shows the server's words as a success");
    assert.deepEqual(readToastExits(ctx)[0], { leaving: true, text: "Upgrading PrismCast..." }, "and dismisses the Upgrading toast as the success shows");
  });

  test("a refused upgrade, a thrown request and a restart wait that gives up each dismiss the Upgrading toast as their failure shows", async () => {

    await using ctx = await openLandingPage();

    setStreamCount(ctx, 0);
    stubReloadAndPoll(ctx);

    const upgrade = async (answer: Record<string, unknown>): Promise<{ leaving: boolean; text: string }[]> => {

      ctx.evaluate("document.getElementById('toast-container').innerHTML = '';");
      routeFetch(ctx, { "/health": { throws: true }, "/upgrade": answer, "/upgrade/info": { body: { upgradeable: true } } });
      ctx.evaluate("window.harnessExports.startUpgrade()");
      await ctx.flushAsync();

      return readToastExits(ctx);
    };
    const upgrading = { leaving: true, text: "Upgrading PrismCast..." };

    assert.deepEqual(await upgrade({ body: { error: "Disk full.", success: false } }), [ upgrading, { leaving: false, text: "Upgrade failed: Disk full." } ],
      "a refused upgrade dismisses the Upgrading toast as its failure shows");
    assert.deepEqual(await upgrade({ throws: true }), [ upgrading, { leaving: false, text: "Upgrade failed: The request failed." } ],
      "and so does a thrown request");
    assert.deepEqual(await upgrade({ body: { success: true, willRestart: true } }), [ { leaving: false, text: "Upgrading PrismCast..." },
      { leaving: false, text: "Restarting server..." } ], "precondition: an upgrade that restarts the server holds its toast while the wait polls");

    await drivePolls(ctx, 30);

    assert.deepEqual(await runOutLimits(ctx), [30000], "precondition: the wait's time limit runs out");
    assert.deepEqual(readToastExits(ctx), [ upgrading, { leaving: true, text: "Restarting server..." },
      { leaving: false, text: "Server did not restart within 30 seconds. Please check the server manually." } ],
    "the wait's give-up dismisses the Upgrading toast and its own as its sentence shows");
  });

  test("an upgrade the server refuses at the conflict status dismisses the Upgrading toast and shows the server's sentence alone, as information", async () => {

    // The route refuses at the conflict status while an upgrade already runs, so nothing failed and the sentence shows as it came, with no failure's words.
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 0);
    routeFetch(ctx, { "/upgrade": { body: { error: "An upgrade is already running.", success: false }, ok: false, status: 409 },
      "/upgrade/info": { body: { upgradeable: true } } });
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [ { text: "Upgrading PrismCast...", type: "info" }, { text: "An upgrade is already running.", type: "info" } ],
      "the server's sentence shows alone, as information");
    assert.equal(readToastExits(ctx)[0]?.leaving, true, "and the Upgrading toast is dismissed as it shows");
  });

  test("an information read the server fails shows the server's sentence whole and goes no further", async () => {

    /* The route answers a failure as the envelope composes a caught exception, at a server failure's status with its own words for the act. Every other request
     * rejects, so an upgrade that went on past the read would show its own toast beside this one.
     */
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 0);
    routeFetch(ctx, { "/upgrade/info": { body: { error: "Failed to get upgrade info: The installation could not be read", success: false }, ok: false,
      status: 500 } });
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to get upgrade info: The installation could not be read", type: "error" }]);
  });

  test("an information read whose request fails says the upgrade failed and why, and goes no further", async () => {

    // Every other request rejects as well, so an upgrade that went on past the read would show its own toast beside this one.
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 0);
    routeFetch(ctx, { "/upgrade/info": { throws: true } });
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: "Upgrade failed: The request failed.", type: "error" }]);
  });
});

describe("system/outcome: a save or import outcome placed from the server's response", () => {

  test("a save rewrites every pending slot from the response: an entry fills and shows its slot, and a slot with no entry is emptied and hidden", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<div class=\"form-pending\" data-pending-path=\"a.one\">Earlier marker.</div>" +
      "<div class=\"form-pending\" data-pending-path=\"b.two\" hidden></div>');");
    routeFetch(ctx, { "/config": { body: saveResponse({ pending: [{ kind: "restart", path: "b.two", text: "<b>x</b>" }] }) } });
    await sendThrough(ctx, "save");

    const slots = ctx.evaluateJson("Array.from(document.querySelectorAll('[data-pending-path]')).map((slot) => ({ hidden: slot.hidden, " +
      "path: slot.getAttribute('data-pending-path'), text: slot.textContent, elements: slot.children.length }))");

    assert.deepEqual(slots, [ { elements: 0, hidden: true, path: "a.one", text: "" }, { elements: 0, hidden: false, path: "b.two", text: "<b>x</b>" } ],
      "the earlier marker is cleared, and the new one lands as text with no element created");
  });

  for(const [ title, members, type ] of [
    [ "a clean save", {}, "success" ],
    [ "a save answering a refusal", { changes: { applied: [], deferred: [], nextStream: [], rejected: [{ path: "hdhr.enabled", reason: "Refused." }] } }, "info" ],
    [ "a save leaving a setting pending with nothing refused", { pending: [{ kind: "restart", path: "server.port", text: "Waiting." }] }, "info" ]
  ] as const) {

    test(title + " shows its message as a " + type + " toast", async () => {

      await using ctx = await openLandingPage();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/config": { body: saveResponse({ ...members, message: "Saved here." }) } });
      await sendThrough(ctx, "save");

      assert.deepEqual(settled(ctx).toasts, [{ text: "Saved here.", type }]);
    });
  }

  test("a save scheduling an immediate restart starts the wait and shows no message toast, and one deferring it opens the dialog whose cancel toasts in place",
    async () => {

      await using ctx = await openLandingPage();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/config": { body: saveResponse({ message: "Not shown.", willRestart: true }) } });
      await sendThrough(ctx, "save");

      assert.deepEqual(settled(ctx).toasts, [{ text: "Restarting server...", type: "info" }], "the wait began and the response's message is not toasted");

      ctx.evaluate("document.getElementById('toast-container').innerHTML = '';");
      setStreamCount(ctx, 2);
      routeFetch(ctx, { "/config": { body: saveResponse({ activeStreams: 2, deferred: true, message: "Not shown.", willRestart: true }) } });
      await sendThrough(ctx, "save");

      assert.equal(dialogOpen(ctx, "restart-dialog"), true, "the dialog opens");
      assert.deepEqual(settled(ctx).toasts, [], "the response's message is not toasted");

      ctx.evaluate("window.harnessExports.cancelPendingRestart()");

      assert.deepEqual(settled(ctx), { reloads: 0, stored: null,
        toasts: [{ text: "Restart cancelled. Settings marked Restart take effect after PrismCast restarts.", type: "info" }] }, "the cancel toasts in place");
    });

  for(const [ title, members, stored ] of [
    [ "a clean import", { message: "Imported here." }, { message: "Imported here.", type: "success" } ],
    [ "an import whose body omits its message", { message: undefined }, { message: "Settings imported.", type: "success" } ],
    [ "an import answering a refusal", { changes: { applied: [], deferred: [], nextStream: [], rejected: [{ path: "hdhr.enabled", reason: "Refused." }] },
      message: "Refused here." }, { message: "Refused here.", type: "info" } ],
    [ "an import leaving a setting pending with nothing refused", { message: "Pending here.", pending: [{ kind: "restart", path: "server.port",
      text: "Waiting." }] }, { message: "Pending here.", type: "info" } ]
  ] as const) {

    test(title + " stores its toast and reloads the page", async () => {

      await using ctx = await openLandingPage();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/config/import": { body: saveResponse(members) } });
      await sendThrough(ctx, "import");

      assert.deepEqual(settled(ctx), { reloads: 1, stored, toasts: [] });
    });
  }

  test("an import opening the restart dialog stores nothing and reloads nothing until its cancel, which stores the cancel sentence and reloads", async () => {

    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    setStreamCount(ctx, 2);
    routeFetch(ctx, { "/config/import": { body: saveResponse({ activeStreams: 2, deferred: true, willRestart: true }) } });
    await sendThrough(ctx, "import");

    assert.equal(dialogOpen(ctx, "restart-dialog"), true, "the dialog opens");
    assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [] }, "nothing is stored and no reload is requested while the dialog is open");

    ctx.evaluate("window.harnessExports.cancelPendingRestart()");

    assert.deepEqual(settled(ctx), { reloads: 1, stored: { message: "Restart cancelled. Settings marked Restart take effect after PrismCast restarts.",
      type: "info" }, toasts: [] }, "the cancel stores its sentence and reloads");
  });

  test("an import scheduling an immediate restart starts the wait with nothing stored and no reload", async () => {

    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    routeFetch(ctx, { "/config/import": { body: saveResponse({ willRestart: true }) } });
    await sendThrough(ctx, "import");

    assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [{ text: "Restarting server...", type: "info" }] });
  });
});

describe("system/restart: every restart path settles the way its opener would", () => {

  // A refusal answers the route's own sentence for a server not running as a service, which each refused restart reads after its words.
  const refused = { body: { error: "Cannot restart: not running as a service.", success: false }, ok: false };
  const failures = [
    { act: "window.harnessExports.forceRestart()", route: refused, sentence: "Failed to restart: Cannot restart: not running as a service.",
      title: "a forced restart meeting a refused answer" },
    { act: "window.harnessExports.forceRestart()", route: { throws: true }, sentence: "Failed to restart: The request failed.",
      title: "a forced restart meeting a throw" },
    { act: streamCountScript(0) + " window.harnessExports.updateRestartDialogStatus()", route: { throws: true },
      sentence: "Failed to restart: The request failed. Please restart manually.", title: "the auto-restart at zero streams meeting a throw" },
    { act: streamCountScript(0) + " window.harnessExports.updateRestartDialogStatus()", route: refused,
      sentence: "Failed to restart: Cannot restart: not running as a service. Please restart manually.",
      title: "the auto-restart at zero streams meeting a refused answer" }
  ] as const;

  for(const flow of [ "import", "save" ] as const) {

    for(const failure of failures) {

      test(failure.title + " after " + (flow === "import" ? "an import" : "a save") + " settles as that flow does", async () => {

        await using ctx = await openLandingPage();

        stubReloadAndPoll(ctx);
        setStreamCount(ctx, 2);
        routeFetch(ctx, { ["/config" + (flow === "import" ? "/import" : "")]: { body: saveResponse({ activeStreams: 2, deferred: true, willRestart: true }) },
          "/config/restart-now": failure.route });
        await sendThrough(ctx, flow);

        assert.equal(dialogOpen(ctx, "restart-dialog"), true, "precondition: the dialog is open");

        ctx.evaluate(failure.act);
        await ctx.flushAsync();

        assert.deepEqual(settled(ctx), (flow === "import") ? { reloads: 1, stored: { message: failure.sentence, type: "error" }, toasts: [] } :
          { reloads: 0, stored: null, toasts: [{ text: failure.sentence, type: "error" }] });
      });
    }

    test("a restart wait that times out after " + (flow === "import" ? "an import" : "a save") + " settles as its time limit runs out", async () => {

      await using ctx = await openLandingPage();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { ["/config" + (flow === "import" ? "/import" : "")]: { body: saveResponse({ willRestart: true }) }, "/health": { throws: true } });
      await sendThrough(ctx, flow);
      await drivePolls(ctx, 31);

      const restarting = { text: "Restarting server...", type: "info" };

      assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [restarting] }, "no number of failed polls settles the wait");
      assert.deepEqual(await runOutLimits(ctx), [30000], "the wait asked for its one time limit");

      const sentence = "Server did not restart within 30 seconds. Please check the server manually.";

      assert.deepEqual(settled(ctx), (flow === "import") ? { reloads: 1, stored: { message: sentence, type: "error" }, toasts: [restarting] } :
        { reloads: 0, stored: null, toasts: [ restarting, { text: sentence, type: "error" } ] });
    });
  }

  test("Restart Now and the restart at zero streams, each taken by the server, start the restart wait under its Restarting toast", async () => {

    // A save's dialog holds the restart over running streams, and each page starts it one way: Restart Now on one, the last stream's end on the other. The
    // wait's poll is the row's to run, so each page reads what the restart's start leaves, and whether it armed the wait's poll.
    const restart = async (act: string): Promise<ReturnType<typeof settled> & { armed: boolean }> => {

      await using ctx = await openLandingPage();

      stubReloadAndPoll(ctx);
      setStreamCount(ctx, 2);
      routeFetch(ctx, { "/config": { body: saveResponse({ activeStreams: 2, deferred: true, willRestart: true }) }, "/config/restart-now": { body: { success: true } },
        "/health": { throws: true } });
      await sendThrough(ctx, "save");

      assert.equal(dialogOpen(ctx, "restart-dialog"), true, "precondition: the dialog is open");

      ctx.evaluate(act);
      await ctx.flushAsync();

      return { ...settled(ctx), armed: ctx.evaluate("window.harnessPoll !== null") as boolean };
    };
    const waiting = { armed: true, reloads: 0, stored: null, toasts: [{ text: "Restarting server...", type: "info" }] };

    assert.deepEqual({ forced: await restart("window.harnessExports.forceRestart()"),
      zero: await restart(streamCountScript(0) + " window.harnessExports.updateRestartDialogStatus()") }, { forced: waiting, zero: waiting },
    "each restart the server takes starts the wait, its poll armed and its Restarting toast showing alone, with no reload and nothing stored");
  });

  test("an upgrade's restart wait that times out toasts in place as its time limit runs out", async () => {

    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    setStreamCount(ctx, 0);
    routeFetch(ctx, { "/health": { throws: true }, "/upgrade": { body: { success: true, willRestart: true } }, "/upgrade/info": { body: { upgradeable: true } } });
    ctx.evaluate("window.harnessExports.startUpgrade()");
    await ctx.flushAsync();
    await drivePolls(ctx, 31);

    const sentence = "Server did not restart within 30 seconds. Please check the server manually.";

    assert.equal(settled(ctx).toasts.some((toast) => toast.type === "error"), false, "no error toast before the time limit runs out");
    assert.deepEqual(await runOutLimits(ctx), [30000], "the wait asked for its one time limit");

    const after = settled(ctx);

    assert.equal(after.toasts.filter((toast) => (toast.text === sentence) && (toast.type === "error")).length, 1, "the timeout toasts once, in place");
    assert.equal(after.stored, null, "nothing is stored");
    assert.equal(after.reloads, 0, "no reload is requested");
  });

  test("a server answering /health unhealthy keeps the restart wait polling until its time limit ends it with the did-not-restart sentence", async () => {

    // A server that is up but unhealthy answers each poll rather than refusing it, and the wait polls on through those answers until its time limit runs out.
    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    routeFetch(ctx, { "/config": { body: saveResponse({ willRestart: true }) }, "/health": { ok: false } });
    await sendThrough(ctx, "save");
    await drivePolls(ctx, 31);

    const restarting = { text: "Restarting server...", type: "info" };

    assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [restarting] }, "no number of unhealthy answers settles the wait");
    assert.deepEqual(await runOutLimits(ctx), [30000], "the wait asked for its one time limit");
    assert.deepEqual(settled(ctx), { reloads: 0, stored: null,
      toasts: [ restarting, { text: "Server did not restart within 30 seconds. Please check the server manually.", type: "error" } ] },
    "the time limit's run-out ends the wait with the did-not-restart sentence");
  });

  test("a restart wait started while another polls dismisses that wait's Restarting toast, and a wait that gives up dismisses its own as its sentence shows",
    async () => {

      await using ctx = await openLandingPage();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/health": { throws: true } });
      ctx.evaluate("window.harnessExports.waitForServerRestart(window.harnessExports.settleInPlace); " +
        "window.harnessExports.waitForServerRestart(window.harnessExports.settleInPlace);");

      const restarting = "Restarting server...";

      assert.deepEqual(readToastExits(ctx), [ { leaving: true, text: restarting }, { leaving: false, text: restarting } ],
        "the second wait dismisses the first one's toast and holds its own");

      await drivePolls(ctx, 30);

      assert.deepEqual(await runOutLimits(ctx), [ 30000, 30000 ], "precondition: each wait asked for its own time limit, and each runs out");
      assert.deepEqual(readToastExits(ctx), [ { leaving: true, text: restarting }, { leaving: true, text: restarting },
        { leaving: false, text: "Server did not restart within 30 seconds. Please check the server manually." } ],
      "the give-up dismisses the wait's toast, and the first wait's limit gives nothing up");
    });

  test("a /health request still waiting on its answer holds the restart wait's next poll until that answer settles", async () => {

    // Each /health request waits until the row settles it, and the row counts the requests the wait sends as it runs the wait's ticks by hand.
    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    ctx.evaluate("window.harnessHealth = []; window.fetch = () => { const answer = Promise.withResolvers(); window.harnessHealth.push(answer); " +
      "return answer.promise; }; window.harnessExports.waitForServerRestart(window.harnessExports.settleInPlace);");

    const tick = async (): Promise<number> => {

      ctx.evaluate("window.harnessPoll();");
      await ctx.flushAsync();

      return ctx.evaluate("window.harnessHealth.length") as number;
    };

    const sent = [ await tick(), await tick() ];

    ctx.evaluate("window.harnessHealth[0].reject(new Error('The request failed.'));");
    await ctx.flushAsync();
    sent.push(await tick());

    assert.deepEqual(sent, [ 1, 1, 2 ], "a tick while a request waits sends none, and the first tick after its answer sends the next");
  });

  test("a /health request that never answers holds no give-up back: the wait's time limit ends the wait and aborts the request", async () => {

    // The /health request answers nothing and rejects only once its signal aborts, recording the abort, as a request to a server that never replies does.
    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    ctx.evaluate("window.harnessAborted = []; window.fetch = (url, options) => { const answer = Promise.withResolvers(); " +
      "options?.signal?.addEventListener('abort', () => { window.harnessAborted.push(url); answer.reject(options.signal.reason); }); return answer.promise; }; " +
      "window.harnessExports.waitForServerRestart(window.harnessExports.settleInPlace);");
    await drivePolls(ctx, 1);

    const restarting = "Restarting server...";

    assert.deepEqual(readToastExits(ctx), [{ leaving: false, text: restarting }], "precondition: the wait holds on while its request is out");
    assert.deepEqual(await runOutLimits(ctx), [30000], "the wait's time limit runs out");
    assert.deepEqual(readToastExits(ctx), [ { leaving: true, text: restarting },
      { leaving: false, text: "Server did not restart within 30 seconds. Please check the server manually." } ],
    "its run-out dismisses the Restarting toast and shows the did-not-restart sentence once");
    assert.deepEqual(ctx.evaluateJson("window.harnessAborted"), ["/health"], "and aborts the request still out");
  });

  test("a server back at the first poll reloads the page carrying its success, and the wait's time limit running out after it settles nothing", async () => {

    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    routeFetch(ctx, { "/health": {} });
    ctx.evaluate("window.harnessExports.waitForServerRestart(window.harnessExports.settleInPlace);");
    await drivePolls(ctx, 1);

    const back = settled(ctx);

    assert.deepEqual({ reloads: back.reloads, stored: back.stored }, { reloads: 1, stored: { message: "Server restarted.", type: "success" } },
      "precondition: the server back reloads the page carrying its success");
    assert.deepEqual(await runOutLimits(ctx), [30000], "the wait's time limit runs out after it");
    assert.deepEqual(settled(ctx), back, "and settles nothing more");
  });
});
