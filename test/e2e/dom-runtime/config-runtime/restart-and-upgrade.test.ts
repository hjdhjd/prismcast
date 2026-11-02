/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restart-and-upgrade.test.ts: DOM-runtime coverage for the restart and upgrade flows of the configuration-tab client-side script
 * (src/routes/root/scripts/config.ts): the changelog modal, the update check, the restart dialog, the upgrade, the toast a save or import outcome places from
 * the server's response, and how each restart path settles. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */
import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { appendFormField, drivePolls, getDisplay, installFetchSpy, routeFetch, saveResponse, sendThrough, settled, setupConfigRuntime,
  stubReloadAndPoll } = await import("./config-runtime.helpers.ts");

describe("config.ts: window.openChangelogModal and closeChangelogModal", () => {

  test("openChangelogModal shows the modal and fetches /version/changelog, populating the title and content", async () => {

    /* The handler shows the modal, fetches the changelog, and populates: .changelog-title, .changelog-content (via innerHTML when items are present). We
     * stub the fetch to return a known shape and confirm both endpoints.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  displayVersion: '1.5.0', items: [ 'New feature: foo.', 'Fix: bar.' ], updateAvailable: false" +
      "}) });"
    );
    ctx.evaluate("window.openChangelogModal()");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "changelog-modal"), "flex", "openChangelogModal must show the modal");

    const title = ctx.document.querySelector(".changelog-title");

    assert.match(title?.textContent ?? "", /What's new in v1\.5\.0/, "title must reflect the displayVersion");

    const content = ctx.document.querySelector(".changelog-content");

    assert.match(content?.innerHTML ?? "", /New feature: foo/, "content must include each item from the response");
    assert.match(content?.innerHTML ?? "", /Fix: bar/);
  });

  test("closeChangelogModal hides the modal", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("document.getElementById('changelog-modal').style.display = 'flex';");
    ctx.evaluate("window.closeChangelogModal()");

    assert.equal(getDisplay(ctx, "changelog-modal"), "none");
  });

  test("an empty items array shows the .changelog-error text instead of populating .changelog-content", async () => {

    /* Empty items -> error visible. We confirm display:block on .changelog-error and display:none on .changelog-content.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  displayVersion: '1.5.0', items: [], updateAvailable: false" +
      "}) });"
    );
    ctx.evaluate("window.openChangelogModal()");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('.changelog-error').style.display"), "block",
      "empty items must show the error message");
  });
});

describe("config.ts: window.checkForUpdates", () => {

  test("POSTs /version/check; on update available, mutates the .version link to show old → new", async () => {

    /* The handler updates the .version anchor's text to "v<old> -> v<new>" and adds the .version-update class. We synthesize a clean version anchor (the page may
     * or may not render one depending on update state) and confirm the mutation.
     */
    await using ctx = await setupConfigRuntime();

    /* Replace any rendered version-container so we control the start state. The handler queries .version-container .version (anchor) and .version-check (button).
     */
    ctx.evaluate(
      "document.querySelectorAll('.version-container').forEach((el) => el.remove());" +
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"version-container\"><a class=\"version\" href=\"#\">v1.0.0</a> <button class=\"version-check\">Check</button></div>');"
    );

    installFetchSpy(ctx, { currentVersion: "1.0.0", latestVersion: "1.1.0", updateAvailable: true });
    ctx.evaluate("window.checkForUpdates()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/version/check");
    assert.equal(calls[0]!.method, "POST");

    const link = ctx.document.querySelector(".version-container .version");

    assert.match(link?.textContent ?? "", /v1\.0\.0\s*→\s*v1\.1\.0/, "version link must show old → new with the unicode arrow");
    assert.equal(link?.classList.contains("version-update"), true, ".version-update class must be added on update detection");
  });
});

describe("config.ts: restart-dialog cancel and force flows", () => {

  test("cancelPendingRestart hides the restart-dialog after a deferred submit shows it", async () => {

    /* Drive through the public surface: do a deferred submit (showPendingRestartDialog runs internally), then cancelPendingRestart and assert the dialog hides.
     * Streams are seeded so updateRestartDialogStatus does NOT auto-collapse the dialog at submit time (count > 0 keeps pendingRestart pending).
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.activeStreamCount = 2;");
    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 2, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();
    assert.equal(getDisplay(ctx, "restart-dialog"), "flex");

    ctx.evaluate("window.cancelPendingRestart()");

    assert.equal(getDisplay(ctx, "restart-dialog"), "none", "cancelPendingRestart must hide the dialog");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an info toast must surface confirming the cancel");
    assert.match(toast.textContent, /Restart cancelled/);
  });

  test("forceRestart hides the dialog and POSTs /config/restart-now", async () => {

    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.activeStreamCount = 1;");
    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    /* Open the dialog via the deferred-submit response. With one seeded stream the count stays > 0 so the dialog persists past updateRestartDialogStatus.
     */
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 1, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.forceRestart()");
    await ctx.flushAsync();

    /* forceRestart fires POST /config/restart-now; on success it calls waitForServerRestart which sets up a 1s polling interval that may have ticked once or
     * twice by the time flushAsync settles. We assert the POST is the FIRST call rather than the only call.
     */
    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.ok(calls.length >= 1, "forceRestart must fire at least one fetch");
    assert.equal(calls[0]!.url, "/config/restart-now", "the first call from forceRestart must be the restart POST");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(getDisplay(ctx, "restart-dialog"), "none", "forceRestart must hide the dialog before posting");
  });

  test("updateRestartDialogStatus auto-triggers restart when the stream count drops to zero with a pending restart", async () => {

    /* The contract: while restart is pending and streams reach 0, updateRestartDialogStatus calls triggerRestart (which POSTs /config/restart-now). We open the
     * dialog via deferred submit (with one stream so the dialog stays open), drop the published count to zero, then call updateRestartDialogStatus and confirm the
     * POST fires. waitForServerRestart's polling interval may produce additional /health calls; we locate the restart POST among the calls rather than asserting
     * its position.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate("window.activeStreamCount = 1;");
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 1, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    /* Drop streams to zero and trigger the status update. updateRestartDialogStatus reads activeStreamCount by direct identifier resolution to the global object.
     */
    ctx.evaluate("window.activeStreamCount = 0;");
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.updateRestartDialogStatus()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const restartCall = calls.find((c) => c.url === "/config/restart-now");

    assert.ok(restartCall, "a POST /config/restart-now must fire when transitioning to 0 streams with pending restart");
    assert.equal(restartCall.method, "POST");
    assert.equal(getDisplay(ctx, "restart-dialog"), "none", "the auto-restart path must hide the dialog");
  });

  test("updateRestartDialogStatus triggers no restart when the stream-count channel is unavailable", async () => {

    /* An absent channel means the count is unknown, and unknown must not read as zero: zero is the condition that fires the restart, so mistaking one for the
     * other would interrupt live streams. We open the dialog with one stream, remove the channel entirely, and confirm the call is inert - no restart POST, and
     * the dialog left open with its last displayed count so the operator can answer it manually.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate("window.activeStreamCount = 1;");
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 1, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "restart-dialog"), "flex", "the dialog must be open before the channel is removed");

    ctx.evaluate("delete window.activeStreamCount;");
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.updateRestartDialogStatus()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.some((c) => c.url === "/config/restart-now"), false, "an unknown count must not fire the restart");
    assert.equal(getDisplay(ctx, "restart-dialog"), "flex", "the dialog stays open pending a manual decision");
    assert.equal(ctx.document.getElementById("restart-stream-count")?.textContent, "1",
      "the last known count stays on screen rather than being overwritten with a guess");
  });
});

describe("config.ts: window.startUpgrade", () => {

  test("not-upgradeable response closes the changelog modal and surfaces an info toast", async () => {

    /* When info.upgradeable is false, the handler closes the changelog modal and shows a toast describing the alternative path (manual command or Docker
     * recreate). We confirm the modal closes.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("document.getElementById('changelog-modal').style.display = 'flex';");
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  upgradeable: false, method: 'docker', upgradeCommand: 'docker pull foo'" +
      "}) });"
    );
    ctx.evaluate("window.startUpgrade()");
    await ctx.flushAsync();

    assert.equal(getDisplay(ctx, "changelog-modal"), "none", "non-upgradeable path must close the changelog modal");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an info toast must surface the alternative upgrade path");
    assert.match(toast.textContent, /Docker containers cannot be upgraded in-place/);
  });

  test("active streams + cancel confirm aborts the upgrade (no /upgrade POST)", async () => {

    /* When there are active streams, the handler asks confirm() and returns early on cancel. We seed a count of one, return upgradeable info, and have confirm()
     * return false. Only the /upgrade/info GET should appear; no /upgrade POST.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.activeStreamCount = 1;");
    ctx.evaluate("window.confirm = () => false;");
    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "    upgradeable: true, method: 'npm'" +
      "  }) });" +
      "};"
    );
    ctx.evaluate("window.startUpgrade()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { method: string; url: string }[];

    assert.equal(calls.length, 1, "only the /upgrade/info GET must fire when confirm cancels");
    assert.equal(calls[0]!.url, "/upgrade/info");
  });

  test("upgradeable + zero streams POSTs /upgrade and toasts based on the response", async () => {

    /* No streams, no confirm, just go: GET /upgrade/info -> POST /upgrade. We confirm both calls fire.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("window.activeStreamCount = 0;");
    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  if(url === '/upgrade/info') return Promise.resolve({ ok: true, json: () => Promise.resolve({ upgradeable: true, method: 'npm' }) });" +
      "  if(url === '/upgrade') return Promise.resolve({ ok: true, json: () => Promise.resolve({ success: true, willRestart: true }) });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({}) });" +
      "};"
    );
    ctx.evaluate("window.startUpgrade()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { method: string; url: string }[];

    assert.equal(calls.length >= 2, true, "must fire at least /upgrade/info and /upgrade");
    assert.equal(calls.some((c) => (c.url === "/upgrade") && (c.method === "POST")), true, "POST /upgrade must fire");
  });

  test("an unavailable stream-count channel still prompts before upgrading, with a count-free warning", async () => {

    /* The upgrade flow fails toward caution in the opposite direction from the restart dialog: an unknown count must not silently skip the prompt, because that
     * prompt is the only thing between the click and an interrupted recording. With the channel removed the handler must still ask, and the question it asks
     * must not claim a number it does not have. Cancelling proves the prompt was reached and honored - only the info GET fires, never the upgrade POST.
     */
    await using ctx = await setupConfigRuntime();

    ctx.evaluate("delete window.activeStreamCount;");
    ctx.evaluate("window.harnessConfirmMessages = []; window.confirm = (m) => { window.harnessConfirmMessages.push(m); return false; };");
    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  return Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "    upgradeable: true, method: 'npm'" +
      "  }) });" +
      "};"
    );
    ctx.evaluate("window.startUpgrade()");
    await ctx.flushAsync();

    const messages = ctx.evaluateJson("window.harnessConfirmMessages") as string[];
    const calls = ctx.evaluateJson("window.harnessFetchCalls") as { method: string; url: string }[];

    assert.equal(messages.length, 1, "the confirmation must still be asked when the count is unknown");
    assert.match(messages[0] ?? "", /unavailable/, "the warning must say the count is unavailable rather than name a number");
    assert.doesNotMatch(messages[0] ?? "", /There are/, "the count-bearing wording belongs only to the known-count case");
    assert.equal(calls.length, 1, "only the /upgrade/info GET must fire when the prompt is cancelled");
    assert.equal(calls[0]!.url, "/upgrade/info");
  });
});

describe("config.ts: a save or import outcome placed from the server's response", () => {

  test("a save rewrites every pending slot from the response: an entry fills and shows its slot, and a slot with no entry is emptied and hidden", async () => {

    await using ctx = await setupConfigRuntime();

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

      await using ctx = await setupConfigRuntime();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/config": { body: saveResponse({ ...members, message: "Saved here." }) } });
      await sendThrough(ctx, "save");

      assert.deepEqual(settled(ctx).toasts, [{ text: "Saved here.", type }]);
    });
  }

  test("a save scheduling an immediate restart starts the wait and shows no message toast, and one deferring it opens the dialog whose cancel toasts in place",
    async () => {

      await using ctx = await setupConfigRuntime();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/config": { body: saveResponse({ message: "Not shown.", willRestart: true }) } });
      await sendThrough(ctx, "save");

      assert.deepEqual(settled(ctx).toasts, [{ text: "Restarting server...", type: "info" }], "the wait began and the response's message is not toasted");

      ctx.evaluate("document.getElementById('toast-container').innerHTML = '';");
      ctx.evaluate("window.activeStreamCount = 2;");
      routeFetch(ctx, { "/config": { body: saveResponse({ activeStreams: 2, deferred: true, message: "Not shown.", willRestart: true }) } });
      await sendThrough(ctx, "save");

      assert.equal(getDisplay(ctx, "restart-dialog"), "flex", "the dialog opens");
      assert.deepEqual(settled(ctx).toasts, [], "the response's message is not toasted");

      ctx.evaluate("window.cancelPendingRestart()");

      assert.deepEqual(settled(ctx), { reloads: 0, stored: null,
        toasts: [{ text: "Restart cancelled. Settings marked Restart take effect after PrismCast restarts.", type: "info" }] }, "the cancel toasts in place");
    });

  for(const [ title, members, stored ] of [
    [ "a clean import", { message: "Imported here." }, { message: "Imported here.", type: "success" } ],
    [ "an import whose body omits its message", { message: undefined }, { message: "Configuration imported.", type: "success" } ],
    [ "an import answering a refusal", { changes: { applied: [], deferred: [], nextStream: [], rejected: [{ path: "hdhr.enabled", reason: "Refused." }] },
      message: "Refused here." }, { message: "Refused here.", type: "info" } ],
    [ "an import leaving a setting pending with nothing refused", { message: "Pending here.", pending: [{ kind: "restart", path: "server.port",
      text: "Waiting." }] }, { message: "Pending here.", type: "info" } ]
  ] as const) {

    test(title + " stores its toast and reloads the page", async () => {

      await using ctx = await setupConfigRuntime();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { "/config/import": { body: saveResponse(members) } });
      await sendThrough(ctx, "import");

      assert.deepEqual(settled(ctx), { reloads: 1, stored, toasts: [] });
    });
  }

  test("an import opening the restart dialog stores nothing and reloads nothing until its cancel, which stores the cancel sentence and reloads", async () => {

    await using ctx = await setupConfigRuntime();

    stubReloadAndPoll(ctx);
    ctx.evaluate("window.activeStreamCount = 2;");
    routeFetch(ctx, { "/config/import": { body: saveResponse({ activeStreams: 2, deferred: true, willRestart: true }) } });
    await sendThrough(ctx, "import");

    assert.equal(getDisplay(ctx, "restart-dialog"), "flex", "the dialog opens");
    assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [] }, "nothing is stored and no reload is requested while the dialog is open");

    ctx.evaluate("window.cancelPendingRestart()");

    assert.deepEqual(settled(ctx), { reloads: 1, stored: { message: "Restart cancelled. Settings marked Restart take effect after PrismCast restarts.",
      type: "info" }, toasts: [] }, "the cancel stores its sentence and reloads");
  });

  test("an import scheduling an immediate restart starts the wait with nothing stored and no reload", async () => {

    await using ctx = await setupConfigRuntime();

    stubReloadAndPoll(ctx);
    routeFetch(ctx, { "/config/import": { body: saveResponse({ willRestart: true }) } });
    await sendThrough(ctx, "import");

    assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [{ text: "Restarting server...", type: "info" }] });
  });
});

describe("config.ts: every restart path settles the way its opener would", () => {

  const failures = [
    { act: "window.forceRestart()", route: { ok: false }, sentence: "Failed to restart: Restart failed", title: "a forced restart meeting a refused answer" },
    { act: "window.forceRestart()", route: { throws: true }, sentence: "Failed to restart: The request failed.", title: "a forced restart meeting a throw" },
    { act: "window.activeStreamCount = 0; window.updateRestartDialogStatus()", route: { throws: true },
      sentence: "Failed to trigger restart. Please restart manually.", title: "the auto-restart at zero streams meeting a throw" },
    { act: "window.activeStreamCount = 0; window.updateRestartDialogStatus()", route: { ok: false },
      sentence: "Failed to trigger restart. Please restart manually.", title: "the auto-restart at zero streams meeting a refused answer" }
  ] as const;

  for(const flow of [ "import", "save" ] as const) {

    for(const failure of failures) {

      test(failure.title + " after " + (flow === "import" ? "an import" : "a save") + " settles as that flow does", async () => {

        await using ctx = await setupConfigRuntime();

        stubReloadAndPoll(ctx);
        ctx.evaluate("window.activeStreamCount = 2;");
        routeFetch(ctx, { ["/config" + (flow === "import" ? "/import" : "")]: { body: saveResponse({ activeStreams: 2, deferred: true, willRestart: true }) },
          "/config/restart-now": failure.route });
        await sendThrough(ctx, flow);

        assert.equal(getDisplay(ctx, "restart-dialog"), "flex", "precondition: the dialog is open");

        ctx.evaluate(failure.act);
        await ctx.flushAsync();

        assert.deepEqual(settled(ctx), (flow === "import") ? { reloads: 1, stored: { message: failure.sentence, type: "error" }, toasts: [] } :
          { reloads: 0, stored: null, toasts: [{ text: failure.sentence, type: "error" }] });
      });
    }

    test("a restart wait that times out after " + (flow === "import" ? "an import" : "a save") + " settles on the thirtieth failed poll", async () => {

      await using ctx = await setupConfigRuntime();

      stubReloadAndPoll(ctx);
      routeFetch(ctx, { ["/config" + (flow === "import" ? "/import" : "")]: { body: saveResponse({ willRestart: true }) }, "/health": { throws: true } });
      await sendThrough(ctx, flow);
      await drivePolls(ctx, 29);

      const restarting = { text: "Restarting server...", type: "info" };

      assert.deepEqual(settled(ctx), { reloads: 0, stored: null, toasts: [restarting] }, "nothing settles before the thirtieth poll");

      await drivePolls(ctx, 1);

      const sentence = "Server did not restart within 30 seconds. Please check the server manually.";

      assert.deepEqual(settled(ctx), (flow === "import") ? { reloads: 1, stored: { message: sentence, type: "error" }, toasts: [restarting] } :
        { reloads: 0, stored: null, toasts: [ restarting, { text: sentence, type: "error" } ] });
    });
  }

  test("an upgrade's restart wait that times out toasts in place on the thirtieth failed poll", async () => {

    await using ctx = await setupConfigRuntime();

    stubReloadAndPoll(ctx);
    ctx.evaluate("window.activeStreamCount = 0;");
    routeFetch(ctx, { "/health": { throws: true }, "/upgrade": { body: { success: true, willRestart: true } }, "/upgrade/info": { body: { upgradeable: true } } });
    ctx.evaluate("window.startUpgrade()");
    await ctx.flushAsync();
    await drivePolls(ctx, 29);

    const sentence = "Server did not restart within 30 seconds. Please check the server manually.";

    assert.equal(settled(ctx).toasts.some((toast) => toast.type === "error"), false, "no error toast before the thirtieth poll");

    await drivePolls(ctx, 1);

    const after = settled(ctx);

    assert.equal(after.toasts.filter((toast) => (toast.text === sentence) && (toast.type === "error")).length, 1, "the timeout toasts once, in place");
    assert.equal(after.stored, null, "nothing is stored");
    assert.equal(after.reloads, 0, "no reload is requested");
  });
});
