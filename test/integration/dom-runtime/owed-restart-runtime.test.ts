/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * owed-restart-runtime.test.ts: DOM-runtime coverage for an upgrade from the page that leaves a restart owed (readUpdateOnOffer and readOwedUpgrade in
 * src/routes/root/overview/overviewFacts.ts), read where a person meets it: the bar, Needs attention, the System card, What's new and Check. The release the update check
 * recorded and the owed restart are module state that nothing resets, so the row stands in a file of its own, where no other row inherits that state.
 */

import { describe, mock, test } from "node:test";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { checkForUpdates, getPackageVersion } = await import("../../../src/utils/version.ts");
const { dialogOpen, settled } = await import("./config-runtime/config-runtime.helpers.ts");
const { markUpgradeRestartOwed, refreshOverviewFacts } = await import("../../../src/routes/root/overview/overviewFacts.ts");
const { openLandingPage } = await import("../../helpers/dom.helpers.ts");
const { UPGRADE_INSTALLED_SENTENCE } = await import("../../../src/routes/root/overview/overview.shared.ts");

// The newer release the registry's double answers, ahead of any version PrismCast runs.
const LATEST = "99.0.0";

// A system status with Chrome ready and nothing playing.
const SYSTEM = { browser: { captureImpaired: false, connected: true, pageCount: 1 }, memory: 412, streams: { active: 0, limit: 10 }, uptime: 600 };

describe("an upgrade's owed restart", () => {

  test("names the installed upgrade on the System card, in What's new and at Check, and offers it no second time", async () => {

    await using ctx = await openLandingPage();
    const running = getPackageVersion();

    // The update check runs under a double of the network: the registry answers the newer release, and the changelog carries the notes of the newer release
    // and of the running one, so neither the check nor What's new reaches the network. Check's route asks the registry again, so its press runs under the
    // double too. The page's own fetch is happy-dom's, which the double leaves alone.
    const changelog = "## " + LATEST + " (2026-01-02)\n\n* The newer release's change.\n\n## " + running + " (2026-01-01)\n\n* The running release's change.\n";

    mock.method(globalThis, "fetch", async (url: string | URL): Promise<Response> => String(url).includes("registry.npmjs.org") ?
      Response.json({ "dist-tags": { latest: LATEST } }) : new Response(changelog));

    try {

      await checkForUpdates(running, true);

      assert.equal(refreshOverviewFacts().update, LATEST, "precondition: the update check recorded the newer release, which the facts offer");

      // The upgrade's mark tells the open pages through the facts, which the row hands the page as the status stream's snapshot would carry them.
      markUpgradeRestartOwed();
      ctx.evaluate("window.harnessDispatch('snapshot', " + JSON.stringify({ loginChecks: [], overviewFacts: refreshOverviewFacts(), streams: [], system: SYSTEM }) +
        ")");

      assert.ok(ctx.document.getElementById("overview-attention-upgrade"), "precondition: Needs attention asks for the restart");
      assert.equal(ctx.evaluate("document.querySelectorAll('#header-fact-chips .header-chip-update').length"), 0, "the bar shows no Update chip");
      assert.equal(ctx.evaluate("document.querySelectorAll('.overview-attention-update').length"), 0, "Needs attention shows no update row");
      assert.match(ctx.document.querySelector("#overview-system")?.textContent ?? "", /Upgrade installed, restart needed/,
        "the System card's Updates line says the upgrade is installed and needs a restart");

      ctx.evaluate("document.querySelector('#overview-system [data-click-action=\"open-changelog-modal\"]').click()");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, "changelog-modal"), true, "precondition: the System card's What's new opens");
      assert.equal(ctx.document.querySelector("#changelog-modal .changelog-title")?.textContent, "What's new in v" + LATEST,
        "What's new names the installed release");
      assert.equal(ctx.document.querySelector("#changelog-modal .changelog-content")?.textContent, "The newer release's change.", "with its notes");
      assert.equal(ctx.evaluate("document.getElementById('changelog-upgrade-btn').hidden"), true, "and offers no Upgrade");

      ctx.evaluate("document.querySelector('#changelog-modal .wizard-close').click(); document.querySelector('.version-check').click();");
      await ctx.flushAsync();
    } finally {

      mock.restoreAll();
    }

    assert.deepEqual(settled(ctx).toasts, [{ text: UPGRADE_INSTALLED_SENTENCE, type: "info" }], "Check says the upgrade is installed");
  });
});
