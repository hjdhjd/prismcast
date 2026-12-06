/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserAccess.test.ts: Unit tests for browser/chrome/browserAccess.ts, the installed adapter's slot and the accessors every other module reads the
 * browser through. The unit tests here cover:
 *
 *   - getChromeVersion (the cached version string accessor)
 *   - getBrowserInstance / getCaptureImpairment / isBrowserConnected (the synchronous status accessors)
 *   - the facades with no adapter installed, and installBrowserAdapter's refusal of a second adapter
 */

import { before, describe, test } from "node:test";
import { closeBrowser, getBrowserInstance, getBrowserPages, getCaptureImpairment, getChromeVersion, getCurrentBrowser, installBrowserAdapter, isBrowserConnected,
  isSavedLoginApprovalOn, noteBrowserCaptureImpaired, noteBrowserCaptureRestored, restartBrowserIfImpairedAndIdle } from "./browserAccess.ts";
import type { Browser } from "puppeteer-core";
import assert from "node:assert/strict";
import { cleanupStalePages } from "../window/managedPages.ts";
import { makeAdapterWorld } from "./browserAdapter.helpers.ts";
import { makeCaptureBrowserDouble } from "../../testing.helpers.ts";

describe("getChromeVersion", () => {

  test("returns null when no browser has been launched in this process", () => {

    // The cached version is set inside launchReadyBrowser() after a successful launch and cleared on disconnect. With no browser launched, it stays null.
    assert.equal(getChromeVersion(), null, "no launched browser -> null version");
  });
});

describe("getBrowserInstance", () => {

  test("returns null when no browser has been launched", () => {

    // Like getChromeVersion, the instance reference is null until a launch completes.
    assert.equal(getBrowserInstance(), null, "no launched browser -> null instance");
  });
});

describe("getCaptureImpairment", () => {

  test("returns null when no browser has been launched", () => {

    // The read derives from the supervisor's ready state, which holds the only place an impairment can live, so with nothing published there is nothing to report.
    assert.equal(getCaptureImpairment(), null, "no launched browser -> no impairment");
  });
});

describe("isBrowserConnected", () => {

  test("returns false when no browser has been launched", () => {

    // The check reads the installed adapter's published browser and returns `!!browser && browser.connected` - both clauses fail when no browser is published.
    assert.equal(isBrowserConnected(), false, "no launched browser -> not connected");
  });
});

describe("the facades with no adapter installed", () => {

  test("getCurrentBrowser rejects by name and closeBrowser resolves, with every read answering as an absent browser", async () => {

    assert.equal(getChromeVersion(), null, "no version");
    assert.equal(getBrowserInstance(), null, "no browser");
    assert.equal(getCaptureImpairment(), null, "no impairment");
    assert.equal(isBrowserConnected(), false, "not connected");
    assert.equal(isSavedLoginApprovalOn(), false, "no saved-login approval");
    assert.deepEqual(await getBrowserPages(), [], "no pages");

    await assert.doesNotReject(cleanupStalePages(0), "the stale-page sweep has nothing to sweep");
    await assert.doesNotReject(closeBrowser(), "a close has nothing to close");
    await assert.doesNotReject(restartBrowserIfImpairedAndIdle(), "a restart has nothing to relaunch");
    await assert.rejects(getCurrentBrowser("page"), /The browser adapter is not installed/, "a launch names the missing installation");
    await assert.rejects(noteBrowserCaptureImpaired({ connected: true } as unknown as Browser, "a verdict"), /The browser adapter is not installed/,
      "and so does a mark");
    assert.equal(noteBrowserCaptureRestored({ connected: true } as unknown as Browser, { reason: "a verdict", since: 0 }), false,
      "while a clear has no mark to clear and declines");
  });
});

/* The slot has no uninstall, so this describe stays below every describe whose rows read the facades uninstalled: the adapter it installs before its rows stays
 * installed for the rest of the process. Each row here reads the facades through that one adapter.
 */
describe("installBrowserAdapter", () => {

  const installed = makeAdapterWorld([makeCaptureBrowserDouble()]);

  before(() => {

    installBrowserAdapter(installed.adapter);
  });

  test("refuses a second adapter, naming the one installation", () => {

    const second = makeAdapterWorld([]);

    assert.throws(() => { installBrowserAdapter(second.adapter); }, /A browser adapter is already installed/, "the second install is refused by name");
    assert.equal(getBrowserInstance(), null, "and the installed adapter, which has launched nothing, answers for the facades");
  });
});

/* Not exercised by any automated suite, because the path below requires Puppeteer/Chrome integration and the integration tier under test/ never launches Chrome:
 *
 * - getBrowserPages (browser.pages() against a real session).
 */
