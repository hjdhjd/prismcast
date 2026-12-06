/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginTab.test.ts: Unit tests for browser/window/loginTab.ts:
 *
 *   - prepareLoginPage (the login tab's preparation, composed from the profile its URL resolves to and that profile's strategy preparer, driven on the page double)
 *   - the login tab's open into the recorded window, and into the renewed window once the recorded one is gone, on an installed adapter
 */

import type { Browser, Page } from "puppeteer-core";
import { after, before, describe, test } from "node:test";
import { firstOf, makeCaptureBrowserDouble, makeFakePage } from "../../testing.helpers.ts";
import { makeRenewingBrowser, makeWindowPage, makeWindowWorld } from "./sharedWindow.helpers.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { noteSharedWindow, syncWindowVisibility } from "./sharedWindow.ts";
import { openLoginPage, prepareLoginPage } from "./loginTab.ts";
import type { FakePage } from "../../testing.helpers.ts";
import type { OpenSharedWindowTabContext } from "./tabs.ts";
import type { WindowPageStub } from "./sharedWindow.helpers.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import { installBrowserAdapter } from "../chrome/browserAccess.ts";
import { makeAdapterWorld } from "../chrome/browserAdapter.helpers.ts";
import { openSharedWindowTab } from "./tabs.ts";
import os from "node:os";
import path from "node:path";

/* The data directory must be initialized before buildLaunchOptions() can resolve the Chrome user-data-dir path (it derives from the data dir via getChromeDataDir).
 * We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is unique per test
 * file via mkdtemp's random suffix.
 */
const tempDataDir = mkdtempSync(path.join(os.tmpdir(), "prismcast-browser-index-test-"));

before(() => {

  initializeDataDir(tempDataDir);
});

// The runner's own hook removes the temp directory once every test in the file has run, so no run leaves it behind.
after(() => {

  rmSync(tempDataDir, { force: true, recursive: true });
});

describe("prepareLoginPage", () => {

  test("prepares a login tab with the preparer of the strategy its URL resolves to, and leaves a tab on a site whose strategy declares none alone", async () => {

    /* Login reaches the preparers only through this composition, so the row drives it as login does: a fresh tab and the URL it is about to load. The Fios
     * strategy declares a preparer that registers its store finder and its document preparation as new-document scripts, Hulu's registers the shared channel
     * name normalizer, and HBO Max's strategy declares none.
     */
    const answering = (): FakePage => makeFakePage({ onEvaluateOnNewDocument: (registration) => { registration.resolve({ identifier: "script" }); } });
    const fios = answering();
    const hulu = answering();
    const hbo = answering();

    await prepareLoginPage(fios.page, "https://tv.verizon.com/watch/home/");
    await prepareLoginPage(hulu.page, "https://www.hulu.com/live");
    await prepareLoginPage(hbo.page, "https://play.hbomax.com/");

    assert.equal(fios.newDocumentScripts.length, 2, "the Fios tab carries its strategy's new-document scripts before it loads");
    assert.equal(fios.newDocumentScripts[1]?.args[1], "tv.verizon.com", "the second being the document preparation, handed the site's host");
    assert.equal(hulu.newDocumentScripts.length, 1, "the Hulu tab carries the shared normalizer its strategy's preparer registers");
    assert.equal(hbo.newDocumentScripts.length, 0, "and a tab on a site whose strategy declares no preparer registers nothing");
  });
});

/* The slot has no uninstall, so this describe stays below every describe whose rows read the facades uninstalled: the adapter it installs before its rows stays
 * installed for the rest of the process. Each row here reads the facades through that one adapter.
 */
describe("the login tab over an installed adapter", () => {

  const installed = makeAdapterWorld([makeCaptureBrowserDouble()]);

  before(() => {

    installBrowserAdapter(installed.adapter);
  });

  test("lands a login's tab selected in the recorded window through the real open, and in the renewed window once the recorded one is gone", async () => {

    /* The login opens through the tabs.ts module's own open with the window answer every stream's open takes, so it lands in the window the window sync
     * brings on screen, selected so that window shows it, and with that window gone it lands in the window the renewal opens. The open reaches the window world's
     * extension through the lookup the row hands it, and the world lands each tab its create names.
     */
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });
    const tabOf = (page: Page): { stub: WindowPageStub; windowId: number } | undefined => Array.from(world.tabs.values()).find((tab) => tab.stub.page === page);

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => openSharedWindowTab(target,
      { ...context, deps: { ...context.deps, getCaptureExtension: world.lookup } });

    world.tab(11);
    world.windows.set(11, "normal");
    world.lands = true;

    await noteSharedWindow(browser, resting.page, world.deps());

    const login = await openLoginPage(browser, open);

    assert.equal(tabOf(login)?.windowId, 7, "the login's tab lands in the recorded window");

    // The login ends, closing its tab, and the resting tab is dragged into the user's window, which leaves the recorded window with no tab, so Chrome closes it.
    world.close(tabOf(login)?.stub ?? makeWindowPage());
    world.move(resting, 11);

    const next = await openLoginPage(browser, open);
    const renewed = world.windowOf(firstOf(created, "the renewal's tab"));

    assert.notEqual(renewed, undefined, "the shared window was renewed");
    assert.equal(tabOf(next)?.windowId, renewed, "and the next login's tab lands in the renewed window");
    assert.deepEqual(world.creates, [ { active: true, windowId: 7 }, { active: true, windowId: renewed } ], "each asked for as its window's selected tab");

    await syncWindowVisibility();

    assert.equal(world.windows.get(11), "normal", "and a pass leaves the user's window as it was");
  });
});
