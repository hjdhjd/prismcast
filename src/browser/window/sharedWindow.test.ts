/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sharedWindow.test.ts: Unit tests for browser/window/sharedWindow.ts, PrismCast's shared Chrome window. The unit tests here cover:
 *
 *   - noteSharedWindow / resolveSharedWindow (the shared window's recorded identity, read through the capture extension, and the window answer the
 *     tabs.ts module is given so a tab lands in that window)
 *   - createDiscoveryPage (the guide page opened as a shared-window tab and presented, driven through a recording stand-in for the injected open)
 *   - the window sync, the shared window's renewal and the resting tab's successor on an installed adapter
 */

import type { Browser, Page } from "puppeteer-core";
import { LOG, getStreamContext, runWithStreamContext, setGracefulShutdown } from "../../utils/index.ts";
import { SHARED_WINDOW_TOPOLOGY, createDiscoveryPage, noteSharedWindow, resolveSharedWindow, syncWindowVisibility } from "./sharedWindow.ts";
import type { WindowPageStub, WindowWorld } from "./sharedWindow.helpers.ts";
import { after, before, describe, test } from "node:test";
import { clearLoginState, setLoginDeps, startLoginMode } from "./loginMode.ts";
import { firstOf, makeCaptureBrowserDouble } from "../../testing.helpers.ts";
import { getBrowserInstance, installBrowserAdapter, restartBrowserIfImpairedAndIdle } from "../chrome/browserAccess.ts";
import { makeAdapterWorld, until } from "../chrome/browserAdapter.helpers.ts";
import { makeRenewingBrowser, makeTopologyBrowser, makeWindowPage, makeWindowWorld } from "./sharedWindow.helpers.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { openLoginPage, prepareLoginPage } from "./loginTab.ts";
import type { OpenSharedWindowTabContext } from "./tabs.ts";
import type { SharedWindowDeps } from "./sharedWindow.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../../config/paths.ts";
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

// The creator's collaborators and what each recorded. See makeCreatorWorld.
interface CreatorWorld {

  browser: Browser;

  // Every call the injected open received, in order: the browser it was handed and the context it was asked to open with.
  calls: { browser: Browser; context: OpenSharedWindowTabContext }[];

  // The options of every page created on the browser directly, which a creator opening through the injected open never does.
  directCreations: unknown[];

  open: (browser: Browser, context: OpenSharedWindowTabContext) => Promise<Page>;

  // The doubles behind the pages the injected open handed back, in order.
  opened: WindowPageStub[];
}

/**
 * Builds the creator's collaborators: a stand-in for the injected open that hands back a fresh page double on every call and records what the call was given, and
 * a browser double that records any page created on it directly.
 * @param pageOptions - What every page the injected open hands back is built with, for a row that needs the page to behave a particular way.
 * @returns The browser double, the injected open, and what each of them recorded.
 */
function makeCreatorWorld(pageOptions?: Parameters<typeof makeWindowPage>[0]): CreatorWorld {

  const world: CreatorWorld = {

    browser: {

      newPage: async (options?: unknown): Promise<Page> => {

        world.directCreations.push(options);

        return makeWindowPage().page;
      }
    } as unknown as Browser,
    calls: [],
    directCreations: [],
    open: async (browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      world.calls.push({ browser, context });

      const stub = makeWindowPage(pageOptions);

      world.opened.push(stub);

      return stub.page;
    },
    opened: []
  };

  return world;
}

/* The identity is a WeakMap keyed on the browser, so every row here builds its own browser double and its own window world: one row's recorded window can never
 * be another's, and there is nothing to reset between them. None of these browsers is the published one, so no reinstatement opens anything for them.
 */
describe("noteSharedWindow and resolveSharedWindow", () => {

  test("records the window the capture extension lists the resting tab in, and answers it while the extension lists it", async () => {

    // The open lands each tab in the window this answers, so a window the user opened beside it is never the answer, however its tabs are listed.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([ world.tab(11), resting ]);

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), 7, "the window the extension lists the resting tab in is the answer");
  });

  test("answers the recorded window while the extension lists it, whatever Puppeteer's page list holds", async () => {

    /* Puppeteer can stop listing a tab Chrome still holds, so a window read through its page list reads as empty while it stands. The extension's list is the one
     * the answer is read from: here Puppeteer lists no page at all, then only a page of the window the user opened.
     */
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const elsewhere = world.tab(11);
    const browser = makeTopologyBrowser([]);

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), 7, "with no page listed, the recorded window is still the answer");

    makeTopologyBrowser([elsewhere], browser);

    assert.equal(await resolveSharedWindow(browser), 7, "and with only another window's page listed");
  });

  test("reads the windows afresh at every resolve, so a window that closes is not the answer at the next one", async () => {

    // A user can close or empty the window at any time and nothing says so, so an answer kept from an earlier read would name a window that is gone.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([resting]);

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), 7, "the window is the answer while it stands");

    world.move(resting, 11);

    assert.equal(await resolveSharedWindow(browser), undefined, "and once its last tab is dragged out it is not, nothing opening for a browser not published");
  });

  test("keeps the resting tab when the windows cannot be read, and records the window from that tab at the next resolve that can", async () => {

    // A browser left with no page stops answering, so the launch keeps its tab whatever the read answers, and the identity follows once the windows can be read.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([resting]);

    world.failReads = true;

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(resting.closeListeners.length, 1, "the tab is kept though its window could not be read");
    assert.equal(await resolveSharedWindow(browser), undefined, "and while the windows cannot be read there is no window to answer");

    world.failReads = false;

    assert.equal(await resolveSharedWindow(browser), 7, "the next resolve that can read them records the tab's window and answers it");
  });

  test("records nothing when the extension lists no tab for the page the identity is read from", async () => {

    // An identity recorded from a reading that never happened would land every tab in a window nobody named, so a page the extension cannot name records nothing.
    const world = makeWindowWorld();
    const unlisted = makeWindowPage();
    const browser = makeTopologyBrowser([ unlisted, world.tab(11) ]);

    await noteSharedWindow(browser, unlisted.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), undefined, "with nothing recorded there is no window to answer, so the open falls back");
  });

  test("opens no window for a browser that is not the published one, though its recorded window is gone", async () => {

    // A shutdown and a restart unpublish the browser before Chrome closes its pages, and a window opened then would land in a browser on its way out.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [resting]);

    await noteSharedWindow(browser, resting.page, world.deps());

    world.move(resting, 11);

    assert.equal(await resolveSharedWindow(browser), undefined, "no window comes back");
    assert.deepEqual(creations, [], "and no window is opened");
  });
});

describe("createDiscoveryPage", () => {

  test("opens the page through the tabs.ts module's open with the shared-window topology, and creates no page on the browser itself", async () => {

    /* The creation contract in one row. The injected open is what places the tab in the shared window, and it cannot do that without the topology answers this
     * module owns, so the row reads the very record the capture page opens with rather than a pair that merely behaves alike. A page created on the browser
     * directly would land wherever Chrome placed it, which is why the browser double records its own creations.
     */
    const { browser, calls, directCreations, open, opened } = makeCreatorWorld();

    const page = await createDiscoveryPage(browser, open);

    assert.equal(calls.length, 1, "the injected open is asked exactly once");

    const call = firstOf(calls, "open call");

    assert.equal(call.browser, browser, "for the browser the creator was handed");
    assert.deepEqual(call.context, { deps: SHARED_WINDOW_TOPOLOGY }, "with the topology alone, so the open runs on its own ceiling and clock");
    assert.equal(call.context.deps, SHARED_WINDOW_TOPOLOGY, "and the topology is the one shared record rather than a copy of it");
    assert.equal(SHARED_WINDOW_TOPOLOGY.resolveWindow, resolveSharedWindow, "whose window answer is this module's resolver");
    assert.deepEqual(directCreations, [], "no page is created on the browser directly");
    assert.equal(page, firstOf(opened, "opened page").page, "the opened page is what comes back");
  });

  test("presents the page it opens as visible and focused", async () => {

    /* A background tab of the minimized shared window is a document Chrome does not present on its own, and every wait a walk makes - a visible selector, a
     * condition polled from inside the page - needs a presented document to make progress. Presenting the page is what buys those waits. The mechanism is
     * Puppeteer's own page method, so what the row observes is the flag the creator handed it, not protocol traffic.
     */
    const { browser, open, opened } = makeCreatorWorld();

    await createDiscoveryPage(browser, open);

    const discovery = firstOf(opened, "opened page");

    assert.deepEqual(discovery.focusEmulations, [true], "the opened page is presented once, with the emulation turned on");
    assert.equal(discovery.closeCalls, 0, "a page that accepted the emulation is handed back rather than closed");
  });

  test("closes the page it opened when the emulation is refused, and fails with the refusal", async () => {

    /* A page that will not be presented is one no walk can use, and nothing else holds it at this point: the caller never receives it and the managed-page
     * sweep has never seen it. So the creator closes it, which closes its tab, and lets the refusal through as it stands.
     */
    const focusEmulationError = new Error("Focus emulation refused.");
    const { browser, open, opened } = makeCreatorWorld({ focusEmulationError });

    await assert.rejects(createDiscoveryPage(browser, open), (error: unknown) => error === focusEmulationError,
      "the creation fails with the refusal itself rather than a wrapping of it");

    const discovery = firstOf(opened, "opened page");

    assert.equal(discovery.closeCalls, 1, "the page the creator opened is closed exactly once");
  });
});

/* The slot has no uninstall, so this describe stays below every describe whose rows read the facades uninstalled: the adapter it installs before its rows stays
 * installed for the rest of the process. Each row here reads the facades through that one adapter.
 */
describe("the shared window and the window sync over an installed adapter", () => {

  const installed = makeAdapterWorld([makeCaptureBrowserDouble()]);

  before(() => {

    installBrowserAdapter(installed.adapter);
  });

  test("answers the window a closed resting tab's renewal opens when no window was recorded, rather than none", async () => {

    /* A launch whose record failed leaves the browser with no window recorded, and its resting tab's close then renews one. A resolve landing meanwhile joins that
     * renewal, so the open asking lands its tab in the window being opened rather than as a plain page beside it. The row runs before any row here records a
     * window for the published browser, and its first assertion reads that precondition.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    world.failReads = true;

    await noteSharedWindow(browser, resting.page, world.deps());

    world.failReads = false;

    const reads = world.reads;

    world.close(resting);

    await until(() => creations.length === 1, "the renewal's create");

    assert.equal(world.reads, reads, "precondition: with no window recorded, the renewal begins without reading the windows");

    const resolving = resolveSharedWindow(browser);

    hold.resolve();

    assert.equal(await resolving, world.windowOf(firstOf(created, "the renewal's tab")), "the resolve answers the window the renewal opened");
    assert.equal(creations.length, 1, "and opens nothing more");
  });

  test("the window sync minimizes the recorded window by its id through the capture extension, and commands no other window", async () => {

    // A command names the window by the id this process recorded, so the window the user opened beside it is never moved, whichever pages Puppeteer lists.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([ world.tab(11), resting ], firstOf(installed.doubles).browser);

    world.windows.set(11, "normal");

    await noteSharedWindow(browser, resting.page, world.deps());
    await syncWindowVisibility();

    assert.deepEqual(world.commands, ["minimized:7"], "the pass minimized the recorded window and commanded no other");
    assert.equal(world.windows.get(11), "normal", "and the window the user opened is left as it was");
  });

  test("the window sync minimizes the recorded window though Puppeteer lists no page in it, opening no page to carry the pass", async () => {

    // The command needs no page in the window, so a window whose tabs Puppeteer has stopped listing is still minimized, and nothing is created to carry it.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());
    await syncWindowVisibility();

    assert.deepEqual(world.commands, ["minimized:7"], "the pass minimized the recorded window");
    assert.deepEqual(creations, [], "and created no page");
  });

  test("the window sync commands no other window and opens nothing when the recorded window has closed", async () => {

    // The extension refuses a command to a window it does not list, which ends the pass, and the window the tab was dragged into is the user's.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [resting], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.move(resting, 11);

    await syncWindowVisibility();

    assert.deepEqual(world.commands, ["minimized:7"], "the one command named the recorded window");
    assert.equal(world.windows.get(11), "normal", "the window the tab was dragged into is left as it was");
    assert.deepEqual(creations, [], "and nothing was opened");
  });

  test("renews no window while the extension lists a tab in the recorded window, whatever Puppeteer's page list holds", async () => {

    /* The kept tab closed beside a tab Puppeteer has stopped listing, and the kept tab dragged out of the window beside one: in each the extension still lists the
     * recorded window, so the close gets one successor in it and nothing renews, where a window read through Puppeteer's page list would read as gone. The
     * successor's open stands in for the real one and lists its tab in the window it is told to open in.
     */
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const opens: (number | undefined)[] = [];

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      const windowId = await context.deps.resolveWindow(target);

      opens.push(windowId);

      return world.tab(windowId ?? 0).page;
    };

    const closing = world.tab(7);

    world.tab(7);

    const { browser, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, closing.page, world.deps(open));

    world.close(closing);

    await until(() => opens.length === 1, "the successor's open");

    assert.equal(await resolveSharedWindow(browser), 7, "a resolve answers the recorded window");
    assert.deepEqual(opens, [7], "the close opened one successor, in the recorded window");

    const dragged = world.tab(7);

    world.tab(7);
    makeTopologyBrowser([], browser);

    await noteSharedWindow(browser, dragged.page, world.deps(open));

    world.move(dragged, 11);
    makeTopologyBrowser([dragged], browser);

    assert.equal(await resolveSharedWindow(browser), 7, "with the kept tab dragged out and Puppeteer listing only it, the recorded window is still the answer");
    assert.deepEqual(creations, [], "and no window was renewed at all");
  });

  test("opens a minimized background window of its own and records it once the extension does not list the recorded window", async () => {

    /* The recorded window is gone once the extension's list does not carry it, which is what a shared window emptied beside a window the user opened leaves
     * behind. The other window is passed over rather than adopted, and the window opened in the shared one's place is the one recorded.
     */
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [world.tab(11)], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);

    const renewed = await resolveSharedWindow(browser);

    assert.equal(renewed, world.windowOf(firstOf(created, "the renewal's resting tab")), "the new window is the answer");
    assert.notEqual(renewed, 11, "rather than the window the user opened");
    assert.deepEqual(creations, [{ background: true, type: "window", windowBounds: { windowState: "minimized" } }], "opened as a minimized background window");
    assert.equal(await resolveSharedWindow(browser), renewed, "a later resolve answers the new window");
    assert.equal(creations.length, 1, "and opens nothing more");
  });

  test("opens no window while the windows cannot be read", async () => {

    // A window that could not be read may still be the shared one, and a second window opened beside it would split the tabs.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [resting], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.failReads = true;

    assert.equal(await resolveSharedWindow(browser), undefined, "no window is answered");
    assert.deepEqual(creations, [], "and nothing is opened");
  });

  test("opens one window for resolves that find the shared window gone side by side", async () => {

    // Opens run side by side, so a burst landing after the window closed would otherwise open a window apiece.
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);

    const resolves = [ resolveSharedWindow(browser), resolveSharedWindow(browser), resolveSharedWindow(browser) ];

    await until(() => creations.length > 0, "the renewal's creation to begin");

    hold.resolve();

    const windows = await Promise.all(resolves);
    const renewed = world.windowOf(firstOf(created, "the renewal's resting tab"));

    assert.equal(creations.length, 1, "one window is opened");
    assert.deepEqual(windows, [ renewed, renewed, renewed ], "and every resolve answers it");
  });

  test("takes the window an earlier renewal opened when a resolve found the shared window gone while that renewal was landing", async () => {

    /* The second resolve reads the windows before the first one's renewal lands and is answered after it, so it finds the window it knew gone with the renewal
     * already settled. The reinstatement it starts reads the windows again before opening anything, and finds the window the first one opened.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const reading = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);
    world.holds.set(world.reads + 1, reading.promise);

    const late = resolveSharedWindow(browser);
    const first = await resolveSharedWindow(browser);

    reading.resolve();

    assert.equal(await late, first, "the late resolve takes the window the first one opened");
    assert.equal(first, world.windowOf(firstOf(created, "the renewal's resting tab")), "which is the renewal's window");
    assert.equal(creations.length, 1, "and only one window is opened");
  });

  test("keeps a renewal's tab whose window cannot be read and drops the closed window's id, recording that window at the next resolve that can", async () => {

    /* A browser left with no page stops answering, so a renewal keeps its tab as the launch does whatever the read answers, and drops the closed window's id, so
     * no pass commands a window that is gone. A resolve that still cannot read the windows answers none and opens nothing more, and the next one that can records
     * the window from the kept tab.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.close(resting);

    await until(() => creations.length === 1, "the renewal's create");

    world.failReads = true;
    hold.resolve();

    await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");

    const renewal = firstOf(created, "the renewal's tab");

    assert.notEqual(world.windowOf(renewal), undefined, "precondition: the renewal's tab sits in a window the extension lists");
    assert.equal(renewal.closeCalls, 0, "the tab whose window could not be read is not closed");
    assert.equal(renewal.closeListeners.length, 1, "and is kept as the resting tab");

    await immediate();

    assert.equal(await resolveSharedWindow(browser), undefined, "a resolve that cannot read the windows answers no window");
    assert.equal(creations.length, 1, "and opens nothing more");

    world.failReads = false;

    await syncWindowVisibility();

    assert.deepEqual(world.commands, [], "a pass commands nothing, with no window recorded");
    assert.equal(await resolveSharedWindow(browser), world.windowOf(renewal), "the next resolve that can read records the renewal's window and answers it");
    assert.equal(creations.length, 1, "with one window opened in all");
  });

  test("opens no second window for a resolve that read the shared window gone before a renewal whose read failed dropped its id", async () => {

    /* The late resolve reads the windows while the renewal is under way and is answered once its record has failed, the closed window's id dropped and
     * the renewal's tab kept. The reinstatement it starts finds no window recorded beside a standing resting tab and renews nothing, since a second window would
     * leave the renewal's window open, unrecorded and never commanded, and the next resolve records the renewal's window from the tab it kept.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.close(resting);

    await until(() => creations.length === 1, "the renewal's create");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const lateRead = Promise.withResolvers<void>();
    const lateReadOrdinal = world.reads + 1;

    world.holds.set(lateReadOrdinal, lateRead.promise);

    const late = resolveSharedWindow(browser);

    await until(() => world.reads === lateReadOrdinal, "the late resolve's read of the windows");

    world.failReads = true;
    hold.resolve();

    await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");
    await immediate();

    const renewal = firstOf(created, "the renewal's tab");

    world.failReads = false;
    lateRead.resolve();

    assert.equal(await late, undefined, "the late resolve answers no window");
    assert.equal(creations.length, 1, "and opens no second window");
    assert.equal(await resolveSharedWindow(browser), world.windowOf(renewal), "the next resolve records the renewal's window from the tab it kept and answers it");
    assert.equal(creations.length, 1, "with one window opened in all");
  });

  test("answers no window for a resolve that found the shared window gone once the reinstatement it waits on cannot read the windows", async () => {

    /* The reinstatement the resolve starts cannot read the windows, so it renews nothing, the recorded window possibly still standing. The id still recorded names
     * the window that resolve read gone, so the resolve is answered no window and its open lapses into a plain page at once, rather than creating into a window
     * that closed.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.move(resting, 11);

    const reinstatementRead = world.reads + 2;

    world.holds.set(reinstatementRead, hold.promise);

    const resolving = resolveSharedWindow(browser);

    await until(() => world.reads === reinstatementRead, "the reinstatement's read of the windows");

    world.failReads = true;
    hold.resolve();

    assert.equal(await resolving, undefined, "the resolve answers no window");
    assert.deepEqual(creations, [], "and nothing is opened");
  });

  test("opens the window as no stream's work, whichever stream's open finds the shared window gone", async () => {

    // The callers behind the first one join its renewal, so in that stream's context the stream's end would abort the creation for every one of them.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });
    const contexts: (string | undefined)[] = [];
    const newPage = browser.newPage.bind(browser);

    (browser as unknown as { newPage: (options?: unknown) => Promise<Page> }).newPage = async (options?: unknown): Promise<Page> => {

      contexts.push(getStreamContext()?.streamId);

      return newPage(options as never);
    };

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);

    await runWithStreamContext({ streamId: "hbo-1" }, async (): Promise<number | undefined> => resolveSharedWindow(browser));

    assert.deepEqual(contexts, [undefined], "the window is opened under no stream");
  });

  test("renews a window that closed with its resting tab, keeping the new window's tab and opening no successor beside it", async () => {

    // The renewal's tab is itself the resting tab, so a successor opened as well would only be one more tab to close again.
    let opens = 0;

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps(async (): Promise<Page> => {

      opens++;

      return makeWindowPage().page;
    }));

    world.close(resting);

    await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");

    assert.deepEqual(creations, [{ background: true, type: "window", windowBounds: { windowState: "minimized" } }], "one minimized window is opened");
    assert.equal(opens, 0, "and no successor is opened beside its tab");
  });

  /**
   * The rows below share their setup: the extension lists the shared window with a tab of its own beside the kept tab, so a close leaves the window standing and
   * a resolve or a pass renews nothing, and a recording open lists each successor it is asked for in the window it resolves.
   * @param options - What the open does.
   * @param options.failFirst - Whether the first open rejects.
   * @param options.firstClosed - Whether the first page the open hands back reports itself closed.
   * @param options.hold - A promise every open waits on before it answers.
   * @returns The published browser, the window world, the kept tab, and the open with every call it received and the successors it handed back.
   */
  const successorWorld = async (options: { failFirst?: boolean; firstClosed?: boolean; hold?: Promise<void> } = {}): Promise<{ browser: Browser;
    calls: { context: OpenSharedWindowTabContext; streamId: string | undefined; target: Browser }[]; open: SharedWindowDeps["open"]; resting: WindowPageStub;
    successors: WindowPageStub[]; world: WindowWorld; }> => {

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const calls: { context: OpenSharedWindowTabContext; streamId: string | undefined; target: Browser }[] = [];
    const successors: WindowPageStub[] = [];

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      calls.push({ context, streamId: getStreamContext()?.streamId, target });

      await options.hold;

      if(options.failFirst && (calls.length === 1)) {

        throw new Error("The open failed.");
      }

      const successor = world.tab(7, { closed: options.firstClosed && (successors.length === 0) });

      successors.push(successor);

      return successor.page;
    };

    await installed.adapter.acquire("page");

    world.tab(7);

    const browser = makeTopologyBrowser([resting], firstOf(installed.doubles).browser);

    await noteSharedWindow(browser, resting.page, world.deps(open));

    return { browser, calls, open, resting, successors, world };
  };

  test("opens the resting tab's successor through the open when it closes, and keeps the successor in its turn", async () => {

    /* A browser whose last page closes while it stays connected stops answering, so the window keeps a page that outlives every stream. The successor opens through
     * the open, as a capture tab does, and the row's own open stands in for it and records what it was handed.
     */
    const { browser, calls, resting, successors, world } = await successorWorld();

    world.close(resting);

    await until(() => (successors.length === 1) && (firstOf(successors, "the first successor").closeListeners.length === 1), "the first successor to be kept");

    world.close(firstOf(successors, "the first successor"));

    await until(() => successors.length === 2, "the successor's own successor to open");

    assert.deepEqual(calls.map((call) => call.target), [ browser, browser ], "each successor opened for the published browser");
  });

  test("hands the successor's open the window's lookup and a resolver that reads the shared window and reinstates nothing", async () => {

    // The open resolves its window while the reinstatement that made it is still under way, so a resolver that reinstated would bring the open back into that one.
    const { browser, calls, resting, successors, world } = await successorWorld();

    world.close(resting);

    await until(() => (successors.length === 1) && (firstOf(successors, "the successor").closeListeners.length === 1), "the successor to be kept");

    const { getCaptureExtension, resolveWindow } = firstOf(calls, "the successor's open").context.deps;

    setGracefulShutdown(true);

    try {

      world.close(firstOf(successors, "the successor"));
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(getCaptureExtension, world.lookup, "the open reaches the extension the window is read through");
    assert.equal(await resolveWindow(browser), 7, "the resolver answers the shared window");

    await immediate();
    await immediate();

    assert.equal(calls.length, 1, "and opens nothing, though the kept tab has closed");
  });

  test("opens no successor for a browser that is not the published one, or one shutting down", async () => {

    // A shutdown, a restart and a disconnect close every page on purpose, and a successor opened then would land in a browser on its way out.
    const world = makeWindowWorld();
    const browser = firstOf(installed.doubles).browser;
    const other = makeTopologyBrowser([]) as unknown as { connected: boolean };
    const retired = world.tab(7);
    const closing = world.tab(9);
    let opens = 0;

    const open = async (): Promise<Page> => {

      opens++;

      return makeWindowPage().page;
    };

    other.connected = true;

    await installed.adapter.acquire("page");
    await noteSharedWindow(other as unknown as Browser, retired.page, world.deps(open));
    await noteSharedWindow(browser, closing.page, world.deps(open));

    world.close(retired);
    setGracefulShutdown(true);

    try {

      world.close(closing);
      await immediate();
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(opens, 0, "no successor is opened for the browser that is not published or during the shutdown");
  });

  test("keeps no successor or window a reinstatement opened once a shutdown has begun, closing each instead", async () => {

    /* The reinstatement was started for the published browser, and the shutdown began while its open, or its renewal's record of the window it opened, was under
     * way. The renewal runs with its record's read answering and then failing, and its tab is closed whatever the read answers.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const opening = Promise.withResolvers<void>();
    const { calls, resting, successors, world } = await successorWorld({ hold: opening.promise });

    world.close(resting);

    await until(() => calls.length === 1, "the successor's open");

    setGracefulShutdown(true);

    try {

      opening.resolve();

      await until(() => (successors.length === 1) && (firstOf(successors, "the successor").closeCalls === 1), "the successor to be closed");
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(firstOf(successors, "the successor").closeListeners.length, 0, "and the successor is not kept");

    /* Renews the published browser's window with the shutdown begun while the renewal's record waits on its read of the windows, the read after the one that
     * found the window gone, and answers the renewal's tab once it is closed.
     */
    const renewDuringShutdown = async (failing: boolean): Promise<WindowPageStub> => {

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const recording = Promise.withResolvers<void>();
      const renewing = makeWindowWorld();
      const renewed = renewing.tab(7);
      const { created } = makeRenewingBrowser(renewing, [], { browser: firstOf(installed.doubles).browser });

      await noteSharedWindow(firstOf(installed.doubles).browser, renewed.page, renewing.deps());

      const recordRead = renewing.reads + 2;

      renewing.holds.set(recordRead, recording.promise);
      renewing.close(renewed);

      await until(() => renewing.reads === recordRead, "the renewal's record to read the windows");

      setGracefulShutdown(true);

      try {

        renewing.failReads = failing;
        recording.resolve();

        await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeCalls === 1), "the renewal's tab to be closed");
      } finally {

        setGracefulShutdown(false);
      }

      return firstOf(created, "the renewal's tab");
    };

    assert.equal((await renewDuringShutdown(false)).closeListeners.length, 0, "and the renewal's tab is not kept, its window read");
    assert.equal((await renewDuringShutdown(true)).closeListeners.length, 0, "nor when its window could not be read");
  });

  test("opens no successor for a resting tab a newer one stands in for", async () => {

    const { browser, calls, open, world } = await successorWorld();
    const older = world.tab(7);
    const newer = world.tab(7);

    await noteSharedWindow(browser, older.page, world.deps(open));
    await noteSharedWindow(browser, newer.page, world.deps(open));

    world.close(older);
    await immediate();

    assert.deepEqual(calls, [], "the newer tab still stands, so nothing opens");
  });

  test("logs a successor that cannot open at debug and raises nothing", async (t) => {

    const lines: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string): void => { lines.push(message); });

    const { resting, world } = await successorWorld({ failFirst: true });

    world.close(resting);

    await until(() => lines.includes("The resting tab's successor could not be opened: %s."), "the failure's debug line");
  });

  test("logs a window it cannot read at debug when a close starts the reinstatement, and raises nothing", async (t) => {

    // The close's listener starts the reinstatement without waiting on it, so a read that fails has to end there rather than as a rejection nobody handles.
    const lines: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string): void => { lines.push(message); });

    const { resting, world } = await successorWorld();

    world.failReads = true;
    world.close(resting);

    await until(() => lines.includes("PrismCast's browser window could not be read to reinstate it: %s."), "the failure's debug line");
  });

  test("opens the successor of a close refused during a shutdown at the next resolve", async () => {

    // A close refused while the browser was not the published one, before a launch publishes it, is made good the same way.
    const { browser, resting, successors, world } = await successorWorld();

    setGracefulShutdown(true);

    try {

      world.close(resting);
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(successors.length, 0, "precondition: the close opened nothing");

    await resolveSharedWindow(browser);
    await until(() => successors.length === 1, "the next resolve's successor");
  });

  test("opens the successor of a close refused during a shutdown at the next window pass", async () => {

    const { resting, successors, world } = await successorWorld();

    setGracefulShutdown(true);

    try {

      world.close(resting);
    } finally {

      setGracefulShutdown(false);
    }

    await syncWindowVisibility();
    await until(() => successors.length === 1, "the next pass's successor");
  });

  test("opens the successor at the next resolve for a resting tab that reads closed though its close was never heard", async () => {

    // A tab that closes before its listener is attached is never heard closing, and reads as closed when PrismCast next looks.
    const { browser, open, successors, world } = await successorWorld();

    await noteSharedWindow(browser, makeWindowPage({ closed: true }).page, world.deps(open));
    await resolveSharedWindow(browser);
    await until(() => successors.length === 1, "the successor of the tab that closed unheard");
  });

  test("opens the successor again at the next resolve after one whose open failed", async () => {

    const { browser, calls, resting, successors, world } = await successorWorld({ failFirst: true });

    world.close(resting);

    await until(() => calls.length === 1, "the failing open");
    await immediate();
    await resolveSharedWindow(browser);
    await until(() => successors.length === 1, "the retried successor");
  });

  test("opens another successor at once when the one it kept had already closed", async () => {

    // A successor that closes before its listener is attached is never heard closing, so the reinstatement replaces it before it ends.
    const { resting, successors, world } = await successorWorld({ firstClosed: true });

    world.close(resting);

    await until(() => successors.length === 2, "the successor that replaces the closed one");
  });

  test("opens one successor when a resolve finds the resting tab closed while its successor is under way", async () => {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();
    const { browser, calls, resting, successors, world } = await successorWorld({ hold: hold.promise });

    world.close(resting);

    const resolving = resolveSharedWindow(browser);

    hold.resolve();

    await resolving;
    await until(() => successors.length === 1, "the one successor");
    await immediate();

    assert.equal(calls.length, 1, "the resolve joined the successor under way");
  });

  test("opens the successor as no stream's work, whichever stream's look finds the tab closed", async () => {

    const { calls, resting, world } = await successorWorld();

    await runWithStreamContext({ streamId: "hbo-1" }, async (): Promise<void> => {

      world.close(resting);
    });

    await until(() => calls.length === 1, "the successor's open");

    assert.deepEqual(calls.map((call) => call.streamId), [undefined], "the open runs under no stream");
  });

  test("opens one tab for each close of the resting tab through the real open, with its window standing and with it gone", async (t) => {

    /* The successor goes through the tabs.ts module's own open, reaching the window world's extension through the lookup the window was kept with, so the
     * open's resolve, retry and fallback run as they do against Chrome, and a resolve and a window pass landing beside the close join the one reinstatement. A
     * close beside a standing window opens one successor, which the open lands as a plain page here, the world's create landing no tab; a close that takes the
     * window with it opens the window once and no successor.
     */
    let opens = 0;

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      opens++;

      return openSharedWindowTab(target, context);
    };

    t.mock.method(LOG, "warn", (): void => undefined);

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const standing = makeRenewingBrowser(world, [world.tab(7)], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(standing.browser, resting.page, world.deps(open));

    world.close(resting);

    await Promise.all([ resolveSharedWindow(standing.browser), syncWindowVisibility() ]);
    await until(() => (standing.created.length === 1) && (firstOf(standing.created, "the successor").closeListeners.length === 1), "the successor to be kept");

    assert.equal(opens, 1, "the close beside a standing window opens once");
    assert.deepEqual(standing.creations, [{ background: true }], "and that open lands one page");

    const departing = makeWindowWorld();
    const departed = departing.tab(7);
    const gone = makeRenewingBrowser(departing, [], { browser: standing.browser });

    opens = 0;

    await noteSharedWindow(gone.browser, departed.page, departing.deps(open));

    departing.close(departed);

    await Promise.all([ resolveSharedWindow(gone.browser), syncWindowVisibility() ]);
    await until(() => (gone.created.length === 1) && (firstOf(gone.created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");

    assert.equal(opens, 0, "the close that took the window opens nothing");
    assert.deepEqual(gone.creations, [{ background: true, type: "window", windowBounds: { windowState: "minimized" } }], "and opens the window once");
  });

  test("opens the closed resting tab's successor as a plain page at once when the windows cannot be read, keeping Chrome a page after one look", async () => {

    /* A window that could not be read may still stand, so nothing is renewed, and the successor is created as a plain page without the open, for the reason the
     * reinstatement's comment gives. A reinstatement that opened nothing here would leave a browser whose last stream ends with no page, which stops answering.
     */
    let opens = 0;

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      opens++;

      return openSharedWindowTab(target, context);
    };

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [world.tab(7)], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps(open));

    const reads = world.reads;

    world.failReads = true;
    world.close(resting);

    await until(() => (created.length === 1) && (firstOf(created, "the successor").closeListeners.length === 1), "the successor to be kept");

    assert.deepEqual(creations, [{ background: true }], "one plain page is opened, and no window");
    assert.equal(opens, 0, "without the open");
    assert.equal(world.reads, reads + 1, "after one look at the windows");
  });

  test("ends a read of the windows the worker never answers at the look's bound, so the reinstatement waiting on it goes on and clears", async (t) => {

    /* A worker that stops answering holds a read for good, and the look's bound is what ends it, at its last millisecond: without the bound the reinstatement would
     * keep its slot for the life of the browser, so neither this close nor any later one would be given a successor, and a bound cut short would fail every look
     * at a worker that is merely slow. The read the bound ends gets its successor as a plain page, and a later close, the windows answering again, gets its
     * successor through the open. The bound runs on the system clock, which the row's mock timers stand in for once the world is set up.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const never = Promise.withResolvers<void>();
    const { browser, resting, successors, world } = await successorWorld();
    const { created, creations } = makeRenewingBrowser(world, [], { browser });

    t.mock.timers.enable({ apis: ["setTimeout"] });
    world.holds.set(world.reads + 1, never.promise);
    world.close(resting);

    await immediate();

    // The look's bound, WINDOW_LOOK_TIMEOUT_MS, which the module keeps to itself, a millisecond short of its end.
    t.mock.timers.tick(4999);

    await immediate();

    assert.deepEqual(creations, [], "the reinstatement still waits on the read the worker never answers, a millisecond short of the look's bound");

    t.mock.timers.tick(1);

    await until(() => (created.length === 1) && (firstOf(created, "the plain successor").closeListeners.length === 1), "the plain successor once the read ends");

    assert.deepEqual(creations, [{ background: true }], "the successor is created as a plain page");

    world.close(firstOf(created, "the plain successor"));

    await until(() => (successors.length === 1) && (firstOf(successors, "the open's successor").closeListeners.length === 1),
      "a later close's successor through the open, the reinstatement's slot cleared");
  });

  test("the window sync restores the recorded window alone while a login is active, and leaves the user's minimized window as it was", async () => {

    // A restore names the window by the id this process recorded, as a minimize does, so a login brings PrismCast's window on screen and no window of the user's.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([ world.tab(11), resting ], firstOf(installed.doubles).browser);
    const loginPage = { close: async (): Promise<void> => undefined, goto: async (): Promise<null> => null, isClosed: (): boolean => false,
      off: (): void => undefined, on: (): void => undefined } as unknown as Page;

    await noteSharedWindow(browser, resting.page, world.deps());

    setLoginDeps({

      getBrowserInstance: (): Browser => browser,
      openLoginPage: async (): Promise<Page> => loginPage,
      prepareLoginPage: async (): Promise<void> => undefined,
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => undefined,
      syncWindowVisibility
    });

    try {

      assert.deepEqual(await startLoginMode("https://example.test/login"), { success: true }, "precondition: the login is active");
      assert.deepEqual(world.commands, ["normal:7"], "the login's pass restored the recorded window and commanded no other");
      assert.equal(world.windows.get(11), "minimized", "and the user's minimized window is left as it was");
    } finally {

      clearLoginState();
      setLoginDeps({ getBrowserInstance, openLoginPage, prepareLoginPage, restartBrowserIfImpairedAndIdle, syncWindowVisibility });
    }
  });
});

/* Not exercised by any automated suite, because the path below requires Puppeteer/Chrome integration and the integration tier under test/ never launches Chrome:
 *
 * - The window-visibility executor's resolver against a real browser. Its factory takes injected primitives and an injected page resolver, so
 *   windowSync.test.ts drives the whole loop with fakes and only the resolver wired in sharedWindow.ts needs a real browser, past what the installed
 *   adapter's rows here drive over browser doubles.
 */
