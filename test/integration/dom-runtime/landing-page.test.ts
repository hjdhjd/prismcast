/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * landing-page.test.ts: DOM-runtime coverage for the landing page whole, run through its real entry: what every feature's start-up leaves standing once the entry
 * has run (each action id with its handler, each action the page writes naming one, the logos the server drew and the load pass's drawings, the image fallback's
 * sweep of the images the page already holds, the status stream's listeners and its timers), the rows a sort and a tag filter move whole, the status stream's
 * close as the page is left and its one reopen as the browser restores the page, a start-up that throws failing alone, the load notice the tab selection
 * removes, the load guard's one decision at the window's load, and the stored theme read again when the browser restores the page.
 *
 * happy-dom dispatches the window's load itself once its window settles, a timer that runs no sooner than the row's first wait on one, so each load guard row
 * dispatches its own load in the turn its setup ends, before any wait, and the guard, which hears one load, hears the row's. Each guard row stands the page's
 * reload in with a counter, so no row reloads the synthetic page.
 */

import { describe, test } from "node:test";
import { glob, readFile } from "node:fs/promises";
import type { DisposableDomTestContext } from "../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { ACTIONS } = await import("../../../src/routes/kit/clientActions.shared.ts");
const { LOAD_NOTICE_CLASS, LOAD_PENDING_ATTRIBUTE } = await import("../../../src/routes/root/loadNotice.shared.ts");
const { MAIN_TAB_GROUP } = await import("../../../src/routes/root/tabGroups.shared.ts");
const { THEME_CHOICE, THEME_COLOR_MODE_ATTRIBUTE } = await import("../../../src/routes/kit/theme.shared.ts");
const { createDomTestContext, dispatchPageTransition, openLandingPage, setPageHidden } = await import("../../helpers/dom.helpers.ts");
const { clearChannelLogos, getChannelStationId, setChannelLogo } = await import("../../../src/config/channels/logos.ts");
const { postJson } = await import("../../helpers/integration.helpers.ts");

// The page modules under src/webui/, whose sources a row reads beside the served page for the actions they write.
const WEBUI_ROOT = new URL("../../../src/webui/", import.meta.url);

// The session storage key the load guard keeps its mark under, which the guard alone names in the page's code.
const RETRY_MARK = "prismcast-load-retry";

// An entry that starts nothing, so the root element never takes its tab selection, the state of a page whose module files did not run.
const EMPTY_ENTRY = "export const pageController = new AbortController();\n";

// The status stream's event types the page listens for: the server's wire events and the stream's heartbeat.
const STATUS_EVENTS = [ "channelUpdate", "heartbeat", "loginAlert", "loginCheck", "overviewFacts", "snapshot", "streamAdded", "streamHealthChanged",
  "streamRemoved", "systemStatusChanged" ];

/**
 * Reads whether each status stream the page has opened was closed, in the order the page opened them, from the EventSource double's record of every stream.
 * @param ctx - The page.
 * @returns Each status stream's closed flag.
 */
function statusStreams(ctx: DisposableDomTestContext): boolean[] {

  return ctx.evaluateJson("window.harnessStreams.filter((stream) => stream.url === '/streams/status').map((stream) => stream.closed)") as boolean[];
}

/**
 * Stands the page's reload in with a counter, which a row reads as window.harnessReloads.
 * @param ctx - The page.
 */
function countReloads(ctx: DisposableDomTestContext): void {

  ctx.evaluate("window.harnessReloads = 0; Object.defineProperty(window.location, 'reload', { configurable: true, value: () => { window.harnessReloads++; } });");
}

/**
 * Reads what the load guard leaves on the page: the reloads it asked for, its mark and whether the root element still carries its pending attribute.
 * @param ctx - The page.
 * @returns The guard's state.
 */
function guardState(ctx: DisposableDomTestContext): { mark: unknown; pending: boolean; reloads: unknown } {

  return {

    mark: ctx.evaluate("(() => { try { return sessionStorage.getItem(" + JSON.stringify(RETRY_MARK) + "); } catch { return 'unreadable'; } })()"),
    pending: ctx.document.documentElement.hasAttribute(LOAD_PENDING_ATTRIBUTE),
    reloads: ctx.evaluate("window.harnessReloads")
  };
}

/**
 * Files a logo for each channel named under its station, as the logo population files the one Channels DVR gives a station, so the page the server renders next
 * draws it, and clears the logo cache, which the process holds for every row, as the returned disposal runs.
 * @param logos - Each channel's logo address, by the channel's key.
 * @returns The disposal that clears the logos.
 */
function fileStationLogos(logos: Readonly<Record<string, string>>): Disposable {

  for(const [ key, address ] of Object.entries(logos)) {

    const stationId = getChannelStationId(key);

    assert.ok(stationId, "precondition: the catalog gives " + key + " a station ID");
    setChannelLogo(stationId, address);
  }

  return { [Symbol.dispose]: (): void => { clearChannelLogos(); } };
}

/**
 * Opens the landing page with an entry that starts nothing, so the root element carries no tab selection, the guard's reload counted, and runs its entries.
 * @param plant - What the row plants before the entries run.
 * @returns The page, which the caller binds with `await using`.
 */
async function openUnloadedPage(plant?: (ctx: DisposableDomTestContext) => void): Promise<DisposableDomTestContext> {

  const ctx = await createDomTestContext({ standIns: { "webui/landing.ts": EMPTY_ENTRY } });

  countReloads(ctx);
  plant?.(ctx);
  await ctx.runEntryModules();

  return ctx;
}

describe("the landing page whole, once its entry has run", () => {

  test("every action id has a handler once the entry has run", async () => {

    // The dispatcher refuses a second registration of a name, so each id whose registration a probe can still make is one no feature registered.
    await using ctx = await openLandingPage();

    const unregistered = ctx.evaluateJson("(" + JSON.stringify(Object.values(ACTIONS)) + ").filter((id) => { try { window.harnessExports.registerAction(id, () => {}); " +
      "return true; } catch { return false; } })") as string[];

    assert.ok(Object.values(ACTIONS).length > 100, "precondition: the probe reads every action id");
    assert.deepEqual(unregistered, [], "every action id has its handler");
  });

  test("every action the page and its modules write names an action id", async () => {

    /* The page writes an action as a data-<event>-action attribute in its markup, as a setAttribute call or a dataset assignment in a script, and the page modules
     * write it the same ways, so the served page and every page module's source are read for each shape.
     */
    await using ctx = await openLandingPage();

    const entries = (await Array.fromAsync(glob("**/*.ts", { cwd: WEBUI_ROOT }))).filter((entry) => !entry.endsWith(".test.ts"));
    const sources = await Promise.all(entries.map(async (entry) => readFile(new URL(entry, WEBUI_ROOT), "utf8")));
    const written = new Set<string>();
    const shapes = [

      /data-(?:click|change|keydown|submit)-action="([^"\\]+)"/g,
      /setAttribute\(\s*['"]data-(?:click|change|keydown|submit)-action['"]\s*,\s*['"]([^'"]+)['"]/g,
      /dataset\.(?:click|change|keydown|submit)Action\s*=\s*['"]([^'"]+)['"]/g
    ];

    for(const text of [ ctx.html, ...sources ]) {

      for(const shape of shapes) {

        for(const [ , action = "" ] of text.matchAll(shape)) {

          written.add(action);
        }
      }
    }

    const ids = new Set<string>(Object.values(ACTIONS));

    assert.ok(written.size > 30, "precondition: the page writes many actions; got " + String(written.size));
    assert.deepEqual(Array.from(written).filter((action) => !ids.has(action)).toSorted(), [], "every action written names an action id");
  });

  test("a channel's logo stands in its row as the server drew it before any script runs, and the load draws each service's icon", async () => {

    // A logo reaches the table from the DVR, which the tier has none of, so the row files one under a channel's station before the page is served, and reads
    // the channel's name cell as the page's scripts first meet it.
    using logos = fileStationLogos({ cnn: "/landing-page-logo.png" });

    let served: unknown = null;

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      served = page.evaluate("document.querySelector('#display-row-cnn .channel-name-cell img')?.getAttribute('src') ?? null");
    } });

    assert.equal(served, "/landing-page-logo.png", "the served name cell holds the logo before any script runs");
    assert.equal(ctx.document.querySelectorAll("[data-logo-processed]").length, 0, "no cell carries a mark standing in for whether its logo is drawn");
    assert.ok(ctx.document.querySelectorAll(".provider-display").length > 0, "precondition: the page renders service displays");
    assert.equal(ctx.document.querySelectorAll(".provider-display:not([data-processed])").length, 0, "and every service display is drawn");
  });

  test("the image fallback's start hides a marked image the page already holds whose decode fails, and leaves one whose decode succeeds", async () => {

    /* A logo the server draws can fail before the page's entry runs, its error gone before the fallback's listener stands, so the start sweeps the marked images
     * the page holds. The tier gives every image complete with a natural width of zero and a decode() that resolves, so before the entry runs the row plants a
     * marked image whose decode() rejects as a failed image's does, and beside it a marked image left as the tier makes it.
     */
    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      page.evaluate("document.body.insertAdjacentHTML('beforeend', '<span id=\"sweep-failed\"><img src=\"/sweep-failed.png\" alt=\"\" data-img-fallback>" +
        "<span>Failed</span></span><span id=\"sweep-loaded\"><img src=\"/sweep-loaded.png\" alt=\"\" data-img-fallback><span>Loaded</span></span>'); " +
        "document.querySelector('#sweep-failed img').decode = () => Promise.reject(new DOMException('The image cannot be decoded.', 'EncodingError'));");
    } });

    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("[ '#sweep-failed img', '#sweep-loaded img' ].map((selector) => document.querySelector(selector).hidden)"), [ true, false ],
      "the image whose decode fails is hidden, and the one whose decode succeeds is shown");
  });

  test("a sort and a tag filter move each row whole, the logo the server drew in it the same image as before", async () => {

    using logos = fileStationLogos({ ae: "/landing-page-ae.png", cnn: "/landing-page-cnn.png" });

    await using ctx = await openLandingPage();

    // The sort's save reaches the booted server, whose running configuration every later row renders in, so the page's disposal saves back the sort it found.
    const before = ctx.evaluateJson("(() => { const table = document.querySelector('.channel-table'); return { sortDirection: table.getAttribute('data-sort-dir'), " +
      "sortField: table.getAttribute('data-sort-field') }; })()");

    ctx.registerCleanup(async () => {

      await postJson(ctx, "/config/channels/display-prefs", before);
    });

    // Each image's row is read before the moves, so an image a move draws again reads false at the assertion, its row found by the id it was served in.
    ctx.evaluate("window.harnessImages = Array.from(document.querySelectorAll('.channel-name-cell img')).map((image) => ({ image, rowId: image.closest('tr').id }));");

    assert.equal(ctx.evaluate("window.harnessImages.length"), 2, "precondition: each channel with a logo shows its image");

    ctx.evaluate("window.harnessExports.channelTable.sort('key');");
    ctx.evaluate("(() => { const box = document.querySelector('.tag-filter-checkbox[data-tag=\"News\"]'); box.checked = false; " +
      "box.dispatchEvent(new Event('change', { bubbles: true })); })();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessImages.map(({ image, rowId }) => image === document.querySelector('#' + rowId + ' .channel-name-cell img'))"),
      [ true, true ], "each row keeps the image it was served with");
  });

  test("the status stream listens once for each of its event types, and a stream's arrival and removal over it move the page's count", async () => {

    await using ctx = await openLandingPage();

    const listeners = ctx.evaluateJson("Object.fromEntries(Object.entries(window.harnessSseListeners).map(([ type, list ]) => [ type, list.length ]))");

    assert.deepEqual(listeners, Object.fromEntries(STATUS_EVENTS.map((type) => [ type, 1 ])), "the page listens once for each event type");

    // The server's stream opens on its snapshot, which names every stream running, so the page's count is known from it.
    ctx.evaluate("window.harnessDispatch('snapshot', { streams: [], system: { browser: { captureImpaired: false, connected: true }, memory: 0, " +
      "streams: { active: 0, limit: 10 } } });");
    ctx.evaluate("window.harnessDispatch('streamAdded', { clientCount: 0, clients: [], duration: 0, health: 'healthy', id: 'landing-stream', memoryBytes: 0, " +
      "pageReloadsInWindow: 0, recoveryAttempts: 0, startTime: new Date().toISOString(), url: 'https://example.test/watch' });");

    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 1, "an arriving stream is counted");

    ctx.evaluate("window.harnessDispatch('streamRemoved', { id: 'landing-stream' });");

    assert.equal(ctx.evaluate("window.harnessExports.readStreamCount()"), 0, "and a removed one leaves the count");
  });

  test("the one-second tick, the 45-second watchdog and the reconnect on showing the page again are armed", async () => {

    /* The status display arms its tick and its watchdog as intervals, which the loader's recorder holds under their handles, and reconnects when the watchdog
     * finds the stream quiet for 45 seconds and when the page shows again after 30 seconds hidden. Each reconnect opens a new stream, whose listeners the stream
     * double counts, and the row moves the Window's clock rather than waiting.
     */
    await using ctx = await openLandingPage();

    const opened = (): unknown => ctx.evaluate("window.harnessSseListeners.snapshot.length");

    assert.deepEqual(ctx.evaluateJson("Array.from(window.harnessIntervals.values(), ({ delay }) => delay).toSorted((a, b) => a - b)"), [ 1000, 45000 ],
      "the tick and the watchdog are armed");
    assert.equal(opened(), 1, "precondition: the page opened one stream");

    ctx.evaluate("(() => { const now = Date.now; Date.now = () => now() + 46000; " +
      "Array.from(window.harnessIntervals.values()).find(({ delay }) => delay === 45000).callback(); })();");

    assert.equal(opened(), 2, "the watchdog reconnects a stream quiet for 45 seconds");

    setPageHidden(ctx, true);
    ctx.evaluate("(() => { const now = Date.now; Date.now = () => now() + 31000; })();");
    setPageHidden(ctx, false);

    assert.equal(opened(), 3, "and the page reconnects when it shows again after 30 seconds hidden");
  });

  test("a pagehide closes the status stream and a persisted pageshow opens one again", async () => {

    await using ctx = await openLandingPage();

    assert.deepEqual(statusStreams(ctx), [false], "precondition: the page opened one status stream");

    dispatchPageTransition(ctx, "pagehide", true);

    assert.deepEqual(statusStreams(ctx), [true], "the leave closes it");

    dispatchPageTransition(ctx, "pageshow", true);

    assert.deepEqual(statusStreams(ctx), [ true, false ], "the restore opens one stream");
  });

  test("a pageshow that is no restore opens no second status stream", async () => {

    await using ctx = await openLandingPage();

    dispatchPageTransition(ctx, "pageshow", false);

    assert.deepEqual(statusStreams(ctx), [false], "the page holds the one stream its load opened");
  });

  for(const order of [ "the pageshow first", "the visibility change first" ] as const) {

    test("a restore after more than 30 seconds away opens one status stream, " + order, async () => {

      // The row reads the streams from the double's record rather than through harnessDispatch, which reaches a closed stream's listeners too, and runs no
      // interval while the page is left, because a browser freezes a page it keeps. It moves the clock rather than waiting.
      await using ctx = await openLandingPage();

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

      assert.deepEqual(statusStreams(ctx), [ true, false ], "one status stream opened since the leave, and it stands open");
    });
  }

  test("a start-up that throws is reported, and every start-up after it still runs", async () => {

    /* The theme's start-up runs first, so a stand-in that throws there leaves every other start-up to show it ran, and the row watches the report itself. The page
     * loads at a Services tab row's address with a toast queued before a reload, so the row step and the queued toast's start-up each have an effect to show.
     */
    await using ctx = await openLandingPage({

      beforeScripts: (page) => {

        page.evaluate("window.harnessReports = []; window.reportError = (error) => { window.harnessReports.push(String(error.message)); };");
        page.evaluate("sessionStorage.setItem('pendingToast', JSON.stringify({ message: 'Queued before the reload.', type: 'info' }));");
      },
      hash: "#channels/services/direct",
      standIns: { "webui/kit/theme/theme.ts": "export function appliedTheme() { return null; }\nexport function applyTheme() {}\n" +
        "export function themeChoice() { return null; }\nexport function startTheme() { throw new Error(\"The planted start-up failed.\"); }\n" }
    });

    assert.deepEqual(ctx.evaluateJson("window.harnessReports"), ["The planted start-up failed."], "the throw is reported once");
    assert.equal(ctx.document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute), "channels", "the tab selection ran after it");

    /* Each start-up after the throw shows it ran by what it leaves standing: an action it registers, read through the registry, a subtab button its bar marks,
     * which the server renders unmarked, the service icons it draws, which nothing else draws as the page loads, the end of a located Services row's highlight at
     * its animation's end, which nothing else ends, the queued toast it shows, the fill a quality preset's change brings, which its listener alone makes, the
     * state an Advanced section's press stores, which its listener alone keeps, or the address the row step writes back less its row.
     */
    const handled = (action: string): string => "(window.harnessExports.registeredHandler(" + JSON.stringify(action) + ") !== null)";
    const located = "(() => { const row = document.querySelector('#channels-subtab-services .service-row'); row.classList.add('service-row-located'); " +
      "row.dispatchEvent(new Event('animationend', { bubbles: true })); return !row.classList.contains('service-row-located'); })()";
    const toasted = "Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => toast.firstChild.textContent).includes('Queued before the reload.')";
    const presetFilled = "(() => { const [preset] = Object.keys(JSON.parse(document.getElementById('settings-data').text).presets); " +
      "const select = document.getElementById('streaming-qualityPreset'); const field = document.getElementById('streaming-frameRate'); select.value = preset; " +
      "field.value = ''; select.dispatchEvent(new Event('change', { bubbles: true })); return field.value !== ''; })()";
    const sectionStored = "(() => { const section = document.querySelector('.advanced-section'); section.querySelector('summary').click(); " +
      "return JSON.parse(localStorage.getItem('prismcast-advanced-sections') ?? '{}')[section.dataset.section] === true; })()";
    const probes = [ handled(ACTIONS.cycleTheme), handled(ACTIONS.reloadLogs), handled(ACTIONS.switchMainTab),
      "(document.querySelector('.channels-subtab-btn[aria-selected=\"true\"]') !== null)", handled(ACTIONS.deleteUserProfile), handled(ACTIONS.startServiceImport),
      handled(ACTIONS.openWizard), handled(ACTIONS.checkSelectors), handled(ACTIONS.openBrowseModal), handled(ACTIONS.openSetupWizard), handled(ACTIONS.openTagManager),
      "(document.querySelector('.provider-display[data-processed]') !== null)", handled(ACTIONS.showEditForm), handled(ACTIONS.toggleSource),
      handled(ACTIONS.startInlineEdit), handled(ACTIONS.toggleInlineTagDropdown), handled(ACTIONS.toggleChannelHealthPanel), handled(ACTIONS.saveServiceOrder),
      handled(ACTIONS.resetSourceOrders), handled(ACTIONS.saveAutomaticRanking), located, handled(ACTIONS.deleteChannel), handled(ACTIONS.toggleColumn),
      handled(ACTIONS.showAddChannelForm), handled(ACTIONS.useSuggestedUrl), handled(ACTIONS.saveServicesPrompt), sectionStored,
      "(document.querySelector('.subtab-btn[aria-selected=\"true\"]') !== null)", toasted, handled(ACTIONS.endLogin), handled(ACTIONS.resetSetting), presetFilled,
      handled(ACTIONS.submitSettingsForm), handled(ACTIONS.importConfig), handled(ACTIONS.forceRestart), handled(ACTIONS.openChangelogModal),
      handled(ACTIONS.startUpgrade), handled(ACTIONS.toggleStreamDetails), "(window.location.hash === '#channels/services')" ];

    assert.deepEqual(ctx.evaluateJson("[ " + probes.join(", ") + " ]"), [ true, true, true, true, true, true, true, true, true, true, true,
      true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true,
      true, true ], "and so did every start-up after it");
  });

  test("the tab selection removes the load notice once it has recorded the main tab", async () => {

    {

      await using ctx = await createDomTestContext();

      assert.equal(ctx.document.querySelectorAll("." + LOAD_NOTICE_CLASS).length, 1, "precondition: the served page holds the notice");
    }

    await using ctx = await openLandingPage();

    assert.ok(ctx.document.documentElement.hasAttribute(MAIN_TAB_GROUP.attribute), "precondition: the main tab is recorded");
    assert.equal(ctx.document.querySelectorAll("." + LOAD_NOTICE_CLASS).length, 0, "the notice is gone");
  });

  test("a persisted pageshow re-reads the stored theme", async () => {

    /* Another tab's choice can land while the browser holds the page in its back-forward cache, and a restore need not replay its storage event, so the page
     * applies what storage holds when a pageshow says the page was restored. happy-dom's pageshow is a plain Event, so the row defines persisted on the event it
     * dispatches, as the browser's restored page carries it.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("localStorage.setItem(" + JSON.stringify(THEME_CHOICE.storageKey) + ", 'dark');");

    assert.equal(ctx.document.documentElement.getAttribute(THEME_CHOICE.attribute), null, "precondition: no storage event applied the choice");

    dispatchPageTransition(ctx, "pageshow", false);

    assert.equal(ctx.document.documentElement.getAttribute(THEME_CHOICE.attribute), null, "a pageshow of a fresh load reads nothing");

    dispatchPageTransition(ctx, "pageshow", true);

    assert.equal(ctx.document.documentElement.getAttribute(THEME_CHOICE.attribute), "dark", "the restored page carries the stored theme");
  });

  test("the theme control's steps and a choice another tab stores move each theme-color tag's media with the root's attribute", async () => {

    /* Each theme-color tag of the head names its mode. On Auto each applies under its own mode's media query, so an installed app's window follows the operating
     * system, and under a forced mode that mode's tag applies everywhere and every other nowhere. The control steps from Auto through each mode and back to Auto,
     * and a choice another tab stores arrives as a storage event, which happy-dom dispatches as a plain Event, so the row defines its key on the event it
     * dispatches, as the browser's carries it.
     */
    await using ctx = await openLandingPage();

    const read = (): { mode: string | null; tags: Record<string, string | null> } => ({

      mode: ctx.document.documentElement.getAttribute(THEME_CHOICE.attribute),
      tags: Object.fromEntries(Array.from(ctx.document.querySelectorAll("meta[name=\"theme-color\"]"), (tag) => [ tag.getAttribute(THEME_COLOR_MODE_ATTRIBUTE) ?? "",
        tag.getAttribute("media") ]))
    });
    const press = (): void => {

      ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.cycleTheme + "\"]').click();");
    };
    const auto = { mode: null, tags: { dark: "(prefers-color-scheme: dark)", light: "(prefers-color-scheme: light)" } };
    const readings = [read()];

    for(let step = 0; step < (THEME_CHOICE.modes.length + 1); step++) {

      press();
      readings.push(read());
    }

    ctx.evaluate("localStorage.setItem(" + JSON.stringify(THEME_CHOICE.storageKey) + ", 'dark'); const stored = new Event('storage'); " +
      "Object.defineProperty(stored, 'key', { value: " + JSON.stringify(THEME_CHOICE.storageKey) + " }); window.dispatchEvent(stored);");
    readings.push(read());

    assert.deepEqual(readings, [ auto, { mode: "light", tags: { dark: "not all", light: "all" } }, { mode: "dark", tags: { dark: "all", light: "not all" } }, auto,
      { mode: "dark", tags: { dark: "all", light: "not all" } } ], "each tag applies under its own mode's query on Auto, and a forced mode's tag alone applies");
  });
});

describe("the load guard's one decision at the window's load", () => {

  test("with no mark and no tab selection, it sets the mark and reloads once", async () => {

    await using ctx = await openUnloadedPage();

    ctx.window.dispatchEvent(new ctx.window.Event("load"));

    assert.deepEqual(guardState(ctx), { mark: "1", pending: true, reloads: 1 }, "the mark stands and the notice stays held through the reload");
  });

  test("with a mark and the tab selection, it clears the mark and reloads nothing", async () => {

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      countReloads(page);
      page.evaluate("sessionStorage.setItem(" + JSON.stringify(RETRY_MARK) + ", '1');");
    } });

    ctx.window.dispatchEvent(new ctx.window.Event("load"));

    assert.deepEqual(guardState(ctx), { mark: null, pending: false, reloads: 0 }, "a load that succeeds clears the mark and the pending attribute");
  });

  test("with a mark and no tab selection, it clears the mark and the pending attribute and reloads nothing", async () => {

    await using ctx = await openUnloadedPage((page) => {

      page.evaluate("sessionStorage.setItem(" + JSON.stringify(RETRY_MARK) + ", '1');");
    });

    ctx.window.dispatchEvent(new ctx.window.Event("load"));

    assert.deepEqual(guardState(ctx), { mark: null, pending: false, reloads: 0 }, "a second failure leaves the notice to show");
  });

  test("with storage that throws, it reloads nothing and clears the pending attribute", async () => {

    await using ctx = await openUnloadedPage((page) => {

      page.evaluate("Object.defineProperty(window, 'sessionStorage', { configurable: true, get: () => { throw new Error('Storage is disabled.'); } });");
    });

    ctx.window.dispatchEvent(new ctx.window.Event("load"));

    assert.deepEqual(guardState(ctx), { mark: "unreadable", pending: false, reloads: 0 }, "a failure storage cannot remember shows the notice at once");
  });
});
