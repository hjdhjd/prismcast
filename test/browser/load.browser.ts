/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * load.browser.ts: How the pages load in the installed Google Chrome, each from one render-blocking entry in its head. The rows hold every
 * load-time effect in every painted frame of a load, the first paint among them, at each address and in the first visit's and the Services prompt's variants;
 * the debug page's partly enabled group in every frame; the setup wizard a first visit opens; the status stream the page opens; the modules' cache policy; the
 * load notice a page whose module files never load shows at its first paint; the load guard's one reload; a page the browser restores keeping its listeners;
 * the landing page reaching its load at every one of many visits in one tab; and a page restored on Logs opening each of its streams again.
 *
 * A frame is read by a recorder the page takes ahead of every document's own scripts, which reads the page's state at each animation frame. A render-blocking
 * entry holds the frames until it has run, so the recorder's first frame is the first one Chrome paints, which each row asserts against the paint timing.
 */
import { CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP, MAIN_TAB_GROUP } from "../../src/routes/root/tabGroups.shared.ts";
import { EXCLUDED, GROUP } from "../helpers/debug.helpers.ts";
import { describe, test } from "node:test";
import { getCurrentPattern, initDebugFilter } from "../../src/utils/index.ts";
import { openRow, useChrome } from "./browser.helpers.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { CONFIG } from "../../src/config/index.ts";
import type { HTTPRequest } from "puppeteer-core";
import { LOAD_NOTICE_CLASS } from "../../src/routes/root/loadNotice.shared.ts";
import { THEME_CHOICE } from "../../src/routes/theme.shared.ts";
import assert from "node:assert/strict";
import { channelRowId } from "../../src/routes/config/channels/table.shared.ts";
import { postJson } from "../helpers/integration.helpers.ts";

const chrome = useChrome();

// The cache policy and the type every page module answers with.
const IMMUTABLE = "public, max-age=31536000, immutable";
const MODULE_TYPE = "text/javascript; charset=utf-8";

// The pending toast a row seeds, which the page shows as it loads.
const TOAST_MESSAGE = "The seeded toast.";

// The channel a row creates with a logo, whose row's name cell the recorder reads for the logo the server draws.
const LOGO_CHANNEL = "load-logo";

// The frames a recorder reads past a document's load before it settles, which lets every load-time effect and the first reload after the load be read.
const SETTLE_FRAMES = 10;

// The visits of the landing page the repeated-visit row makes in one tab, more than the connections Chrome allows one host, and the time each visit's load is
// given, many times what a load takes.
const LANDING_VISITS = 8;
const VISIT_LOAD_MS = 10000;

// The time a restored page is given to request a stream anew and to read it open, many times what each takes.
const STREAM_OPEN_MS = 10000;

// The browser storage a row seeds before the page's scripts run: the theme, Advanced sections stored open, Show disabled on, the Settings subtab and a
// toast pending from before a reload.
const SEED_LOCAL: Readonly<Record<string, string>> = {

  [CONFIG_SUBTAB_GROUP.storageKey]: "advanced",
  "prismcast-advanced-sections": JSON.stringify({ "hls-output": true, logging: true }),
  "prismcast-show-disabled-channels": "true",
  [THEME_CHOICE.storageKey]: "dark"
};

const SEED_SESSION: Readonly<Record<string, string>> = { pendingToast: JSON.stringify({ message: TOAST_MESSAGE, type: "success" }) };

/**
 * The load-time state of one frame: each effect the page applies as it loads, read as the page shows it.
 */
interface FrameState {

  // The main tab's button marked selected, and the one holding the tab stop.
  readonly ariaMain: string | null;
  readonly tabStop: string | null;

  // The Channels and Settings subtab buttons marked selected.
  readonly ariaChannels: string | null;
  readonly ariaConfig: string | null;

  // The stored-open Advanced sections shown open.
  readonly advanced: number;

  // The Quick Actions boxes not drawn from their counts.
  readonly boxesUndrawn: number;

  // The tab groups' selections on the root element.
  readonly channelsSubtab: string | null;
  readonly configSubtab: string | null;
  readonly mainTab: string | null;

  // The address.
  readonly hash: string;

  // The add form's address hint's display.
  readonly hint: string | null;

  // The name cells of the rows carrying a logo that hold no image, and the service displays not drawn.
  readonly logosUndrawn: number;
  readonly servicesUndrawn: number;

  // Whether the load notice shows.
  readonly notice: boolean;

  // Whether the services prompt and the setup wizard are open, null where the server renders no such dialog.
  readonly prompt: boolean | null;
  readonly wizard: boolean | null;

  // Show disabled: the table showing disabled rows and the toggle checked.
  readonly showDisabled: readonly [ boolean, boolean ] | null;

  // The theme on the root element.
  readonly theme: string | null;

  // Whether the seeded toast shows.
  readonly toast: boolean;
}

/**
 * A load as the recorder holds it: each frame's state with the frame's time, and the first paint's time.
 */
interface Recording {

  readonly firstPaint: number;
  readonly frames: readonly (FrameState & { readonly at: number })[];
}

/**
 * Installs the recorder in every document the row's page loads: it seeds the browser storage, then reads the page's state at each animation frame, and settles
 * SETTLE_FRAMES frames after the document's load. The function runs in the page, so it reads nothing from this module but its arguments.
 * @param row - The row.
 */
async function recordLoads(row: BrowserRow): Promise<void> {

  await row.page.evaluateOnNewDocument((local: Readonly<Record<string, string>>, session: Readonly<Record<string, string>>, toast: string, notice: string,
    attributes: Readonly<Record<"channels" | "config" | "main" | "theme", string>>, settleFrames: number, logoCells: string) => {

    for(const [ key, value ] of Object.entries(local)) {

      localStorage.setItem(key, value);
    }

    for(const [ key, value ] of Object.entries(session)) {

      sessionStorage.setItem(key, value);
    }

    const recording = { frames: [] as unknown[], settled: false };
    let afterLoad = -1;

    Object.defineProperty(window, "harnessRecording", { value: recording });
    window.addEventListener("load", () => { afterLoad = 0; });

    const one = (selector: string): Element | null => document.querySelector(selector);
    const selected = (selector: string, attribute: string): string | null => one(selector + "[aria-selected=\"true\"]")?.getAttribute(attribute) ?? null;
    const open = (selector: string): boolean | null => {

      const dialog = one(selector);

      return (dialog instanceof HTMLDialogElement) ? dialog.open : null;
    };

    const record = (at: number): void => {

      const root = document.documentElement;
      const boxes = Array.from(document.querySelectorAll<HTMLInputElement>(".scope-toggle, #hdhr-bulk-toggle, .tag-bulk-toggle")).filter((box) => {

        const count = box.closest("label")?.querySelector<HTMLElement>(".quick-action-count");

        if(!count) {

          return false;
        }

        const enabled = Number(count.dataset["enabled"]);
        const total = Number(count.dataset["total"]);

        return (box.checked !== ((total > 0) && (enabled === total))) || (box.indeterminate !== ((enabled > 0) && (enabled < total)));
      });
      const table = one(".channel-table");
      const toggle = one("#show-disabled-toggle");
      const hint = one("#add-predefined-hint");

      recording.frames.push({

        advanced: Array.from(document.querySelectorAll<HTMLDetailsElement>(".advanced-section[data-section=\"logging\"], .advanced-section[data-section=\"hls-output\"]"))
          .filter((section) => section.open).length,
        ariaChannels: selected(".channels-subtab-btn", "data-channels-subtab"),
        ariaConfig: selected(".subtab-btn", "data-subtab"),
        ariaMain: selected(".tab-btn", "data-category"),
        at,
        boxesUndrawn: boxes.length,
        channelsSubtab: root.getAttribute(attributes.channels),
        configSubtab: root.getAttribute(attributes.config),
        hash: location.hash,
        hint: (hint instanceof HTMLElement) ? getComputedStyle(hint).display : null,
        logosUndrawn: Array.from(document.querySelectorAll(logoCells)).filter((cell) => !cell.querySelector("img")).length,
        mainTab: root.getAttribute(attributes.main),
        notice: Array.from(document.querySelectorAll("." + notice)).some((element) => element.checkVisibility()),
        prompt: open("#services-prompt"),
        servicesUndrawn: document.querySelectorAll(".provider-display:not([data-processed])").length,
        showDisabled: (table && (toggle instanceof HTMLInputElement)) ? [ !table.classList.contains("hide-disabled"), toggle.checked ] : null,
        tabStop: one(".tab-btn[tabindex=\"0\"]")?.getAttribute("data-category") ?? null,
        theme: root.getAttribute(attributes.theme),
        toast: Array.from(document.querySelectorAll("#toast-container .toast")).some((element) => element.textContent.includes(toast)),
        wizard: open("#setup-modal")
      });

      if(afterLoad >= 0) {

        afterLoad++;
      }

      if(afterLoad >= settleFrames) {

        recording.settled = true;

        return;
      }

      requestAnimationFrame(record);
    };

    requestAnimationFrame(record);
  }, SEED_LOCAL, SEED_SESSION, TOAST_MESSAGE, LOAD_NOTICE_CLASS, { channels: CHANNELS_SUBTAB_GROUP.attribute, config: CONFIG_SUBTAB_GROUP.attribute,
    main: MAIN_TAB_GROUP.attribute, theme: THEME_CHOICE.attribute }, SETTLE_FRAMES, "#" + channelRowId(LOGO_CHANNEL) + " .channel-name-cell");
}

/**
 * Waits for the recording of the document the row's page shows to settle and reads it, with the first paint's time.
 * @param row - The row.
 * @returns The recording.
 */
async function readRecording(row: BrowserRow): Promise<Recording> {

  const handle = await row.page.waitForFunction(() => {

    const recording = (window as unknown as { harnessRecording: { frames: unknown[]; settled: boolean } }).harnessRecording;
    const paint = performance.getEntriesByName("first-paint")[0];

    return (recording.settled && paint) ? { firstPaint: paint.startTime, frames: recording.frames } : null;
  });

  return await handle.jsonValue() as unknown as Recording;
}

/**
 * Asserts a recording holds a frame at or before the first paint, so its frames are the load's painted frames from the first, and returns its last frame, the
 * state after the load, which every frame must already hold.
 * @param recording - The recording.
 * @param what - The load, for the assertion messages.
 * @returns The last frame.
 */
function settledState(recording: Recording, what: string): FrameState {

  const [first] = recording.frames;
  const last = recording.frames.at(-1);

  assert.ok(first && last, "the recorder read frames of " + what);
  assert.ok(first.at <= recording.firstPaint, "the recorder's first frame of " + what + " is the first painted one: frame " + String(first.at) + ", paint " +
    String(recording.firstPaint));

  const { at: _at, ...state } = last;

  return state;
}

/**
 * Lists the frames of a recording whose state differs from the state after the load.
 * @param recording - The recording.
 * @param state - The state after the load.
 * @returns Each differing frame's index and its differences.
 */
function framesDiffering(recording: Recording, state: FrameState): { differs: Record<string, unknown>; frame: number }[] {

  const differing: { differs: Record<string, unknown>; frame: number }[] = [];

  for(const [ index, { at: _at, ...frame } ] of recording.frames.entries()) {

    const differs = Object.fromEntries(Object.entries(frame).filter(([ key, value ]) => JSON.stringify(value) !== JSON.stringify(state[key as keyof FrameState]))
      .map(([ key, value ]) => [ key, { frame: value, settled: state[key as keyof FrameState] } ]));

    if(Object.keys(differs).length > 0) {

      differing.push({ differs, frame: index });
    }
  }

  return differing;
}

/**
 * One load the every-frame row reads: the page's variant, its address, and the tab groups' selections and the dialogs open after it.
 */
interface EveryFrameLoad {

  readonly address: string;
  readonly channelsSubtab: string;
  readonly hash: string;
  readonly mainTab: string;
  readonly prompt: boolean | null;
  readonly variant: "first visit" | "seeded" | "Services prompt";
  readonly wizard: boolean;
}

// A first visit's wizard stands in the Channels tab, so a first visit at the Overview leaves it closed until that tab shows, while the Services prompt stands at
// page level and opens over any tab.
const EVERY_FRAME_LOADS: readonly EveryFrameLoad[] = [

  { address: "/", channelsSubtab: "channels", hash: "#overview", mainTab: "overview", prompt: null, variant: "seeded", wizard: false },
  { address: "/#channels", channelsSubtab: "channels", hash: "#channels/channels", mainTab: "channels", prompt: null, variant: "seeded", wizard: false },
  { address: "/#channels/services", channelsSubtab: "services", hash: "#channels/services", mainTab: "channels", prompt: null, variant: "seeded", wizard: false },
  { address: "/#config", channelsSubtab: "channels", hash: "#config/advanced", mainTab: "config", prompt: null, variant: "seeded", wizard: false },
  { address: "/#logs", channelsSubtab: "channels", hash: "#logs", mainTab: "logs", prompt: null, variant: "seeded", wizard: false },
  { address: "/", channelsSubtab: "channels", hash: "#overview", mainTab: "overview", prompt: null, variant: "first visit", wizard: false },
  { address: "/#channels", channelsSubtab: "channels", hash: "#channels/channels", mainTab: "channels", prompt: null, variant: "first visit", wizard: true },
  { address: "/", channelsSubtab: "channels", hash: "#overview", mainTab: "overview", prompt: true, variant: "Services prompt", wizard: false },
  { address: "/#channels", channelsSubtab: "channels", hash: "#channels/channels", mainTab: "channels", prompt: true, variant: "Services prompt", wizard: false }
];

/**
 * One frame the cross-document recorder reports: its document, told apart by the document's time origin, whether the notice shows, and whether the root
 * carries the main tab selection.
 */
interface ReportedFrame {

  readonly document: number;
  readonly notice: boolean;
  readonly selected: boolean;
}

/**
 * Records every frame of each load a page makes, SETTLE_FRAMES frames past each document's load, reporting each frame's notice and the root's main tab
 * selection through a function the page holds across its documents, so the frames of a document that reloads itself are read too.
 * @param row - The row.
 * @returns The frames in the order they ran, and a wait, taken before the load it waits on, for the first frame from then on that matches a test.
 */
async function recordAcrossReloads(row: BrowserRow): Promise<{
  frames: ReportedFrame[];
  until: (matches: (frame: ReportedFrame) => boolean) => Promise<ReportedFrame>;
}> {

  const frames: ReportedFrame[] = [];
  const waits: { matches: (frame: ReportedFrame) => boolean; resolve: (frame: ReportedFrame) => void }[] = [];

  await row.page.exposeFunction("harnessFrame", (document: number, notice: boolean, selected: boolean): void => {

    const frame = { document, notice, selected };

    frames.push(frame);

    for(const wait of waits.filter(({ matches }) => matches(frame))) {

      waits.splice(waits.indexOf(wait), 1);
      wait.resolve(frame);
    }
  });

  await row.page.evaluateOnNewDocument((notice: string, attribute: string, settleFrames: number) => {

    const document = performance.timeOrigin;
    const report = window as unknown as { harnessFrame: (document: number, notice: boolean, selected: boolean) => Promise<void> };
    let afterLoad = -1;

    window.addEventListener("load", () => { afterLoad = 0; });

    const record = (): void => {

      void report.harnessFrame(document, Array.from(window.document.querySelectorAll("." + notice)).some((element) => element.checkVisibility()),
        window.document.documentElement.hasAttribute(attribute));

      afterLoad = (afterLoad >= 0) ? (afterLoad + 1) : afterLoad;

      if(afterLoad < settleFrames) {

        requestAnimationFrame(record);
      }
    };

    requestAnimationFrame(record);
  }, LOAD_NOTICE_CLASS, MAIN_TAB_GROUP.attribute, SETTLE_FRAMES);

  return {

    frames,
    until: async (matches): Promise<ReportedFrame> => {

      const { promise, resolve } = Promise.withResolvers<ReportedFrame>();

      waits.push({ matches, resolve });

      return promise;
    }
  };
}

/**
 * Counts the documents the row's page loads, by its main frame's navigation requests, from the call until the row ends.
 * @param row - The row.
 * @returns The count so far, read at call time.
 */
function countDocuments(row: BrowserRow): () => number {

  let count = 0;

  row.page.on("request", (request) => {

    if(request.isNavigationRequest() && (request.frame() === row.page.mainFrame())) {

      count++;
    }
  });

  return (): number => count;
}

/**
 * Refuses the row's page every request a test names, letting every other through, and records each address refused.
 * @param row - The row.
 * @param refuses - Whether a request is refused.
 * @returns The addresses refused, in the order they were asked.
 */
async function refuseRequests(row: BrowserRow, refuses: (request: HTTPRequest) => boolean): Promise<string[]> {

  const refused: string[] = [];

  await row.page.setRequestInterception(true);

  row.page.on("request", (request) => {

    if(refuses(request)) {

      refused.push(request.url());
      void request.abort();

      return;
    }

    void request.continue();
  });

  return refused;
}

describe("how the pages load in Chrome", () => {

  for(const load of EVERY_FRAME_LOADS) {

    test("the " + load.variant + " load at " + load.address + " holds each load-time effect in every painted frame, its first paint among them, and paints no " +
      "load notice", async () => {

      await using row = await openRow(chrome(), { unseenWizard: load.variant === "first visit" });

      // A channel carrying a logo, so the table holds a logo row the server draws, and the Services prompt's setting for its variant.
      const created = await postJson(row, "/config/channels", { channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: LOGO_CHANNEL,
        logoUrl: "https://example.test/logo.png", name: "Load Logo", profile: "", stationId: "", tags: "", url: "https://example.test/load-logo" });

      assert.equal(created.body["success"], true, "precondition: the logo channel is created");

      if(load.variant === "Services prompt") {

        CONFIG.channels.servicesUpgrade = "prompt";
      }

      await recordLoads(row);
      await row.load(load.address);

      const recording = await readRecording(row);
      const state = settledState(recording, "the load at " + load.address);

      assert.deepEqual(state, {

        advanced: 2,
        ariaChannels: load.channelsSubtab,
        ariaConfig: "advanced",
        ariaMain: load.mainTab,
        boxesUndrawn: 0,
        channelsSubtab: load.channelsSubtab,
        configSubtab: "advanced",
        hash: load.hash,
        hint: "none",
        logosUndrawn: 0,
        mainTab: load.mainTab,
        notice: false,
        prompt: load.prompt,
        servicesUndrawn: 0,
        showDisabled: [ true, true ],
        tabStop: load.mainTab,
        theme: "dark",
        toast: true,
        wizard: load.wizard
      }, "the load leaves each effect applied, the add form's address hint hidden among them");
      assert.deepEqual(framesDiffering(recording, state), [], "every painted frame already holds the state the load leaves");
    });
  }

  test("no frame of a load shows a partly enabled /debug group without its dash", async () => {

    const original = getCurrentPattern();

    await using row = await openRow(chrome());

    initDebugFilter("*,-" + EXCLUDED);

    try {

      await row.page.evaluateOnNewDocument((id: string, settleFrames: number) => {

        const recording = { frames: [] as { at: number; dash: boolean | null }[], settled: false };
        let afterLoad = -1;

        Object.defineProperty(window, "harnessRecording", { value: recording });
        window.addEventListener("load", () => { afterLoad = 0; });

        const record = (at: number): void => {

          const box = document.getElementById(id);

          recording.frames.push({ at, dash: (box instanceof HTMLInputElement) ? box.indeterminate : null });
          afterLoad = (afterLoad >= 0) ? (afterLoad + 1) : afterLoad;
          recording.settled = afterLoad >= settleFrames;

          if(!recording.settled) {

            requestAnimationFrame(record);
          }
        };

        requestAnimationFrame(record);
      }, "group-" + GROUP, SETTLE_FRAMES);

      await row.load("/debug");
    } finally {

      initDebugFilter(original);
    }

    const handle = await row.page.waitForFunction(() => {

      const recording = (window as unknown as { harnessRecording: { frames: { at: number; dash: boolean | null }[]; settled: boolean } }).harnessRecording;
      const paint = performance.getEntriesByName("first-paint")[0];

      return (recording.settled && paint) ? { firstPaint: paint.startTime, frames: recording.frames } : null;
    });
    const { firstPaint, frames } = await handle.jsonValue() as unknown as { firstPaint: number; frames: { at: number; dash: boolean | null }[] };

    assert.ok((frames[0]?.at ?? Infinity) <= firstPaint, "the recorder's first frame is the first painted one");
    assert.deepEqual(frames.filter(({ dash }) => dash !== true), [], "the partly enabled group shows its dash in every frame");
  });

  test("a first visit opens the setup wizard by itself", async () => {

    await using row = await openRow(chrome(), { unseenWizard: true });

    await row.load("/#channels");

    assert.equal(await row.page.$eval("#setup-modal", (modal) => modal.checkVisibility()), true, "the wizard shows over the Channels tab");
  });

  test("the page opens the status stream and hears its first event", async () => {

    await using row = await openRow(chrome());

    const stream = row.page.waitForResponse((response) => response.url() === row.urlFor("/streams/status"));

    await row.load("/");

    const answer = await stream;

    assert.deepEqual({ status: answer.status(), type: answer.headers()["content-type"] }, { status: 200, type: "text/event-stream" }, "the stream answers");
    await row.page.waitForFunction(() => !(document.getElementById("system-health")?.textContent ?? "Connecting").includes("Connecting"));
  });

  test("each module the landing page loads answers with the immutable policy, and a reload fetches none of them", async () => {

    await using row = await openRow(chrome());

    const answers: { fromCache: boolean; path: string; policy: string; status: number; type: string }[] = [];

    row.page.on("response", (response) => {

      const address = new URL(response.url());

      if((address.origin === row.origin) && address.pathname.startsWith("/static/")) {

        answers.push({ fromCache: response.fromCache(), path: address.pathname.replace(/^\/static\/[^/]+\//, ""), policy: response.headers()["cache-control"] ?? "",
          status: response.status(), type: response.headers()["content-type"] ?? "" });
      }
    });

    await row.load("/");

    const first = answers.splice(0);

    assert.ok(first.some(({ path }) => path === "webui/landing.js") && first.some(({ path }) => path === "webui/loadGuard.js"), "the page loads its entry and guard");
    assert.deepEqual(first.filter(({ fromCache, policy, status, type }) => fromCache || (policy !== IMMUTABLE) || (status !== 200) || (type !== MODULE_TYPE)), [],
      "every module answers from the server with the immutable policy and the module type");

    await row.load("/");

    assert.deepEqual(answers.filter(({ fromCache }) => !fromCache), [], "the reload takes every module from the cache");
  });

  test("a page whose every module file is refused shows the load notice at its first paint with no panel under it, and reloads nothing", async () => {

    await using row = await openRow(chrome());

    const documents = countDocuments(row);
    const refused = await refuseRequests(row, (request) => new URL(request.url()).pathname.startsWith("/static/"));
    const frames = await recordAcrossReloads(row);
    const noticed = frames.until(({ notice }) => notice);

    await row.load("/");
    await noticed;

    const issues = row.ownIssues();
    const panels = await row.page.$$eval(".tab-panel", (list) => list.filter((panel) => panel.checkVisibility()).map((panel) => panel.id));

    assert.ok(refused.length > 0, "precondition: the page asked for its module files");
    assert.equal(frames.frames[0]?.notice, true, "the first painted frame shows the notice");
    assert.deepEqual(panels, [], "with no panel under it");
    assert.equal(documents(), 1, "and the page reloads nothing, its guard's file refused with the rest");
    assert.deepEqual(issues.pageErrors, [], "the page reports no error of its own");
    assert.deepEqual(Array.from(new Set(issues.failedRequests.map(({ url }) => url))).toSorted(), Array.from(new Set(refused)).toSorted(),
      "and the requests that failed are exactly the refused ones");
    assert.deepEqual(issues.consoleErrors.filter(({ url }) => !refused.includes(url)), [], "as are the addresses of its console errors");
  });

  test("a page whose entry is refused on its first load alone reloads once by itself and recovers, painting the load notice in no frame of either load",
    async () => {

      await using row = await openRow(chrome());

      const documents = countDocuments(row);
      let first = true;

      await refuseRequests(row, (request) => {

        if(request.isNavigationRequest() && (documents() > 1)) {

          first = false;
        }

        return first && new URL(request.url()).pathname.endsWith("/webui/landing.js");
      });

      const frames = await recordAcrossReloads(row);
      const recovered = frames.until(({ selected }) => selected);

      await row.load("/");
      await recovered;

      assert.equal(documents(), 2, "the page reloaded itself once");
      assert.deepEqual(frames.frames.filter(({ notice }) => notice), [], "and no frame of either load painted the notice");
      assert.equal(new Set(frames.frames.map(({ document }) => document)).size, 2, "precondition: frames of both loads were read");
    });

  test("a page whose entry is refused on every load reloads once by itself, then shows the notice, and a reload by hand after it makes one more attempt",
    async () => {

      await using row = await openRow(chrome());

      const documents = countDocuments(row);

      await refuseRequests(row, (request) => new URL(request.url()).pathname.endsWith("/webui/landing.js"));

      const frames = await recordAcrossReloads(row);
      const noticed = frames.until(({ notice }) => notice);

      await row.load("/");

      const { document: shown } = await noticed;

      assert.equal(documents(), 2, "one automatic reload came before the notice");

      // The notice shows only once the guard has decided against a reload, so the count read with it is final for the load, and the reload by hand is waited on
      // until a later document shows the notice in turn.
      const noticedAgain = frames.until(({ document, notice }) => notice && (document !== shown));

      await row.page.reload();
      await noticedAgain;

      assert.equal(documents(), 4, "the reload by hand made its own one attempt before the notice");
    });

  test("a page restored by Back keeps its listeners: it takes the theme another page stored, and a tab click shows its panel", async () => {

    await using row = await openRow(chrome());

    await row.page.evaluateOnNewDocument(() => {

      window.addEventListener("pageshow", (event) => {

        Object.defineProperty(window, "harnessRestored", { configurable: true, value: event.persisted });
      });
    });

    await row.load("/");

    assert.equal(await row.page.evaluate((attribute) => document.documentElement.getAttribute(attribute), THEME_CHOICE.attribute), null,
      "precondition: the page loads on Auto");

    await row.page.goto(row.urlFor("/debug"), { waitUntil: "load" });
    await row.page.evaluate((key) => { localStorage.setItem(key, "dark"); }, THEME_CHOICE.storageKey);
    await row.page.goBack({ waitUntil: "load" });

    assert.equal(await row.page.evaluate(() => (window as unknown as { harnessRestored?: boolean }).harnessRestored), true,
      "precondition: the browser restored the page from its back-forward cache");
    assert.equal(await row.page.evaluate((attribute) => document.documentElement.getAttribute(attribute), THEME_CHOICE.attribute), "dark",
      "the restored page carries the theme stored while it was away");

    await row.page.click(".tab-btn[data-category=\"channels\"]");

    assert.deepEqual(await row.page.$$eval(".tab-panel", (list) => list.filter((panel) => panel.checkVisibility()).map((panel) => panel.id)), ["panel-channels"],
      "and a tab click shows its panel");
  });

  test("the landing page visited again and again in one tab, a blank page between visits, reaches its load at every visit", async () => {

    // Each visit leaves the landing page for a blank one, and Chrome may keep the page it leaves in its back-forward cache, where a stream left open would hold one
    // of the few connections Chrome allows the app's host and keep a later visit waiting on one.
    await using row = await openRow(chrome());

    for(let visit = 1; visit <= LANDING_VISITS; visit++) {

      // eslint-disable-next-line no-await-in-loop -- Each visit leaves the page the visit before it loaded.
      await assert.doesNotReject(async () => {

        await row.page.goto(row.urlFor("/"), { timeout: VISIT_LOAD_MS, waitUntil: "load" });
        await row.page.goto("about:blank");
      }, "visit " + String(visit) + " reaches its load within " + String(VISIT_LOAD_MS) + " milliseconds");
    }
  });

  test("a page left on Logs and restored by Back requests each of its streams again and reads Live", async () => {

    await using row = await openRow(chrome());

    await row.page.evaluateOnNewDocument(() => {

      window.addEventListener("pageshow", (event) => {

        Object.defineProperty(window, "harnessRestored", { configurable: true, value: event.persisted });
      });
    });

    // The log viewer reads Live once its stream has opened, and a leave clears what it reads.
    const readsLive = async (): Promise<void> => {

      await row.page.waitForFunction(() => document.getElementById("sse-status")?.textContent.includes("Live") === true, { timeout: STREAM_OPEN_MS });
    };

    await row.load("/#logs");
    await readsLive();
    await row.page.goto(row.urlFor("/debug"), { waitUntil: "load" });

    // Each stream's request is awaited from before the Back, so a request the restore makes as it shows the page is never missed.
    const requested = Promise.all([ "/streams/status", "/logs/stream" ].map(async (path) => row.page.waitForRequest(row.urlFor(path), { timeout: STREAM_OPEN_MS })));

    await row.page.goBack({ waitUntil: "load" });
    await assert.doesNotReject(requested, "the restored page requests each of its streams again");

    assert.equal(await row.page.evaluate(() => (window as unknown as { harnessRestored?: boolean }).harnessRestored), true,
      "precondition: the browser restored the page from its back-forward cache");

    await assert.doesNotReject(readsLive(), "and the log viewer reads Live again");
  });
});
