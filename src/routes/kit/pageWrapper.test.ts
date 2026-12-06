/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageWrapper.test.ts: Unit tests for the page wrapper and the tab markup in pageWrapper.ts, the pure HTML string generators generateTabBar, generateTabPanel and
 * generatePageWrapper, each read for its structure. The page's tab selection and theme choice, which its modules apply before the first paint, are run against
 * addresses and stored choices through a stand-in for the browser's local storage, and the landing and debug pages are rendered through their routes with the sheets
 * they link, so every custom property each page reads is held to a definition.
 */

import { BAR_HEIGHT_PROPERTY, FOOT_HEIGHT_PROPERTY, SAVE_BAR_HEIGHT_PROPERTY } from "../config/vocabulary.shared.ts";
import { MAIN_TAB_BAR, generatePageWrapper, generateTabBar, generateTabPanel } from "./pageWrapper.ts";
import { PAGE_BACKGROUND_TOKEN, generateThemeStyles, themeColorHex } from "./theme.ts";
import { THEME_CHOICE, THEME_COLOR_MODE_ATTRIBUTE } from "./theme.shared.ts";
import { after, before, describe, test } from "node:test";
import type { AddressInfo } from "node:net";
import type { Nullable } from "../../types/index.ts";
import { PAGE_ENTRIES } from "../endpoints/static.ts";
import type { Server } from "node:http";
import type { TabGroup } from "../root/tabGroups.shared.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import express from "express";
import { html } from "../../utils/index.ts";
import { readAddress } from "../../webui/tabs/address.ts";
import { readPageModules } from "../../webui/browserModules.helpers.ts";
import { safeStorageGet } from "../../webui/kit/storage.ts";
import { selectTabs } from "../../webui/tabs/selection.ts";
import { setupDebugEndpoint } from "../endpoints/debug.ts";
import { setupRootEndpoint } from "../root/landing.ts";
import { setupStylesheetEndpoint } from "../endpoints/stylesheet.ts";
import { themeChoice } from "../../webui/kit/theme/theme.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// A main group and a subtab group under its config tab, shaped as the landing page's groups are.
const MAIN_GROUP: TabGroup = { attribute: "data-active-tab", ids: [ "overview", "channels", "config" ], panelPrefix: "panel-", storageKey: "test-tab" };
const SUBTAB_GROUP: TabGroup = { attribute: "data-active-config-subtab", ids: [ "settings", "advanced", "backup" ], panelPrefix: "subtab-", parent: "config",
  storageKey: "test-subtab" };

/**
 * Runs a read of the page's local storage against a stand-in holding the given choices, and puts the process's own storage back after it.
 * @param saved - The saved choices by storage key, or null for storage that throws on every read.
 * @param read - The read.
 * @returns What the read returns.
 */
function withStorage<T>(saved: Nullable<Readonly<Record<string, string>>>, read: () => T): T {

  const original = Object.getOwnPropertyDescriptor(globalThis, "localStorage");

  Object.defineProperty(globalThis, "localStorage", { configurable: true, value: {

    getItem: (key: string): Nullable<string> => {

      if(!saved) {

        throw new Error("Storage is disabled.");
      }

      return saved[key] ?? null;
    }
  } });

  try {

    return read();
  } finally {

    if(original) {

      Object.defineProperty(globalThis, "localStorage", original);
    } else {

      Reflect.deleteProperty(globalThis, "localStorage");
    }
  }
}

/**
 * Runs the page's tab selection against an address, read as the page reads it over a document holding no element the address names, and saved choices, each
 * read through the page's guarded storage read, and returns the root attributes it records.
 * @param options - The address hash, and the saved choices by storage key, or null for storage that throws on every read.
 * @returns Each group's root attribute and the tab it selects.
 */
function runSelection(options: { hash: string; saved: Nullable<Record<string, string>> }): Record<string, string> {

  const groups = [ MAIN_GROUP, SUBTAB_GROUP ];

  return withStorage(options.saved, () => Object.fromEntries(selectTabs(groups, readAddress(groups, options.hash, () => null), safeStorageGet)));
}

/**
 * Reads the mode the page's theme choice forces from a stored choice, read through the page's guarded storage read.
 * @param stored - The stored choice, null for none, or undefined for storage that throws on every read.
 * @returns The mode, or null for Auto.
 */
function storedTheme(stored: Nullable<string> | undefined): Nullable<string> {

  const saved: Nullable<Record<string, string>> = (stored === undefined) ? null : ((stored === null) ? {} : { [THEME_CHOICE.storageKey]: stored });

  return withStorage(saved, () => themeChoice(safeStorageGet(THEME_CHOICE.storageKey)));
}

describe("selectTabs", () => {

  test("takes each group's tab from the address first, a subtab only while the address names its parent tab", () => {

    assert.deepEqual(runSelection({ hash: "#config/backup", saved: { "test-subtab": "advanced", "test-tab": "channels" } }),
      { "data-active-config-subtab": "backup", "data-active-tab": "config" });
  });

  test("falls back to the saved choice when the address names no tab of the group, or one the group does not have", () => {

    assert.deepEqual(runSelection({ hash: "#channels/services", saved: { "test-subtab": "advanced", "test-tab": "overview" } }),
      { "data-active-config-subtab": "advanced", "data-active-tab": "channels" }, "the subtab of another tab leaves the saved subtab");
    assert.deepEqual(runSelection({ hash: "#missing", saved: { "test-subtab": "advanced", "test-tab": "channels" } }),
      { "data-active-config-subtab": "advanced", "data-active-tab": "channels" }, "an unknown tab leaves the saved tab");
  });

  test("falls back to the group's first tab when neither the address nor the saved choice names one of its tabs", () => {

    assert.deepEqual(runSelection({ hash: "", saved: { "test-subtab": "retired", "test-tab": "retired" } }),
      { "data-active-config-subtab": "settings", "data-active-tab": "overview" });
  });

  test("selects from the address and the defaults when storage throws on every read", () => {

    assert.deepEqual(runSelection({ hash: "#channels", saved: null }), { "data-active-config-subtab": "settings", "data-active-tab": "channels" });
  });
});

describe("generateTabBar", () => {

  test("emits an unselected button with category, label, and role, the root element carrying the selection", () => {

    // The main bar's Settings tab, read out of the bar the generator renders.
    const markup = /<button [^>]*data-category="config"[^>]*>[\s\S]*?<\/button>/.exec(generateTabBar(MAIN_TAB_BAR))?.[0] ?? "";

    assert.match(markup, /class="tab-btn"/);
    assert.match(markup, /data-category="config"/);
    assert.match(markup, /role="tab"/);
    assert.match(markup, /id="main-tab-config"/);
    assert.match(markup, /aria-selected="false"/);
    assert.match(markup, /aria-controls="panel-config"/);
    assert.match(markup, /tabindex="-1"/);
    assert.match(markup, />Settings</);
  });

  test("does not escape the label (label is server-controlled, not user input)", () => {

    // The label is markup the caller builds, which the tab holds as it stands, allowing simple HTML in a tab's label if ever needed. Locking the contract.
    const markup = generateTabBar({ ...MAIN_TAB_BAR, tabs: [{ id: "c", label: html("Bold <b>Text</b>") }] });

    assert.match(markup, />Bold <b>Text<\/b></);
  });
});

describe("generateTabPanel", () => {

  test("wraps the content in a tab-panel div with the correct id and no selection of its own, opening with the tab's own label as its title", () => {

    const page = generateTabPanel({ ...MAIN_TAB_BAR, tabs: [{ id: "config", label: html("Configuration") }] }, "config", html("<p>body</p>"));

    assert.ok(page.startsWith("<div id=\"panel-config\" class=\"tab-panel\" role=\"tabpanel\" aria-labelledby=\"main-tab-config\"><h1 class=\"tab-title\">" +
      "Configuration</h1><p>body</p>"), "the panel opens with its title, then its content");
    assert.match(page, /<\/div>$/);
  });
});

describe("generatePageWrapper", () => {

  // The address of a page's stylesheet, as the stylesheet route composes one.
  const SHEET = "/styles/0123456789abcdef/page.css";

  test("returns a complete HTML document with DOCTYPE, html, head, body", () => {

    const page = generatePageWrapper("Title", SHEET, html("<p>body</p>"));

    assert.match(page, /^<!DOCTYPE html>/);
    assert.match(page, /<html lang="en">/);
    assert.match(page, /<head>/);
    assert.match(page, /<\/head>/);
    assert.match(page, /<body>/);
    assert.match(page, /<\/body>/);
    assert.match(page, /<\/html>$/);
  });

  test("places the title in the <title> tag", () => {

    const page = generatePageWrapper("My Page", SHEET, html());

    assert.match(page, /<title>My Page<\/title>/);
  });

  test("links the brand's favicons, an Apple touch icon at each size, and the web manifest", () => {

    // The links are the brand's own head tags at the URLs the asset routes serve, so the page links nothing those routes do not answer, then the page's
    // stylesheet at the address the page is given.
    const page = generatePageWrapper("T", SHEET, html());
    const links = Array.from(page.matchAll(/<link [^>]*>/g), ([link]) => link);

    assert.deepEqual(links, [
      "<link rel=\"icon\" href=\"/favicon.ico\" sizes=\"16x16 32x32 48x48 64x64 128x128 256x256\">",
      "<link rel=\"icon\" href=\"/favicon.svg\" type=\"image/svg+xml\" sizes=\"any\">",
      "<link rel=\"apple-touch-icon\" sizes=\"120x120\" href=\"/apple-touch-icon-120x120.png\">",
      "<link rel=\"apple-touch-icon\" sizes=\"152x152\" href=\"/apple-touch-icon-152x152.png\">",
      "<link rel=\"apple-touch-icon\" sizes=\"167x167\" href=\"/apple-touch-icon-167x167.png\">",
      "<link rel=\"apple-touch-icon\" sizes=\"180x180\" href=\"/apple-touch-icon-180x180.png\">",
      "<link rel=\"manifest\" href=\"/manifest.webmanifest\">",
      "<link rel=\"stylesheet\" href=\"" + SHEET + "\">"
    ]);
  });

  test("includes the viewport meta tag for mobile rendering", () => {

    const page = generatePageWrapper("T", SHEET, html());

    assert.match(page, /<meta name="viewport" content="width=device-width, initial-scale=1\.0">/);
  });

  test("includes the color-scheme meta tag for native dark mode hints, and a theme-color tag for each mode with the page background's color in that mode", () => {

    // Each theme-color tag names its mode and applies under that mode's media query until the page's theme sets where it applies, its color the page
    // background's in that mode as hex.
    const page = generatePageWrapper("T", SHEET, html());
    const tags = Array.from(page.matchAll(/<meta name="theme-color"[^>]*>/g), ([tag]) => tag);

    assert.match(page, /<meta name="color-scheme" content="light dark">/);
    assert.deepEqual(tags, THEME_CHOICE.modes.map((mode) => "<meta name=\"theme-color\" content=\"" + themeColorHex(PAGE_BACKGROUND_TOKEN, mode) +
      "\" media=\"(prefers-color-scheme: " + mode + ")\" " + THEME_COLOR_MODE_ATTRIBUTE + "=\"" + mode + "\">"), "one theme-color tag for each mode");
    assert.deepEqual(tags.map((tag) => /content="(#[0-9a-f]{6})"/.exec(tag)?.[1] ?? "").filter((color) => color !== "").length, THEME_CHOICE.modes.length,
      "each tag's color is an opaque hex color");
  });

  test("inserts body content inside <body>", () => {

    const page = generatePageWrapper("T", SHEET, html("<main>hello</main>"));

    assert.match(page, /<body>\n<main>hello<\/main>/);
  });

  test("places the head tags it is given and the stylesheet link in the head, and none in the body", () => {

    // The head tags are the page's entry and its preload links, which start the modules' fetch while the rest of the head parses.
    const tags = "<link rel=\"modulepreload\" href=\"/static/t/webui/a.js\">\n<script blocking=\"render\" src=\"/static/t/webui/a.js\" type=\"module\"></script>";
    const page = generatePageWrapper("T", SHEET, html("<p>x</p>"), html(tags));
    const head = page.slice(page.indexOf("<head>"), page.indexOf("</head>"));
    const body = page.slice(page.indexOf("<body>"), page.indexOf("</body>"));

    assert.ok(head.includes(tags), "the head carries the tags as given");
    assert.ok(head.includes("<link rel=\"stylesheet\" href=\"" + SHEET + "\">"), "and the stylesheet link");
    assert.doesNotMatch(body, /<script|modulepreload|stylesheet/, "and the body carries none of them");
  });

  test("renders without scripts when none are provided (boundary)", () => {

    // The default empty string writes no script tag anywhere in the document beyond what the body content holds.
    const page = generatePageWrapper("T", SHEET, html("<p>x</p>"));

    assert.doesNotMatch(page, /<script/);
  });
});

describe("themeChoice", () => {

  test("the head script forces the stored mode, and leaves the page on Auto for any other value or a storage read that throws", () => {

    assert.equal(storedTheme("light"), "light", "a stored Light forces light mode");
    assert.equal(storedTheme("dark"), "dark", "a stored Dark forces dark mode");
    assert.equal(storedTheme(null), null, "no stored choice is Auto");
    assert.equal(storedTheme("sepia"), null, "a stored value that names no mode is Auto");
    assert.equal(storedTheme(undefined), null, "storage that throws is Auto");
  });
});

describe("the custom properties the rendered pages read", () => {

  let disposeHealthStore: () => Promise<void>;
  let server: Server;
  let port = 0;

  before(async () => {

    // The landing page's render reads the health store for its login alert, so the store is established on a test clock over a temporary data directory.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock(1700000000000));

    const app = express();

    setupRootEndpoint(app);
    setupDebugEndpoint(app);
    setupStylesheetEndpoint(app);

    server = await new Promise((resolve, reject) => {

      const listening = app.listen(0, "127.0.0.1", () => resolve(listening));

      listening.on("error", reject);
    });
    port = (server.address() as AddressInfo).port;
  });

  after(async () => {

    await closeServer(server);
    await disposeHealthStore();
  });

  test("every var() each page reads, fallbacks included, is a token the theme declares for every mode or a custom property of the page's own", async () => {

    /* A var(--name) whose name is defined nowhere resolves to nothing, and the browser drops the declaration it sits in without a word, so a token lost from the
     * theme would fail silently. Each page is read whole - its markup, the stylesheet it links as the stylesheet route answers it, and its scripts - with every
     * module its entries load, and every reference counts, a fallback's included. The theme's names are read from its :root block alone, because a token declared
     * only under a forced mode would be undefined in the other. The page's own custom properties are the debug page's grid measures, which set no color, and the
     * heights of Edit Channel's foot, of the save bar and of the bar, which the page's scripts write as they measure each, so a page whose scripts carry a
     * height's name defines it.
     */
    const themeCss = generateThemeStyles();
    const themeNames = new Set(Array.from(themeCss.slice(0, themeCss.indexOf("\n}")).matchAll(/(--[a-z0-9-]+)\s*:/g), ([ , name = "" ]) => name));
    const get = async (address: string): Promise<string> => (await fetch("http://127.0.0.1:" + String(port) + address)).text();

    const pages = await Promise.all([ { entries: [ PAGE_ENTRIES.loadGuard, PAGE_ENTRIES.landing ], page: "/" }, { entries: [PAGE_ENTRIES.debug], page: "/debug" } ]
      .map(async ({ entries, page }) => {

        const markup = await get(page);
        const sheet = await get(/<link rel="stylesheet" href="([^"]+)">/.exec(markup)?.[1] ?? "/");

        return { body: markup + "\n" + sheet, modules: Array.from((await readPageModules(entries)).values()).join("\n"), page, sheet };
      }));

    for(const { body, modules, page, sheet } of pages) {

      assert.ok(sheet.includes(themeCss), page + " links its sheet, which carries the theme's declarations");

      const pageNames = new Set(Array.from(body.replace(themeCss, "").matchAll(/(--[a-z0-9-]+)\s*:/g), ([ , name = "" ]) => name));
      const written = [ BAR_HEIGHT_PROPERTY, FOOT_HEIGHT_PROPERTY, SAVE_BAR_HEIGHT_PROPERTY ].filter((name) => modules.includes(JSON.stringify(name)));
      const referenced = new Set(Array.from((body + "\n" + modules).matchAll(/var\(\s*(--[a-z0-9-]+)/g), ([ , name = "" ]) => name));

      assert.ok(referenced.size > 20, page + " reads many custom properties; got " + String(referenced.size));
      assert.deepEqual(Array.from(pageNames).filter((name) => !name.startsWith("--debug-")), [],
        page + " declares no custom property of its own beyond the debug page's grid measures");
      assert.deepEqual(Array.from(referenced).filter((name) => !themeNames.has(name) && !pageNames.has(name) && !written.includes(name)).toSorted(), [],
        "every custom property " + page + " reads is defined");
    }
  });
});
