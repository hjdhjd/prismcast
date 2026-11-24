/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ui.test.ts: Unit tests for the shared UI building blocks in ui.ts. The exports include pure CSS/HTML/JS string generators (generateBaseStyles,
 * generateTabStyles, generateTabSelectionScript, generateTabScript, generateTabButton, generateTabPanel, generatePageWrapper) and a barrel re-export of
 * components.ts. The tests verify structural guarantees (key class names, balanced braces, hash navigation hooks), the selection script's choice of each group's
 * tab, the conditional fork inside generateTabScript that wires the optional hideElementOnTab feature, and the tab script's row step, read by pattern: the row
 * the address's third part names, located once the subtab is open and written back through history.replaceState. The page wrapper's head script is run against
 * stored theme choices, and the landing and debug pages are rendered through their routes, so every custom property each page reads is held to a definition.
 */
import { after, before, describe, test } from "node:test";
import { generateBaseStyles, generatePageWrapper, generateTabButton, generateTabPanel, generateTabScript, generateTabSelectionScript, generateTabStyles,
  selectedTabSelector } from "./ui.ts";
import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import type { TabGroup } from "./ui.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../testing.helpers.ts";
import express from "express";
import { generateThemeStyles } from "./theme.ts";
import { runInNewContext } from "node:vm";
import { setupDebugEndpoint } from "./debug.ts";
import { setupRootEndpoint } from "./root/index.ts";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// A main group and a subtab group under its config tab, shaped as the landing page's groups are.
const MAIN_GROUP: TabGroup = { attribute: "data-active-tab", ids: [ "overview", "channels", "config" ], storageKey: "test-tab" };
const SUBTAB_GROUP: TabGroup = { attribute: "data-active-config-subtab", ids: [ "settings", "advanced", "backup" ], parent: "config", storageKey: "test-subtab" };

/**
 * Runs the selection script against an address and saved choices and returns the root attributes it set.
 * @param options - The address hash, and the saved choices by storage key, or null for storage that throws on every read.
 * @returns The root element's attributes after the script ran.
 */
function runSelection(options: { hash: string; saved: Record<string, string> | null }): Record<string, string> {

  const attributes: Record<string, string> = {};
  const script = generateTabSelectionScript([ MAIN_GROUP, SUBTAB_GROUP ]).replace(/^<script>/, "").replace(/<\/script>$/, "");
  const localStorage = {

    getItem: (key: string): string | null => {

      if(!options.saved) {

        throw new Error("Storage is disabled.");
      }

      return options.saved[key] ?? null;
    }
  };

  runInNewContext(script, {

    document: { documentElement: { setAttribute: (name: string, value: string): void => { attributes[name] = value; } } },
    localStorage,
    window: { location: { hash: options.hash } }
  });

  return attributes;
}

/**
 * Runs the page wrapper's head script against a stored theme choice and returns the root attributes it set.
 * @param stored - The stored choice, null for none, or undefined for storage that throws on every read.
 * @returns The root element's attributes after the script ran.
 */
function runThemeScript(stored: string | null | undefined): Record<string, string> {

  const html = generatePageWrapper("T", "", "");
  const head = html.slice(html.indexOf("<head>"), html.indexOf("<style>"));
  const script = head.slice(head.indexOf("<script>") + "<script>".length, head.indexOf("</script>"));
  const attributes: Record<string, string> = {};

  runInNewContext(script, {

    document: { documentElement: { setAttribute: (name: string, value: string): void => { attributes[name] = value; } } },
    localStorage: {

      getItem: (key: string): string | null => {

        if(stored === undefined) {

          throw new Error("Storage is disabled.");
        }

        return (key === "prismcast-theme") ? stored : null;
      }
    }
  });

  return attributes;
}

describe("generateBaseStyles", () => {

  test("returns a non-empty CSS string", () => {

    const css = generateBaseStyles();

    assert.equal(typeof css, "string");
    assert.ok(css.length > 0);
  });

  test("declares core layout selectors (body, headings, links)", () => {

    const css = generateBaseStyles();

    assert.match(css, /body \{/);
    assert.match(css, /h1 \{/);
    assert.match(css, /h2 \{/);
    assert.match(css, /h3 \{/);
    assert.match(css, /a \{/);
  });

  test("declares the status box and badge component classes", () => {

    const css = generateBaseStyles();

    assert.match(css, /\.success \{/);
    assert.match(css, /\.error \{/);
    assert.match(css, /\.warning \{/);
    assert.match(css, /\.badge \{/);
  });

  test("declares the flag and tag badge shapes after the base badge rule, so they win at equal specificity", () => {

    // The shape rules and the base rule are single-class selectors, so the cascade settles their shared properties by order: each shape rule must start later
    // in the stylesheet than the base rule it overrides.
    const css = generateBaseStyles();
    const base = css.indexOf(".badge {");
    const flag = css.indexOf(".badge-flag { font-size: 10px; letter-spacing: 0.5px; padding: 1px 5px; text-transform: uppercase; }");
    const tag = css.indexOf(".badge-tag { border: 1px solid var(--border-default); border-radius: 10px; font-weight: 500; margin: 1px 2px; padding: 1px 7px; }");

    assert.notEqual(base, -1, "the base badge rule is declared");
    assert.notEqual(flag, -1, "the flag shape rule is declared");
    assert.notEqual(tag, -1, "the tag shape rule is declared");
    assert.ok(flag > base, "the flag shape rule follows the base rule");
    assert.ok(tag > base, "the tag shape rule follows the base rule");
  });

  test("declares button variant classes", () => {

    const css = generateBaseStyles();

    for(const variant of [ "primary", "secondary", "danger", "success", "edit", "delete" ]) {

      assert.match(css, new RegExp("\\.btn-" + variant), "should declare .btn-" + variant);
    }
  });

  test("a link styled as a button never underlines on hover, while any other link does", () => {

    // The button rule's selector outranks the link hover rule on specificity, so their order in the sheet does not matter and the row reads each one alone.
    const lines = generateBaseStyles().split("\n");

    assert.ok(lines.includes("a.btn:hover { text-decoration: none; }"), "a link styled as a button keeps no underline on hover");
    assert.ok(lines.includes("a:hover { text-decoration: underline; }"), "any other link underlines on hover");
  });

  test("declares form input/select/checkbox classes", () => {

    const css = generateBaseStyles();

    assert.match(css, /\.form-input \{/);
    assert.match(css, /\.form-select \{/);
    assert.match(css, /\.form-checkbox \{/);
  });

  test("puts a row's label on a line above its field at phone width and breaks long code in running text there, each in its own phone block", () => {

    /* A row that is not a checkbox row wraps with no row gap, its own label taking the first line whole, and a field with no narrow or medium width class fills
     * its line and may shrink; the settings label's minimum width is lifted in every row. Code in running text breaks to fit, while code in a table cell stays
     * whole. Each phone block sits on one line of the sheet, so each assertion reads the line its block opens rather than a match anywhere in the sheet.
     */
    const lines = generateBaseStyles().split("\n");
    const rule = (opening: string): string => lines.find((line) => line.startsWith(opening)) ?? "";
    const rows = rule("@media (max-width: 768px) { .form-row");
    const code = rule("@media (max-width: 768px) { code ");
    const field = ".form-row > .form-input:not(.field-narrow):not(.field-medium), .form-row > .form-select:not(.field-narrow):not(.field-medium) " +
      "{ flex: 1 1 0; min-width: 0; }";

    assert.ok(rows.includes(".form-row:not(.form-row-checkbox) { flex-wrap: wrap; row-gap: 0; }"), "a row that is not a checkbox row wraps with no row gap");
    assert.ok(rows.includes(".form-row:not(.form-row-checkbox) > label { flex-basis: 100%; }"), "that row's own label takes the first line whole");
    assert.ok(rows.includes(field), "a field with no narrow or medium width class fills its line and may shrink");
    assert.ok(rows.includes(".form-row > .form-label { min-width: 0; }"), "the settings label's minimum width is lifted in every row");
    assert.ok(code.includes("code { overflow-wrap: anywhere; }"), "code in running text breaks to fit");
    assert.ok(code.includes("td code { overflow-wrap: normal; }"), "code in a table cell stays whole");
  });

  test("an Advanced tab section header draws as its full-width row in the page's font, its ring inside the section and its chevron turned while open", () => {

    // The header's rule runs across lines of the sheet, so each assertion reads the sheet with its line breaks taken out.
    const css = generateBaseStyles().replaceAll("\n", "");

    assert.ok(css.includes(".section-header { display: flex; align-items: center; padding: 14px 18px; cursor: pointer; background: var(--surface-elevated); " +
      "transition: background 0.15s; user-select: none; width: 100%; box-sizing: border-box; border: none; font-family: inherit; line-height: inherit; " +
      "text-align: left; }"), "the row's own declarations, then the full width, no border, and the page's font family, line height and alignment");
    assert.ok(css.includes(".section-header:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }"),
      "a focus ring drawn inside the edge the section clips at");
    assert.ok(css.includes(".section-header[aria-expanded=\"true\"] .section-chevron { transform: rotate(90deg); }"), "the chevron turns while the header reads open");
    assert.equal(css.includes(".section-header.expanded"), false, "and no rule reads a state class on the header");
  });

  test("uses var(--*) references throughout (theme-aware)", () => {

    // Negative test: hard-coded colors would defeat dark-mode support. We sample a few known variables to ensure the convention is followed.
    const css = generateBaseStyles();

    assert.match(css, /var\(--text-primary\)/);
    assert.match(css, /var\(--surface-page\)/);
    assert.match(css, /var\(--interactive-primary\)/);
  });

  test("contains balanced braces", () => {

    const css = generateBaseStyles();
    const opens = (css.match(/\{/g) ?? []).length;
    const closes = (css.match(/\}/g) ?? []).length;

    assert.equal(opens, closes);
  });

  test("produces stable output across two calls", () => {

    assert.equal(generateBaseStyles(), generateBaseStyles());
  });
});

describe("selectedTabSelector", () => {

  test("lists one entry per tab, each matching the tab's element while the root attribute selects that tab", () => {

    assert.equal(selectedTabSelector(SUBTAB_GROUP, (id) => "#subtab-" + id), ":root[data-active-config-subtab=\"settings\"] #subtab-settings, " +
      ":root[data-active-config-subtab=\"advanced\"] #subtab-advanced, :root[data-active-config-subtab=\"backup\"] #subtab-backup");
  });
});

describe("generateTabSelectionScript", () => {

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

describe("generateTabStyles", () => {

  test("declares the tab-bar, tab-btn, and tab-panel classes", () => {

    const css = generateTabStyles(MAIN_GROUP);

    assert.match(css, /\.tab-bar \{/);
    assert.match(css, /\.tab-btn \{/);
    assert.match(css, /\.tab-panel \{/);
  });

  test("shows the panel and marks the button of the tab the root attribute selects, has-error included", () => {

    const css = generateTabStyles(MAIN_GROUP);

    assert.ok(css.includes(selectedTabSelector(MAIN_GROUP, (id) => "#panel-" + id) + " { display: block; }"), "the selected panel shows");
    assert.ok(css.includes(selectedTabSelector(MAIN_GROUP, (id) => ".tab-btn[data-category=\"" + id + "\"]") + " { background: var(--tab-bg-active);"),
      "the selected button is marked");
    assert.ok(css.includes(selectedTabSelector(MAIN_GROUP, (id) => ".tab-btn.has-error[data-category=\"" + id + "\"]") + " { color: var(--tab-error); }"),
      "a selected button with an error keeps the error color");
    assert.doesNotMatch(css, /\.active\b/, "no rule reads an active class");
  });

  test("contains balanced braces", () => {

    const css = generateTabStyles(MAIN_GROUP);
    const opens = (css.match(/\{/g) ?? []).length;
    const closes = (css.match(/\}/g) ?? []).length;

    assert.equal(opens, closes);
  });
});

describe("generateTabScript", () => {

  test("wraps the script in <script> tags", () => {

    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /^<script>/);
    assert.match(js, /<\/script>$/);
  });

  test("writes the group's root attribute and persists the selection under the group's storage key", () => {

    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /document\.documentElement\.setAttribute\('data-active-tab', category\);/);
    assert.match(js, /localStorage\.setItem\('test-tab', category\);/);
    assert.doesNotMatch(js, /classList/, "the selection lives on the root attribute, never in a class");
  });

  test("starts from the tab the selection script recorded on the root element", () => {

    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /switchTab\(document\.documentElement\.getAttribute\('data-active-tab'\), !parseHash\(\)\.tab\);/);
    assert.doesNotMatch(js, /localStorage\.getItem/, "the script never resolves the selection a second time");
  });

  test("includes hash parsing and tab switching logic", () => {

    // The script must wire hash navigation, click handlers, and keyboard navigation. We sample identifiers from each section.
    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /function parseHash/);
    assert.match(js, /function switchTab/);
    assert.match(js, /window\.switchMainTab = switchTab/);
    assert.match(js, /addEventListener\('click'/);
    assert.match(js, /addEventListener\('keydown'/);
    assert.match(js, /window\.addEventListener\('hashchange'/);
  });

  test("carries a subtab id in the hash only when the switch stays on the same tab", () => {

    // A subtab id in a parsed hash belongs to the tab it was parsed from, so a cross-tab switch must drop it rather than graft it onto the destination. The
    // hash a tab switch writes takes its subtab from the carry expression, so asserting the same-tab expression and rejecting the tab-enumerating one
    // covers both polarities.
    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /var subtab = \(category === parsed\.tab\) \? parsed\.subtab : null;/, "same-tab switches carry the parsed subtab");
    assert.doesNotMatch(js, /\(category === 'config'\) \|\| \(category === 'channels'\)/, "no tab-enumerating carry that grafts a subtab onto another tab");
  });

  test("omits hide-element logic by default", () => {

    // Negative test: when hideElementOnTab is unset, the resulting script must not reference hideElement (which would otherwise produce undefined references).
    const js = generateTabScript({ group: MAIN_GROUP });

    assert.doesNotMatch(js, /var hideElement = document\.getElementById/);
  });

  test("includes hide-element logic when hideElementOnTab is provided", () => {

    const js = generateTabScript({ group: MAIN_GROUP, hideElementOnTab: { elementId: "logo", tabName: "config" } });

    assert.match(js, /var hideElement = document\.getElementById\('logo'\)/);
    // The conditional must check against the configured tab name.
    assert.match(js, /category === 'config'/);
  });

  test("dispatches the tabactivated custom event for subtab scripts to listen to", () => {

    // The activated event is the documented integration point for subtabs (config and channels) - they listen for it to render their content.
    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /CustomEvent\('tabactivated'/);
  });

  test("handles arrow key navigation between tabs", () => {

    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /e\.key === 'ArrowRight'/);
    assert.match(js, /e\.key === 'ArrowLeft'/);
  });

  test("reads a Services tab row from the address's third part", () => {

    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /return \{ tab: parts\[0\] \|\| null, subtab: parts\[1\] \|\| null, row: parts\[2\] \|\| null \};/,
      "the parse reads the row beside the tab and subtab");
    assert.match(js, /if\(!hash\) return \{ tab: null, subtab: null, row: null \};/, "and reads none from an empty address");
  });

  test("runs the row step in the hashchange handler once the channels subtab has switched", () => {

    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /window\.switchChannelsSubtab\(parsed\.subtab, false\);\n {6}\}\n {6}showAddressedRow\(\);/, "the step follows the channels subtab's switch");
  });

  test("writes the row address back less its row through history.replaceState, composed by the function updateHash also calls", () => {

    // The write-back replaces the row address's own history entry, so Back never lands on it, and composes the address as every address the script writes is
    // composed, so no literal repeats the composition.
    const js = generateTabScript({ group: MAIN_GROUP });

    assert.match(js, /var newHash = hashOf\(tab, subtab\);/, "updateHash composes its address through the one function");
    assert.match(js, /history\.replaceState\(history\.state, '', hashOf\(parsed\.tab, parsed\.subtab\)\);/, "and so does the step's write-back");
    assert.doesNotMatch(js, /function showAddressedRow\(\) \{[^}]*updateHash\(/, "which never goes through updateHash's pushed entry");
    assert.doesNotMatch(js, /'#channels\/services'/, "and no literal address stands in the script");
  });

  test("adds the first load's row step as a DOMContentLoaded listener after the init line", () => {

    const js = generateTabScript({ group: MAIN_GROUP });
    const init = js.indexOf("switchTab(document.documentElement.getAttribute('data-active-tab'), !parseHash().tab);");
    const listener = js.indexOf("document.addEventListener('DOMContentLoaded', showAddressedRow);");

    assert.ok(init !== -1, "precondition: the init line stands");
    assert.ok(listener > init, "the step listens for the page's DOMContentLoaded after the init line");
    assert.doesNotMatch(js, /readyState/, "whatever the document's readyState");
  });
});

describe("generateTabButton", () => {

  test("emits an unselected button with category, label, and role, the root element carrying the selection", () => {

    const html = generateTabButton("config", "Config");

    assert.match(html, /class="tab-btn"/);
    assert.match(html, /data-category="config"/);
    assert.match(html, /role="tab"/);
    assert.match(html, /aria-selected="false"/);
    assert.match(html, /aria-controls="panel-config"/);
    assert.match(html, /tabindex="-1"/);
    assert.match(html, />Config</);
  });

  test("includes has-error when hasError=true", () => {

    const html = generateTabButton("config", "Config", true);

    assert.match(html, /class="tab-btn has-error"/);
  });

  test("does not include has-error by default", () => {

    const html = generateTabButton("config", "Config");

    assert.doesNotMatch(html, /has-error/);
  });

  test("does not escape the label (label is server-controlled, not user input)", () => {

    // The label is always a hard-coded constant; the function does not escape it, allowing simple HTML in tab labels if ever needed. Locking the contract.
    const html = generateTabButton("c", "Bold <b>Text</b>");

    assert.match(html, />Bold <b>Text<\/b></);
  });
});

describe("generateTabPanel", () => {

  test("wraps the content in a tab-panel div with the correct id and no selection of its own", () => {

    const html = generateTabPanel("config", "<p>body</p>");

    assert.match(html, /<div id="panel-config" class="tab-panel" role="tabpanel">/);
    assert.match(html, /<p>body<\/p>/);
    assert.match(html, /<\/div>$/);
  });
});

describe("generatePageWrapper", () => {

  test("returns a complete HTML document with DOCTYPE, html, head, body", () => {

    const html = generatePageWrapper("Title", "/* css */", "<p>body</p>");

    assert.match(html, /^<!DOCTYPE html>/);
    assert.match(html, /<html lang="en">/);
    assert.match(html, /<head>/);
    assert.match(html, /<\/head>/);
    assert.match(html, /<body>/);
    assert.match(html, /<\/body>/);
    assert.match(html, /<\/html>$/);
  });

  test("places the title in the <title> tag", () => {

    const html = generatePageWrapper("My Page", "", "");

    assert.match(html, /<title>My Page<\/title>/);
  });

  test("links the brand's favicons, an Apple touch icon at each size, and the web manifest", () => {

    // The links are the brand's own head tags at the URLs the asset routes serve, so the page links nothing those routes do not answer.
    const html = generatePageWrapper("T", "", "");
    const links = Array.from(html.matchAll(/<link [^>]*>/g), ([link]) => link);

    assert.deepEqual(links, [
      "<link rel=\"icon\" href=\"/favicon.ico\" sizes=\"16x16 32x32 48x48 64x64 128x128 256x256\">",
      "<link rel=\"icon\" href=\"/favicon.svg\" type=\"image/svg+xml\" sizes=\"any\">",
      "<link rel=\"apple-touch-icon\" sizes=\"120x120\" href=\"/apple-touch-icon-120x120.png\">",
      "<link rel=\"apple-touch-icon\" sizes=\"152x152\" href=\"/apple-touch-icon-152x152.png\">",
      "<link rel=\"apple-touch-icon\" sizes=\"167x167\" href=\"/apple-touch-icon-167x167.png\">",
      "<link rel=\"apple-touch-icon\" sizes=\"180x180\" href=\"/apple-touch-icon-180x180.png\">",
      "<link rel=\"manifest\" href=\"/manifest.webmanifest\">"
    ]);
  });

  test("runs the theme choice's script in the head, ahead of the styles, so the first paint draws the stored mode", () => {

    const html = generatePageWrapper("T", "", "");
    const head = html.slice(html.indexOf("<head>"), html.indexOf("</head>"));

    assert.ok(head.includes("<script>"), "the head carries the script");
    assert.ok(head.indexOf("<script>") < head.indexOf("<style>"), "ahead of the styles");
  });

  test("the head script forces the stored mode, and leaves the page on Auto for any other value or a storage read that throws", () => {

    assert.deepEqual(runThemeScript("light"), { "data-theme": "light" }, "a stored Light forces light mode");
    assert.deepEqual(runThemeScript("dark"), { "data-theme": "dark" }, "a stored Dark forces dark mode");
    assert.deepEqual(runThemeScript(null), {}, "no stored choice is Auto");
    assert.deepEqual(runThemeScript("sepia"), {}, "a stored value that names no mode is Auto");
    assert.deepEqual(runThemeScript(undefined), {}, "storage that throws is Auto");
  });

  test("includes the viewport meta tag for mobile rendering", () => {

    const html = generatePageWrapper("T", "", "");

    assert.match(html, /<meta name="viewport" content="width=device-width, initial-scale=1\.0">/);
  });

  test("includes the color-scheme meta tag for native dark mode hints", () => {

    const html = generatePageWrapper("T", "", "");

    assert.match(html, /<meta name="color-scheme" content="light dark">/);
  });

  test("places theme styles before the caller's styles inside <style>", () => {

    // Boundary: theme styles MUST come first so caller-supplied styles can reference the CSS variables. We use a sentinel string in caller styles that should
    // appear after the theme-side --surface-page declaration.
    const html = generatePageWrapper("T", ".my-class { color: red; }", "");
    const styleStart = html.indexOf("<style>");
    const styleEnd = html.indexOf("</style>");

    assert.notEqual(styleStart, -1, "<style> tag should be present");
    assert.notEqual(styleEnd, -1, "</style> tag should be present");

    const inside = html.slice(styleStart, styleEnd);
    const surfaceIdx = inside.indexOf("--surface-page");
    const classIdx = inside.indexOf(".my-class");

    assert.notEqual(surfaceIdx, -1, "theme variables should appear inside <style>");
    assert.notEqual(classIdx, -1, "caller styles should appear inside <style>");
    assert.ok(surfaceIdx < classIdx, "theme variables should appear before caller styles");
  });

  test("inserts body content inside <body>", () => {

    const html = generatePageWrapper("T", "", "<main>hello</main>");

    assert.match(html, /<body>\n<main>hello<\/main>/);
  });

  test("includes optional scripts at the end of the body", () => {

    const html = generatePageWrapper("T", "", "<p>x</p>", "<script>boot();</script>");
    const bodyStart = html.indexOf("<body>");
    const bodyEnd = html.indexOf("</body>");
    const inside = html.slice(bodyStart, bodyEnd);

    assert.match(inside, /<script>boot\(\);<\/script>/);

    const pIdx = inside.indexOf("<p>x</p>");
    const scriptIdx = inside.indexOf("<script>boot");

    assert.ok(pIdx < scriptIdx, "scripts should appear after body content");
  });

  test("renders without scripts when none are provided (boundary)", () => {

    const html = generatePageWrapper("T", "", "<p>x</p>");

    // The default empty string produces no <script> tag in the body section beyond what's in body content.
    const bodyStart = html.indexOf("<body>");
    const bodyEnd = html.indexOf("</body>");
    const inside = html.slice(bodyStart, bodyEnd);

    assert.doesNotMatch(inside, /<script/);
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
     * theme would fail silently. Each page is read whole - its markup, its styles and its scripts - and every reference counts, a fallback's included. The theme's
     * names are read from its :root block alone, because a token declared only under a forced mode would be undefined in the other. The page's own custom
     * properties are the debug page's grid measures, which set no color.
     */
    const themeCss = generateThemeStyles();
    const themeNames = new Set(Array.from(themeCss.slice(0, themeCss.indexOf("\n}")).matchAll(/(--[a-z0-9-]+)\s*:/g), ([ , name = "" ]) => name));

    const pages = await Promise.all([ "/", "/debug" ].map(async (page) => ({ body: await (await fetch("http://127.0.0.1:" + String(port) + page)).text(), page })));

    for(const { body, page } of pages) {

      assert.ok(body.includes(themeCss), page + " carries the theme's styles");

      const pageNames = new Set(Array.from(body.replace(themeCss, "").matchAll(/(--[a-z0-9-]+)\s*:/g), ([ , name = "" ]) => name));
      const referenced = new Set(Array.from(body.matchAll(/var\(\s*(--[a-z0-9-]+)/g), ([ , name = "" ]) => name));

      assert.ok(referenced.size > 20, page + " reads many custom properties; got " + String(referenced.size));
      assert.deepEqual(Array.from(pageNames).filter((name) => !name.startsWith("--debug-")), [],
        page + " declares no custom property of its own beyond the debug page's grid measures");
      assert.deepEqual(Array.from(referenced).filter((name) => !themeNames.has(name) && !pageNames.has(name)).toSorted(), [],
        "every custom property " + page + " reads is defined");
    }
  });
});
