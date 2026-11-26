/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * styles.test.ts: Unit tests for the landing page CSS generator. The module exports a single function that produces a long string of CSS rules. We do not run
 * the CSS through a parser (that would add a dependency) - instead we lock in these structural rules: the output is a non-empty string, the major class
 * groups (header, wizard modal, channel table, toast, etc.) are present, theme variables drive colors rather than literal hex codes for most rules, and the
 * generator stays composed from the OPTIONAL_COLUMNS source of truth.
 */
import { ICON_BOLT, ICON_MANAGE, ICON_TRANSFER } from "../icons.ts";
import { ROW_LIFT_SHADOW, ROW_LOCATED_MS, ROW_SLIDE_EASING, ROW_SLIDE_MS } from "./rowLanding.shared.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { generateLandingPageStyles } from "./styles.ts";

describe("generateLandingPageStyles", () => {

  test("returns a non-empty string longer than a trivial template would produce", () => {

    // A non-trivial style block is many kilobytes; 1000 chars is a comfortable lower bound that catches an empty or accidentally-truncated output.
    const css = generateLandingPageStyles();

    assert.equal(typeof css, "string", "result should be a string");
    assert.ok(css.length > 1000, "CSS should be substantial; got " + String(css.length) + " characters");
  });

  test("does not contain template-literal artifacts from missing values", () => {

    // The generator builds with array.join, not template literals, so neither artifact should ever appear. The first assertion matches only the literal text
    // "${undefined}"...an undefined OPTIONAL_COLUMNS field joined into a rule renders as the bare word "undefined" and passes it.
    const css = generateLandingPageStyles();

    assert.doesNotMatch(css, /\$\{undefined\}/, "no ${undefined} interpolation");
    assert.doesNotMatch(css, /\[object Object\]/, "no [object Object] coercion");
  });

  test("includes the header, header-status, and version-container rule blocks", () => {

    // These class groups establish the page-level chrome layout. Their absence would mean the header section was dropped during a refactor.
    const css = generateLandingPageStyles();

    assert.match(css, /\.header\s*\{/, "header rule");
    assert.match(css, /\.header-status\s*\{/, "header-status rule");
    assert.match(css, /\.version-container\s*\{/, "version-container rule");
  });

  test("includes the wizard modal class hierarchy", () => {

    // Wizard modals share a documented shell architecture (the .wizard-modal dialog, its ::backdrop, then .wizard-header etc.). The shell builder relies on
    // these classes being styled. Locking the core shell classes keeps a refactor from removing one and silently breaking modal layout.
    const css = generateLandingPageStyles();

    assert.match(css, /\.wizard-modal\s*\{/);
    assert.match(css, /dialog::backdrop\s*\{/);
    assert.match(css, /\.wizard-header\s*\{/);
    assert.match(css, /\.wizard-content\s*\{/);
  });

  test("includes the channel table class hierarchy and wrapper", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.channel-table-wrapper\s*\{/, "wrapper exists");
    assert.match(css, /\.channel-table\s*\{/, "table base rule");
    assert.match(css, /\.channel-table\s+th/, "header cell rule");
  });

  test("keeps a channel form's controls inside the form at every width, and leaves the form's box to the channel editor's dialog", () => {

    /* The wrapper carries the space under the table. At every width a channel form's select may shrink and its button row wraps, so the controls fit a narrow form, and
     * neither rule sits inside a media block. The editor's dialog is the box around its form, so the form draws none of its own, and a form field keeps its own look
     * there rather than the look the wizards give their fields. Each rule here sits on one line of the sheet, so each assertion reads the line its rule opens rather
     * than a match anywhere in the sheet.
     */
    const css = generateLandingPageStyles();
    const lines = css.split("\n");
    const rule = (opening: string): string => lines.find((line) => line.startsWith(opening)) ?? "";

    assert.match(rule(".channel-table-wrapper {"), /margin: 0 auto 20px;/, "the wrapper carries the space under the table");
    assert.equal(css.includes("td[colspan]"), false, "no rule reads a cell spanning the table");
    assert.equal(css.includes("channel-table-frame"), false, "no frame stands around the wrapper");
    assert.equal(rule(".channel-form .form-select {"), ".channel-form .form-select { flex-shrink: 1; min-width: 0; }",
      "a channel form's select may shrink at every width");
    assert.equal(rule(".channel-form .form-buttons {"), ".channel-form .form-buttons { flex-wrap: wrap; }", "a channel form's button row wraps at every width");
    assert.equal(rule("#channel-editor .channel-form {"), "#channel-editor .channel-form { background: none; border: none; margin: 0; padding: 0; }",
      "the dialog is the form's box");
    assert.ok(css.includes(".wizard-content input[type=\"text\"]:not(.form-input), .wizard-content textarea {"),
      "a wizard's field look stays off a channel form's fields");
  });

  test("fits the landing page to a phone's screen, each rule in its own phone block", () => {

    /* At phone width the header and its left group wrap, and the status group wraps, keeps the end of its line and sets each line it wraps onto against its end;
     * each header menu is as wide as its content and no wider than the body, the stream popover's show name giving way first and truncating, and the login
     * alert's menu, the health panel and the stream popover anchoring to the status group's end, the first two with their text wrapping; a channel toolbar's
     * group wraps, as the Browse Channels legend does; the scroll box the reference and profiles tables sit in scrolls sideways, as the streams container does;
     * and the column hiding reaches the channel table inside its wrapper alone. Each phone block sits on one line of the sheet, so each assertion reads the line
     * its block opens.
     */
    const lines = generateLandingPageStyles().split("\n");
    const rule = (opening: string): string => lines.find((line) => line.startsWith("@media (max-width: 768px) { " + opening)) ?? "";
    const columns = rule(".channel-table-wrapper .channel-table .col-key");

    assert.ok(rule(".header,").includes(".header, .header-left { flex-wrap: wrap; }"), "the header and its left group wrap");
    assert.ok(rule(".header-status").includes(".header-status { flex-wrap: wrap; justify-content: flex-end; margin-left: auto; }"),
      "the status group wraps, sets each line against its end and keeps the end of its line");
    assert.ok(rule(".stream-popover").includes(".stream-popover .dropdown-menu { max-width: calc(100vw - 40px); width: max-content; }"),
      "the stream popover is as wide as its content, up to the body's width");
    assert.ok(rule(".stream-popover").includes(".stream-popover-show { flex: 1 1 0; min-width: 0; overflow: hidden; text-overflow: ellipsis; }"),
      "the stream popover's show name takes only the room its row leaves and truncates");
    assert.ok(rule(".login-alert").includes(".login-alert .dropdown-menu, .health-popover .dropdown-menu { max-width: calc(100vw - 40px); min-width: 0; " +
      "width: max-content; }"), "the login alert's menu and the health panel are as wide as their content, with no floor, up to the body's width");
    assert.ok(rule(".login-alert").includes(".header-status { anchor-name: --header-status; } .header-status .login-alert .dropdown-menu, " +
      ".header-status .health-popover .dropdown-menu, .header-status .stream-popover .dropdown-menu { position-anchor: --header-status; }"),
    "the status group is the anchor of the login alert's menu, the health panel and the stream popover, each menu taking its name under a selector that " +
    "outranks the menu rule");
    assert.ok(rule(".login-alert").includes("#login-alert-lines .login-alert-row { flex-wrap: wrap; }"), "an Overview login line wraps its buttons below its words");
    assert.ok(rule(".login-alert").includes(".login-alert-row .login-alert-service span, .health-popover-row { white-space: normal; overflow-wrap: anywhere; }"),
      "the login alert's service name and the health panel's rows wrap, breaking within a word only when that word alone is too wide");
    assert.ok(rule(".channel-toolbar").includes(".channel-toolbar .toolbar-group { flex-wrap: wrap; }"), "a channel toolbar's group wraps");
    assert.ok(rule(".browse-legend").includes(".browse-legend { flex-wrap: wrap; }"), "the Browse Channels legend wraps");
    assert.ok(rule(".table-scroll").includes(".table-scroll { overflow-x: auto; }"), "the tables' scroll box scrolls sideways");
    assert.ok(rule("#streams-container").includes("#streams-container { overflow-x: auto; }"), "the streams container scrolls sideways");

    // Every selector of the column rule names the channel table inside its wrapper, so the profiles table, which shares the class outside it, keeps its columns.
    const selectors = Array.from(columns.matchAll(/(?<=[{}] )([^{}]+?) \{ display: none; \}/g), (match) => (match[1] ?? "").split(", ")).flat();

    assert.ok(selectors.includes(".channel-table-wrapper .channel-table th:nth-child(1)"), "the column hiding reaches the channel table's first header");
    assert.deepEqual(selectors.filter((selector) => !selector.startsWith(".channel-table-wrapper .channel-table ")), [],
      "every column selector is scoped to the wrapper");
  });

  test("at phone width the stream popover's channel text wraps inside the menu under a selector that outranks the rules keeping its row on one line", () => {

    /* The row and the status group's span rule each set the channel text to one line, and overflow-wrap acts only where white-space lets a line wrap, so the
     * phone block sets both on the channel text under the row's class and its own, which outranks the status group's span rule.
     */
    const block = generateLandingPageStyles().split("\n").find((line) => line.startsWith("@media (max-width: 768px) { .stream-popover")) ?? "";

    assert.ok(block.includes(".stream-popover-row .stream-popover-channel { white-space: normal; overflow-wrap: anywhere; }"),
      "the channel text wraps, breaking within a word only when that word alone is too wide");
  });

  test("styles the login alert badge as the status group's other items and the health panel as the stream popover", () => {

    /* The badge is a plain button in the group's own color, its orange dot drawn by the stylesheet, so the badge's element holds only the server's text and the
     * alert's hide rule still reads it empty while it names no service. The health panel takes the stream popover's right-edge placement and row form from
     * the rules it shares with it.
     */
    const lines = generateLandingPageStyles().split("\n");

    assert.ok(lines.includes("#login-alert-badge { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }"),
      "the badge is a plain button in the group's own color");
    assert.ok(lines.includes("#login-alert-badge::before, #login-alert-lines .login-alert-row::before { content: \"\\25CF\"; " +
      "color: var(--stream-recovering); margin-right: 4px; }"), "the stylesheet draws one orange dot before the badge's text and before each Overview line");
    assert.ok(lines.includes(".login-alert-service { color: var(--text-primary); font-weight: 600; }"), "the menu's service names take the primary text color");
    assert.ok(lines.includes(".stream-popover .dropdown-menu, .health-popover .dropdown-menu { position-area: bottom span-left; min-width: 220px; }"),
      "the health panel opens from its button's right edge as the stream popover does");
    assert.ok(lines.some((line) => line.startsWith(".stream-popover-row, .health-popover-row { display: flex;")),
      "the health panel's rows take the stream popover's row form");
  });

  test("above phone width an Overview login line keeps its service name whole and sets its pieces on the reason's first line", () => {

    assert.ok(generateLandingPageStyles().split("\n").includes("@media (min-width: 769px) { #login-alert-lines .login-alert-row { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service { flex: none; white-space: nowrap; } " +
      "#login-alert-lines .login-alert-service .provider-display { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service .provider-display > :not(.provider-icon-text-sm) { align-self: center; } }"),
    "the name neither shrinks nor wraps, the dot, the name, the reason's first line and the buttons share a baseline, so a wrapped reason flows down from it, " +
    "and the name's icon stays centered on the name");
  });

  test("includes streams table styling for the overview tab", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.streams-table\s*\{/);
    assert.match(css, /#streams-container/);
  });

  test("a stream row's chevron is a button drawn as the chevron it holds, with the row's pointer", () => {

    assert.ok(generateLandingPageStyles().split("\n").includes(".streams-table .stream-details-toggle { background: none; border: none; color: inherit; " +
      "cursor: pointer; font: inherit; padding: 0; }"));
  });

  test("a menu's item is a button drawn as the full-width row it holds in the page's font, its ring inside the menu's edge, and no rule sizes the copy pair", () => {

    // The item's rule runs across lines of the sheet, so each assertion reads the sheet with its line breaks taken out.
    const css = generateLandingPageStyles().replaceAll("\n", "");

    assert.ok(css.includes(".dropdown-item { padding: 6px 12px; font-size: 13px; cursor: pointer; color: var(--text-primary); display: block; width: 100%; " +
      "box-sizing: border-box; background: none; border: none; font-family: inherit; line-height: inherit; text-align: left; }"),
    "the item's own declarations, then a full-width block with no background or border in the page's font family, line height and alignment");
    assert.ok(css.includes(".dropdown-item:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }"),
      "a focus ring drawn inside the edge a scrolling menu clips at");
    assert.equal(css.includes(".copy-dropdown .dropdown-item"), false, "the copy pair draws at the item's own size");
  });

  test("a sortable header's label is a button drawn as the label it holds, with its header's pointer and its ring inside the header's clipped edge", () => {

    const lines = generateLandingPageStyles().split("\n");

    assert.ok(lines.includes(".channel-table .sort-label { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }"),
      "no background or border, the header's color, font and pointer, and no padding");
    assert.ok(lines.includes(".channel-table .sort-label:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }"),
      "a focus ring drawn inside the edge the header clips at");
  });

  test("a number, station ID or tags cell's button is drawn as what it holds, with the cell's pointer", () => {

    assert.ok(generateLandingPageStyles().split("\n").includes(".editable-cell-button { background: none; border: none; color: inherit; cursor: pointer; " +
      "font: inherit; padding: 0; }"), "no background, border or padding, and the cell's color, font and pointer");
  });

  test("a Tag Manager pill is a button drawn as its badge in the page's font family and line height, with its pointer", () => {

    assert.ok(generateLandingPageStyles().split("\n").includes(".tag-editable { cursor: pointer; font-family: inherit; line-height: inherit; }"),
      "the badge rules draw the rest of the pill");
  });

  test("a wizard's step marker and a Browse service card are buttons drawn as their content in the page's font, the card filling its grid cell aligned left", () => {

    // The card's rule runs across lines of the sheet, so each assertion reads the sheet with its line breaks taken out.
    const css = generateLandingPageStyles().replaceAll("\n", "");

    assert.ok(css.includes(".wizard-step { display: flex; flex-direction: column; align-items: center; gap: 4px; background: none; border: none; color: inherit; " +
      "font: inherit; padding: 0; }"), "the marker's own layout, then no background, border or padding, and the page's color and font");
    assert.ok(css.includes(".wizard-provider-card { display: flex; align-items: center; gap: 10px; padding: 12px 14px; border: 1px solid var(--border-default); " +
      "border-radius: var(--radius-md); cursor: pointer; transition: all 0.15s; font-size: 14px; font-weight: 500; color: var(--text-primary); white-space: nowrap; " +
      "width: 100%; box-sizing: border-box; background: none; font-family: inherit; line-height: inherit; text-align: left; }"),
    "the card's own look, then the full width of its cell with no background, in the page's font family and line height and aligned left");
  });

  test("includes log viewer styling with dark theme variables", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.log-viewer\s*\{/);
    assert.match(css, /\.log-error\b/);
    assert.match(css, /\.log-warn\b/);
  });

  test("includes toast notification animations and variants", () => {

    // Toasts have type variants (success, error, warning, info) plus slide-in/out animations. Every toast type variant should be present.
    const css = generateLandingPageStyles();

    assert.match(css, /\.toast\s*\{/);
    assert.match(css, /\.toast\.success/);
    assert.match(css, /\.toast\.error/);
    assert.match(css, /\.toast\.warning/);
    assert.match(css, /\.toast\.info/);
    assert.match(css, /@keyframes\s+toastIn/);
    assert.match(css, /@keyframes\s+toastOut/);
  });

  test("the health icon takes every icon button's cursor and hover, because it opens a panel", () => {

    const css = generateLandingPageStyles();

    assert.doesNotMatch(css, /\.btn-icon-health/, "no rule sets the health icon apart from the buttons beside it");
  });

  test("preserves the login icon's needs-login red on hover", () => {

    /* The generic .btn-icon-login:hover rule recolors the icon with the interactive-primary color. The needs-login state must survive hover, so a more specific
     * compound rule locks in the delete/red variable. Without this rule, hovering a flagged channel's login icon would flash it back to the neutral interactive color and
     * hide the state the icon exists to surface.
     */
    const css = generateLandingPageStyles();

    assert.match(css, /\.btn-icon-login\.health-failed:hover\s*\{\s*color:\s*var\(--interactive-delete\);\s*\}/, "hover-preservation rule present");
  });

  test("a button drawn as link text carries the look alone, with no size or spacing, and the wizard's Add another domain keeps its size and padding", () => {

    // Each rule here sits on one line of the sheet, so each assertion reads the line its rule opens.
    const lines = generateLandingPageStyles().split("\n");
    const rule = (opening: string): string => lines.find((line) => line.startsWith(opening)) ?? "";

    assert.equal(rule(".btn-link {"), ".btn-link { background: none; border: none; color: var(--interactive-primary); cursor: pointer; }",
      "no background, no border, the link color and the pointer, and nothing of size or spacing");
    assert.equal(rule(".btn-link:hover {"), ".btn-link:hover { text-decoration: underline; }", "an underline on hover");
    assert.equal(rule(".wizard-add-domain {"), ".wizard-add-domain { font-size: 13px; padding: 4px 0; }", "the wizard's button keeps its size and padding alone");
    assert.equal(lines.some((line) => line.includes(".wizard-add-domain:hover")), false, "and takes its underline from the class");
  });

  test("the add form's Show Advanced Options summary stands on its own line as wide as its label at 13px with its margins, takes its look from the class, and " +
    "shows the label of its section's state", () => {

    const lines = generateLandingPageStyles().split("\n");

    assert.equal(lines.find((line) => line.startsWith(".advanced-toggle {")), ".advanced-toggle { display: block; width: fit-content; font-size: 13px; " +
      "margin-top: 5px; margin-bottom: 15px; }", "a block as wide as its label, its size and margins, and no color");
    assert.equal(lines.some((line) => line.includes(".advanced-toggle:hover")), false, "and no hover rule of its own");
    assert.ok(lines.includes(".advanced-fields[open] > .advanced-toggle .advanced-label-closed, .advanced-fields:not([open]) > .advanced-toggle " +
      ".advanced-label-open { display: none; }"), "the label of the other state hidden by the section's open attribute");
    assert.equal(lines.some((line) => line.includes(".advanced-fields.show")), false, "and no rule reads a state class of the page's own");
  });

  test("the profile reference panel stays hidden until its expanded class stands", () => {

    const lines = generateLandingPageStyles().split("\n");

    assert.ok(lines.find((line) => line.startsWith(".profile-reference {"))?.startsWith(".profile-reference { display: none; "), "hidden by its own rule");
    assert.ok(lines.includes(".profile-reference.profile-reference-expanded { display: block; }"), "and shown by its expanded class");
  });

  test("includes login modal and restart modal styling", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.login-modal\s*\{/);
    assert.match(css, /\.restart-modal\s*\{/);
  });

  test("includes the spin keyframe used by the version-check refresh animation", () => {

    // The version-check button rotates while a manual update check is in flight, driven by @keyframes spin.
    const css = generateLandingPageStyles();

    assert.match(css, /@keyframes\s+spin/);
  });

  test("the version link never underlines on hover, with an update available or not, and its hover keeps each state's color change", () => {

    // The hover rule carries a class and a pseudo-class, which outranks the page's link hover rule, an element and a pseudo-class, with an update available or not.
    const hovers = generateLandingPageStyles().split("\n").filter((line) => /^\.version(?:\.[\w-]+)*:hover \{/u.test(line));

    assert.deepEqual(hovers, [ ".version:hover { color: var(--text-primary); text-decoration: none; }",
      ".version.version-update:hover { color: var(--interactive-primary-hover, var(--interactive-primary)); }" ], "each state's hover changes its color alone");
    assert.deepEqual(hovers.filter((line) => line.includes("underline")), [], "and no hover rule of it underlines");
  });

  test("an available update shows the version link bold in its color", () => {

    const lines = generateLandingPageStyles().split("\n");

    assert.ok(lines.includes(".version { font-size: 13px; color: var(--text-muted); font-weight: 400; text-decoration: none; transition: color 0.2s; }"),
      "precondition: the link reads at its normal weight");
    assert.ok(lines.includes(".version.version-update { color: var(--interactive-primary); font-weight: 700; }"), "an update shows bold in its color");
  });

  test("the theme control reads as one of the header's links, in their muted color with their fade and their hover", () => {

    /* The control shares the health indicator's plain button rule, whose color is inherited, so its own rule sets the links' color after that rule in the sheet,
     * where a later rule wins over an earlier one whose selector weighs the same. Each rule here sits on one line of the sheet, so each assertion reads the line
     * its rule opens.
     */
    const lines = generateLandingPageStyles().split("\n");
    const at = (opening: string): number => lines.findIndex((line) => line.startsWith(opening));
    const rule = (opening: string): string => lines[at(opening)] ?? "";

    assert.ok(rule(".header-links a {").includes("color: var(--text-muted); text-decoration: none; transition: color 0.2s;"),
      "precondition: the links take the muted color and fade");
    assert.equal(rule("#theme-toggle {"), "#theme-toggle { display: inline-flex; align-items: center; color: var(--text-muted); transition: color 0.2s; }",
      "the control takes the links' muted color and fade");
    assert.ok(rule("#health-popover-toggle, #theme-toggle {").includes("color: inherit;"), "precondition: the shared button rule inherits its color");
    assert.ok(at("#theme-toggle {") > at("#health-popover-toggle, #theme-toggle {"), "the control's color follows the shared rule's, and so wins over it");
    assert.equal(rule("#health-popover-toggle:hover, #theme-toggle:hover {"), "#health-popover-toggle:hover, #theme-toggle:hover { color: var(--text-primary); }",
      "the control lights to the primary text color on hover");
    assert.equal(rule(".header-links a:hover {"), ".header-links a:hover { color: var(--text-primary); }", "as the links do");
  });

  test("includes responsive media queries for narrow viewports", () => {

    // The source defines at least two @media (max-width: 768px) blocks (among them column hiding, toolbar stacking and the toast-container layout), so the
    // assertion floors at two.
    const css = generateLandingPageStyles();

    const mediaQueries = css.match(/@media\s*\(max-width:\s*768px\)/g) ?? [];

    assert.ok(mediaQueries.length >= 2, "should have at least two 768px breakpoint blocks; got " + String(mediaQueries.length));
  });

  test("uses CSS custom properties from the theme system rather than literal colors", () => {

    // The styles module documents theme support via var(--*). A spot check confirms several theme variables are referenced; hard-coded hex would mean a theme
    // override wouldn't apply.
    const css = generateLandingPageStyles();

    assert.match(css, /var\(--text-muted\)/);
    assert.match(css, /var\(--text-primary\)/);
    assert.match(css, /var\(--border-default\)/);
    assert.match(css, /var\(--surface-overlay\)/);
  });

  test("emits per-column rules generated from OPTIONAL_COLUMNS", () => {

    // The styles module flat-maps OPTIONAL_COLUMNS into channel-table column rules. We verify the shape (.channel-table .col-* with min-width) is present
    // multiple times rather than asserting on specific column names, since OPTIONAL_COLUMNS may grow without invalidating the test.
    const css = generateLandingPageStyles();

    const columnRules = css.match(/\.channel-table\s+\.col-[\w-]+\s*\{[^}]*min-width:/g) ?? [];

    assert.ok(columnRules.length >= 1, "expected at least one OPTIONAL_COLUMNS-driven column rule; got " + String(columnRules.length));
  });

  test("emits hide-* rules paired with each OPTIONAL_COLUMNS entry", () => {

    // The flat-map produces both a min-width rule and a paired hide-* rule. The hide rule drives column visibility toggling. If one rule shape is missing the
    // generator regressed.
    const css = generateLandingPageStyles();

    const hideRules = css.match(/\.channel-table\.hide-[\w-]+\s+\.col-[\w-]+\s*\{\s*display:\s*none/g) ?? [];

    assert.ok(hideRules.length >= 1, "expected paired hide- rules from OPTIONAL_COLUMNS; got " + String(hideRules.length));
  });

  test("includes the Services link's row and note rules, no rule under the link's retired class, and none of the filter toolbar's", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.services-link-row\s*\{/);
    assert.match(css, /\.services-link-note\s*\{/);
    assert.doesNotMatch(css, /\.services-link(?::hover)?\s*\{/, "the link's look comes from the toolbar buttons' rules and the rules scoped to its row");
    assert.doesNotMatch(css, /\.provider-toolbar|\.provider-chip\b|\.provider-dropdown-menu|\.chip-close/);
  });

  test("a row in Other Services shows no rank, grip or arrows, and the side column stacks above the list at phone width", () => {

    const css = generateLandingPageStyles();

    assert.ok(css.includes(".service-list-other .service-rank, .service-list-other .service-grip { display: none; }"));
    assert.equal(css.includes("service-arrow"), false, "no rule styles an arrow");
    assert.match(css, /@media \(max-width: 768px\) \{[^@]*\.services-panel-side \{ order: -1; \}/);
  });

  test("the Services list's column stops growing at its measure, and takes the whole width at phone width", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.services-panel-main \{ flex: 1 1 560px; [^}]*max-width: 640px;/, "the column caps where a row's name stays near its anchor");
    assert.match(css, /@media \(max-width: 768px\) \{[^@]*\.services-panel-main, \.services-panel-side \{ [^}]*max-width: none;/, "and the phone rule lifts the cap");
  });

  test("a ranked row and a source row's main line read 38px whole, a grip takes touch-action alone, and a grip grows at phone width past the rule it narrows", () => {

    const css = generateLandingPageStyles();

    assert.ok(css.includes(".service-list-ranked .service-row { box-sizing: border-box; min-height: 38px;"), "a ranked service row");
    assert.ok(css.includes(".source-row-main { box-sizing: border-box; display: flex; align-items: center; gap: 8px; min-height: 38px;"), "a source row's main line");
    assert.equal(css.split("touch-action:").length - 1, 1, "one rule takes touch-action, so a page still scrolls by its rows");
    assert.match(css, /\.service-grip \{[^}]*touch-action: none;/, "and that rule is the grip's");
    assert.match(css, /@media \(max-width: 768px\) \{ \.source-row-main \{ flex-wrap: wrap; \}/, "a source row keeps its phone wrap");

    const baseGrip = css.indexOf(".service-grip {");
    const phoneGrip = css.indexOf(".service-grip { width: 40px; height: 40px; }");

    assert.ok((baseGrip !== -1) && (phoneGrip > baseGrip), "the phone rule follows the rule it narrows");
  });

  test("a held row lifts opaque in a rule that follows the hover rule it ties, and each kind of row is positioned for it", () => {

    // The lift's shadow is one geometry in the theme's lift shade, which follows the mode itself, so the lift rule writes it straight and no rule picks it by mode.
    const css = generateLandingPageStyles();
    const lift = ".service-list-ranked .service-row.service-row-lifted, .source-row.service-row-lifted { background: var(--surface-elevated); " +
      "box-shadow: " + ROW_LIFT_SHADOW + "; z-index: 1; }";

    assert.ok(css.includes(lift), "the lift names each kind of row");
    assert.ok(css.indexOf(lift) > css.indexOf(".service-list-ranked .service-row:hover {"), "it ties the hover rule, so it follows it");
    assert.equal(ROW_LIFT_SHADOW, "0 2px 12px var(--shadow-lift)", "the shadow is one geometry in the theme's lift shade");
    assert.ok(css.includes(".service-row-lifted .service-grip { cursor: grabbing; }"), "its grip reads as held");
    assert.ok(css.includes(".service-row { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; position: relative; }"), "a service row takes the z-index");
    assert.ok(css.includes(".source-row { position: relative; }"), "so does a source row");

    for(const retired of [ "service-row-dragging", "service-row-line-before", "service-row-line-after" ]) {

      assert.equal(css.includes(retired), false, retired + " has no rule");
    }
  });

  test("the rows beside a held row slide for the hold alone, on the one duration and curve, and never under a reduced-motion preference", () => {

    assert.ok(generateLandingPageStyles().includes("@media (prefers-reduced-motion: no-preference) { .service-list-sliding > :not(.service-row-lifted) { transition: " +
      "transform " + String(ROW_SLIDE_MS) + "ms " + ROW_SLIDE_EASING + "; } }"));
  });

  test("a located row's highlight is one keyframe animation of the one length in each motion preference, the reduced-motion form an outline held still", () => {

    // The animation's end takes the class off the row in each form, so each form is one animation of the same length, and the outline sits inside the row so the
    // ranked list's overflow clips it on neither its first row nor its last.
    const css = generateLandingPageStyles();

    assert.ok(css.includes("@media (prefers-reduced-motion: no-preference) { .service-row-located { animation: service-row-located-fade " +
      String(ROW_LOCATED_MS) + "ms ease-out; } }"), "with motion the row runs the fade for the length");
    assert.ok(css.includes("@media (prefers-reduced-motion: reduce) { .service-row-located { animation: service-row-located-hold " + String(ROW_LOCATED_MS) +
      "ms; } }"), "and with reduced motion the hold for the same length");
    assert.match(css, /@keyframes service-row-located-fade \{ from \{ background-color: [^}]+; \} \}/, "the fade runs from a background to the row's own");
    assert.ok(css.includes("@keyframes service-row-located-hold { from, to { outline: 2px solid var(--interactive-primary); outline-offset: -2px; } }"),
      "the hold's keyframe holds one outline still, at a negative offset");
    assert.equal(css.split(".service-row-located {").length - 1, 2, "and the class takes one animation in each preference and nothing else");
  });

  test("a focused grip or editor tab shows a ring in each theme", () => {

    const css = generateLandingPageStyles();

    for(const selector of [ ".channel-editor-tab", ".service-grip" ]) {

      assert.ok(css.includes(selector + ":focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }"),
        selector + " takes the ring from a theme token");
    }
  });

  test("a footer's right buttons sit on the right with no left button beside them, and no rule hides an empty dialog body", () => {

    const css = generateLandingPageStyles();

    assert.ok(css.includes(".wizard-buttons-right { display: flex; gap: 8px; margin-left: auto; }"));
    assert.equal(css.includes(".wizard-content-compact:empty"), false);
  });

  test("a service's automatic login switch takes a line of its own below the row's name, and a row in Other Services hides it with its note and risk line", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.service-row \{[^}]*flex-wrap: wrap;/, "a service row wraps");
    assert.match(css, /\.service-login \{ flex-basis: 100%;/, "so the switch, its note and any risk line take the row's width below its first line");
    assert.ok(css.includes(".service-list-other .service-login { display: none; }"), "a row out of the list hides them, as it hides its anchor");
    assert.ok(css.includes(".service-list-other .anchor-toggle { display: none; }"), "whose own rule stands");
  });

  test("a switch's full note stays hidden until its container opens, and then stands in the place of its short line, which shows while the note is closed", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.service-login-switch \{ display: flex;/, "the switch and its How it works button stand on one line");
    assert.ok(css.includes(".service-login-details { display: none; }"), "the full note hides while its container is closed");
    assert.ok(css.includes(".service-login-expanded .service-login-details { display: block; }"), "and shows once it opens");
    assert.deepEqual(css.split("\n").filter((line) => line.includes(".service-login-summary")), [".service-login-expanded .service-login-summary { display: none; }"],
      "the short line hides while the note is open, and under no other rule, so a closed note's short line shows");
  });

  test("the How it works button reads at its note's size with no padding, in the page's font and line height rather than a button's own", () => {

    const css = generateLandingPageStyles();

    assert.ok(css.includes(".service-note { font-size: 12px;"), "precondition: a note reads at 12px");
    assert.ok(css.split("\n").includes(".service-login .btn-link { font-family: inherit; font-size: 12px; line-height: inherit; padding: 0; }"));
  });

  test("a service's name reads 14px on each kind of row", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.service-label \{[^}]*font-size: 14px;/);
    assert.match(css, /\.source-row-name \{[^}]*font-size: 14px;/);
  });

  test("each element the page hides by attribute keeps a rule for it, because its own display would otherwise outrank the attribute", () => {

    const css = generateLandingPageStyles();

    for(const selector of [ ".service-card", ".service-leave-notice", ".source-add-custom", ".source-panel-health" ]) {

      assert.ok(css.includes(selector + "[hidden] { display: none; }"), selector + " needs a hidden rule");
      assert.match(css, new RegExp(selector.replace(".", "\\.") + "\\s*\\{[^}]*display:"), selector + " holds the display rule that outranks the attribute");
    }
  });

  test("the Services link's row wraps, so its note goes under the link rather than past the page", () => {

    assert.match(generateLandingPageStyles(), /\.services-link-row\s*\{[^}]*flex-wrap: wrap/);
  });

  test("hides a channel the list leaves out under hide-disabled and leaves a channel with every source off in view, each dimmed", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.channel-table\.hide-disabled tr\.channel-unavailable\s*\{\s*display:\s*none/);
    assert.doesNotMatch(css, /hide-disabled[^{}]*channel-sources-off/, "no hide-disabled rule reads the class of a channel with every source off");
    assert.match(css, /\.channel-table tr\.channel-sources-off\s*\{\s*opacity:/);
    assert.match(css, /\.channel-table tr\.channel-unavailable\s*\{\s*opacity:/);
  });

  test("includes the Sources cell's rules on theme tokens and none of the row select's", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.sources-cell\s*\{/);
    assert.match(css, /\.sources-cell:hover\s*\{\s*background:\s*var\(--surface-hover\)/);
    assert.match(css, /\.sources-cell-more\s*\{\s*color:\s*var\(--text-secondary\)/);
    assert.doesNotMatch(css, /\.provider-select/);
  });

  test("a Sources cell's icon run shares the Services link's rule, and the icon tile fills the standard icon's box on theme tokens alone", () => {

    // The tile's own rule is read as the line that opens with its selector, so a rule that sizes the tile inside another control is never read in its place.
    const css = generateLandingPageStyles();
    const tile = css.split("\n").find((line) => line.startsWith(".provider-icon-tile {")) ?? "";

    assert.match(css, /\.services-link-icons, \.sources-cell-icons \{ display: inline-flex; align-items: center; gap: 4px; \}/, "one rule draws each run");
    assert.match(tile, /box-sizing: border-box; height: 20px; width: 20px;/, "the tile takes the standard icon's box, its border inside it");
    assert.match(tile, /border: 1px solid var\(--border-default\); background: var\(--surface-elevated\); color: var\(--text-secondary\);/, "its colors are tokens");
    assert.doesNotMatch(tile.replace(/var\([^)]*\)/g, ""), /#[0-9a-fA-F]{3,8}\b|\b(?:hsl|hsla|oklch|rgb|rgba)\(|:\s*(?:black|white)\b/, "and no color literal");
  });

  test("the Services link's icons draw at the toolbar icons' size and the link takes a button's line height, its icon run's rule shared with a Sources cell's", () => {

    // The toolbar buttons' icons carry their size as attributes, so the link's rule is read against the size each of them draws at.
    const lines = generateLandingPageStyles().split("\n");
    const sizes = new Set([ ICON_BOLT, ICON_MANAGE, ICON_TRANSFER ].map((icon) => /^<svg width="(\d+)" height="\1"/u.exec(icon)?.[1] ?? "unsized"));
    const [size = ""] = sizes;

    assert.ok((sizes.size === 1) && !sizes.has("unsized"), "precondition: the toolbar icons draw square at one size");
    assert.ok(lines.includes(".services-link-icons .provider-icon-tile, .services-link-icons .provider-icon { height: " + size + "px; width: " + size + "px; }"),
      "the link's icons, and the tile standing in for one, draw at the toolbar icons' size");
    assert.ok(lines.includes(".services-link-row .btn { line-height: normal; }"), "the link takes a button's line height");
    assert.ok(lines.includes(".services-link-icons, .sources-cell-icons { display: inline-flex; align-items: center; gap: 4px; }"),
      "the run's shared rule stands as it is");
    assert.ok(lines.some((line) => line.startsWith(".provider-icon { height: 20px; width: 20px; ")), "the standard icon keeps its size");
    assert.deepEqual(lines.filter((line) => line.includes(".sources-cell-icons .")), [], "and no rule sizes a Sources cell's icons apart from it");
  });

  test("a generic service icon inside a button takes the button's text color, and keeps its own everywhere else", () => {

    const lines = generateLandingPageStyles().split("\n");

    assert.ok(lines.includes(".provider-generic-icon { display: inline-flex; flex-shrink: 0; color: var(--text-secondary); }"),
      "the icon draws in the secondary text color by itself");
    assert.ok(lines.includes(".btn .provider-generic-icon { color: inherit; }"), "and in a button's own text color inside one");
  });

  test("includes browse-channel-list styling for the channel browse modal", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.browse-channel-list\s*\{/);
    assert.match(css, /\.browse-toolbar\s*\{/);
  });

  test("adds only each place's own rule to the shared badge, and names no hand-drawn badge class", () => {

    // The stream table's badge, the browse view's tier badge and the tag pills draw through the shared badge component, whose variants carry their colors and
    // shapes, so this stylesheet adds only what each place needs and keeps no rule for a badge class drawn by hand.
    const css = generateLandingPageStyles();

    assert.match(css, /\.streams-table \.badge \{ vertical-align: middle; \}/);
    assert.match(css, /\.browse-channel-meta \.badge \{ flex-shrink: 0; \}/);
    assert.match(css, /\.tag-checkbox-label \.badge \{ cursor: pointer; \}/);
    assert.match(css, /\.tag-deleted \.badge \{ opacity: 0\.5; text-decoration: line-through; \}/);
    assert.doesNotMatch(css, /--badge-flag/, "no rule reads the flag tokens itself");

    // The hand-drawn family classes are composed from their family names, so the repository sweep that holds those classes absent from the source stays clean.
    for(const family of [ "browse-tier", "native", "tag" ]) {

      assert.equal(css.includes("." + family + "-badge"), false, "no rule names the " + family + " family's hand-drawn badge class");
    }
  });

  test("the rules of the Services tab, the channel editor and the source panels read theme tokens, with no color literal, so dark mode follows", () => {

    // A rule of these families colors through var() alone. The prefixes cover the list, the panels, the editor's rows, tabs and id rules, the Sources cell and the link,
    // and a rule with no color at all passes, because the check reads only what a rule holds.
    const families = [ "#channel-editor", ".channel-editor", ".channel-sources-off", ".service-", ".services-", ".source-", ".sources-" ];
    const lines = generateLandingPageStyles().split("\n").filter((line) => families.some((family) => line.includes(family)));
    const literal = /#[0-9a-fA-F]{3,8}\b|\b(?:hsl|hsla|oklch|rgb|rgba)\(|:\s*(?:black|white)\b/;

    assert.ok(lines.length > 20, "the families hold rules to read");
    assert.deepEqual(lines.filter((line) => literal.test(line.replace(/var\([^)]*\)/g, ""))), []);
  });

  test("the stream table's source icon, fallback line and list of the sources tried read theme tokens, with no color literal", () => {

    const lines = generateLandingPageStyles().split("\n").filter((line) => [ ".stream-via", ".stream-fallback", ".details-sources" ].some((name) => line.includes(name)));
    const literal = /#[0-9a-fA-F]{3,8}\b|\b(?:hsl|hsla|oklch|rgb|rgba)\(|:\s*(?:black|white)\b/;

    assert.equal(lines.length, 3, "each rule is in the sheet");
    assert.ok(lines.filter((line) => line.includes(".stream-fallback ")).every((line) => /color: var\(--text-(?:muted|secondary)\)/.test(line)),
      "the fallback line colors through a token");
    assert.deepEqual(lines.filter((line) => literal.test(line.replace(/var\([^)]*\)/g, ""))), []);
  });

  test("the auto-number row reads its own name in the sheet and the panel", () => {

    assert.match(generateLandingPageStyles(), /\.quick-action-row \{/);
    assert.equal(generateLandingPageStyles().includes("bulk-assign"), false);
  });

  test("returns identical output across calls", () => {

    // The function should be a pure derivation from OPTIONAL_COLUMNS. Two calls produce byte-identical output; locking this catches any accidental Date.now()
    // or other nondeterministic input creep.
    assert.equal(generateLandingPageStyles(), generateLandingPageStyles());
  });

  test("opens and closes braces in matched pairs", () => {

    // Crude structural check - count opening vs. closing braces. A mismatched pair would mean the CSS will not parse correctly in the browser. This is a cheap
    // syntactic rule that does not require a full CSS parser.
    const css = generateLandingPageStyles();
    const opens = (css.match(/\{/g) ?? []).length;
    const closes = (css.match(/\}/g) ?? []).length;

    assert.equal(opens, closes, "brace count mismatch (opens=" + String(opens) + ", closes=" + String(closes) + ")");
  });
});
