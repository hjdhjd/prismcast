/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * styles.test.ts: Unit tests for the landing page CSS generator. The module exports a single function that produces a long string of CSS rules. We do not run
 * the CSS through a parser (that would add a dependency) - instead we lock in these structural rules: the output is a non-empty string, the major class
 * groups (header, wizard modal, channel table, toast, etc.) are present, theme variables drive colors rather than literal hex codes for most rules, and the
 * generator stays composed from the OPTIONAL_COLUMNS source of truth.
 */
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

    // Wizard modals share a documented shell architecture (.wizard-modal -> .wizard-modal-content -> .wizard-header etc.). The shell builder relies on these
    // classes being styled. Locking the core shell classes keeps a refactor from removing one and silently breaking modal layout.
    const css = generateLandingPageStyles();

    assert.match(css, /\.wizard-modal\s*\{/);
    assert.match(css, /\.wizard-modal-content\s*\{/);
    assert.match(css, /\.wizard-header\s*\{/);
    assert.match(css, /\.wizard-content\s*\{/);
  });

  test("includes the channel table class hierarchy and wrapper", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.channel-table-wrapper\s*\{/, "wrapper exists");
    assert.match(css, /\.channel-table\s*\{/, "table base rule");
    assert.match(css, /\.channel-table\s+th/, "header cell rule");
  });

  test("keeps an open edit form inside the channel table's visible width, and a channel form's controls inside the form at every width", () => {

    /* The frame around the wrapper is the query container the edit form's width bound reads, and it carries the space under the table in the wrapper's place.
     * The edit cell does not clip, so the wrapper stays the scroll container the sticky form sticks to. The form is sticky at the cell padding, border-box sized
     * and bounded by the frame's inline size less that padding on each side, the padding read from the one property the cells are padded by. At every width a
     * channel form's select may shrink and its button row wraps, so the controls fit a bounded form, and neither rule sits inside a media block. Each rule here
     * sits on one line of the sheet, so each assertion reads the line its rule opens rather than a match anywhere in the sheet.
     */
    const lines = generateLandingPageStyles().split("\n");
    const rule = (opening: string): string => lines.find((line) => line.startsWith(opening)) ?? "";
    const form = rule(".channel-table td[colspan] > .channel-form {");

    assert.match(rule(".channel-table-frame {"), /container-type: inline-size;/, "the frame is an inline-size query container");
    assert.match(rule(".channel-table-frame {"), /margin-bottom: 20px;/, "the frame carries the space under the table");
    assert.match(rule(".channel-table-wrapper {"), /margin: 0 auto;/, "the wrapper leaves the space under the table to the frame");
    assert.match(rule(".channel-table {"), /--channel-table-cell-padding-inline: 12px;/, "the table states its cells' inline padding once");
    assert.match(rule(".channel-table th, .channel-table td {"), /padding: 10px var\(--channel-table-cell-padding-inline\);/, "the cells read that padding");
    assert.match(rule(".channel-table td[colspan] {"), /overflow: visible;/, "the edit cell does not clip");
    assert.match(form, /position: sticky;/, "the edit form is sticky");
    assert.match(form, /left: var\(--channel-table-cell-padding-inline\);/, "the edit form sticks at the cell padding from the visible left edge");
    assert.match(form, /box-sizing: border-box;/, "the edit form's bound is its outer width");
    assert.match(form, /max-width: calc\(100cqi - 2 \* var\(--channel-table-cell-padding-inline\)\);/,
      "the edit form is bounded by the frame's inline size less the cell padding on each side");
    assert.equal(rule(".channel-form .form-select {"), ".channel-form .form-select { flex-shrink: 1; min-width: 0; }",
      "a channel form's select may shrink at every width");
    assert.equal(rule(".channel-form .form-buttons {"), ".channel-form .form-buttons { flex-wrap: wrap; }", "a channel form's button row wraps at every width");
  });

  test("fits the landing page to a phone's screen, each rule in its own phone block", () => {

    /* At phone width the header and its left group wrap, and the status group wraps, keeps the end of its line and sets each line it wraps onto against its end;
     * each header menu is as wide as its content and no wider than the body, the stream popover's show name giving way first and truncating, and the login
     * alert's menu and the health panel anchoring to the status group's end, their text wrapping; a channel toolbar's group wraps, as the Browse Channels legend
     * does; the scroll box the reference and profiles tables sit in scrolls sideways, as the streams container does; and the column hiding reaches the channel
     * table inside its wrapper alone. Each phone block sits on one line of the sheet, so each assertion reads the line its block opens.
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
    assert.ok(rule(".login-alert").includes(".header-status { position: relative; } .header-status .login-alert, .header-status .health-popover { position: static; }"),
      "the status group positions the login alert's menu and the health panel, each dropdown's own position static under a selector that outranks the dropdown rule");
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

  test("styles the login alert badge as the status group's other items and opens the health panel on hover only where the device has a pointer", () => {

    /* The badge is a plain button in the group's own color, its orange dot drawn by the stylesheet, so the badge's element holds only the server's text and the
     * alert's hide rule still reads it empty while it names no service. The health panel takes the stream popover's right-edge anchor and row form from the
     * rules it shares with it, and its hover rule sits inside the pointer query alone, since a tap's emulated hover would otherwise hold the panel open.
     */
    const lines = generateLandingPageStyles().split("\n");

    assert.ok(lines.includes("#login-alert-badge { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }"),
      "the badge is a plain button in the group's own color");
    assert.ok(lines.includes("#login-alert-badge::before, #login-alert-lines .login-alert-row::before { content: \"\\25CF\"; " +
      "color: var(--stream-recovering); margin-right: 4px; }"), "the stylesheet draws one orange dot before the badge's text and before each Overview line");
    assert.ok(lines.includes(".login-alert-service { color: var(--text-primary); font-weight: 600; }"), "the menu's service names take the primary text color");
    assert.ok(lines.includes(".stream-popover .dropdown-menu, .health-popover .dropdown-menu { right: 0; left: auto; min-width: 220px; }"),
      "the health panel drops from its button's right edge as the stream popover does");
    assert.ok(lines.some((line) => line.startsWith(".stream-popover-row, .health-popover-row { display: flex;")),
      "the health panel's rows take the stream popover's row form");
    assert.deepEqual(lines.filter((line) => line.includes(".health-popover:hover")),
      ["@media (hover: hover) { .health-popover:hover .dropdown-menu { display: block; } }"], "the panel opens on hover only inside the pointer query");
  });

  test("includes streams table styling for the overview tab", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.streams-table\s*\{/);
    assert.match(css, /#streams-container/);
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

  test("preserves the login icon's needs-sign-in red on hover", () => {

    /* The generic .btn-icon-login:hover rule recolors the icon with the interactive-primary color. The needs-sign-in state must survive hover (matching the
     * .btn-icon-health precedent), so a more specific compound rule locks in the delete/red variable. Without this rule, hovering a flagged channel's login icon
     * would flash it back to the neutral interactive color and hide the state the icon exists to surface.
     */
    const css = generateLandingPageStyles();

    assert.match(css, /\.btn-icon-login\.health-failed:hover\s*\{\s*color:\s*var\(--interactive-delete\);\s*\}/, "hover-preservation rule present");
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

  test("includes provider toolbar, chip, and dropdown rules used by the channel filter", () => {

    const css = generateLandingPageStyles();

    assert.match(css, /\.provider-toolbar\s*\{/);
    assert.match(css, /\.provider-chip\s*\{/);
    assert.match(css, /\.provider-dropdown-menu\s*\{/);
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
