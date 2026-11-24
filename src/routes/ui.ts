/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ui.ts: Shared UI components and utilities for PrismCast web pages.
 */
import { ACTIONS } from "./clientActions.shared.ts";
import { APPLE_TOUCH_SIZES } from "./assets.ts";
import { BADGE_VARIANTS } from "./components.shared.ts";
import type { TabGroup } from "./root/tabGroups.shared.ts";
import { generateThemeStyles } from "./theme.ts";

/* This module provides reusable UI components used across PrismCast's server-rendered pages, including the landing page and the debug page. It ensures
 * consistent styling and behavior by extracting common CSS and markup patterns. All styles use CSS custom properties from theme.ts, so every rule follows
 * the theme's light and dark modes.
 */

// Re-export components for convenience.
export { generateButton, generatePanelHeader, generateSection, generateSelect, generateStatusIndicator, generateTextInput } from "./components.ts";
export { generateBadge } from "./components.shared.ts";
export type { ButtonOptions, ButtonSize, ButtonVariant, SelectOption, SelectOptions, TextInputOptions } from "./components.ts";
export type { BadgeOptions, BadgeVariant } from "./components.shared.ts";

/**
 * Generates the base CSS styles shared across PrismCast pages. These styles provide consistent typography, layout, and basic component styling using CSS custom
 * properties for theme support.
 * @returns CSS styles as a string.
 */
export function generateBaseStyles(): string {

  return [

    // Base styles.
    "body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; max-width: 2000px; margin: 40px auto; padding: 0 20px; ",
    "line-height: 1.6; color: var(--text-primary); background: var(--surface-page); }",
    "h1 { color: var(--text-heading); border-bottom: 2px solid var(--interactive-primary); padding-bottom: 10px; }",
    "h2 { color: var(--text-heading-secondary); margin-top: 0; margin-bottom: 20px; }",
    "h3 { color: var(--text-heading-secondary); margin-top: 25px; margin-bottom: 15px; }",

    // Link styles.
    "a { color: var(--interactive-primary); text-decoration: none; }",
    "a:hover { text-decoration: underline; }",

    // Code styles.
    "code { background: var(--surface-code); padding: 2px 6px; border-radius: var(--radius-sm); font-family: 'SF Mono', Monaco, monospace; }",
    "pre { background: var(--surface-pre); padding: 15px; border-radius: var(--radius-lg); overflow-x: auto; border: 1px solid var(--border-default); ",
    "font-size: 13px; margin: 15px 0; }",

    // At phone width a long code span in running text breaks wherever it must to fit the screen, while code in a table cell stays whole, its table scrolling
    // inside its own box, because a path broken mid-segment reads worse than a table that scrolls.
    "@media (max-width: 768px) { code { overflow-wrap: anywhere; } td code { overflow-wrap: normal; } }",

    // Table styles.
    "table { border-collapse: collapse; width: 100%; margin: 15px 0; }",
    "th, td { text-align: left; padding: 10px 12px; border: 1px solid var(--border-default); }",
    "th { background: var(--table-header-bg); font-weight: 600; }",
    "tr:nth-child(even) { background: var(--table-row-even); }",

    // Header styles.
    ".header { display: flex; align-items: center; gap: 20px; border-bottom: 2px solid var(--interactive-primary); padding-bottom: 15px; margin-bottom: 20px; }",
    ".logo { height: 80px; width: auto; }",
    ".header h1 { border-bottom: none; padding-bottom: 0; margin: 0; }",

    // Section styles.
    ".section { margin-bottom: 30px; }",

    // Status box styles (success, error, warning).
    ".success { background: var(--status-success-bg); border: 1px solid var(--status-success-border); }",
    ".success-title { color: var(--status-success-text); }",
    ".error { background: var(--status-error-bg); border: 1px solid var(--status-error-border); }",
    ".error-title { color: var(--status-error-text); }",
    ".warning { background: var(--status-warning-bg); border: 1px solid var(--status-warning-border); }",
    ".warning-title { color: var(--status-warning-text); }",

    // Button styles.
    ".btn { padding: 10px 20px; border: none; border-radius: var(--radius-lg); cursor: pointer; font-size: 14px; font-weight: 500; ",
    "transition: background-color 0.2s; }",
    ".btn-primary { background: var(--interactive-primary); color: var(--text-inverse); }",
    ".btn-primary:hover { background: var(--interactive-primary-hover); }",
    ".btn-secondary { background: var(--interactive-secondary); color: var(--text-inverse); }",
    ".btn-secondary:hover { background: var(--interactive-secondary-hover); }",
    ".btn-danger { background: var(--interactive-danger); color: var(--text-inverse); }",
    ".btn-danger:hover { background: var(--interactive-danger-hover); }",
    ".btn-success { background: var(--interactive-success); color: var(--text-inverse); }",
    ".btn-success:hover { background: var(--interactive-success-hover); }",
    ".btn-edit { background: var(--interactive-edit); color: var(--text-inverse); }",
    ".btn-edit:hover { background: var(--interactive-edit-hover); }",
    ".btn-delete { background: var(--interactive-delete); color: var(--text-inverse); }",
    ".btn-delete:hover { background: var(--interactive-delete-hover); }",
    ".btn-group { display: flex; gap: 6px; }",
    ".btn-sm { padding: 6px 12px; font-size: 12px; white-space: nowrap; }",
    ".btn:disabled { opacity: 0.6; cursor: not-allowed; }",

    // A link styled as a button reads as a button, so it never underlines on hover. The selector outranks the link hover rule above on specificity.
    "a.btn:hover { text-decoration: none; }",

    // Badge styles. Each variant's colors come from one rule mapped over BADGE_VARIANTS, so a variant added to the tuple gets its rule here and owes its
    // background and text tokens in the theme.
    ".badge { display: inline-block; padding: 3px 8px; border-radius: var(--radius-sm); font-size: 11px; font-weight: 600; }",
    ...BADGE_VARIANTS.map((variant) => ".badge-" + variant + " { background: var(--badge-" + variant + "-bg); color: var(--badge-" + variant + "-text); }"),

    // The flag and tag variants keep a shape of their own: the flag is the compact uppercase label the stream table and the browse view draw, and the tag is the outlined
    // pill every tag surface draws. Each rule follows the base rule above, whose properties it overrides at equal specificity.
    ".badge-flag { font-size: 10px; letter-spacing: 0.5px; padding: 1px 5px; text-transform: uppercase; }",
    ".badge-tag { border: 1px solid var(--border-default); border-radius: 10px; font-weight: 500; margin: 1px 2px; padding: 1px 7px; }",

    // A badge inside a settings field's label sits apart from the label text.
    ".form-label .badge { margin-left: 10px; }",

    // Status indicator styles.
    ".status-indicator { white-space: nowrap; }",
    ".status-dot { margin-right: 4px; }",
    ".status-healthy .status-dot { color: var(--stream-healthy); }",
    ".status-buffering .status-dot { color: var(--stream-buffering); }",
    ".status-recovering .status-dot { color: var(--stream-recovering); }",
    ".status-stalled .status-dot { color: var(--stream-stalled); }",
    ".status-error .status-dot { color: var(--stream-error); }",

    // Form styles.
    ".form-group { margin-bottom: 20px; padding: 15px; background: var(--form-bg); border-radius: var(--radius-lg); }",
    ".form-group.disabled { background: var(--form-bg-disabled); }",
    ".form-group.depends-disabled { opacity: 0.45; pointer-events: none; }",
    ".form-row { display: flex; align-items: center; gap: 15px; margin-bottom: 8px; }",
    ".form-row label { display: block; font-weight: 600; margin-bottom: 5px; font-size: 13px; }",
    ".form-label { font-weight: 600; min-width: 200px; }",

    // At phone width a label-and-field row puts its label on a line of its own, with the field, its unit and its reset button on the line below, in the
    // channel forms and the settings form alike, while a checkbox row keeps its label beside the box on one line. The row gap is zero, so the label's own bottom
    // margin alone separates it from its field and each label sits nearer its field than the hint of the row above. A field with no narrow or medium width class
    // fills the room its unit and reset button leave and may shrink to it, a narrow or medium field keeps its width, and any other child, such as the tags grid
    // or the service pills, keeps its own sizing. The label's minimum width is lifted in every row, so a checkbox row fits as well. Each selector outranks the
    // rule it adjusts on specificity, because this block sits ahead of the field-width classes and the landing sheet.
    "@media (max-width: 768px) { .form-row:not(.form-row-checkbox) { flex-wrap: wrap; row-gap: 0; } .form-row:not(.form-row-checkbox) > label { flex-basis: 100%; } " +
      ".form-row > .form-input:not(.field-narrow):not(.field-medium), .form-row > .form-select:not(.field-narrow):not(.field-medium) { flex: 1 1 0; min-width: 0; } " +
      ".form-row > .form-label { min-width: 0; } }",

    // Base input and select styles. Uses class selectors only for predictable specificity. All form inputs should use the .form-input class, and all form selects
    // should use the .form-select class.
    ".form-input { flex: 1; padding: 8px 12px; border: 1px solid var(--form-input-border); border-radius: var(--radius-md); font-size: 14px; ",
    "background: var(--form-input-bg); color: var(--text-primary); }",
    ".form-select { flex: 0 0 auto; padding: 8px 12px; border: 1px solid var(--form-input-border); border-radius: var(--radius-md); ",
    "background: var(--form-input-bg); color: var(--text-primary); font-size: 14px; cursor: pointer; }",
    ".form-checkbox { flex: none; width: 18px; height: 18px; cursor: pointer; accent-color: var(--interactive-primary); }",
    ".checkbox-list-grid { font-size: 13px; }",

    // Focus states.
    ".form-input:focus, .form-select:focus { border-color: var(--interactive-primary); outline: none; box-shadow: 0 0 0 2px var(--border-focus); }",

    // Disabled states.
    ".form-input:disabled, .form-select:disabled { background: var(--form-bg-disabled); cursor: not-allowed; color: var(--text-disabled); }",
    ".form-checkbox:disabled { cursor: not-allowed; opacity: 0.5; }",

    // Error states.
    ".form-input.error, .form-select.error { border-color: var(--status-error-border); background: var(--status-error-bg); }",

    // Field width classes using compound selectors for sufficient specificity to override the base flex: 1 rule. Inputs use fixed widths for predictable numeric
    // content. Selects use min-width to ensure minimum sizing while allowing growth for longer option text.
    ".form-input.field-narrow { flex: none; width: 55px; }",
    ".form-input.field-medium { flex: none; width: 100px; }",
    ".form-input.field-wide { flex: none; width: 200px; }",
    ".form-select.field-narrow { min-width: 55px; }",
    ".form-select.field-medium { min-width: 100px; }",
    ".form-select.field-wide { min-width: 200px; }",

    // Form metadata styles.
    ".form-unit { color: var(--text-secondary); font-size: 13px; min-width: 40px; }",
    ".form-description { color: var(--text-secondary); font-size: 13px; margin-top: 5px; }",
    ".form-default { color: var(--text-muted); font-size: 12px; margin-top: 3px; }",
    ".form-env, .form-pending { color: var(--status-warning-text); font-size: 12px; margin-top: 3px; }",
    ".form-env { font-style: italic; }",
    ".form-error { color: var(--status-error-text); font-size: 12px; margin-top: 3px; }",
    ".form-warning { color: var(--status-warning-text); font-size: 12px; margin-top: 5px; padding: 6px 10px; background: var(--status-warning-bg); ",
    "border-radius: var(--radius-sm); }",
    ".hint { color: var(--text-secondary); font-size: 12px; margin-top: 1px; margin-bottom: 15px; }",
    ".predefined-hint { padding: 8px 12px; background: var(--surface-elevated); border-radius: var(--radius-sm); border-left: 3px solid var(--interactive-primary); }",
    ".predefined-hint a { color: var(--interactive-primary); }",

    // Button row.
    ".button-row { margin-top: 30px; padding: 20px 0; border-top: 1px solid var(--border-default); display: flex; gap: 15px; }",
    ".form-buttons { display: flex; gap: 10px; margin-top: 20px; }",

    // Config path display.
    ".config-path { margin-top: 20px; padding-top: 15px; border-top: 1px solid var(--border-default); font-size: 13px; color: var(--text-secondary); }",

    // Panel header.
    ".panel-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; padding-bottom: 15px; ",
    "border-bottom: 1px solid var(--border-light); }",
    ".panel-reset { font-size: 13px; }",

    /* Collapsible sections for Advanced tab. Each header is a button drawn as a full-width row, in the page's font and line height rather than a button's own.
     * The section clips its overflow, so the header's focus ring is drawn inside its edge.
     */
    ".advanced-section { margin-bottom: 16px; border: 1px solid var(--border-default); border-radius: var(--radius-lg); overflow: hidden; }",
    ".section-header { display: flex; align-items: center; padding: 14px 18px; cursor: pointer; background: var(--surface-elevated); ",
    "transition: background 0.15s; user-select: none; width: 100%; box-sizing: border-box; border: none; font-family: inherit; line-height: inherit; ",
    "text-align: left; }",
    ".section-header:hover { background: var(--surface-code); }",
    ".section-header:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }",
    ".section-chevron { margin-right: 12px; font-size: 10px; color: var(--text-secondary); transition: transform 0.2s; }",
    ".section-header[aria-expanded=\"true\"] .section-chevron { transform: rotate(90deg); }",
    ".section-title { font-weight: 600; font-size: 14px; color: var(--text-primary); }",
    ".section-count { margin-left: 10px; color: var(--text-muted); font-size: 13px; font-weight: normal; }",
    ".section-content { display: none; padding: 20px; border-top: 1px solid var(--border-default); background: var(--surface-page); }",
    ".section-content.expanded { display: block; }",
    ".section-content .form-group:last-child { margin-bottom: 0; }",

    // Non-collapsible sections for Settings tab.
    ".settings-section { margin-bottom: 28px; }",
    ".settings-section:last-child { margin-bottom: 0; }",
    ".settings-section-header { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px; color: var(--text-secondary); ",
    "margin-bottom: 12px; padding-bottom: 8px; border-bottom: 1px solid var(--border-light); }"
  ].join("\n");
}

/**
 * Builds the selector list that matches the element a selector names for whichever tab is the group's selection. A selector cannot compare the root attribute with
 * an attribute of the element it matches, so the list holds one entry per tab, and a style rule for the selected panel or button keys off the list.
 * @param group - The tab group.
 * @param selectorFor - Returns the selector for one tab's element.
 * @returns The selector list.
 */
export function selectedTabSelector(group: TabGroup, selectorFor: (id: string) => string): string {

  return group.ids.map((id) => ":root[" + group.attribute + "=\"" + id + "\"] " + selectorFor(id)).join(", ");
}

/**
 * Generates the CSS styles for the tabbed interface. These styles provide the tab bar, tab buttons, and panel containers, and show the panel and mark the button
 * of the tab the group's root attribute selects.
 * @param group - The tab group the styles show.
 * @returns CSS styles as a string.
 */
export function generateTabStyles(group: TabGroup): string {

  return [

    // Tab bar container.
    ".tab-bar { display: flex; border-bottom: 2px solid var(--tab-border); margin-bottom: 0; gap: 4px; flex-wrap: wrap; }",

    // Tab buttons.
    ".tab-btn { padding: 12px 20px; border: none; background: var(--tab-bg); cursor: pointer; font-size: 14px; font-weight: 500; color: var(--tab-text); ",
    "border-radius: var(--radius-lg) var(--radius-lg) 0 0; transition: all 0.2s; position: relative; top: 2px; }",
    ".tab-btn:hover { background: var(--tab-bg-hover); color: var(--tab-text-hover); }",
    selectedTabSelector(group, (id) => ".tab-btn[data-category=\"" + id + "\"]") + " { background: var(--tab-bg-active); color: var(--tab-text-active); " +
      "border: 2px solid var(--tab-border); border-bottom: 2px solid var(--tab-bg-active); }",
    ".tab-btn.has-error { color: var(--tab-error); }",
    selectedTabSelector(group, (id) => ".tab-btn.has-error[data-category=\"" + id + "\"]") + " { color: var(--tab-error); }",

    // Tab panels.
    ".tab-panel { display: none; padding: 25px; border: 2px solid var(--tab-border); border-top: none; border-radius: 0 0 var(--radius-lg) var(--radius-lg); ",
    "background: var(--surface-page); }",
    selectedTabSelector(group, (id) => "#panel-" + id) + " { display: block; }"
  ].join("\n");
}

/**
 * Generates a main tab button HTML element. The category and label are inserted as raw markup without escaping, so each must be a server-controlled constant. The
 * button renders unselected, because the selection lives on the root element: the stylesheet marks the selected button from there, and the page's tabs set its
 * aria-selected and tabindex. Its press runs the main tab switch through the page's action dispatcher.
 * @param category - The category identifier for the tab.
 * @param label - The display label for the tab.
 * @param hasError - Whether to show an error indicator on the tab.
 * @returns HTML string for the tab button.
 */
export function generateTabButton(category: string, label: string, hasError = false): string {

  const errorClass = hasError ? " has-error" : "";

  return "<button type=\"button\" class=\"tab-btn" + errorClass + "\" data-category=\"" + category +
    "\" role=\"tab\" aria-selected=\"false\" aria-controls=\"panel-" + category + "\" tabindex=\"-1\" data-click-action=\"" + ACTIONS.switchMainTab + "\">" + label +
    "</button>";
}

/**
 * Generates a tab panel container HTML element. The stylesheet shows the panel while the root element selects its tab.
 * @param category - The category identifier for the panel.
 * @param content - The HTML content of the panel.
 * @returns HTML string for the tab panel.
 */
export function generateTabPanel(category: string, content: string): string {

  return "<div id=\"panel-" + category + "\" class=\"tab-panel\" role=\"tabpanel\">" + content + "</div>";
}

/**
 * Generates the common page wrapper HTML structure with head, styles, and body. Automatically includes the theme styles. The title is inserted as raw markup
 * without escaping, so it must be a server-controlled constant.
 * @param title - The page title.
 * @param styles - CSS styles to include in the head.
 * @param bodyContent - HTML content for the body.
 * @param headTags - Optional markup for the head, the tags that run the page's entry: its preload links and its module tag, which apply the browser's theme
 *   choice and the page's other load-time state before the first paint.
 * @returns Complete HTML document string.
 */
export function generatePageWrapper(title: string, styles: string, bodyContent: string, headTags = ""): string {

  // Theme styles must come first so other styles can reference CSS variables.
  const allStyles = [ generateThemeStyles(), styles ].join("\n");

  return [
    "<!DOCTYPE html>",
    "<html lang=\"en\">",
    "<head>",
    "<meta charset=\"UTF-8\">",
    "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">",
    "<meta name=\"color-scheme\" content=\"light dark\">",
    "<title>" + title + "</title>",

    // The brand's icons: the multi-size favicon and the scalable one, an Apple touch icon at each size a device asks for, and the web manifest that lists the
    // installable app's icons.
    "<link rel=\"icon\" href=\"/favicon.ico\" sizes=\"16x16 32x32 48x48 64x64 128x128 256x256\">",
    "<link rel=\"icon\" href=\"/favicon.svg\" type=\"image/svg+xml\" sizes=\"any\">",
    ...APPLE_TOUCH_SIZES.map((size) => "<link rel=\"apple-touch-icon\" sizes=\"" + size + "\" href=\"/apple-touch-icon-" + size + ".png\">"),
    "<link rel=\"manifest\" href=\"/manifest.webmanifest\">",

    // The page's entry is named ahead of the styles, so the browser starts fetching its modules while the rest of the head parses. Its tag holds the first paint
    // until the entry has run, so the first frame already draws the stored theme and the page's other load-time state.
    ...(headTags ? [headTags] : []),
    "<style>",
    allStyles,
    "</style>",
    "</head>",
    "<body>",
    bodyContent,
    "</body>",
    "</html>"
  ].join("\n");
}
