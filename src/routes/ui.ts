/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ui.ts: Shared UI components and utilities for PrismCast web pages.
 */
import { THEME_CHOICE, generateThemeStyles } from "./theme.ts";
import { APPLE_TOUCH_SIZES } from "./assets.ts";
import { BADGE_VARIANTS } from "./components.ts";

/* This module provides reusable UI components used across PrismCast's server-rendered pages, including the landing page and the debug page. It ensures
 * consistent styling and behavior by extracting common CSS and JavaScript patterns. All styles use CSS custom properties from theme.ts, so every rule follows
 * the theme's light and dark modes.
 */

// Re-export components for convenience.
export { generateBadge, generateButton, generatePanelHeader, generateSection, generateSelect, generateStatusIndicator, generateTextInput } from "./components.ts";
export type { BadgeOptions, BadgeVariant, ButtonOptions, ButtonSize, ButtonVariant, SelectOption, SelectOptions, TextInputOptions } from "./components.ts";

/**
 * A set of tabs that show one at a time: the main tabs, or one tab's subtabs. The page records the group's selected tab as an attribute on its root element, which
 * the selection script sets before the body draws and the group's switcher sets after, and the group's style rules read that attribute to show the selected panel
 * and mark the selected button. The attribute is the one record of the selection.
 */
export interface TabGroup {

  // The root element attribute that records the selected tab.
  readonly attribute: string;

  // The tab ids in the order the tab bar shows them. The first is the default, selected when neither the address nor the saved choice names one of them.
  readonly ids: readonly string[];

  // The main tab a subtab group belongs to. The address names a subtab in its second segment, and only while its first segment names this tab ("#config/backup").
  // A group without one is the main group, which the address names in its first segment.
  readonly parent?: string;

  // The localStorage key that keeps the selection for the next visit.
  readonly storageKey: string;
}

/**
 * Options for configuring the tab script behavior.
 */
export interface TabScriptOptions {

  // The tab group the script switches, whose root attribute it writes and whose storage key keeps the selection.
  group: TabGroup;

  // Whether to hide an element when on a specific tab.
  hideElementOnTab?: {

    elementId: string;
    tabName: string;
  };
}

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
 * Generates the script that selects each group's tab before the page draws. Emitted ahead of the body's content, it takes each group's tab from the address, then
 * the saved choice, then the group's first tab, and records it on the root element, so the first paint already shows the selected tabs rather than switching to
 * them once the rest of a large page has parsed. The switchers read the selection from there and never resolve it again.
 * @param groups - Every tab group on the page.
 * @returns HTML script block.
 */
export function generateTabSelectionScript(groups: readonly TabGroup[]): string {

  return [
    "<script>",
    "(function() {",
    "  const parts = window.location.hash.slice(1).split('/');",
    "  for(const group of " + JSON.stringify(groups) + ") {",

    // A storage read that throws (private browsing, disabled storage) leaves the address and the default to select the tab.
    "    let saved = null;",
    "    try { saved = localStorage.getItem(group.storageKey); } catch(e) {}",
    "    const named = group.parent ? ((parts[0] === group.parent) ? parts[1] : null) : parts[0];",
    "    const id = [ named, saved ].find((candidate) => group.ids.includes(candidate)) ?? group.ids[0];",
    "    document.documentElement.setAttribute(group.attribute, id);",
    "  }",
    "})();",
    "</script>"
  ].join("\n");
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
 * Generates the JavaScript for tab switching functionality. This script handles click events on tab buttons, keyboard navigation, hash-based URL navigation,
 * and localStorage persistence of the selected tab. It dispatches a "tabactivated" CustomEvent (detail: { category }) on every tab switch, including the
 * initial load; subtab controllers (config, channels) listen for this event to initialize their content when their parent tab becomes active. It also owns the
 * row step: an address naming a Services tab row, from a followed link or on a first load, has its row located through the configuration script's
 * showServiceRow and is written back less its row.
 * @param options - Configuration options for the tab script.
 * @returns JavaScript code as a string wrapped in script tags.
 */
export function generateTabScript(options: TabScriptOptions): string {

  const { group, hideElementOnTab } = options;

  const hideLogic = hideElementOnTab ?
    "    if(hideElement) {\n      hideElement.style.display = (category === '" + hideElementOnTab.tabName + "') ? 'none' : 'flex';\n    }" :
    "";

  const hideElementSelector = hideElementOnTab ?
    "  var hideElement = document.getElementById('" + hideElementOnTab.elementId + "');\n" :
    "";

  return [
    "<script>",
    "(function() {",

    // Parse hash to extract main tab, optional subtab and the third part, a Services tab row, which only #channels/services/<tag> carries. This script alone reads
    // the row; the selection script reads the tab and the subtab alone.
    "  function parseHash() {",
    "    var hash = window.location.hash.slice(1);",
    "    if(!hash) return { tab: null, subtab: null, row: null };",
    "    var parts = hash.split('/');",
    "    return { tab: parts[0] || null, subtab: parts[1] || null, row: parts[2] || null };",
    "  }",

    // The address of a tab and an optional subtab, the one composition of an address this script writes.
    "  function hashOf(tab, subtab) {",
    "    return '#' + tab + (subtab ? '/' + subtab : '');",
    "  }",

    // Update URL hash without triggering hashchange handler.
    "  var updatingHash = false;",
    "  function updateHash(tab, subtab) {",
    "    updatingHash = true;",
    "    var newHash = hashOf(tab, subtab);",
    "    if(window.location.hash !== newHash) {",
    "      window.location.hash = newHash;",
    "    }",
    "    setTimeout(function() { updatingHash = false; }, 0);",
    "  }",

    // Tab switching function. The root attribute is the selection, which the stylesheet reads to show the panel and mark the button, and the button attributes
    // carry it to assistive technology and keyboard focus.
    "  function switchTab(category, updateUrl) {",
    "    document.documentElement.setAttribute('" + group.attribute + "', category);",
    "    var tabs = document.querySelectorAll('.tab-btn');",
    hideElementSelector,
    "    for(var i = 0; i < tabs.length; i++) {",
    "      var selected = tabs[i].getAttribute('data-category') === category;",
    "      tabs[i].setAttribute('aria-selected', selected ? 'true' : 'false');",
    "      tabs[i].setAttribute('tabindex', selected ? '0' : '-1');",
    "    }",
    hideLogic,

    // Persist the selected tab to localStorage for restoration on the next visit. A failure here (private browsing, disabled storage, quota errors)
    // is non-fatal because tab selection still resolves via the hash or the default tab on the next load.
    "    try { localStorage.setItem('" + group.storageKey + "', category); } catch(e) {}",
    "    if(updateUrl !== false) {",
    "      var parsed = parseHash();",

    // A subtab id belongs to the tab it was parsed from, so it carries only when the switch stays on that tab. A cross-tab switch writes a bare tab hash and
    // the destination's own subtab controller keeps whatever state it already had - no restore mechanism runs or needs to. Adding a new subtabbed tab needs
    // no change here; the tab-specific wiring lives in the hashchange handler below and in the matching window.switch*Subtab registrations.
    "      var subtab = (category === parsed.tab) ? parsed.subtab : null;",
    "      updateHash(category, subtab);",
    "    }",

    // Signal that a tab has been activated. Subtab controllers (config, channels) listen for this event to initialize their content when their
    // parent tab becomes active.
    "    document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: category } }));",
    "  }",

    // Expose switchTab as window.switchMainTab, the page-level handle for switching the main tab from outside this closure. Subtab controllers do not call
    // it...they react to the tabactivated event above, and the hashchange handler below reaches them through their own window.switch*Subtab registrations.
    "  window.switchMainTab = switchTab;",

    // Attach click handlers to tabs.
    "  var tabBtns = document.querySelectorAll('.tab-btn');",
    "  for(var i = 0; i < tabBtns.length; i++) {",
    "    tabBtns[i].addEventListener('click', function() {",
    "      switchTab(this.getAttribute('data-category'));",
    "    });",
    "  }",

    // Keyboard navigation for tabs.
    "  var tabBar = document.querySelector('.tab-bar');",
    "  if(tabBar) {",
    "    tabBar.addEventListener('keydown', function(e) {",
    "      if(e.key === 'ArrowRight' || e.key === 'ArrowLeft') {",
    "        var tabs = Array.prototype.slice.call(document.querySelectorAll('.tab-btn'));",
    "        var categories = tabs.map(function(tab) { return tab.getAttribute('data-category'); });",
    "        var idx = categories.indexOf(document.documentElement.getAttribute('" + group.attribute + "'));",
    "        if(e.key === 'ArrowRight') { idx = (idx + 1) % tabs.length; }",
    "        else { idx = (idx - 1 + tabs.length) % tabs.length; }",
    "        tabs[idx].focus();",
    "        switchTab(tabs[idx].getAttribute('data-category'));",
    "      }",
    "    });",
    "  }",

    /* Locate the Services tab row an address names, the login alert's link to a service's automatic login switch, once the tab and its subtab are open: the
     * configuration script's showServiceRow, when the page defines it, scrolls to the row, highlights it and focuses its switch. The address is then written back
     * less its row through history.replaceState, which replaces the row address's own history entry and in a browser fires no hashchange, so the row address never
     * stays in the history or the address bar, Back from the Services tab returns to the page the link was followed from, and a reload locates no row again. A
     * write through updateHash would push an entry instead, and Back would land on the row address, locate the row once more and push again, so Back could never
     * leave the tab.
     */
    "  function showAddressedRow() {",
    "    var parsed = parseHash();",
    "    if((parsed.tab !== 'channels') || (parsed.subtab !== 'services') || !parsed.row) return;",
    "    if(window.showServiceRow) window.showServiceRow(parsed.row);",
    "    history.replaceState(history.state, '', hashOf(parsed.tab, parsed.subtab));",
    "  }",

    // Handle browser back/forward navigation, and a followed link to a row once its subtab is open.
    "  window.addEventListener('hashchange', function() {",
    "    if(updatingHash) return;",
    "    var parsed = parseHash();",
    "    if(parsed.tab && document.querySelector('.tab-btn[data-category=\"' + parsed.tab + '\"]')) {",
    "      switchTab(parsed.tab, false);",
    "      if(parsed.tab === 'config' && parsed.subtab && window.switchConfigSubtab) {",
    "        window.switchConfigSubtab(parsed.subtab, false);",
    "      }",
    "      if(parsed.tab === 'channels' && parsed.subtab && window.switchChannelsSubtab) {",
    "        window.switchChannelsSubtab(parsed.subtab, false);",
    "      }",
    "      showAddressedRow();",
    "    }",
    "  });",

    // The selection script chose the tab before the page drew. Switching to it here marks its button, writes the address when the address named no tab, and
    // signals the tab's activation, as a click on it would.
    "  switchTab(document.documentElement.getAttribute('" + group.attribute + "'), !parseHash().tab);",

    // A first load at a row address locates the row once the page has parsed, when every inline script of the body has run: the configuration script, emitted after
    // this one, has defined showServiceRow by then, and the Services panel's rows, which the server renders into the page, stand in the document.
    "  document.addEventListener('DOMContentLoaded', showAddressedRow);",

    "})();",
    "</script>"
  ].join("\n");
}

/**
 * Generates a tab button HTML element. The category and label are inserted as raw markup without escaping, so both must be server-controlled constants. The button
 * renders unselected, because the selection lives on the root element: the stylesheet marks the selected button from there, and the tab script sets its
 * aria-selected and tabindex.
 * @param category - The category identifier for the tab.
 * @param label - The display label for the tab.
 * @param hasError - Whether to show an error indicator on the tab.
 * @returns HTML string for the tab button.
 */
export function generateTabButton(category: string, label: string, hasError = false): string {

  const errorClass = hasError ? " has-error" : "";

  return "<button type=\"button\" class=\"tab-btn" + errorClass + "\" data-category=\"" + category +
    "\" role=\"tab\" aria-selected=\"false\" aria-controls=\"panel-" + category + "\" tabindex=\"-1\">" + label + "</button>";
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
 * Generates the common page wrapper HTML structure with head, styles, and body. Automatically includes the theme styles and the script that applies the browser's
 * theme choice before the first paint. The title is inserted as raw markup without escaping, so it must be a server-controlled constant.
 * @param title - The page title.
 * @param styles - CSS styles to include in the head.
 * @param bodyContent - HTML content for the body.
 * @param scripts - Optional JavaScript to include at the end of the body.
 * @returns Complete HTML document string.
 */
export function generatePageWrapper(title: string, styles: string, bodyContent: string, scripts = ""): string {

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

    // The stored theme choice goes on the root element ahead of the styles, so the first paint already draws the chosen mode. A stored value that names no mode
    // leaves the page on Auto, and so does a storage read that throws (private browsing, disabled storage).
    "<script>",
    "try {",
    "  const theme = localStorage.getItem('" + THEME_CHOICE.storageKey + "');",
    "  if(" + JSON.stringify(THEME_CHOICE.modes) + ".includes(theme)) document.documentElement.setAttribute('" + THEME_CHOICE.attribute + "', theme);",
    "} catch(e) {}",
    "</script>",
    "<style>",
    allStyles,
    "</style>",
    "</head>",
    "<body>",
    bodyContent,
    scripts,
    "</body>",
    "</html>"
  ].join("\n");
}
