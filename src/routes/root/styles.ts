/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * styles.ts: Landing page CSS generator for PrismCast.
 */
import { CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP, MAIN_TAB_GROUP } from "./tabGroups.shared.ts";
import { LOAD_NOTICE_CLASS, LOAD_PENDING_ATTRIBUTE } from "./loadNotice.shared.ts";
import { ROW_LIFT_SHADOW, ROW_LOCATED_MS, ROW_SLIDE_EASING, ROW_SLIDE_MS } from "./rowLanding.shared.ts";
import { OPTIONAL_COLUMNS } from "../config/index.ts";
import { THEME_CHOICE } from "../theme.shared.ts";
import { selectedTabSelector } from "../ui.ts";

/**
 * Generates additional CSS styles specific to the landing page. Uses CSS custom properties for theme support.
 * @returns CSS styles as a string.
 */
export function generateLandingPageStyles(): string {

  return [

    // Override header to use space-between for logo/title on left and status on right.
    ".header { justify-content: space-between; }",
    ".header-left { display: flex; align-items: center; gap: 20px; }",

    // At phone width the header and its left group wrap, so the version and links line and the status line take lines of their own within the body's width.
    "@media (max-width: 768px) { .header, .header-left { flex-wrap: wrap; } }",

    // Header links (GitHub, More by HJD), the span the theme control ends, whose rules follow the health indicator's below.
    ".header-links { display: flex; align-items: center; gap: 8px; font-size: 13px; }",
    ".header-links a { color: var(--text-muted); text-decoration: none; transition: color 0.2s; }",
    ".header-links a:hover { color: var(--text-primary); }",
    ".header-links-sep { color: var(--text-muted); }",

    // Header status bar styles.
    ".header-status { display: flex; gap: 20px; align-items: center; font-size: 13px; color: var(--text-secondary); }",
    ".header-status span { white-space: nowrap; }",

    // At phone width the status group wraps its items within the body's width, keeps the end of its line, and sets the items of each line it wraps onto
    // against that line's end, so every wrapped line ends at the screen's right edge, and a menu, which opens leftward from its button, opens at or near that
    // edge and stays on the screen.
    "@media (max-width: 768px) { .header-status { flex-wrap: wrap; justify-content: flex-end; margin-left: auto; } }",

    // Stream count popover. Clickable when streams are active; the popover opens under its button, its right edge at the button's, toward the header's left. The
    // browser health panel opens from its own button's right edge and sets its rows the same way, so it shares the menu's placement and the row's form here.
    "#stream-count { background: none; border: none; color: inherit; font: inherit; padding: 0; }",
    "#stream-count.clickable { cursor: pointer; }",
    "#stream-count.clickable:hover { color: var(--text-primary); }",
    ".stream-popover .dropdown-menu, .health-popover .dropdown-menu { position-area: bottom span-left; min-width: 220px; }",
    ".stream-popover-row, .health-popover-row { display: flex; align-items: center; gap: 8px; padding: 6px 12px; font-size: 13px; white-space: nowrap; " +
      "cursor: default; user-select: none; }",
    ".stream-popover-logo { height: 18px; width: auto; max-width: 80px; vertical-align: middle; }",
    ".stream-popover-channel { color: var(--text-primary); }",
    ".stream-popover-show { color: var(--text-muted); }",
    ".stream-popover-duration { color: var(--text-muted); font-variant-numeric: tabular-nums; margin-left: auto; min-width: 4.5em; text-align: right; }",

    // At phone width the popover is as wide as its content and no wider than the body, the screen less the body's inline padding, so opened at the status group's
    // end, where the block below anchors it, it stays on the screen. Its width follows its content because the channel text may wrap, which would let the menu
    // shrink to its floor under a narrow button with room left on the screen. Its show name gives way first: it takes only the room the rest of its row leaves,
    // from no width at all, and ends in an ellipsis. The channel text keeps one line while it fits beside the dot and the duration, and past that it wraps inside
    // the menu, breaking within a word only when that word alone is too wide. Its selector outranks the status group's span rule and the row's own rule, which
    // keep the row's spans on one line.
    "@media (max-width: 768px) { .stream-popover .dropdown-menu { max-width: calc(100vw - 40px); width: max-content; } " +
      ".stream-popover-row .stream-popover-channel { white-space: normal; overflow-wrap: anywhere; } " +
      ".stream-popover-show { flex: 1 1 0; min-width: 0; overflow: hidden; text-overflow: ellipsis; } }",

    // Browser health indicator and its panel. The indicator is a plain button holding the health dot and text, as the stream count is, and its panel names the
    // state the indicator shows above what each of its colors means. The panel opens on a click or a tap, as every menu does.
    "#health-popover-toggle, #theme-toggle { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }",
    "#health-popover-toggle:hover, #theme-toggle:hover { color: var(--text-primary); }",
    ".health-popover-title { color: var(--text-primary); font-weight: 600; }",
    "#health-popover-state { color: var(--text-primary); }",

    // The theme control ends the header's links, a plain button as the health indicator is, whose rules above it shares for its bare chrome and its hover. It
    // reads as one of the links, in their muted color with their fade, which its own rule here sets over the shared rule's inherited color by following it in
    // the sheet. It holds one icon for each theme choice, and the stylesheet shows the icon of the choice the root's attribute names, Auto's while it names none,
    // so the script that cycles the choice writes the attribute alone. Each icon is an image whose label names the button for assistive technology and whose
    // title names it on hover, so the shown icon alone gives the control its name.
    "#theme-toggle { display: inline-flex; align-items: center; color: var(--text-muted); transition: color 0.2s; }",
    ".theme-choice { display: none; }",
    ":root:not([" + THEME_CHOICE.attribute + "]) .theme-choice-auto { display: inline-flex; }",
    ...THEME_CHOICE.modes.map((mode) => ":root[" + THEME_CHOICE.attribute + "=\"" + mode + "\"] .theme-choice-" + mode + " { display: inline-flex; }"),

    // Login alert badge and menu. The badge reads as the group's other status items do, an orange dot before its text in the group's own color, its dot drawn by
    // the stylesheet so the badge holds only the server's text. The alert hides here while that text is empty, so the script that writes it never toggles
    // visibility. The menu opens from the badge's right edge as the stream popover does. The Overview's lines are the menu's rows, drawn with the streams
    // container's border and the badge's dot, so a lapsed login reads as one more row of the page and the Log in button is its one strong color.
    "#login-alert:has(> #login-alert-badge:empty) { display: none; }",
    "#login-alert-badge { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }",
    "#login-alert-badge::before, #login-alert-lines .login-alert-row::before { content: \"\\25CF\"; color: var(--stream-recovering); margin-right: 4px; }",
    "#login-alert-badge:hover { color: var(--text-primary); }",
    ".login-alert .dropdown-menu { position-area: bottom span-left; min-width: 260px; }",
    ".login-alert-row { display: flex; align-items: center; gap: 12px; padding: 6px 12px; font-size: 13px; white-space: nowrap; }",
    ".login-alert-service { color: var(--text-primary); font-weight: 600; }",
    ".login-alert-actions { display: inline-flex; gap: 6px; margin-left: auto; }",
    "#login-alert-lines .login-alert-row { border: 1px solid var(--border-default); border-radius: var(--radius-md); font-size: 14px; gap: 10px; " +
      "margin-bottom: 10px; padding: 8px 12px; white-space: normal; }",
    ".login-alert-words { color: var(--text-secondary); }",

    // Above phone width an Overview line keeps its service name whole and at its own width, so a long reason wraps beside the name rather than squeezing it
    // onto several lines, and it sets the dot, the name, the reason's first line and the buttons on one baseline, so a reason that wraps flows down from the line
    // the rest of the row reads on rather than up and down around it. The name's own box takes its text's baseline, since its icon's would sit lower, and the
    // icon stays centered on the name as it is in every other place the name is drawn. At phone width the line stacks and the name wraps as the rules below set.
    "@media (min-width: 769px) { #login-alert-lines .login-alert-row { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service { flex: none; white-space: nowrap; } " +
      "#login-alert-lines .login-alert-service .provider-display { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service .provider-display > :not(.provider-icon-text-sm) { align-self: center; } }",

    // At phone width the login alert's menu, the health panel and the stream popover anchor to the status group's end rather than to their own buttons, so each
    // opens at the screen's right edge wherever its button sits on the group's wrapped lines, and below the group's last line: the group carries the anchor's
    // name and each menu takes it in place of its button's, under a selector that outranks the shared menu rule. The login alert's menu and the health panel are
    // each as wide as their content, with no floor, up to the body's width, the stream popover's width set in its own block above, and their text wraps to fit,
    // breaking within a word only when that word alone is too wide. The menus sit inside the status group, whose span rule keeps every span in it on one line,
    // so the login alert's wrap names the service name's spans and outranks that rule, and the health panel's wrap is set on its rows, whose text is the row's
    // own. The Log in and Dismiss buttons stay whole, because a small button never wraps its label. An Overview line wraps its buttons below its words.
    "@media (max-width: 768px) { .login-alert .dropdown-menu, .health-popover .dropdown-menu { max-width: calc(100vw - 40px); min-width: 0; width: max-content; } " +
      ".header-status { anchor-name: --header-status; } " +
      ".header-status .login-alert .dropdown-menu, .header-status .health-popover .dropdown-menu, .header-status .stream-popover .dropdown-menu { " +
      "position-anchor: --header-status; } " +
      ".login-alert-row .login-alert-service span, .health-popover-row { white-space: normal; overflow-wrap: anywhere; } " +
      "#login-alert-lines .login-alert-row { flex-wrap: wrap; } }",

    // The load notice shows while the root element carries neither the main tab selection nor the load guard's pending attribute, which is the page whose
    // module files did not run, once the guard has spent its one reload. The rule outranks the hidden attribute's own rule, which is the browser's.
    ":root:not([" + MAIN_TAB_GROUP.attribute + "]):not([" + LOAD_PENDING_ATTRIBUTE + "]) ." + LOAD_NOTICE_CLASS + " { display: block; padding: 25px; }",

    // Subtab styles for Configuration tab. The selected subtab's button and panel follow the group's root attribute, and the settings buttons, which belong to
    // the settings form, step aside on Backup.
    ".subtab-bar { display: flex; border-bottom: 1px solid var(--border-default); margin-bottom: 20px; gap: 2px; flex-wrap: wrap; }",
    ".subtab-btn { padding: 8px 16px; border: none; background: var(--subtab-bg); cursor: pointer; font-size: 13px; font-weight: 500; ",
    "color: var(--tab-text); border-radius: var(--radius-md) var(--radius-md) 0 0; transition: all 0.2s; }",
    ".subtab-btn:hover { background: var(--subtab-bg-hover); color: var(--tab-text-hover); }",
    selectedTabSelector(CONFIG_SUBTAB_GROUP, (id) => ".subtab-btn[data-subtab=\"" + id + "\"]") + " { background: var(--subtab-bg-active); " +
      "color: var(--subtab-text-active); border-bottom: 2px solid var(--subtab-border-active); }",
    ".subtab-panel { display: none; }",
    selectedTabSelector(CONFIG_SUBTAB_GROUP, (id) => "#subtab-" + id) + " { display: block; }",
    ":root[" + CONFIG_SUBTAB_GROUP.attribute + "=\"backup\"] #settings-buttons { display: none; }",

    // Channels tab subtab styles. Scoped to avoid collision with Configuration tab subtabs.
    ".channels-subtab-bar { display: flex; border-bottom: 1px solid var(--border-default); margin-bottom: 20px; gap: 2px; flex-wrap: wrap; }",
    ".channels-subtab-btn { padding: 8px 16px; border: none; background: var(--subtab-bg); cursor: pointer; font-size: 13px; font-weight: 500; ",
    "color: var(--tab-text); border-radius: var(--radius-md) var(--radius-md) 0 0; transition: all 0.2s; }",
    ".channels-subtab-btn:hover { background: var(--subtab-bg-hover); color: var(--tab-text-hover); }",
    selectedTabSelector(CHANNELS_SUBTAB_GROUP, (id) => ".channels-subtab-btn[data-channels-subtab=\"" + id + "\"]") + " { background: var(--subtab-bg-active); " +
      "color: var(--subtab-text-active); border-bottom: 2px solid var(--subtab-border-active); }",
    ".channels-subtab-panel { display: none; }",
    selectedTabSelector(CHANNELS_SUBTAB_GROUP, (id) => "#channels-subtab-" + id) + " { display: block; }",

    // Empty state styling for panels with nothing to list (Custom Profiles, tag manager).
    ".empty-state { text-align: center; padding: 40px 20px; color: var(--text-secondary); }",
    ".empty-state-title { font-size: 16px; font-weight: 600; color: var(--text-primary); margin: 0 0 8px 0; }",
    ".empty-state-text { font-size: 14px; margin: 0; max-width: 500px; margin-left: auto; margin-right: auto; line-height: 1.5; }",

    // The page's modal dialogs. Each dialog element is its own box on the overlay surface, with no border of the browser's and the page's own text color, and its
    // backdrop is the page's dim. A closed dialog keeps the browser's hidden display, so no rule here gives a dialog a display unless it is open. The page under an
    // open modal dialog does not scroll.
    "dialog { background: var(--surface-overlay); border: none; border-radius: var(--radius-lg); color: inherit; }",
    "dialog::backdrop { background: var(--surface-backdrop); }",
    ":root:has(dialog:modal) { overflow: hidden; }",

    // Wizard modal styles. The box lays out its header, content and footer as a column while it is open.
    ".wizard-modal { box-shadow: 0 8px 32px var(--shadow-modal); width: 640px; max-width: 90vw; max-height: 85vh; flex-direction: column; overflow: hidden; ",
    "padding: 0; }",
    ".wizard-modal[open] { display: flex; }",
    ".wizard-header { display: flex; justify-content: space-between; align-items: center; padding: 16px 20px; ",
    "border-bottom: 1px solid var(--border-default); }",
    ".wizard-header-wrap { flex-wrap: wrap; align-items: flex-start; }",
    ".wizard-header h3 { margin: 0; font-size: 18px; color: var(--text-heading); }",
    ".wizard-close { background: none; border: none; font-size: 20px; cursor: pointer; color: var(--text-muted); padding: 4px 8px; }",
    ".wizard-close:hover { color: var(--text-primary); }",

    // Step indicator. Each marker is a button, drawn as the circle and label it holds in the page's font and color rather than a button's own.
    ".wizard-steps { display: flex; align-items: center; justify-content: center; padding: 16px 20px; gap: 4px; }",
    ".wizard-step { display: flex; flex-direction: column; align-items: center; gap: 4px; background: none; border: none; color: inherit; font: inherit; padding: 0; }",
    ".wizard-step-line { width: 32px; height: 2px; background: var(--border-default); margin-bottom: 18px; }",
    ".step-circle { width: 28px; height: 28px; border-radius: 50%; display: flex; align-items: center; justify-content: center; ",
    "font-size: 13px; font-weight: 600; border: 2px solid var(--border-default); color: var(--text-muted); background: var(--surface-overlay); }",
    ".wizard-step.active .step-circle { border-color: var(--interactive-primary); color: var(--interactive-primary); background: var(--surface-overlay); }",
    ".wizard-step.completed .step-circle { border-color: var(--interactive-primary); color: var(--text-inverse); background: var(--interactive-primary); }",
    ".step-label { font-size: 11px; color: var(--text-muted); }",
    ".wizard-step.active .step-label { color: var(--interactive-primary); font-weight: 600; }",
    ".wizard-step.clickable { cursor: pointer; }",
    ".wizard-step.clickable:not(.completed) .step-circle:hover { border-color: var(--interactive-primary); color: var(--interactive-primary); }",

    // Wizard content area.
    ".wizard-content { padding: 20px; overflow-y: auto; flex: 1; min-height: 300px; }",
    ".wizard-content-compact { min-height: 0; }",
    ".wizard-content .wizard-label { display: block; margin-bottom: 6px; font-weight: 500; color: var(--text-primary); font-size: 14px; }",

    // A channel form's field keeps the look every channel form field has inside the channel editor's dialog, so a text field matches the URL field beneath it.
    ".wizard-content input[type=\"text\"]:not(.form-input), .wizard-content textarea { width: 100%; padding: 8px 10px; border: 1px solid var(--border-default); ",
    "border-radius: var(--radius-md); font-size: 14px; font-family: inherit; background: var(--surface-overlay); color: var(--text-primary); ",
    "box-sizing: border-box; }",
    ".wizard-content input[type=\"text\"]:not(.form-input):focus, .wizard-content textarea:focus { outline: none; border-color: var(--interactive-primary); }",
    ".wizard-content textarea { resize: vertical; min-height: 60px; }",
    ".wizard-content .field-hint { font-size: 12px; color: var(--text-muted); margin-top: 4px; margin-bottom: 12px; }",
    ".wizard-content .field-group { margin-bottom: 16px; }",

    // Wizard profile radio buttons.
    ".wizard-profile-category { margin-bottom: 16px; }",
    ".wizard-profile-category h4 { font-size: 13px; color: var(--text-secondary); margin: 0 0 4px 0; text-transform: uppercase; letter-spacing: 0.5px; }",
    ".wizard-category-desc { font-size: 12px; color: var(--text-muted); margin-bottom: 8px; }",
    ".wizard-content label.wizard-profile-option { display: flex; align-items: flex-start; gap: 8px; padding: 8px 10px; ",
    "border: 1px solid var(--border-default); border-radius: var(--radius-md); margin-bottom: 4px; cursor: pointer; }",
    ".wizard-profile-option:hover { background: var(--surface-hover); }",
    ".wizard-profile-option input[type=\"radio\"] { margin-top: 5px; flex-shrink: 0; }",
    ".wizard-profile-option .profile-option-name { font-weight: 500; font-size: 14px; color: var(--text-primary); }",
    ".wizard-profile-option .profile-option-summary { font-weight: 400; font-size: 12px; color: var(--text-muted); }",
    ".wizard-profile-option .profile-option-desc { font-size: 12px; color: var(--text-secondary); margin-top: 2px; }",

    // Wizard strategy radio buttons.
    ".wizard-content label.wizard-strategy-option { display: flex; align-items: flex-start; gap: 8px; padding: 10px 12px; ",
    "border: 1px solid var(--border-default); border-radius: var(--radius-md); margin-bottom: 6px; cursor: pointer; }",
    ".wizard-strategy-option:hover { background: var(--surface-hover); }",
    ".wizard-strategy-option input[type=\"radio\"] { margin-top: 5px; flex-shrink: 0; }",
    ".wizard-strategy-label { font-weight: 500; font-size: 14px; color: var(--text-primary); }",
    ".wizard-strategy-desc { font-size: 12px; color: var(--text-secondary); margin-top: 2px; }",

    // Wizard flag checkboxes.
    ".wizard-content label.wizard-flag { display: flex; align-items: flex-start; gap: 8px; padding: 8px 10px; margin-bottom: 4px; }",
    ".wizard-flag input[type=\"checkbox\"] { margin-top: 5px; flex-shrink: 0; }",
    ".wizard-flag-label { font-size: 14px; color: var(--text-primary); }",
    ".wizard-flag-desc { font-size: 12px; color: var(--text-secondary); margin-top: 2px; }",

    // Wizard review summary.
    ".wizard-review-table { width: 100%; border-collapse: collapse; font-size: 14px; }",
    ".wizard-review-table td { padding: 6px 8px; border-bottom: 1px solid var(--border-default); }",
    ".wizard-review-table td:first-child { font-weight: 500; color: var(--text-secondary); width: 120px; white-space: nowrap; }",

    // Wizard validation error.
    ".wizard-error { padding: 0 20px; color: var(--status-error-text); font-size: 13px; }",

    // Wizard buttons.
    ".wizard-buttons { display: flex; justify-content: space-between; align-items: center; padding: 16px 20px; ",
    "border-top: 1px solid var(--border-default); }",

    // A footer with no left button still places these on the right, in every dialog, because they are then its only flex child.
    ".wizard-buttons-right { display: flex; gap: 8px; margin-left: auto; }",

    // Domain row for adding multiple domains.
    ".wizard-domain-row { border: 1px solid var(--border-default); border-radius: var(--radius-md); padding: 12px; margin-bottom: 8px; }",
    ".wizard-domain-row .field-group:last-child { margin-bottom: 0; }",
    ".wizard-add-domain { font-size: 13px; padding: 4px 0; }",

    // Shared wizard description and hint text. The description sits inside the header (below the title, above the border) providing modal-level context.
    // Hints are used for contextual guidance within individual steps.
    ".wizard-description { width: 100%; font-size: 13px; color: var(--text-secondary); margin-top: 6px; }",
    ".wizard-hint { font-size: 13px; color: var(--text-secondary); margin: 0 0 10px 0; }",

    // Service picker grid and cards, the first step of Browse Channels. Each card is a button filling its grid cell, drawn in the page's font family and line
    // height with its text aligned left rather than a button's own.
    ".wizard-provider-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(160px, 1fr)); gap: 10px; }",
    ".wizard-provider-card { display: flex; align-items: center; gap: 10px; padding: 12px 14px; border: 1px solid var(--border-default); ",
    "border-radius: var(--radius-md); cursor: pointer; transition: all 0.15s; font-size: 14px; font-weight: 500; color: var(--text-primary); ",
    "white-space: nowrap; width: 100%; box-sizing: border-box; background: none; font-family: inherit; line-height: inherit; text-align: left; }",
    ".wizard-provider-card:hover { background: var(--surface-hover); border-color: var(--interactive-primary); }",

    // Spinner shown while discovering channels or performing async operations within a wizard step.
    ".wizard-spinner { display: flex; flex-direction: column; align-items: center; gap: 12px; padding: 40px 20px; color: var(--text-secondary); font-size: 14px; }",
    ".wizard-spinner::before { content: ''; width: 24px; height: 24px; border: 2px solid var(--border-default); border-top-color: var(--interactive-primary); ",
    "border-radius: 50%; animation: spin 0.8s linear infinite; }",

    // Empty state within wizard content when no results are found or an error prevents content display.
    ".wizard-empty { text-align: center; padding: 40px 20px; color: var(--text-secondary); font-size: 14px; }",
    ".wizard-empty-title { font-size: 15px; font-weight: 600; color: var(--text-primary); margin: 0 0 6px 0; }",

    // Setup wizard step content styles. Centered layout for auth prompts and summary steps.
    ".wizard-step-centered { text-align: center; padding: 20px 0; }",
    ".wizard-step-centered-compact { text-align: center; padding: 12px 0 0; }",
    ".wizard-step-provider-name { font-size: 15px; font-weight: 500; margin-bottom: 4px; }",
    ".wizard-step-provider-count { font-size: 13px; color: var(--text-muted); margin-bottom: 16px; }",
    ".wizard-step-summary { font-size: 14px; color: var(--text-secondary); }",

    // Export and import modal styles: profile list items, section header, and option labels.
    ".export-section-header { margin-bottom: 12px; font-weight: 500; }",
    ".export-option-label { display: flex; align-items: center; gap: 8px; cursor: pointer; }",
    ".export-profile-item { display: flex; align-items: center; gap: 10px; padding: 8px 10px; margin-bottom: 4px; ",
    "border: 1px solid var(--border-default); border-radius: var(--radius-md); cursor: pointer; }",
    ".export-profile-item:hover { background: var(--surface-hover); }",
    ".export-profile-info { min-width: 0; }",
    ".export-profile-name { font-weight: 600; font-size: 14px; }",
    ".export-profile-meta { font-size: 12px; color: var(--text-muted); }",
    ".export-divider { border-top: 1px solid var(--border-default); margin: 16px 0; }",
    ".export-hint { font-size: 12px; color: var(--text-muted); margin-top: 6px; margin-left: 24px; }",
    ".import-summary-table { width: 100%; font-size: 13px; margin: 12px 0; }",
    ".import-summary-table td { padding: 4px 0; }",
    ".import-summary-label { color: var(--text-muted); }",

    // Settings panel description styling, the panel's lead text in place of a header title.
    ".settings-panel-description { margin: 0; font-size: 15px; color: var(--text-primary); }",
    ".settings-panel-description p { margin: 0; }",
    ".description-hint { font-size: 13px; color: var(--text-secondary); margin-top: 4px; }",

    // Streams table container - outer border with rounded corners.
    "#streams-container { border: 1px solid var(--border-default); border-radius: var(--radius-md); overflow: hidden; margin-bottom: 20px; }",

    // At phone width the streams table scrolls sideways inside its container rather than clipping its rows, and the container keeps its rounded clip.
    "@media (max-width: 768px) { #streams-container { overflow-x: auto; } }",

    // Streams table - minimal design with no borders between columns.
    ".streams-table { width: 100%; border-collapse: collapse; margin: 0; }",
    ".streams-table td { padding: 6px 10px; border: none; color: var(--text-primary); vertical-align: middle; }",
    ".streams-table td:first-child { padding-left: 12px; }",
    ".streams-table td:last-child { padding-right: 12px; }",
    ".streams-table .empty-row td { padding: 10px 12px; text-align: center; color: var(--text-muted); }",
    ".streams-table .empty-row:hover { background: transparent; }",
    ".streams-table .stream-row { cursor: pointer; }",
    ".streams-table .stream-row:hover { background: var(--table-row-hover); }",
    ".streams-table .chevron { width: 20px; color: var(--text-muted); font-size: 10px; }",
    // A row's chevron is a button drawn as the chevron it holds, with the row's pointer.
    ".streams-table .stream-details-toggle { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }",
    // The cell is wide enough for a channel's logo, a badge, its duration and the source icon that follows it on the one line.
    ".streams-table .stream-info { width: 200px; max-width: 200px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-weight: 500; font-size: 13px; }",
    ".streams-table .stream-duration { font-weight: 400; color: var(--text-secondary); }",
    ".streams-table .stream-via { margin-left: 6px; }",
    ".streams-table .stream-fallback { overflow: hidden; text-overflow: ellipsis; font-weight: 400; font-size: 12px; color: var(--text-muted); }",
    ".streams-table .channel-logo { height: 24px; width: auto; max-width: 100px; vertical-align: middle; margin-right: 4px; }",
    ".streams-table .channel-text { vertical-align: middle; }",
    ".streams-table .stream-show { max-width: 250px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text-secondary); font-size: 13px; }",
    ".streams-table .stream-health { text-align: right; white-space: nowrap; font-size: 13px; }",
    ".streams-table .stream-details td { padding: 10px 12px 12px 32px; background: var(--surface-sunken); }",
    ".streams-table .details-content { font-size: 12px; color: var(--text-secondary); }",
    ".streams-table .details-header { display: flex; justify-content: space-between; align-items: flex-start; gap: 20px; margin-bottom: 10px; }",
    ".streams-table .details-url { word-break: break-all; flex: 1; min-width: 0; }",
    ".streams-table .details-started { white-space: nowrap; flex-shrink: 0; }",
    ".streams-table .details-metrics { display: flex; align-items: baseline; gap: 20px; }",
    ".streams-table .details-issue { flex: 1; min-width: 0; }",
    ".streams-table .details-recovery { white-space: nowrap; flex-shrink: 0; }",
    ".streams-table .details-memory { white-space: nowrap; flex-shrink: 0; }",
    ".streams-table .details-sources { margin-top: 10px; }",
    ".streams-table .client-count { font-size: 0.85em; color: var(--text-muted); margin-right: 8px; white-space: nowrap; }",
    ".streams-table .badge { vertical-align: middle; }",

    // Log viewer styles.
    ".log-viewer { background: var(--dark-surface-bg); color: var(--dark-text-secondary); padding: 15px; border-radius: var(--radius-lg); ",
    "font-family: 'SF Mono', Monaco, monospace; font-size: 12px; height: 500px; overflow-y: auto; white-space: pre-wrap; word-break: break-all; }",
    ".log-viewer::-webkit-scrollbar { width: 8px; }",
    ".log-viewer::-webkit-scrollbar-track { background: var(--dark-scrollbar-track); }",
    ".log-viewer::-webkit-scrollbar-thumb { background: var(--dark-scrollbar-thumb); border-radius: var(--radius-md); }",
    ".log-viewer::-webkit-scrollbar-thumb:hover { background: var(--dark-scrollbar-thumb-hover); }",
    ".log-entry { color: var(--dark-text-secondary); }",
    ".log-error { color: var(--dark-text-error); }",
    ".log-warn { color: var(--dark-text-warn); }",
    ".log-debug { color: var(--dark-text-debug); }",
    ".log-muted { color: var(--dark-text-muted); }",
    ".log-connecting { color: var(--dark-text-muted); }",

    // Channel table styles. The wrapper uses fit-content so it shrinks when columns are hidden, with max-width: 100% to prevent viewport overflow. We use
    // border-collapse: separate so that border-radius works on the header cells. Overflow is auto so the table scrolls on narrow screens; its menus are popovers,
    // which the top layer draws outside its clipping.
    ".channel-table-wrapper { width: fit-content; max-width: 100%; margin: 0 auto 20px; border: 1px solid var(--border-default); " +
      "border-radius: var(--radius-lg); overflow: auto; }",

    // The reference tables and the profiles table each sit in a scroll box of this class, which at phone width scrolls its table sideways rather than widening
    // the page. The box scrolls only there, because a scrolling box stops its table's margins from collapsing through it and would move the spacing on wider
    // screens.
    "@media (max-width: 768px) { .table-scroll { overflow-x: auto; } }",

    ".channel-table { width: 100%; border-collapse: separate; border-spacing: 0; table-layout: auto; min-width: 650px; margin: 0; }",
    ".channel-table th, .channel-table td { padding: 10px 12px; text-align: left; border: none; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }",
    ".channel-table th { padding-top: 2px; padding-bottom: 2px; background: var(--table-header-bg); font-weight: 600; font-size: 13px; " +
      "border-bottom: 1px solid var(--border-default); }",

    // The channel table's rows take no stripe from the base sheet's even-row rule, because a row the disabled or tag filter hides still counts toward the parity of
    // the rows it leaves showing. The reset is scoped to the wrapper, so the profiles table, which shares the channel-table class outside it, keeps its stripe. At the
    // base rule's specificity and after it in the page, it wins over the stripe and loses to the user-channel tint and the hover background, which are more specific.
    ".channel-table-wrapper tr { background: none; }",
    ".channel-table tr:hover { background: var(--table-row-hover); }",
    ".channel-table .col-key { min-width: 170px; }",
    ".channel-table .col-name { min-width: 200px; }",
    ".channel-table .col-provider { min-width: 200px; }",
    ".channel-table .col-actions, .channel-table td:last-child { min-width: 168px; white-space: nowrap; overflow: visible; }",

    // The Sources cell, one button that reads as the row's text until pointed at, tall enough for a finger.
    ".sources-cell { display: inline-flex; flex-wrap: wrap; align-items: center; gap: 8px; min-height: 40px; padding: 0 10px; border: none; " +
      "border-radius: var(--radius-xl); background: transparent; color: inherit; font: inherit; text-align: left; cursor: pointer; }",
    ".sources-cell:hover { background: var(--surface-hover); }",
    ".sources-cell-more { color: var(--text-secondary); font-size: 12px; }",

    // Channel name cell with optional logo. The cell content is a span that may be replaced by channelDisplayHtml on page load when a logo URL is available.
    ".channel-name-cell { display: inline-flex; align-items: center; gap: 6px; }",
    ".channel-table-logo { height: 18px; width: auto; max-width: 60px; flex-shrink: 0; }",
    ".channel-table-text { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }",

    // Optional column width, alignment, and visibility rules. Generated from OPTIONAL_COLUMNS to keep a single source of truth for column metadata.
    ...OPTIONAL_COLUMNS.flatMap((col) => [
      ".channel-table ." + col.cssClass + " { min-width: " + col.width + (col.align === "center" ? "; text-align: center" : "") + "; }",
      ".channel-table.hide-" + col.cssClass + " ." + col.cssClass + " { display: none; }"
    ]),

    // Sortable header styles. Clickable headers with pointer cursor and subtle hover effect.
    ".channel-table th.sortable { cursor: pointer; user-select: none; }",
    ".channel-table th.sortable:hover { background: var(--surface-hover); }",

    // A sortable header's label is a button drawn as the label it holds, with its header's pointer. The header clips its overflow over a 2px padding, so the
    // button's focus ring is drawn inside its edge.
    ".channel-table .sort-label { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }",
    ".channel-table .sort-label:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }",

    // Column picker dropdown. The Actions header uses flex layout to push the ellipsis button to the far right.
    ".channel-table th.col-actions { display: flex; align-items: center; justify-content: space-between; }",
    ".btn-col-picker { font-size: 16px; line-height: 1; vertical-align: middle; }",
    ".btn-col-picker:hover { color: var(--text-primary); }",

    // Key column styling: monospace at a slightly smaller size with secondary color to reduce visual weight.
    ".ch-key { color: var(--text-secondary); font-family: var(--font-mono); font-size: 13px; }",

    // Responsive: hide Key and all optional columns on phones. The rule is scoped to the channel table inside its wrapper, so the profiles table, which shares the
    // channel-table class outside it, keeps its first column.
    "@media (max-width: 768px) { .channel-table-wrapper .channel-table .col-key, .channel-table-wrapper .channel-table td:nth-child(1), " +
      ".channel-table-wrapper .channel-table th:nth-child(1) { display: none; } " +
      OPTIONAL_COLUMNS.map((col) => ".channel-table-wrapper .channel-table ." + col.cssClass).join(", ") + " { display: none; } }",

    // User-created channel row tinting. Applies only to pure user-created channels (no predefined baseline). Overrides of predefined channels use the
    // .channel-override treatment below instead, matching the settings form's "modified from defaults" visual language.
    ".channel-table tr.user-channel { background: var(--user-channel-tint); }",
    ".channel-table tr.user-channel:hover { background: var(--user-channel-tint-hover); }",

    // Predefined channel override indicator. Left-border accent + blue dot on the first cell matches the settings form's .form-group.modified treatment
    // (border + dot = "modified from defaults"). The border targets td:first-child because border-collapse: separate prevents borders on <tr> elements. The
    // dot is a ::before pseudo-element on the same cell so it's always the first visual element in the row, right next to the border. No background tint - the
    // border and dot are the sole differentiators, exactly like modified settings.
    ".channel-table tr.channel-override td:first-child { border-left: 3px solid var(--interactive-primary); }",
    ".channel-table tr.channel-override td:first-child::before { content: ''; display: inline-block; width: 8px; height: 8px; " +
      "background: var(--interactive-primary); border-radius: 50%; margin-right: 6px; vertical-align: middle; }",

    // Disabled predefined channel row styling and hide-disabled toggle.
    ".channel-table tr.channel-disabled { opacity: 0.5; }",
    ".channel-table tr.channel-disabled td { color: var(--text-tertiary); }",
    ".channel-table.hide-disabled tr.channel-disabled { display: none; }",

    // A channel the service list leaves out. Uses reduced opacity and italic text to distinguish from manually disabled rows. The compound selector ensures that rows
    // which are both disabled and left out render at the disabled-level opacity (0.5) rather than the more aggressive unavailable-level opacity (0.4).
    ".channel-table tr.channel-unavailable { opacity: 0.4; font-style: italic; }",
    ".channel-table tr.channel-unavailable td { color: var(--text-tertiary); }",
    ".channel-table tr.channel-unavailable.channel-disabled { opacity: 0.5; }",
    ".channel-table.hide-disabled tr.channel-unavailable { display: none; }",

    // A channel with every source switched off. Dimmed like a channel the list leaves out, but no hide-disabled rule reads it, because it is the user's own choice to
    // undo and it stays in view until they do.
    ".channel-table tr.channel-sources-off { opacity: 0.6; }",
    ".channel-table tr.channel-sources-off td { color: var(--text-tertiary); }",
    ".channel-table tr.channel-sources-off.channel-disabled { opacity: 0.5; }",

    // Tag pills - rounded labels for tag display in the channel table, tag manager modal, and edit form. Each pill draws through the badge component's tag
    // variant, which carries its color and its pill shape across every surface where tags appear, so the rules here add only what one surface needs: a deleted
    // tag in the tag manager reads struck through.
    ".tag-deleted .badge { opacity: 0.5; text-decoration: line-through; }",
    // Tag checkbox grid in the channel edit form. Each tag is a pill-styled checkbox label.
    ".tag-checkbox-grid { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 4px; }",
    ".tag-checkbox-label { cursor: pointer; }",
    ".tag-checkbox-label input { margin: 0; }",
    ".tag-checkbox-label .badge { cursor: pointer; }",

    // The tags cell's button opens the tag menu every row shares, and its press covers the whole cell, so a press anywhere in the cell, its padding included, is a
    // press on the button the browser opens the menu from. The cell is the box the press stretches over.
    ".channel-table td.col-tags { position: relative; }",
    ".col-tags .editable-cell-button::after { content: \"\"; position: absolute; inset: 0; }",

    // A Tag Manager pill is a button, drawn as its badge in the page's font family and line height rather than a button's own.
    ".tag-editable { cursor: pointer; font-family: inherit; line-height: inherit; }",
    ".tag-editable:hover { background: var(--surface-hover); }",
    ".tag-rename-input { font-size: 11px; padding: 1px 4px; border: 1px solid var(--interactive-primary); border-radius: 10px; " +
      "outline: none; width: 120px; }",

    // Tag manager modal - list of tags with add/delete/restore actions. Hint and error styling use shared wizard classes.
    ".tag-manager-add { display: flex; gap: 8px; margin-bottom: 8px; }",
    ".tag-manager-add input { flex: 1; }",
    ".tag-manager-list { display: flex; flex-direction: column; gap: 4px; }",
    ".tag-manager-item { display: flex; align-items: center; gap: 8px; padding: 4px 0; }",
    ".tag-manager-item .btn-icon { margin-left: auto; }",
    ".tag-manager-section-label { font-size: 11px; text-transform: uppercase; color: var(--text-tertiary); margin-top: 12px; margin-bottom: 4px; " +
      "letter-spacing: 0.5px; }",
    ".tag-annotation { font-size: 10px; color: var(--text-tertiary); }",

    // Tag column filter. Rows hidden by the tag filter are completely removed from view. This is a transient client-side filter, not a persistent setting.
    ".channel-table tr.tag-filtered { display: none; }",

    // Tag filter dropdown button in the column header. Sized to sit inline with the column label.
    ".btn-tag-filter { margin-left: 4px; vertical-align: middle; opacity: 0.6; }",
    ".btn-tag-filter svg { width: 12px; height: 12px; }",
    ".btn-tag-filter:hover { opacity: 1; }",

    // Playlist hint icon. Appears next to the tag filter funnel when the filter is active, providing the corresponding playlist URL for Channels DVR. The
    // compound selector outranks the base .btn-icon rule, which sets the resting icon color and comes later in this sheet, so the accent color is what renders.
    ".btn-icon.btn-playlist-hint { margin-left: 2px; vertical-align: middle; opacity: 0.6; color: var(--interactive-primary); }",
    ".btn-playlist-hint svg { width: 12px; height: 12px; }",
    ".btn-playlist-hint:hover { opacity: 1; }",
    ".playlist-hint-content { padding: 10px 14px; max-width: 420px; }",
    ".playlist-hint-content p { margin: 0 0 8px; font-size: 12px; color: var(--text-secondary); line-height: 1.4; }",
    ".playlist-hint-url { display: flex; align-items: center; gap: 8px; }",
    ".playlist-hint-url code { flex: 1; font-size: 12px; padding: 5px 8px; background: var(--surface-sunken); border: 1px solid var(--border-default); " +
      "border-radius: var(--radius-sm); word-break: break-all; color: var(--text-primary); }",

    // Quick Actions tag section label.
    ".quick-action-section-label { font-size: 11px; text-transform: uppercase; color: var(--text-tertiary); padding: 4px 12px 2px; letter-spacing: 0.5px; }",

    // Inline editable cells. Cursor and hover indicate clickability. The inline input replaces the cell content during editing. The cell's button, the keyboard's
    // way to its editor, is drawn as what it holds, with the cell's pointer.
    ".editable-cell { cursor: pointer; }",
    ".editable-cell-button { background: none; border: none; color: inherit; cursor: pointer; font: inherit; padding: 0; }",
    ".editable-cell input.inline-edit { width: 100%; padding: 2px 4px; font-size: 13px; border: 1px solid var(--interactive-primary); " +
      "border-radius: 3px; outline: none; background: var(--form-input-bg); color: var(--text-primary); box-sizing: border-box; }",
    ".no-provider-label { color: var(--text-tertiary); font-size: 12px; }",
    ".text-muted { color: var(--text-muted); }",

    // The Services link above the channel table, which wraps its note beneath it on a narrow screen.
    ".services-link-row { display: flex; flex-wrap: wrap; align-items: center; gap: 12px; margin-bottom: 10px; }",
    ".services-link-note { color: var(--text-secondary); font-size: 13px; }",

    // A run of service icons, the Services link's and a Sources cell's after its first source, its gap smaller than its container's so the run reads as one group.
    ".services-link-icons, .sources-cell-icons { display: inline-flex; align-items: center; gap: 4px; }",

    // The Services link is drawn as a toolbar button, so inside it alone the service icons draw at the toolbar icons' size and the link takes a button's line height
    // in place of the one it inherits from the page, which together give it a toolbar button's box. A Sources cell's icons keep the standard icon's size.
    ".services-link-row .btn { line-height: normal; }",
    ".services-link-icons .provider-icon-tile, .services-link-icons .provider-icon { height: 14px; width: 14px; }",

    // A checkbox row in a dropdown.
    ".provider-option { display: flex; align-items: center; gap: 6px; padding: 5px 12px; font-size: 13px; cursor: pointer; color: var(--text-primary); }",
    ".provider-option:hover { background: var(--surface-sunken); }",
    ".provider-option input[type=\"checkbox\"] { margin: 0; }",
    ".quick-action-count { margin-left: auto; font-size: 12px; color: var(--text-secondary); }",

    // A row in the Quick Actions dropdown: a compact label and its control on one line.
    ".quick-action-row { display: flex; align-items: center; gap: 8px; padding: 6px 12px; font-size: 13px; color: var(--text-primary); }",
    ".auto-number-input { width: 60px; padding: 2px 4px; font-size: 12px; border: 1px solid var(--form-input-border); border-radius: 3px; " +
      "background: var(--form-input-bg); color: var(--text-primary); text-align: center; }",

    // Icon button styling for channel action buttons.
    ".btn-icon { display: inline-flex; align-items: center; justify-content: center; width: 28px; height: 28px; padding: 0; border: none; ",
    "border-radius: var(--radius-md); background: transparent; cursor: pointer; color: var(--text-secondary); transition: color 0.15s, background 0.15s; }",
    ".btn-icon:hover { background: var(--surface-hover); }",
    ".user-channel .btn-icon:hover { background: var(--user-channel-tint-hover); }",
    ".btn-icon-edit:hover { color: var(--interactive-edit); }",
    ".btn-icon-delete:hover { color: var(--interactive-delete); }",
    ".btn-icon-revert:hover { color: var(--interactive-edit); }",
    ".btn-icon-enable:hover { color: var(--interactive-success); }",
    ".btn-icon-disable:hover { color: var(--interactive-delete); }",
    ".btn-icon-login:hover { color: var(--interactive-primary); }",
    ".btn-icon-copy:hover { color: var(--interactive-primary); }",
    ".btn-icon-placeholder { display: inline-block; width: 28px; height: 28px; }",

    // A button drawn as link text, for an action that reads as a link in the line around it. It carries the look alone, so each place that takes it states its own
    // size and spacing in a rule of its own and no declaration here is overridden where the class is served.
    ".btn-link { background: none; border: none; color: var(--interactive-primary); cursor: pointer; }",
    ".btn-link:hover { text-decoration: underline; }",

    // Health indicator colors. The login icon uses both: health-success (provider verified) and health-failed (provider needs login). The health icon uses both
    // (channel last-tune result), and the login panel's state words read them as well.
    ".health-success { color: var(--interactive-success); }",
    ".health-failed { color: var(--interactive-delete); }",

    // Override hover to preserve the login icon's needs-login red - without it, the generic .btn-icon-login:hover rule above would swap the red for the
    // interactive-primary color on hover.
    ".btn-icon-login.health-failed:hover { color: var(--interactive-delete); }",

    // JS tooltip styling. The tooltip element is a manual popover appended to <body>, shown anew in the top layer at each hover so it stands above a dialog or a
    // menu opened since, and positioned at page coordinates via getBoundingClientRect(). The browser's own popover inset, margin and border are set aside so it
    // keeps that place and its look. Only activated when the primary input can't hover (hover: none), targeting iPadOS where Safari doesn't show native title
    // tooltips. On pure-touch devices without a trackpad, the JS loads but mouseenter never fires so the tooltip stays hidden. Desktop (hover: hover) skips
    // initialization entirely.
    ".btn-icon-tooltip { position: absolute; inset: auto; margin: 0; border: none; padding: 4px 8px; border-radius: var(--radius-sm); ",
    "background: var(--surface-overlay); color: var(--text-primary); font-size: 12px; white-space: nowrap; pointer-events: none; opacity: 0; ",
    "transition: opacity 0.5s; box-shadow: 0 2px 6px var(--shadow-raised); }",
    ".btn-icon-tooltip.visible { opacity: 1; transition: opacity 0.1s; }",

    // Channel toolbar with dropdown menus. Each dropdown button has an inline SVG icon + label + chevron.
    ".channel-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-top: 10px; margin-bottom: 10px; }",
    ".channel-toolbar .toolbar-group { display: flex; align-items: center; gap: 6px; }",
    ".toolbar-icon-btn { display: inline-flex; align-items: center; gap: 5px; }",
    ".toolbar-icon-btn svg { flex-shrink: 0; vertical-align: middle; }",
    ".channel-summary { text-align: center; font-size: 12px; color: var(--text-secondary); margin-bottom: 8px; }",

    // At phone width a toolbar group's buttons wrap within the screen, in the Custom Profiles toolbar as in the channel table's.
    "@media (max-width: 768px) { .channel-toolbar .toolbar-group { flex-wrap: wrap; } }",

    // The shared menu primitive every toolbar, header and row menu on the page uses: an auto popover, which the browser keeps hidden until its button invokes
    // it, placed by CSS anchor positioning under its button with its left edge at the button's, flipping above or leftward for want of room and following the
    // button as the page scrolls. The browser's own popover box, its inset, margin, border, padding, background, color and scroll, is set aside for the menu's,
    // its color inherited from where the menu stands in the page. A menu taller than the window less its edges scrolls inside itself, and a scroll that reaches its
    // end stays in it.
    ".dropdown { display: inline-block; }",
    ".dropdown-menu { inset: auto; margin: 2px 0 0; position-area: bottom span-right; position-try-fallbacks: flip-block, flip-inline, flip-block flip-inline; ",
    "box-sizing: border-box; min-width: 180px; max-height: calc(100dvh - 8px); overflow-y: auto; overscroll-behavior: contain; padding: 4px 0; color: inherit; ",
    "background: var(--surface-overlay); border: 1px solid var(--border-default); border-radius: var(--radius-md); box-shadow: 0 4px 12px var(--shadow-raised); }",

    // The Log in and Channel health panels: one popover under a row icon, wide enough for a source row, with the row itself the login alert row.
    ".source-panel { max-width: calc(100vw - 40px); min-width: 300px; padding: 8px 0; }",
    ".source-panel-heading { padding: 4px 12px 8px; font-size: 12px; font-weight: 600; color: var(--text-secondary); }",
    ".source-panel-health { display: flex; flex-direction: column; align-items: flex-start; gap: 8px; padding: 4px 12px; }",
    ".source-panel-health[hidden] { display: none; }",
    ".source-panel-sentence { margin: 0; font-size: 13px; color: var(--text-primary); }",
    "@media (max-width: 768px) { .source-panel .login-alert-row { flex-wrap: wrap; white-space: normal; } }",

    // A menu's item is a button drawn as the full-width row it holds, in the page's font and line height rather than a button's own. A tall menu scrolls inside
    // itself and clips its overflow, so the item's focus ring is drawn inside its edge.
    ".dropdown-item { padding: 6px 12px; font-size: 13px; cursor: pointer; color: var(--text-primary); display: block; width: 100%; box-sizing: border-box; ",
    "background: none; border: none; font-family: inherit; line-height: inherit; text-align: left; }",
    ".dropdown-item:hover { background: var(--surface-sunken); }",
    ".dropdown-item:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }",
    ".dropdown-item-icon { display: flex; align-items: center; gap: 6px; }",
    ".dropdown-item-icon svg { flex-shrink: 0; }",
    ".dropdown-option { display: block; padding: 2px 12px 6px 24px; font-size: 12px; color: var(--text-secondary); cursor: pointer; user-select: none; }",
    ".dropdown-divider { height: 1px; margin: 4px 0; background: var(--border-default); }",

    // A toolbar menu's item can draw its icon in one of the brand's hues, its text keeping the menu's color, so the menu's kinds of item read apart at a glance.
    ".icon-jade svg { color: var(--icon-jade); }",
    ".icon-azure svg { color: var(--icon-azure); }",
    ".icon-indigo svg { color: var(--icon-indigo); }",
    ".icon-violet svg { color: var(--icon-violet); }",

    // Channel form styles.
    ".channel-form { background: var(--form-bg); border: 1px solid var(--border-default); border-radius: var(--radius-lg); padding: 20px; margin-bottom: 20px; }",
    ".channel-form h3 { margin-top: 0; margin-bottom: 15px; color: var(--text-heading-secondary); }",
    ".channel-form .form-row { margin-bottom: 4px; }",
    ".channel-form .form-row:last-child { margin-bottom: 0; }",
    ".channel-form .form-input { width: 100%; box-sizing: border-box; }",
    ".channel-form .form-row-checkbox { display: flex; align-items: center; gap: 8px; margin-top: 12px; }",
    ".channel-form .form-row-checkbox label { margin: 0; cursor: pointer; }",
    ".channel-form .form-row-checkbox input[type=\"checkbox\"] { margin: 0; cursor: pointer; }",

    // A channel form can be narrower than a customized row, its profile select at its widest option beside the label, dot and reset button, and narrower than an
    // override's buttons in one row. So at every width a channel form's select may shrink below its widest option, the automatic flex minimum that min-width: 0 lifts,
    // to the room its row leaves, and its button row wraps. Where the row fits, neither rule moves anything. The add form and the editor's form carry the channel-form
    // class and the same field generators, so they fit the same way.
    ".channel-form .form-select { flex-shrink: 1; min-width: 0; }",
    ".channel-form .form-buttons { flex-wrap: wrap; }",

    // The channel editor's dialog is the box around its form, so the form draws none of its own.
    "#channel-editor .channel-form { background: none; border: none; margin: 0; padding: 0; }",

    // The editor's head and tabs. The form's one attribute names the tab showing, which decides the panel and the footer buttons that go with it, and every panel stays
    // in the document so typing survives a switch.
    ".channel-editor-status { margin: 0 0 12px 0; font-size: 13px; color: var(--text-secondary); }",
    ".channel-editor-tabs { display: flex; gap: 4px; margin-bottom: 16px; border-bottom: 1px solid var(--border-default); }",
    ".channel-editor-tab { min-height: 40px; padding: 0 14px; border: none; border-bottom: 3px solid transparent; background: none; color: var(--text-secondary); " +
      "font: inherit; font-weight: 600; cursor: pointer; }",
    ".channel-editor-tab[aria-selected=\"true\"] { border-bottom-color: var(--interactive-primary); color: var(--interactive-primary); }",
    ".channel-editor-tab:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }",
    ".channel-editor-panel { display: none; }",
    ".channel-editor-form[data-editor-tab=\"details\"] .channel-editor-panel-details, .channel-editor-form[data-editor-tab=\"sources\"] .channel-editor-panel-sources " +
      "{ display: block; }",
    ".channel-editor-form[data-editor-tab=\"details\"] .channel-editor-sources-only, .channel-editor-form[data-editor-tab=\"sources\"] .channel-editor-details-only " +
      "{ display: none; }",

    // The footer stays in reach while a long tab scrolls, against the content's own padding.
    "#channel-editor .form-buttons { position: sticky; bottom: -20px; z-index: 1; align-items: center; margin-bottom: -20px; padding: 12px 0; " +
      "border-top: 1px solid var(--border-default); background: var(--surface-overlay); }",
    ".form-buttons-end { display: flex; flex-wrap: wrap; gap: 10px; margin-left: auto; }",

    // The Details tab's summary of the Sources tab, one button naming what a tune walks.
    ".sources-summary { display: flex; justify-content: space-between; align-items: center; gap: 12px; width: 100%; min-height: 48px; margin-bottom: 16px; " +
      "padding: 8px 12px; border: 1px solid var(--border-default); border-radius: var(--radius-md); background: var(--surface-elevated); color: inherit; " +
      "font: inherit; text-align: left; cursor: pointer; }",
    ".sources-summary-text { display: flex; flex-direction: column; gap: 2px; min-width: 0; }",
    ".sources-summary-title { font-size: 12px; font-weight: 600; color: var(--text-secondary); }",
    ".sources-summary-action { flex-shrink: 0; font-size: 13px; font-weight: 600; color: var(--interactive-primary); }",

    // The Sources tab: its mode line, one row per source with its Settings beneath it, and what the next tune tries.
    ".source-mode { margin: 0 0 12px 0; font-size: 14px; color: var(--text-primary); }",
    ".source-rows { margin: 0 0 12px 0; padding: 0; list-style: none; border: 1px solid var(--border-default); border-radius: var(--radius-md); }",
    ".source-row { position: relative; }",
    ".source-row + .source-row { border-top: 1px solid var(--border-light); }",
    ".source-row-main { box-sizing: border-box; display: flex; align-items: center; gap: 8px; min-height: 38px; padding: 2px 10px; }",
    ".source-row-text { flex: 1; min-width: 0; line-height: 1.2; }",
    ".source-row-off .source-row-text { opacity: 0.55; }",
    ".source-row-name { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; font-size: 14px; font-weight: 500; color: var(--text-primary); }",
    ".source-row-detail { font-size: 12px; color: var(--text-secondary); }",
    ".source-settings-toggle { flex-shrink: 0; }",
    ".source-settings { display: none; padding: 8px 12px 12px; border-top: 1px solid var(--border-light); }",
    ".source-row-expanded .source-settings { display: block; }",
    ".source-row-removed { display: none; }",

    // While automatic ranking is off for the channel its anchors move nothing, so the toggles dim and stay in reach for when it is on.
    ".source-rows[data-ranking-off] .anchor-toggle { opacity: 0.45; }",
    ".source-add-custom { display: block; margin: 0 0 12px 0; }",
    ".source-add-custom[hidden] { display: none; }",
    ".source-remove { margin-top: 8px; color: var(--interactive-delete); }",
    ".source-next-tune { margin-bottom: 8px; font-size: 13px; color: var(--text-primary); }",
    ".source-next-tune-title { font-weight: 600; color: var(--text-secondary); }",
    ".source-foot-line { margin: 0 0 12px 0; font-size: 13px; color: var(--text-secondary); }",
    "@media (max-width: 768px) { .source-row-main { flex-wrap: wrap; } .source-row-text { flex-basis: 100%; order: 1; } .source-settings-toggle { margin-left: auto; } }",

    /* The add form's Show Advanced Options summary stands on a line of its own as wide as its label, so a press beside the label opens nothing, and .btn-link
     * draws it as link text. A block summary draws no disclosure marker. It shows the label of its section's state, read from the open attribute.
     */
    ".advanced-toggle { display: block; width: fit-content; font-size: 13px; margin-top: 5px; margin-bottom: 15px; }",
    ".advanced-fields[open] > .advanced-toggle .advanced-label-closed, .advanced-fields:not([open]) > .advanced-toggle .advanced-label-open { display: none; }",

    // Profile reference section styles. The panel shows while its expanded class stands.
    ".profile-reference { display: none; background: var(--surface-elevated); border: 1px solid var(--border-default); border-radius: var(--radius-lg); ",
    "margin: 20px 0; padding: 20px; }",
    ".profile-reference.profile-reference-expanded { display: block; }",
    ".profile-reference-header { display: flex; justify-content: space-between; align-items: flex-start; }",
    ".profile-reference h3 { margin: 0 0 10px 0; color: var(--text-heading-secondary); }",
    ".profile-reference-close { color: var(--text-secondary); font-size: 18px; background: none; border: none; cursor: pointer; padding: 0 5px; }",
    ".profile-reference-close:hover { color: var(--text-primary); }",
    ".reference-intro { color: var(--text-secondary); font-size: 13px; margin-bottom: 20px; }",
    ".profile-category { margin-bottom: 20px; }",
    ".profile-category:last-child { margin-bottom: 0; }",
    ".profile-category h4 { color: var(--text-heading-secondary); font-size: 14px; font-weight: 600; margin: 0 0 8px 0; }",
    ".category-desc { color: var(--text-tertiary); font-size: 12px; margin: 0 0 10px 0; }",
    ".profile-list { margin: 0; padding: 0; }",
    ".profile-list dt { font-family: var(--font-mono); font-size: 13px; font-weight: 600; margin-top: 10px; color: var(--text-primary); }",
    ".profile-list dt:first-child { margin-top: 0; }",
    ".profile-list dd { color: var(--text-secondary); font-size: 13px; margin: 4px 0 0 0; }",
    ".selector-guide-heading { margin-top: 20px !important; border-top: 1px solid var(--border-default); padding-top: 16px; }",

    // API Reference index.
    ".api-index { display: grid; grid-template-columns: repeat(auto-fill, minmax(200px, 1fr)); gap: 12px 24px; margin-top: 12px; }",
    ".api-index-group { display: flex; flex-direction: column; gap: 2px; }",
    ".api-index a { color: var(--text-secondary); text-decoration: none; font-size: 12px; line-height: 1.5; }",
    ".api-index a:hover { color: var(--interactive-primary); }",
    ".api-index a code { font-size: 11px; }",
    ".api-index-heading { font-weight: 600; font-size: 13px !important; color: var(--text-primary) !important; margin-bottom: 1px; }",
    ".api-index-desc { color: var(--text-muted); font-size: 11px; margin-bottom: 3px; }",

    // Other landing page styles.
    ".endpoint code { font-size: 13px; }",

    // Modified value indicator styling.
    ".form-group.modified, .form-row.modified { border-left: 3px solid var(--interactive-primary); padding-left: 12px; }",
    ".modified-dot { display: inline-block; width: 8px; height: 8px; background: var(--interactive-primary); border-radius: 50%; margin-right: 6px; ",
    "vertical-align: middle; }",

    // Per-setting reset button styling.
    ".btn-reset { background: transparent; border: 1px solid var(--border-default); border-radius: var(--radius-md); padding: 4px 8px; margin-left: 8px; ",
    "cursor: pointer; font-size: 14px; color: var(--text-secondary); transition: all 0.15s ease; }",
    ".btn-reset:hover { background: var(--surface-elevated); border-color: var(--interactive-primary); color: var(--interactive-primary); }",

    // Backup subtab section styling.
    ".backup-group { margin-bottom: 35px; }",
    ".backup-group-title { font-size: 16px; font-weight: 600; margin-bottom: 15px; color: var(--text-heading); ",
    "padding-bottom: 8px; border-bottom: 1px solid var(--border-default); }",
    ".backup-section { margin-bottom: 20px; padding: 20px; background: var(--surface-elevated); border-radius: var(--radius-lg); ",
    "border: 1px solid var(--border-default); }",
    ".backup-section h3 { margin-top: 0; margin-bottom: 10px; color: var(--text-heading-secondary); font-size: 15px; }",
    ".backup-section p { color: var(--text-secondary); margin-bottom: 15px; font-size: 14px; }",
    ".backup-section code { background: var(--surface-code); padding: 2px 5px; border-radius: 3px; font-size: 12px; }",
    "#import-settings-file, #import-channels-file, #import-m3u-file { display: none; }",
    ".btn-export { background: var(--surface-elevated); border: 1px solid var(--border-default); color: var(--text-primary); ",
    "padding: 10px 20px; border-radius: var(--radius-md); font-size: 14px; cursor: pointer; transition: all 0.15s ease; }",
    ".btn-export:hover { border-color: var(--interactive-primary); color: var(--interactive-primary); }",
    ".btn-import { background: var(--surface-elevated); border: 1px solid var(--border-default); color: var(--text-primary); ",
    "padding: 10px 20px; border-radius: var(--radius-md); font-size: 14px; cursor: pointer; transition: all 0.15s ease; }",
    ".btn-import:hover { border-color: var(--interactive-primary); color: var(--interactive-primary); }",

    // Login dialog styles for channel authentication, which the profile test's dialog shares.
    ".login-modal { padding: 30px; max-width: 450px; width: 90%; box-shadow: 0 4px 20px var(--shadow-modal); }",
    ".login-modal h3 { margin-top: 0; margin-bottom: 15px; color: var(--text-heading); }",
    ".login-modal p { color: var(--text-secondary); margin-bottom: 15px; font-size: 14px; line-height: 1.5; }",
    ".login-modal-buttons { margin-top: 20px; text-align: right; }",

    // Restart dialog styles for pending restart notification.
    ".restart-modal { padding: 30px; max-width: 400px; width: 90%; box-shadow: 0 4px 20px var(--shadow-modal); text-align: center; }",
    ".restart-modal h3 { margin-top: 0; margin-bottom: 15px; color: var(--text-heading); }",
    ".restart-modal p { color: var(--text-secondary); margin-bottom: 0; font-size: 14px; line-height: 1.5; }",
    ".restart-modal-status { margin: 16px 0; color: var(--text-muted); font-size: 13px; }",
    ".restart-modal-buttons { display: flex; gap: 12px; justify-content: center; margin-top: 20px; }",

    // Toast notification container: fixed top-right, a manual popover in the top layer, which the page moves into the dialog it serves so its toasts stand above
    // that dialog. The browser's own popover box, its inset, margin, border, padding, background and scroll, is set aside so the container keeps its place and
    // look, and its text keeps its own alignment inside a dialog that centers its own. A closed popover keeps the browser's hidden display, so the column's display
    // is the open container's alone.
    ".toast-container { position: fixed; inset: 20px 20px auto auto; margin: 0; border: none; padding: 0; background: none; overflow: visible; text-align: left; ",
    "flex-direction: column; gap: 8px; pointer-events: none; }",
    ".toast-container:popover-open { display: flex; }",

    // Individual toast: themed colors, slide-in animation, close button. A toast the container's move carried keeps its place with no second entrance.
    ".toast { padding: 12px 36px 12px 16px; border-radius: var(--radius-md); box-shadow: 0 4px 12px var(--shadow-raised); min-width: 280px; max-width: 420px; ",
    "font-size: 13px; line-height: 1.4; white-space: pre-line; position: relative; pointer-events: auto; animation: toastIn 0.3s ease-out; }",
    ".toast.toast-shown { animation: none; }",
    ".toast.toast-exit { animation: toastOut 0.3s ease-in forwards; }",

    // Type variants using existing theme status variables.
    ".toast.success { background: var(--status-success-bg); border: 1px solid var(--status-success-border); color: var(--status-success-text); }",
    ".toast.error { background: var(--status-error-bg); border: 1px solid var(--status-error-border); color: var(--status-error-text); }",
    ".toast.warning { background: var(--status-warning-bg); border: 1px solid var(--status-warning-border); color: var(--status-warning-text); }",
    ".toast.info { background: var(--status-info-bg); border: 1px solid var(--status-info-border); color: var(--status-info-text); }",

    // Close button positioned top-right within each toast.
    ".toast-close { position: absolute; top: 8px; right: 8px; background: none; border: none; cursor: pointer; font-size: 16px; line-height: 1; padding: 0 4px; ",
    "color: inherit; opacity: 0.6; }",
    ".toast-close:hover { opacity: 1; }",

    // Action button for toasts with an undo or similar inline action.
    ".toast-action { display: inline-block; margin-left: 8px; padding: 2px 10px; border: 1px solid currentColor; border-radius: var(--radius-sm); ",
    "background: none; color: inherit; cursor: pointer; font-size: 12px; font-weight: 600; opacity: 0.8; vertical-align: baseline; }",
    ".toast-action:hover { opacity: 1; background: var(--surface-tint); }",

    // Toast slide animations.
    "@keyframes toastIn { from { transform: translateX(120%); opacity: 0; } to { transform: translateX(0); opacity: 1; } }",
    "@keyframes toastOut { from { transform: translateX(0); opacity: 1; } to { transform: translateX(120%); opacity: 0; } }",

    // Responsive: full-width toasts on narrow screens.
    "@media (max-width: 768px) { .toast-container { left: 20px; right: 20px; } .toast { min-width: 0; max-width: none; } }",

    // Loading state for buttons.
    ".btn.loading { opacity: 0.7; pointer-events: none; }",
    ".btn.loading::after { content: '...'; }",

    // Inline copy button for Quick Start section.
    ".btn-copy-inline { background: var(--surface-elevated); border: 1px solid var(--border-default); padding: 2px 8px; font-size: 12px; ",
    "border-radius: var(--radius-sm); cursor: pointer; color: var(--text-secondary); margin-left: 6px; vertical-align: middle; }",
    ".btn-copy-inline:hover { background: var(--surface-hover); color: var(--text-primary); }",

    // Version display styles. The version link never underlines on hover, with an update available or not, because its hover rule, a class and a pseudo-class,
    // outranks the page's link hover rule, an element and a pseudo-class. An available update shows by its color and a bold weight alone.
    ".version-container { display: inline-flex; align-items: center; gap: 6px; }",
    ".version { font-size: 13px; color: var(--text-muted); font-weight: 400; text-decoration: none; transition: color 0.2s; }",
    ".version:hover { color: var(--text-primary); text-decoration: none; }",
    ".version.version-update { color: var(--interactive-primary); font-weight: 700; }",
    ".version.version-update:hover { color: var(--interactive-primary-hover, var(--interactive-primary)); }",
    ".version-check { background: none; border: none; padding: 0; margin: 0; cursor: pointer; font-size: 14px; color: var(--text-muted); ",
    "line-height: 1; transition: color 0.2s, transform 0.3s; opacity: 0.7; }",
    ".version-check:hover { color: var(--text-primary); opacity: 1; }",
    ".version-check.checking { animation: spin 1s linear infinite; pointer-events: none; }",
    ".version-check.up-to-date { color: var(--stream-healthy); opacity: 1; }",
    ".version-check.check-error { color: var(--stream-error); opacity: 1; }",
    "@keyframes spin { from { transform: rotate(0deg); } to { transform: rotate(360deg); } }",

    // Changelog dialog styles.
    ".changelog-modal { padding: 30px; max-width: 500px; width: 90%; max-height: 80vh; overflow-y: auto; box-shadow: 0 4px 20px var(--shadow-modal); }",
    ".changelog-modal h3 { margin-top: 0; margin-bottom: 20px; color: var(--text-heading); }",
    ".changelog-list { margin: 0 0 20px 0; padding: 0 0 0 20px; color: var(--text-secondary); font-size: 14px; line-height: 1.6; }",
    ".changelog-list li { margin-bottom: 8px; }",
    ".changelog-list li:last-child { margin-bottom: 0; }",
    ".changelog-modal-buttons { display: flex; gap: 12px; justify-content: flex-end; }",

    // Browse Channels modal styles. Channel-list-specific styles are browse-prefixed. Shared modal styles (description, hint, provider grid, spinner, empty
    // state) are in the wizard section above as wizard-* classes.

    // Provider display container. Inline-flex with center alignment ensures the icon and text are vertically centered regardless of image height.
    ".provider-display { display: inline-flex; align-items: center; gap: 6px; }",

    // Provider pills for the add channel form. A horizontal row of selectable provider buttons. The active pill has a highlighted border on the selected subtab's
    // tinted look, so its service icons keep their own colors in light and dark mode.
    ".provider-pills { display: flex; flex-wrap: wrap; gap: 6px; }",
    ".provider-pill { display: inline-flex; align-items: center; padding: 4px 10px; border: 1px solid var(--border-default); border-radius: var(--radius-md); ",
    "background: var(--surface-overlay); cursor: pointer; font-size: 12px; color: var(--text-primary); transition: all 0.15s; }",
    ".provider-pill:hover { border-color: var(--interactive-primary); background: var(--surface-hover); }",
    ".provider-pill.active { border-color: var(--interactive-primary); background: var(--subtab-bg-active); color: var(--subtab-text-active); }",

    // Provider icon styles: standard (20px, used in provider cards, the service list and a Sources cell) and small (14px, used in a login row). The Services link
    // draws its icons at the toolbar icons' size in a rule of its own.
    ".provider-icon { height: 20px; width: 20px; border-radius: var(--radius-sm); flex-shrink: 0; object-fit: contain; }",
    ".provider-icon-sm { height: 14px; width: 14px; border-radius: 2px; flex-shrink: 0; object-fit: contain; vertical-align: middle; margin-right: 4px; }",

    // The tile an icon-alone service shows where no icon can: the name's initial in the standard icon's box, its border inside that box, outlined so it reads as an
    // icon in a run of them.
    ".provider-icon-tile { box-sizing: border-box; height: 20px; width: 20px; border-radius: var(--radius-sm); flex-shrink: 0; display: inline-flex; " +
      "align-items: center; justify-content: center; border: 1px solid var(--border-default); background: var(--surface-elevated); color: var(--text-secondary); " +
      "font-size: 10px; font-weight: 700; letter-spacing: 0.2px; }",

    // Checkbox state legend. Compact horizontal row explaining the three visual states, shown between the toolbar and the channel list.
    ".browse-legend { display: flex; align-items: center; gap: 16px; padding: 4px 0 8px; font-size: 11px; color: var(--text-muted); }",
    ".browse-legend-item { display: inline-flex; align-items: center; gap: 4px; white-space: nowrap; }",
    ".browse-legend-item input[type=\"checkbox\"] { margin: 0; pointer-events: none; }",

    // At phone width the legend wraps its items, each kept whole, so the legend fits the Browse Channels dialog's content box instead of scrolling it sideways.
    "@media (max-width: 768px) { .browse-legend { flex-wrap: wrap; } }",

    // Toolbar above the channel list with select-all and search filter.
    ".browse-toolbar { display: flex; align-items: center; gap: 12px; margin-bottom: 8px; }",
    ".browse-select-all { display: flex; align-items: center; gap: 6px; font-size: 13px; font-weight: 500; color: var(--text-primary); ",
    "cursor: pointer; white-space: nowrap; flex-shrink: 0; }",
    ".browse-search { flex: 1; padding: 6px 10px; border: 1px solid var(--border-default); border-radius: var(--radius-md); font-size: 13px; ",
    "background: var(--surface-overlay); color: var(--text-primary); font-family: inherit; outline: none; }",
    ".browse-search:focus { border-color: var(--interactive-primary); }",
    ".browse-search::placeholder { color: var(--text-muted); }",

    // Channel list container. Scrollable area with a maximum height so the modal does not grow unbounded.
    ".browse-channel-list { max-height: 50vh; overflow-y: auto; border: 1px solid var(--border-default); border-radius: var(--radius-md); }",

    // Individual channel row. Scoped under .browse-channel-list for specificity (0,2,0) to beat ui.ts's .form-row label (0,1,1), which sets display:block
    // on labels inside form rows. The name takes all remaining space (flex: 1) and truncates with ellipsis, keeping the metadata anchored at the right edge.
    ".browse-channel-list .browse-channel-item { display: flex; align-items: center; gap: 10px; padding: 8px 12px; font-size: 13px; ",
    "color: var(--text-primary); cursor: pointer; transition: background 0.15s; border-bottom: 1px solid var(--border-light, var(--border-default)); ",
    "margin-bottom: 0; }",
    ".browse-channel-list .browse-channel-item:last-child { border-bottom: none; }",
    ".browse-channel-list .browse-channel-item:hover { background: var(--table-row-hover); }",
    ".browse-channel-item input[type=\"checkbox\"] { flex-shrink: 0; cursor: pointer; }",
    ".browse-channel-item .browse-channel-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-weight: 500; ",
    "display: flex; align-items: center; gap: 6px; }",
    ".browse-channel-logo { height: 20px; width: auto; max-width: 60px; flex-shrink: 0; }",
    ".browse-channel-text { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }",

    // Right-side metadata container. Holds the state label and tier badge. flex-shrink: 0 ensures it never collapses, keeping it visible alongside the
    // truncating channel name.
    ".browse-channel-meta { display: flex; align-items: center; gap: 8px; flex-shrink: 0; }",

    // State label showing the current provider or source for existing channels.
    ".browse-state-label { font-size: 11px; color: var(--text-muted); white-space: nowrap; }",

    // Tier badge for subscription tier labeling (e.g., free channels on Sling), drawn through the badge component's flag variant. Positioned in the metadata area
    // on the far right, where it never shrinks as the channel name truncates.
    ".browse-channel-meta .badge { flex-shrink: 0; }",

    // Affiliate subtitle shown inline after the channel name.
    ".browse-affiliate { font-size: 11px; color: var(--text-muted); font-weight: 400; }",

    // Channel count display in the modal header area.
    ".browse-header-count { font-size: 13px; color: var(--text-muted); font-weight: 400; }",

    // The Services tab: the list beside a side column that stacks above it at phone width, so the count and the examples stay in view of a short screen. The list's
    // column stops growing at a width that keeps a row's name near its anchor and the intro at a readable measure, so a wide window leaves margin beside the side
    // column rather than stretching each row across it.
    ".services-panel { display: flex; flex-wrap: wrap; align-items: flex-start; gap: 28px; }",
    ".services-panel-main { flex: 1 1 560px; min-width: 0; max-width: 640px; display: flex; flex-direction: column; gap: 14px; }",
    ".services-intro { margin: 0; font-size: 14px; line-height: 1.5; color: var(--text-secondary); }",
    ".services-panel-side { flex: 0 1 400px; min-width: 300px; display: flex; flex-direction: column; gap: 14px; }",
    ".services-save { align-self: flex-start; }",

    // A side column card, gone while its count is zero, since its own display would otherwise outrank the hidden attribute.
    ".service-card { display: flex; flex-direction: column; align-items: flex-start; gap: 10px; padding: 14px 16px; border: 1px solid var(--border-default); " +
      "border-radius: var(--radius-lg); font-size: 13px; line-height: 1.5; color: var(--text-secondary); }",
    ".service-card[hidden] { display: none; }",
    ".service-card h3 { margin: 0; font-size: 13px; }",
    ".service-example { display: flex; gap: 10px; }",
    ".service-example-name { flex: none; font-weight: 600; color: var(--text-primary); }",

    // The ranked list and Other Services hold the same row node, which moves between them, so one rule hides what only a ranked row shows.
    ".service-list-ranked { list-style: none; margin: 0; padding: 0; border: 1px solid var(--border-default); border-radius: var(--radius-lg); overflow: hidden; }",
    ".service-list-ranked .service-row { box-sizing: border-box; min-height: 38px; padding: 2px 10px; }",
    ".service-list-ranked .service-row + .service-row { border-top: 1px solid var(--border-light); }",
    ".service-list-ranked .service-row:hover { background: var(--surface-hover); }",

    // A held row lifts above the rows it passes: opaque, because they slide beneath it, and at a z-index that ties the editor's sticky footer and loses to it by document
    // order. The selector ties the hover rule above and follows it, so a held row keeps this background under the pointer. A glide reads this rule back for the row that
    // moved, so the lift has this one home.
    ".service-list-ranked .service-row.service-row-lifted, .source-row.service-row-lifted { background: var(--surface-elevated); box-shadow: " + ROW_LIFT_SHADOW +
      "; z-index: 1; }",

    // A row animates only in a hold's slide and in the highlight of a row the login alert's link located, below. The list holds this class for a hold alone, so the
    // rows beside a held row slide aside while it is held. A reduced-motion preference takes the slide away and the rows still take their places.
    "@media (prefers-reduced-motion: no-preference) { .service-list-sliding > :not(.service-row-lifted) { transition: transform " + String(ROW_SLIDE_MS) + "ms " +
      ROW_SLIDE_EASING + "; } }",

    // The highlight of a row the login alert's link located: one keyframe animation of ROW_LOCATED_MS whatever the motion preference, so its end fires in each form
    // and the Services tab's row locator takes the class off the row there. With motion the row's background fades from the highlight to its own; with reduced motion an
    // outline holds still for the same time, inside the row's box at the focus outlines' offset, so the ranked list's overflow clips it on neither its first row nor
    // its last.
    "@keyframes service-row-located-fade { from { background-color: var(--status-info-bg); } }",
    "@keyframes service-row-located-hold { from, to { outline: 2px solid var(--interactive-primary); outline-offset: -2px; } }",
    "@media (prefers-reduced-motion: no-preference) { .service-row-located { animation: service-row-located-fade " + String(ROW_LOCATED_MS) + "ms ease-out; } }",
    "@media (prefers-reduced-motion: reduce) { .service-row-located { animation: service-row-located-hold " + String(ROW_LOCATED_MS) + "ms; } }",
    ".service-list-other { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 4px 16px; list-style: none; margin: 0; padding: 0; }",
    ".service-list-other .service-row { min-height: 40px; }",
    ".service-list-other .service-rank, .service-list-other .service-grip { display: none; }",
    ".service-list-other .anchor-toggle { display: none; }",
    ".service-list-other .service-login { display: none; }",
    ".service-list-other-section h3 { margin: 0 0 8px 0; font-size: 14px; }",
    ".service-list-hint { margin: 0 0 8px 0; font-size: 13px; color: var(--text-secondary); }",

    // A row wraps, so a service's automatic login switch, which comes last, takes a line of its own below the row's name across the row with its How it works
    // button beside it, and its short line, or its note while open, and any risk line under it, while the row's first line keeps its controls.
    ".service-row { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; position: relative; }",
    ".service-login { flex-basis: 100%; display: flex; flex-direction: column; align-items: flex-start; gap: 4px; padding-bottom: 6px; }",
    ".service-login-switch { display: flex; align-items: center; gap: 8px; }",

    // The How it works button reads at its note's size, in the page's font and line height rather than a button's own.
    ".service-login .btn-link { font-family: inherit; font-size: 12px; line-height: inherit; padding: 0; }",

    // An open note stands in its short line's place, so no sentence reads twice.
    ".service-login-details { display: none; }",
    ".service-login-expanded .service-login-details { display: block; }",
    ".service-login-expanded .service-login-summary { display: none; }",

    // The reorder control's grip, on a ranked service row and on a source row. It alone takes touch-action: none, so a touch on the rest of a row still scrolls the page.
    ".service-grip { flex-shrink: 0; display: flex; align-items: center; justify-content: center; width: 28px; height: 28px; padding: 0; border: none; " +
      "border-radius: var(--radius-sm); background: none; color: var(--text-muted); cursor: grab; touch-action: none; -webkit-user-select: none; user-select: none; }",
    ".service-grip:hover { background: var(--surface-hover); }",
    ".service-grip:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }",
    ".service-row-lifted .service-grip { cursor: grabbing; }",
    ".service-rank { flex-shrink: 0; width: 22px; font-size: 13px; font-weight: 600; text-align: right; color: var(--text-secondary); }",
    ".service-count { flex-shrink: 0; font-size: 12px; white-space: nowrap; color: var(--text-muted); }",
    ".service-box { flex-shrink: 0; width: 18px; height: 18px; margin: 0; }",

    // The anchor toggle, on a ranked service row and on a source row. Its box lies over the icon, so the box takes the press and the focus while the icon shows the
    // state, filled while anchored. Each label is out of sight but in the accessibility tree, and the box's state hides the label that does not hold, so the toggle's
    // name is the one its state reads.
    ".anchor-toggle { position: relative; flex-shrink: 0; display: flex; align-items: center; justify-content: center; width: 28px; height: 28px; " +
      "border-radius: var(--radius-sm); color: var(--text-muted); cursor: pointer; }",
    ".anchor-toggle:hover { background: var(--surface-hover); }",
    ".anchor-box { position: absolute; inset: 0; width: 100%; height: 100%; margin: 0; border-radius: inherit; cursor: inherit; -webkit-appearance: none; " +
      "appearance: none; }",
    ".anchor-box:focus-visible { outline: 2px solid var(--interactive-primary); outline-offset: -2px; }",
    ".anchor-box:checked + svg { color: var(--interactive-primary); fill: currentColor; }",
    ".anchor-label { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }",
    ".anchor-label-anchored { display: none; }",
    ".anchor-box:checked ~ .anchor-label-anchored { display: inline; }",
    ".anchor-box:checked ~ .anchor-label-released { display: none; }",
    ".service-label { flex: 1; min-width: 0; display: flex; flex-direction: column; margin: 0; font-size: 14px; font-weight: 500; line-height: 1.2; " +
      "color: var(--text-primary); cursor: pointer; }",
    ".service-name { display: inline-flex; align-items: center; gap: 6px; }",
    ".service-note { font-size: 12px; font-weight: 400; color: var(--text-secondary); }",
    ".provider-generic-icon { display: inline-flex; flex-shrink: 0; color: var(--text-secondary); }",

    // Inside a button the generic icon takes the button's own text color, because the secondary text color it draws in elsewhere fades into a button's fill.
    ".btn .provider-generic-icon { color: inherit; }",

    // The live region a screen reader hears a move through, out of sight but not out of the accessibility tree.
    ".service-list-status { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }",

    // What a list would leave out, in the Overview's login row: a plain bordered row with a small status dot.
    ".service-leave-notice { display: flex; gap: 8px; margin: 0; padding: 8px 12px; border: 1px solid var(--border-default); border-radius: var(--radius-md); " +
      "font-size: 13px; line-height: 1.5; color: var(--text-secondary); }",
    ".service-leave-notice[hidden] { display: none; }",
    ".service-leave-notice::before { content: \"\\25CF\"; color: var(--stream-recovering); }",

    // At phone width the side column stacks above the list, Other Services takes one column, and a grip and an anchor toggle grow to what a finger can hold. This
    // follows the rules it narrows, which it would otherwise lose to.
    "@media (max-width: 768px) { .services-panel { flex-direction: column; } .services-panel-main, .services-panel-side { flex: none; min-width: 0; " +
      "max-width: none; width: 100%; } " +
      ".services-panel-side { order: -1; } .service-list-other { grid-template-columns: minmax(0, 1fr); } .service-grip { width: 40px; height: 40px; } " +
      ".anchor-toggle { width: 40px; height: 40px; } }"
  ].join("\n");
}
