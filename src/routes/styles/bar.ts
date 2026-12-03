/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * bar.ts: The rules of the pages layer for the bar: the brand, the quiet group with the list What's new holds, the tab bar, which stands at the window's foot on a
 * phone, the status group and its chips, and the header's menus and panels where they differ from the shared menu.
 */
import { HEALTH_ATTRIBUTE, THEME_CHOICE } from "../theme.shared.ts";
import { MAIN_TAB_GROUP } from "../root/tabGroups.shared.ts";
import { MEDIA } from "./widths.ts";
import { NO_TEXT_SELECTION } from "./base.ts";
import { selectedTabSelector } from "./frame.ts";

/**
 * The room the phone tab bar keeps beneath its labels: the drawing's, or the window's bottom safe-area inset where that is deeper, so no label stands under it.
 */
export const TAB_BAR_FOOT = "max(18px, env(safe-area-inset-bottom))";

/**
 * The room the page keeps clear at the window's foot on a phone as it scrolls a control into view, so the control stands above the tab bar.
 */
export const PHONE_SCROLL_FOOT = "calc(80px + " + TAB_BAR_FOOT + ")";

/**
 * The selector of the chip that opens a dropdown of the status group, by the dropdown's class.
 * @param dropdown - The dropdown's class.
 * @returns The selector.
 */
function chip(dropdown: string): string {

  return ".header-status ." + dropdown + " > button";
}

/**
 * Generates the bar's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateBarStyles(): string {

  // The selected main tab's button, read from the root attribute the page's tab selection writes before the first paint.
  const selected = (qualifier = ""): string => selectedTabSelector(MAIN_TAB_GROUP, (id) => ".tab-btn" + qualifier + "[data-category=\"" + id + "\"]");

  // The chips that open a panel: the login alert's badge, the health indicator, and the stream count while a stream runs.
  const openers = [ chip("login-alert"), chip("health-popover"), chip("stream-popover") + ".clickable" ];

  return [

    /* The bar stays at the top of the window as the page scrolls, on a translucent sunken surface the page blurs beneath, over a hairline. The brand, the quiet
     * group, the tab bar and the status group stand on its line where they fit and wrap onto lines beneath where they do not, so nothing is cut and the bar grows
     * to hold them. Each stands at the top of its line at the bar's own height, and the status group, which takes the room its line leaves, wraps its alerts
     * beneath the stream count and the theme control. The page keeps clear the tallest bar the chips can make at each width, their longest words wrapping the
     * alerts onto a line of their own among it, with room for the focus ring, so a control the keys scroll into view never stands under the bar.
     */
    ":root { scroll-padding-top: 140px; }",
    ".header { position: sticky; top: 0; z-index: 10; display: flex; flex-wrap: wrap; align-items: flex-start; column-gap: 22px; padding: 0 28px; " +
      "border-bottom: 1px solid var(--border-hairline); background: var(--surface-bar); backdrop-filter: saturate(180%) blur(20px); }",
    ".brand, .header-links, .tab-bar { display: flex; flex: none; align-items: center; min-height: 58px; }",

    // The brand: the mark and the name at the title step.
    ".brand { gap: 10px; color: var(--text-heading); font-size: var(--type-title); font-weight: 650; letter-spacing: -0.01em; }",
    ".logo { display: block; width: auto; height: 28px; }",

    /* The quiet group: the version with What's new, the check for updates and the links, in the muted text at the hint step, each lighting to the primary
     * text under the pointer. The version link never underlines, its hover rule outranking the base layer's link hover by its layer, and an available update
     * shows by the accent and a bold weight. The check turns while a check is under way, then shows its answer in a state's color for a moment.
     */
    ".header-links { gap: 8px; color: var(--text-muted); font-size: var(--type-hint); }",
    ".header-links a { color: inherit; transition: color 0.2s; }",
    ".header-links a:hover { color: var(--text-primary); text-decoration: none; }",
    ".version-container { display: inline-flex; align-items: center; gap: 6px; }",
    ".version.version-update { color: var(--interactive-primary); font-weight: 700; }",
    ".version.version-update:hover { color: var(--interactive-primary-hover); }",
    ".version-check { margin: 0; padding: 0; border: none; background: none; color: inherit; font: inherit; font-size: var(--type-row); line-height: 1; opacity: 0.7; " +
      "cursor: pointer; transition: color 0.2s, opacity 0.2s; }",
    ".version-check:hover { color: var(--text-primary); opacity: 1; }",
    ".version-check.checking { animation: spin 1s linear infinite; pointer-events: none; }",
    ".version-check.up-to-date { color: var(--stream-healthy); opacity: 1; }",
    ".version-check.check-error { color: var(--stream-error); opacity: 1; }",

    // What's new's list of changes, which the dialog's content holds above its foot.
    ".changelog-list { margin: 0; padding: 0 0 0 20px; color: var(--text-secondary); font-size: var(--type-row); line-height: 1.6; }",
    ".changelog-list li { margin-bottom: 8px; }",
    ".changelog-list li:last-child { margin-bottom: 0; }",

    /* The tab bar: each tab a quiet button at the row step, washed by the quiet fill under the pointer, the selected one filled and set in the heading text. A
     * tab marked with an error keeps the error's color, selected or not. A tab's icon shows on the phone's tab bar alone.
     */
    ".tab-bar { gap: 2px; }",
    ".tab-btn { display: flex; align-items: center; gap: 8px; padding: 6px 13px; border: none; border-radius: var(--radius-md); background: none; " +
      "color: var(--text-secondary); font: inherit; font-size: var(--type-row); font-weight: 500; white-space: nowrap; cursor: pointer; " +
      "transition: background-color 0.15s, color 0.15s; }",
    ".tab-btn:hover { background: var(--surface-quiet); color: var(--text-primary); }",
    selected() + " { background: var(--surface-quiet); color: var(--text-heading); font-weight: 600; }",
    ".tab-btn.has-error, " + selected(".has-error") + " { color: var(--tab-error); }",
    ".tab-icon { display: none; }",

    /* The status group takes the room its line leaves, or a line of its own where that room would hold less than its end and an alert, and sets its chips
     * against its line's end, wrapping its alerts onto the lines beneath its end's.
     */
    ".header-status { display: flex; flex: 1 1 18rem; flex-wrap: wrap-reverse; align-items: center; justify-content: flex-end; gap: 8px; padding: 13px 0; " +
      "color: var(--text-primary); font-size: var(--type-control); }",
    ".header-status-end { display: flex; align-items: center; gap: 8px; }",

    /* The login alert's badge, the health indicator and the stream count are chips, each the button that opens its dropdown: pills on the quiet fill, the badge
     * in the warning's colors behind its dot, which the stylesheet draws so the badge holds only the server's text. A chip that opens a panel takes the pointer and
     * the buttons' wash under it, the stream count only while a stream runs and its count opens the list.
     */
    chip("dropdown") + " { display: inline-flex; align-items: center; gap: 7px; padding: 5px 11px; border: none; border-radius: var(--radius-pill); " +
      "background: var(--surface-quiet); color: inherit; font: inherit; font-weight: 500; white-space: nowrap; }",
    chip("login-alert") + " { background: var(--status-warning-bg); color: var(--status-warning-text); }",
    chip("login-alert") + "::before { content: \"\"; width: 8px; height: 8px; border-radius: 50%; background: var(--stream-buffering); }",
    openers.join(", ") + " { cursor: pointer; }",
    openers.map((opener) => opener + ":hover").join(", ") + " { background-image: linear-gradient(var(--surface-quiet), var(--surface-quiet)); }",

    /* The health indicator writes the healthy state as its dot alone, the one state it draws with no words, so that dot needs no room after it and keeps no
     * margin there, which stands it at the pill's centre. A state with words keeps the dot's margin before them, as a dot does on every other surface.
     */
    "#system-health > .status-dot[" + HEALTH_ATTRIBUTE + "=\"healthy\"] { margin-right: 0; }",

    /* The theme control ends the group, drawn by the buttons' rules as the round icon button. It holds one icon for each theme choice, and the stylesheet shows
     * the icon of the choice the root's attribute names, Auto's while it names none, so the script that cycles the choice writes the attribute alone. Each icon is
     * an image whose label names the button for assistive technology and whose title names it on hover.
     */
    ".theme-toggle svg { display: block; width: 18px; height: 18px; }",
    ".theme-choice { display: none; }",
    ":root:not([" + THEME_CHOICE.attribute + "]) .theme-choice-auto { display: inline-flex; }",
    ...THEME_CHOICE.modes.map((mode) => ":root[" + THEME_CHOICE.attribute + "=\"" + mode + "\"] .theme-choice-" + mode + " { display: inline-flex; }"),

    // The login alert hides while its badge holds no text, so the script that writes the badge never toggles the alert's visibility. The alert is a menu's
    // container, so this layer's rule outranks the shared menu container's display.
    ".login-alert:has(> button:empty) { display: none; }",

    /* The header's menus open under their buttons, each right edge at its button's, toward the bar's start, and no wider than the window less the bar's
     * gutters. A menu as wide as its content wraps its text where that runs past the window rather than cut it: a stream's channel and show names, and a login
     * row's service name, breaking within a word only when that word alone is too wide. The health panel is the drawn panel's width, its sentences wrapping
     * inside it. Long names can still leave such a menu wider than the room from its button to the window's start, so at every width the header's menus fall
     * back on the full-width placement, under the button inside the window's edge room, which the shared menu lists at a phone's width alone. The bar stands at
     * the window's top, so no header menu opens above its button.
     */
    ".header-status .dropdown-menu { position-area: bottom span-left; position-try-fallbacks: --menu-beside, --menu-wide; max-width: calc(100vw - 56px); }",
    ".stream-popover .dropdown-menu { min-width: 220px; width: max-content; }",
    ".login-alert .dropdown-menu { min-width: 260px; width: max-content; }",
    ".health-popover .dropdown-menu { width: 380px; }",

    /* The rows of the streams list and of the health panel, and the login menu's, set as the shared menu's rows are. A health row's dot stands on the first line
     * of its sentence, which wraps. A stream's row stands on one line where it fits and wraps where it does not, each part set on its first line's baseline and
     * a logo centered on its line. The channel's name keeps its line beside the dot, less the dot's room, and wraps inside it. The show stands beside the name
     * while the room left there holds the show's least width, or else starts a line of its own, so no part of the row is narrowed to a few characters a line.
     */
    ".stream-popover-row, .health-popover-row, .login-alert .login-alert-row { display: flex; gap: 9px; padding: 7px 10px; }",
    ".stream-popover-row { flex-wrap: wrap; align-items: baseline; row-gap: 2px; white-space: nowrap; cursor: default; " + NO_TEXT_SELECTION + " }",
    ".stream-popover-logo { align-self: center; width: auto; max-width: 80px; height: 18px; }",
    ".stream-popover-channel { max-width: calc(100% - 2em); color: var(--text-heading); font-weight: 600; white-space: normal; overflow-wrap: anywhere; }",
    ".stream-popover-show { flex: 1 1 10em; min-width: 0; max-width: max-content; color: var(--text-secondary); white-space: normal; overflow-wrap: anywhere; }",
    ".stream-popover-duration { margin-left: auto; min-width: 4.5em; color: var(--text-muted); font-variant-numeric: tabular-nums; text-align: right; }",
    ".health-popover-row { align-items: baseline; color: var(--text-secondary); cursor: default; " + NO_TEXT_SELECTION + " }",
    ".health-popover-title { color: var(--text-heading); font-size: var(--type-row); font-weight: 650; }",
    "#health-popover-state { color: var(--text-primary); }",

    /* At a phone's width the bar narrows its gutters and draws on the opaque sunken surface, since a blur would make the bar the containing block of the tab bar
     * it holds, which stands fixed at the window's foot. The brand's name gives way to its mark from the narrow window on, kept for a screen reader.
     */
    MEDIA.narrowWindow + " { .header { column-gap: 14px; } .brand-name { position: absolute; width: 1px; height: 1px; overflow: hidden; " +
      "clip-path: inset(50%); white-space: nowrap; } :root { scroll-padding-top: 184px; } }",

    /* On a phone the tab bar stands at the window's foot over a hairline, each tab its icon above its label at the mark step, the selected one in the accent, and
     * keeps the room the safe area needs beneath its labels. Every tab stands whole inside a window as narrow as 320 pixels: a tab shrinks to its longest word
     * where the bar runs short of room, its label wrapping onto a second line beneath the icons, which keep one line. Each panel keeps the tab bar's room at its
     * foot, and the page keeps it clear when it scrolls a control into view. The header's menus open from the status group's end, so each opens at the window's
     * edge wherever its button stands on the group's lines, and the health panel spans the window inside the bar's gutters. A menu a tab's panel holds stops short
     * of the tab bar when it opens under its button, scrolling inside itself when it is taller, and takes the room above its button when it opens above it, where
     * the shared menu's placement above a button states its own height.
     */
    MEDIA.phone + " { :root { scroll-padding-block: 192px " + PHONE_SCROLL_FOOT + "; } " +
      ".header { column-gap: 10px; padding: 0 16px; background: var(--surface-sunken); backdrop-filter: none; } " +
      ".tab-bar { position: fixed; inset: auto 0 0; z-index: 10; align-items: flex-start; justify-content: space-around; min-height: 0; " +
      "padding: 6px 4px " + TAB_BAR_FOOT + "; border-top: 1px solid var(--border-hairline); background: var(--surface-tab-bar); backdrop-filter: blur(20px); } " +
      ".tab-btn { flex: 0 1 auto; flex-direction: column; gap: 3px; padding: 4px 2px; font-size: var(--type-mark); text-align: center; white-space: normal; } " +
      ".tab-btn:hover, " + selected() + " { background: none; } " +
      selected() + " { color: var(--interactive-primary); } " +
      ".tab-icon { display: block; } .tab-icon svg { display: block; width: 23px; height: 23px; stroke-width: 1.15; } " +
      ".tab-panel { padding-bottom: calc(92px + " + TAB_BAR_FOOT + "); } " +
      ".tab-panel .dropdown-menu { max-height: calc(100% - 92px - " + TAB_BAR_FOOT + "); } " +
      ".header-status { anchor-name: --header-status; gap: 6px; } .header-status-end { gap: 6px; } " +
      ".header-status .dropdown-menu { position-anchor: --header-status; max-width: calc(100vw - 32px); } " +
      ".login-alert .dropdown-menu { min-width: 0; } .health-popover .dropdown-menu { width: calc(100vw - 32px); } " +
      ".login-alert-row .login-alert-service span { white-space: normal; overflow-wrap: anywhere; } }"
  ].join("\n");
}
