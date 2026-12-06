/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * bar.ts: The rules of the pages layer for the bar: the brand, the list What's new holds, the tab bar, which floats over the window's foot on a phone, the
 * status group and its chips, and the header's menus and panels where they differ from the shared menu.
 */

import { HEALTH_ATTRIBUTE, THEME_CHOICE } from "../../kit/theme.shared.ts";
import { HOVER_WASH, NO_TEXT_SELECTION, SCREEN_READER_ONLY } from "../base.ts";
import { MAIN_TAB_GROUP } from "../../root/tabGroups.shared.ts";
import { MEDIA } from "../widths.ts";
import { ON_LOGS } from "./logs.ts";
import { glassRules } from "../glass.ts";
import { selectedButtonSelector } from "../frame.ts";

/**
 * The distance the phone's tab bar floats above the window's foot: the drawing's, or the window's bottom safe-area inset where that is deeper, so no label
 * stands under it.
 */
export const TAB_BAR_FOOT = "max(14px, env(safe-area-inset-bottom))";

// The room the page keeps clear at the window's foot on a phone as it scrolls a control into view, so the control stands above the tab bar: the tab bar's
// height over its foot, 62.9375 pixels, and 23.0625 pixels of room above it.
const PHONE_SCROLL_FOOT = "calc(86px + " + TAB_BAR_FOOT + ")";

// The height of the bar's line, which the brand and the tab bar stand at, and of the hairline beneath the bar.
const BAR_LINE = "58px";
const BAR_HAIRLINE = "1px";

/**
 * The bar's height while everything it holds stands on one line: its line over its hairline.
 */
export const BAR_ONE_LINE_HEIGHT = "calc(" + BAR_LINE + " + " + BAR_HAIRLINE + ")";

/**
 * The room the page keeps clear at the window's top as it scrolls a control into view at each width, so the control never stands under the bar, each width's
 * figure sized as the bar's rules state.
 */
export const BAR_SCROLL_ROOM = { narrowWindow: "158px", phone: "226px", wide: "174px" } as const;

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
  const selected = selectedButtonSelector(MAIN_TAB_GROUP);

  // Each main tab's button and each main tab's panel.
  const button = "." + MAIN_TAB_GROUP.buttonClass;
  const panel = "." + MAIN_TAB_GROUP.panelClass;

  // The chips that act: the login alert's badge, the health indicator and the stream count while a stream runs, each opening a panel, and the facts' chips.
  const openers = [ chip("login-alert"), chip("health-popover"), chip("stream-popover") + ".clickable", ".header-chip" ];

  return [

    /* The bar stays at the top of the window as the page scrolls, on the sunken surface over a hairline, and past a phone's width it takes the glass, the page
     * blurring beneath its fill and its hairline drawn in the glass's edge line, so its height stays the same whichever it draws. There it draws opaque while
     * Logs shows, since the log viewer, dark in every mode, scrolls under it. The brand, the tab bar and the status group stand on its line where they fit and
     * wrap onto lines beneath where they do not, so nothing is cut and the bar grows to hold them. Each stands at the top of its line at the bar's own height,
     * and the status group, which takes the room its line leaves, wraps its alerts beneath the stream count and the theme control. The page keeps clear the
     * tallest bar the chips can make at each width, so a control the keys scroll into view never stands under the bar: each band's figure is the bar's height
     * at the band's narrowest width with every chip showing, their longest words wrapping the alerts onto lines of their own, and the room the focus ring takes
     * past it added, its outline and its offset.
     */
    ":root { scroll-padding-top: " + BAR_SCROLL_ROOM.wide + "; }",
    ".header { position: sticky; top: 0; z-index: 10; display: flex; flex-wrap: wrap; align-items: flex-start; column-gap: 22px; padding: 0 28px; " +
      "border-bottom: " + BAR_HAIRLINE + " solid var(--border-hairline); background: var(--surface-sunken); }",
    MEDIA.pastPhone + " { " + glassRules({ fill: "bar", opaqueFor: ON_LOGS + " .header", selector: ".header", shape: "docked" }) + " }",
    ".brand, .tab-bar { display: flex; flex: none; align-items: center; min-height: " + BAR_LINE + "; }",

    // The brand: the mark and the name at the title step.
    ".brand { gap: 10px; color: var(--text-heading); font-size: var(--type-title); font-weight: 650; letter-spacing: -0.01em; }",
    ".logo { display: block; width: auto; height: 28px; }",

    // What's new's list of changes, which the dialog's content holds above its foot.
    ".changelog-list { margin: 0; padding: 0 0 0 20px; color: var(--text-secondary); font-size: var(--type-row); line-height: 1.6; }",
    ".changelog-list li { margin-bottom: 8px; }",
    ".changelog-list li:last-child { margin-bottom: 0; }",

    /* The tab bar: each tab a quiet button at the row step, washed by the quiet fill under the pointer, the selected one filled and set in the heading text. A
     * tab's icon shows on the phone's tab bar alone.
     */
    ".tab-bar { gap: 2px; }",
    button + " { display: flex; align-items: center; gap: 8px; padding: 6px 13px; border: none; border-radius: var(--radius-md); background: none; " +
      "color: var(--text-secondary); font: inherit; font-size: var(--type-row); font-weight: 500; white-space: nowrap; cursor: pointer; " +
      "transition: background-color 0.15s, color 0.15s; }",
    button + ":hover { background: var(--surface-quiet); color: var(--text-primary); }",
    selected + " { background: var(--surface-quiet); color: var(--text-heading); font-weight: 600; }",
    ".tab-icon { display: none; }",

    /* The status group takes the room its line leaves, or a line of its own where that room would hold less than its end and an alert, and sets its chips
     * against its line's end, wrapping its alerts onto the lines beneath its end's.
     */
    ".header-status { display: flex; flex: 1 1 18rem; flex-wrap: wrap-reverse; align-items: center; justify-content: flex-end; gap: 8px; padding: 13px 0; " +
      "color: var(--text-primary); font-size: var(--type-control); }",
    ".header-status-end { display: flex; align-items: center; gap: 8px; }",

    /* The login alert's badge, the health indicator and the stream count are chips, each the button that opens its dropdown, and the chips the facts raise
     * stand among them: pills on the quiet fill, the badge and Restart needed in the attention status colors behind a dot, which the stylesheet draws so each holds
     * only its words, and Update in the accent's tint. A chip that acts takes the pointer and the buttons' wash under it, the stream count only while a stream
     * runs and its count opens the list, and Restart needed, a link, never underlines. The facts' chips stand in a place of their own that the layout passes over,
     * so each wraps with the alerts as a chip does.
     */
    chip("dropdown") + ", .header-chip { display: inline-flex; align-items: center; gap: 7px; padding: 5px 11px; border: none; border-radius: var(--radius-pill); " +
      "background: var(--surface-quiet); color: inherit; font: inherit; font-weight: 500; white-space: nowrap; }",
    chip("login-alert") + ", .header-chip-restart { background: var(--status-attention-bg); color: var(--status-attention-text); }",
    chip("login-alert") + "::before, .header-chip-restart::before { content: \"\"; width: 8px; height: 8px; border-radius: 50%; background: var(--stream-recovering); }",
    ".header-fact-chips { display: contents; }",
    ".header-chip:hover { text-decoration: none; }",
    ".header-chip-update { background: var(--surface-accent); color: var(--text-accent); font-weight: 600; }",
    openers.join(", ") + " { cursor: pointer; }",
    openers.map((opener) => opener + ":hover").join(", ") + " { " + HOVER_WASH + " }",

    /* The health indicator writes the healthy state as its dot alone, the one state it draws with no words, so that dot needs no room after it and keeps no
     * margin there, which stands it at the pill's center. A state with words keeps the dot's margin before them, as a dot does on every other surface.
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

    /* The rows of the streams list and of the health panel, and the login menu's, set as the shared menu's rows are. The health panel's line, beneath its title
     * and in the primary text, sets its dot on the first line of its sentence, which wraps. A stream's row stands on one line where it fits and wraps where it
     * does not, each part set on its first line's baseline and a logo centered on its line. The channel's name keeps its line beside the dot, less the dot's
     * room, and wraps inside it. The show stands beside the name while the room left there holds the show's least width, or else starts a line of its own, so no
     * part of the row is narrowed to a few characters a line.
     */
    ".stream-popover-row, .health-popover-row, .login-alert .login-alert-row { display: flex; gap: 9px; padding: 7px 10px; }",
    ".stream-popover-row { flex-wrap: wrap; align-items: baseline; row-gap: 2px; white-space: nowrap; cursor: default; " + NO_TEXT_SELECTION + " }",
    ".stream-popover-logo { align-self: center; width: auto; max-width: 80px; height: 18px; }",
    ".stream-popover-channel { max-width: calc(100% - 2em); color: var(--text-heading); font-weight: 600; white-space: normal; overflow-wrap: anywhere; }",
    ".stream-popover-show { flex: 1 1 10em; min-width: 0; max-width: max-content; color: var(--text-secondary); white-space: normal; overflow-wrap: anywhere; }",
    ".stream-popover-duration { margin-left: auto; min-width: 4.5em; color: var(--text-muted); font-variant-numeric: tabular-nums; text-align: right; }",
    ".health-popover-row { align-items: baseline; cursor: default; " + NO_TEXT_SELECTION + " }",
    ".health-popover-title { color: var(--text-heading); font-size: var(--type-row); font-weight: 650; }",
    "#health-popover-line { color: var(--text-primary); }",

    // From the narrow window on the bar narrows its gutters, and the brand's name gives way to its mark, kept for a screen reader.
    MEDIA.narrowWindow + " { .header { column-gap: 14px; } .brand-name { " + SCREEN_READER_ONLY + " } " +
      ":root { scroll-padding-top: " + BAR_SCROLL_ROOM.narrowWindow + "; } }",

    /* On a phone the bar narrows its gutters further and keeps the opaque sunken surface, taking no glass, since a blur would make the bar the containing block
     * of the tab bar it holds, which stands fixed over the window's foot. The tab bar is a capsule of the glass floating clear of the window's sides and its
     * foot, drawn opaque while Logs shows, as the bar is past a phone's width, since the log viewer scrolls under it. Its tabs share its width evenly, each its
     * icon above its label at the mark step, the selected one in the accent on a lozenge in the pill's shade. A tab keeps no padding at its sides, so every tab
     * stands inside the capsule under a larger text size in a window as narrow as 320 pixels. The lozenge fills its tab and reaches 5 pixels past it toward each
     * neighbor, the end tabs' toward their one neighbor alone, drawn as shadows of its own shape, which add nothing to a tab's scrollable width and take no
     * press. Every tab carries the lozenge's shape, transparent, and the selected tab alone its color, so no declaration the selected tab carries is overridden
     * on another tab. A focused tab's ring stands inside its tab, since the tabs meet with no gap and the capsule's edge runs close around them. Each label
     * stands on one line inside a window as narrow as 320 pixels, so the capsule keeps one height.
     *
     * The capsule stands 62.9375 pixels tall: its padding of 3 pixels above and beneath, a tab's padding of 8 above and 7 beneath, its 23-pixel icon, the 3-pixel
     * gap and the label's line, the mark step's 11 pixels at the body's line height, which Chrome lays out at 15.9375 pixels. Each figure at the window's foot is
     * the capsule's distance from that foot, its height and the room kept above it: the page's scroll room, 86 pixels with 23.0625 above the capsule, and each
     * panel's foot, 98 pixels with 35.0625 above it. A menu a tab's panel holds stops short of that foot when it opens under its button, scrolling inside itself
     * when it is taller, and takes the room above its button when it opens above it, where the shared menu's placement above a button states its own height.
     * The header's menus open from the status group's end, so each opens at the window's edge wherever its button stands on the group's lines, and the health
     * panel spans the window inside the bar's gutters.
     */
    MEDIA.phone + " { :root { scroll-padding-block: " + BAR_SCROLL_ROOM.phone + " " + PHONE_SCROLL_FOOT + "; } " +
      ".header { column-gap: 10px; padding: 0 16px; } " +
      ".tab-bar { position: fixed; inset: auto 14px " + TAB_BAR_FOOT + "; z-index: 10; align-items: stretch; gap: 0; min-height: 0; padding: 3px; " +
      "border-radius: var(--radius-pill); } " + glassRules({ fill: "regular", opaqueFor: ON_LOGS + " .tab-bar", selector: ".tab-bar", shape: "floating" }) + " " +
      button + " { position: relative; isolation: isolate; flex: 1 1 0; flex-direction: column; justify-content: center; gap: 3px; padding: 8px 0 7px; " +
      "border-radius: var(--radius-pill); font-size: var(--type-mark); text-align: center; white-space: normal; } " +
      button + ":focus-visible { outline-offset: -2px; } " +
      button + "::before { content: \"\"; position: absolute; inset: 0; z-index: -1; border-radius: var(--radius-pill); color: transparent; " +
      "background: currentColor; box-shadow: -5px 0 0, 5px 0 0; } " +
      button + ":first-child::before { box-shadow: 5px 0 0; } " + button + ":last-child::before { box-shadow: -5px 0 0; } " +
      ":is(" + selected + ")::before { color: var(--glass-pill); } " +
      button + ":hover, " + selected + " { background: none; } " +
      selected + " { color: var(--text-accent); } " +
      ".tab-icon { display: block; } .tab-icon svg { display: block; width: 23px; height: 23px; stroke-width: 1.15; } " +
      panel + " { padding-bottom: calc(98px + " + TAB_BAR_FOOT + "); } " +
      panel + " .dropdown-menu { max-height: calc(100% - 98px - " + TAB_BAR_FOOT + "); } " +
      ".header-status { anchor-name: --header-status; gap: 6px; } .header-status-end { gap: 6px; } " +
      ".header-status .dropdown-menu { position-anchor: --header-status; max-width: calc(100vw - 32px); } " +
      ".login-alert .dropdown-menu { min-width: 0; } .health-popover .dropdown-menu { width: calc(100vw - 32px); } " +
      ".login-alert-row .login-alert-service span { white-space: normal; overflow-wrap: anywhere; } }"
  ].join("\n");
}
