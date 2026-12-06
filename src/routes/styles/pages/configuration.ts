/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * configuration.ts: The rules of the pages layer for Configuration: its subtab panels and the subtab row with its Reset to Defaults, a setting's row of its
 * words beside its control with its marks, its lines and its waiting sentence, Settings' sections on their cards, Advanced's sections on one card, the save bar
 * that floats at the window's foot, Backup's cards, the configuration file's path, and the line Restart Required shows beneath its sentence when a save waits
 * for the streams to end.
 */

import { CHECKBOX_LIST_GRID_CLASS, DEPENDS_DISABLED_CLASS, SAVE_BAR_HEIGHT_PROPERTY } from "../../config/vocabulary.shared.ts";
import { CHEVRON, CHEVRON_OPEN } from "../components/marks.ts";
import { CONFIG_SUBTAB_GROUP, MAIN_TAB_GROUP } from "../../root/tabGroups.shared.ts";
import { PANEL_BLOCK_INSET, selectedPanelSelector, selectsTab } from "../frame.ts";
import { MEDIA } from "../widths.ts";
import { MODIFIED_DOT_CLASS } from "../../kit/components.shared.ts";
import { NO_TEXT_SELECTION } from "../base.ts";
import { TAB_BAR_FOOT } from "./bar.ts";
import { glassRules } from "../glass.ts";

// The name of the container a card of settings is, whose width its rows lay out for.
const SETTING_ROWS_CONTAINER = "setting-rows";

// The widest a card of settings stands while its rows lay out for a narrow box, each row's control beneath its words, a phone's card among them.
const NARROW_ROWS_WIDTH = "600px";

// The room the save bar keeps above the window's foot, wider than a phone, where it stands over the window's own safe area.
const SAVE_BAR_BOTTOM = "calc(18px + env(safe-area-inset-bottom))";

// The save bar's distance above the window's foot on a phone, where it stands above the tab bar: the tab bar's distance from that foot and its height of
// 62.9375 pixels, and above it the room the tab bar keeps from the window's sides, 14 pixels, held at 14.0625 so the figure stays whole.
const SAVE_BAR_PHONE_BOTTOM = "calc(77px + " + TAB_BAR_FOOT + ")";

/* The room the page keeps clear at the window's foot while the save bar shows is the bar's height, measured as it stands, plus the bar's distance above the
 * window's foot, plus the ring's room. The figures the rule keeps are the height before the bar is first measured and the ring's room. That height is the
 * one-line bar's: 8 pixels of the bar's padding above and beneath, 7 pixels of a button's above and beneath, and a button's line, the body's 1.45 line height
 * over the control step's 13 pixels at the default text size, which makes 48.85 pixels, held as 49. The ring's room is 13 pixels, which with that height and
 * the bar's offset of 18 pixels keeps a focused control 80 pixels above the window's foot over a one-line bar wider than a phone.
 */
const SAVE_BAR_ONE_LINE = "49px";

export const SAVE_BAR_RING_ROOM = "13px";

// The root while it selects the Settings tab and a subtab that shows the save bar, every subtab but Backup, each named through its group's attribute.
const SAVE_BAR_ROOT = ":root" + selectsTab(MAIN_TAB_GROUP, "config") + ":not(" + selectsTab(CONFIG_SUBTAB_GROUP, "backup") + ")";

/**
 * Reads the room the page keeps clear at the window's foot while the save bar shows, so a control the keys reach in the form stands above the bar.
 * @param offset - The bar's distance above the window's foot.
 * @returns The room, as a CSS length.
 */
function focusRoom(offset: string): string {

  return "calc(var(" + SAVE_BAR_HEIGHT_PROPERTY + ", " + SAVE_BAR_ONE_LINE + ") + " + offset + " + " + SAVE_BAR_RING_ROOM + ")";
}

/**
 * Generates the Settings tab's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateConfigurationStyles(): string {

  // The save bar and the one Reset to Defaults step aside on Backup, where neither has a setting to act on.
  const onBackup = ":root" + selectsTab(CONFIG_SUBTAB_GROUP, "backup") + " ";

  return [

    // The tab's subtab panels, the selected subtab's panel following the group's root attribute.
    "." + CONFIG_SUBTAB_GROUP.panelClass + " { display: none; }",
    selectedPanelSelector(CONFIG_SUBTAB_GROUP) + " { display: block; }",

    /* The subtab row holds the subtab bar and, at the row's end, the one Reset to Defaults, which wraps beneath the bar where the row has no room for it beside
     * it, starting at the row's start at a phone's width. The environment notice stands under the row, set further apart from the panel's lede beneath it.
     */
    ".subtab-row { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin: 0 " + PANEL_BLOCK_INSET + " 16px; }",
    ".subtab-reset { margin-left: auto; }",
    MEDIA.phone + " { .subtab-reset { margin-left: 0; } }",
    onBackup + ":is(.subtab-reset, .save-bar) { display: none; }",
    ".subtab-row + .warning { margin-bottom: 22px; }",

    // Settings' sections, each under its title on a card of its own, and Advanced's on one card, each card the container its rows read.
    ".settings-section-header { margin: 32px " + PANEL_BLOCK_INSET + " 12px; color: var(--text-heading); }",
    ".settings-card, .advanced-sections { container: " + SETTING_ROWS_CONTAINER + " / inline-size; }",

    /* A setting's row stands in columns: its words, the label over the description and the lines beneath it, then its control's column, the reset ahead of
     * the control. The rows of a card stand on its hairline. A field and a select take one width and a long value's field a wider one, so the controls' column
     * reads evenly, a unit standing inside its field. The waiting sentence and a refusal each stand in a band across the row beneath its columns. A row the
     * checkbox it depends on turns off fades and takes no press.
     */
    ".form-group { padding: 14px 18px; }",
    ".form-group + .form-group { border-top: 1px solid var(--border-hairline); }",
    ".form-group > .form-row { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: center; gap: 10px 28px; }",
    ".form-label { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 6px; color: var(--text-heading); font-size: var(--type-row); font-weight: 600; }",
    ".form-label > ." + MODIFIED_DOT_CLASS + " { margin-right: 0; }",
    ".form-description { max-width: 64ch; margin-top: 2px; color: var(--text-secondary); font-size: var(--type-control); }",
    ".form-warning, .form-default, .form-env { margin-top: 3px; color: var(--text-muted); font-size: var(--type-hint); }",
    ".form-control { display: flex; align-items: center; justify-content: flex-end; gap: 8px; }",
    ".form-control > :is(.form-input, .form-select, .form-affix) { flex: none; box-sizing: border-box; width: 172px; }",
    ".form-control > .field-wide { width: 300px; }",
    ".form-group > :is(.form-pending, .form-error) { margin-top: 10px; padding: 7px 11px; border-radius: var(--radius-md); font-size: var(--type-hint); }",
    ".form-group > .form-pending { background: var(--status-info-bg); color: var(--status-info-text); }",
    ".form-group > .form-error { background: var(--status-error-bg); color: var(--status-error-text); }",
    ".form-group." + DEPENDS_DISABLED_CLASS + " { pointer-events: none; }",
    ".form-group." + DEPENDS_DISABLED_CLASS + " > * { opacity: 0.5; }",

    /* A checkbox list's boxes stand in the control's column one to a line, each beside its label, and an item that takes no press says why in the muted text. The
     * pointer and the refusal each name their own items, so neither rule overrides the other.
     */
    "." + CHECKBOX_LIST_GRID_CLASS + " { display: grid; gap: 8px; max-width: 300px; font-size: var(--type-row); }",
    ".checkbox-list-item { display: flex; align-items: center; gap: 9px; }",
    ".checkbox-list-item:not(.checkbox-list-item-disabled) { cursor: pointer; }",
    ".checkbox-list-item-disabled { cursor: not-allowed; }",
    ".checkbox-list-reason { color: var(--text-muted); font-size: var(--type-hint); }",

    // In a narrow card a row's control stands beneath its words at its start, and a long value's field takes the room the row leaves it beside its reset. A
    // checkbox row keeps its box beside its words, as the box is no wider than its mark.
    "@container " + SETTING_ROWS_CONTAINER + " (max-width: " + NARROW_ROWS_WIDTH + ") { .form-group > .form-row:not(.form-row-checkbox) { " +
      "grid-template-columns: minmax(0, 1fr); } .form-row:not(.form-row-checkbox) > .form-control { justify-content: flex-start; } " +
      ".form-control > .field-wide { flex: 1 1 0; min-width: 0; } }",

    /* Advanced's sections stand on its card one beneath the next on the hairline, each header a full-width row of its chevron, its title and its count, washed
     * under the pointer, the chevron turning down while its section is open. An open section's settings stand beneath its header on half the sunken surface.
     */
    ".advanced-section + .advanced-section { border-top: 1px solid var(--border-hairline); }",
    ".section-header { display: flex; align-items: center; gap: 12px; padding: 13px 18px; cursor: pointer; " + NO_TEXT_SELECTION +
      " transition: background-color 0.15s; }",
    ".section-header:hover { background: var(--surface-quiet); }",
    ".section-chevron { flex: none; margin: 0 4px; color: var(--text-tertiary); " + CHEVRON + " }",
    ".advanced-section[open] > .section-header .section-chevron { " + CHEVRON_OPEN + " }",
    ".section-title { color: var(--text-heading); font-weight: 600; }",
    ".section-count { margin-left: auto; color: var(--text-secondary); font-size: var(--type-control); }",
    ".section-content { border-top: 1px solid var(--border-hairline); background: var(--surface-disclosure); }",

    /* The count of unsaved settings, Discard Changes, Reset All to Defaults and Save Settings float in a bar at the window's foot, at the form's end, over the
     * settings that scroll beneath it, on the glass the page blurs beneath, at the dialog radius. A bar wider than the window wraps its end onto a second line,
     * the count in the secondary text beside the acts. On a phone it stands above the tab bar, which floats clear of the safe area, and elsewhere above the
     * window's own safe area. While the bar shows, the page keeps clear at the window's foot the bar's height, however many lines the bar takes, its distance
     * above that foot and room for the ring, so a control the keys reach in the form is scrolled to stand above the bar. The room stands on the page, the box
     * that scrolls the form, because a browser's focus scroll honors the scroller's own scroll padding where it can pass over a control's scroll margin. On a
     * phone the bar's distance holds the tab bar's room, so the room stands in place of the one the page keeps clear for the tab bar.
     */
    ".save-bar { position: sticky; bottom: " + SAVE_BAR_BOTTOM + "; z-index: 5; display: flex; flex-wrap: wrap; align-items: center; " +
      "justify-content: flex-end; gap: 8px; width: fit-content; margin: 28px 0 0 auto; padding: 8px; border-radius: var(--radius-dialog); }",
    glassRules({ fill: "regular", selector: ".save-bar", shape: "floating" }),
    ".save-bar-count { padding-inline: 8px; color: var(--text-secondary); font-size: var(--type-control); }",
    SAVE_BAR_ROOT + " { scroll-padding-bottom: " + focusRoom(SAVE_BAR_BOTTOM) + "; }",
    MEDIA.phone + " { .save-bar { bottom: " + SAVE_BAR_PHONE_BOTTOM + "; } " + SAVE_BAR_ROOT + " { scroll-padding-bottom: " + focusRoom(SAVE_BAR_PHONE_BOTTOM) +
      "; } }",

    // Backup's cards side by side, one above the other on a phone: each card's title, each act's heading and paragraph, then the card's acts on one line.
    ".backup-cards { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); align-items: start; gap: 20px; }",
    MEDIA.phone + " { .backup-cards { grid-template-columns: minmax(0, 1fr); } }",
    ".backup-card { padding: 16px 18px 18px; }",
    ".backup-card h2 { margin: 0; color: var(--text-heading); font-size: var(--type-body); }",
    ".backup-card h3 { margin: 14px 0 0; color: var(--text-heading); font-size: var(--type-control); font-weight: 600; }",
    ".backup-card p { margin: 4px 0 0; color: var(--text-secondary); font-size: var(--type-control); }",
    ".backup-acts { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 16px; }",

    // The configuration file's path, quiet beneath the panels, the path in the mono stack breaking where it must.
    ".config-path { margin: 22px " + PANEL_BLOCK_INSET + " 0; color: var(--text-muted); font-size: var(--type-hint); }",
    ".config-path code { padding: 0; background: none; color: var(--text-secondary); overflow-wrap: anywhere; }",

    // Restart Required's line that it waits for the streams to end, beneath its sentence, in the muted text.
    ".restart-modal-status { margin: 16px 0; color: var(--text-muted); font-size: var(--type-control); }"
  ].join("\n");
}
