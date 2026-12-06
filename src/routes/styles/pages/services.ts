/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.ts: The rules of the pages layer for Services and Custom Profiles: the Services tab with its note before an order is saved, its list's automatic
 * login switches, its side cards and the highlight of a row a login line located, Set Your Service Order, Custom Profiles' toolbar and table, the profile
 * wizard, Profile Test's check of its selectors, and the service pack dialogs.
 */

import { NAME_INSET, NARROW_LIST_WIDTH, SERVICE_LIST_CONTAINER } from "../components/rankedRows.ts";
import { PANEL_BLOCK_INSET, selectsTab } from "../frame.ts";
import { ROW_LOCATED_CLASS, ROW_LOCATED_MS } from "../components/rankedRows.shared.ts";
import { CHANNELS_SUBTAB_GROUP } from "../../root/tabGroups.shared.ts";
import { DIALOG_CONTENT_CLASS } from "../../kit/components.shared.ts";
import { LOGIN_NOTE_OPEN_CLASS } from "../../config/channels/servicesPanel.shared.ts";
import { MEDIA } from "../widths.ts";

// A choice the profile wizard offers in a run of them, its base profiles and its strategies, and a profile Export Service Profiles lists, each drawn as one row of
// a group ringed by the hairline.
const CHOICE_ROW = ":is(.wizard-profile-option, .wizard-strategy-option, .export-profile-item)";

// A table drawn as a group of a label and its value on each line: Import Service Pack's summary of the pack and Profile Test's count for each selector.
const PAIR_TABLE = ":is(.import-summary-table, .selector-check-table)";

/**
 * Generates the rules of Services and Custom Profiles in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateServicesStyles(): string {

  return [

    // A sentence the Services surfaces say beside a list, the page's question reading its own sentence the same way, and the hint under a list's heading.
    ".services-intro { margin: 0; color: var(--text-secondary); font-size: var(--type-row); line-height: 1.5; }",
    ".service-list-hint { margin: 0; color: var(--text-secondary); font-size: var(--type-control); }",

    /* The Services tab: the list's column beside the side column on a wide window, the list's the wider, each column a stack of its section titles, its lede and
     * its cards, and the side column beneath the list at 1020px and under, as the markup orders them. Each section title stands above what it heads, the side
     * column's first level with Your Services, and a title that follows a card stands further from it, as the drawing sets a new section apart. The list stands on
     * its card, whose ring takes the list's place.
     */
    ".services-panel { display: grid; grid-template-columns: minmax(0, 1.7fr) minmax(320px, 1fr); align-items: start; gap: 28px; max-width: 1224px; }",
    ".services-panel-main, .services-panel-side { display: flex; flex-direction: column; gap: 14px; min-width: 0; }",
    ".services-panel :is(.services-panel-main > h2, .services-panel-side > h3) { margin: 0 " + PANEL_BLOCK_INSET + "; color: var(--text-heading); }",
    ".services-panel-side > .service-card + h3 { margin-top: 18px; }",
    ".services-panel > .services-panel-main > .services-intro { margin: 0 " + PANEL_BLOCK_INSET + " 4px; }",
    ".services-panel .service-list { border-radius: 0; box-shadow: none; }",
    MEDIA.narrowWindow + " { .services-panel { grid-template-columns: minmax(0, 1fr); gap: 32px; } }",

    /* Before an order is saved, a note on its card between the tab's lede and the list: what having no order means, what the list starts with and what saving it
     * leaves out, in the warning text, beside Save My Order, which wraps beneath them where the note has no room for it beside them.
     */
    ".services-unsaved { display: flex; flex-wrap: wrap; align-items: center; gap: 12px 16px; padding: 14px 16px; }",
    ".services-unsaved-text { display: flex; flex: 1 1 320px; flex-direction: column; gap: 4px; color: var(--text-primary); font-size: var(--type-row); }",
    ".services-unsaved-text > p { margin: 0; color: inherit; font-size: inherit; }",
    ".services-unsaved .service-leave-notice { color: var(--status-warning-text); }",
    ".services-save { flex: none; }",

    // A side card: what it says in the secondary text with its switch or its act, and the examples one to a line, the hairline between each and the next, each
    // channel's name set against what a tune of it tries.
    ".service-card { display: flex; flex-direction: column; align-items: flex-start; gap: 10px; padding: 16px 18px 18px; color: var(--text-secondary); " +
      "font-size: var(--type-control); }",
    ".service-card > .export-option-label { color: var(--text-primary); font-size: var(--type-row); font-weight: 500; }",
    ".service-example { display: flex; align-self: stretch; justify-content: space-between; gap: 12px; color: var(--text-primary); font-size: var(--type-row); }",
    ".service-example + .service-example { padding-top: 10px; border-top: 1px solid var(--border-hairline); }",
    ".service-example-name { flex: none; color: var(--text-secondary); }",
    ".service-example-walk { text-align: right; }",

    // A box or a switch beside its words, the words taking a press for it.
    ".export-option-label { display: flex; align-items: center; gap: 10px; cursor: pointer; }",

    /* A service's automatic login switch, beneath the row's name to the row's end: the switch on its line, then its short line with How it works at its end in
     * the accent, which opens the full note in the short line's place so no sentence reads twice, and the risk line in the warning text. In a narrow list the row's
     * count takes the line under the name, and the switch starts under the logo, beneath it.
     */
    ".service-row > .service-login { grid-area: 2 / 4 / auto / -1; margin-left: calc(12px + " + NAME_INSET + "); padding: 6px 0 2px; color: var(--text-secondary); " +
      "font-size: var(--type-control); }",
    ".service-login > .export-option-label { color: var(--text-primary); font-weight: 500; }",
    ".service-login-line { margin: 6px 0 0; }",
    ".service-login-details { display: none; }",
    "." + LOGIN_NOTE_OPEN_CLASS + " .service-login-details { display: inline; }",
    "." + LOGIN_NOTE_OPEN_CLASS + " .service-login-summary { display: none; }",
    ".service-login .btn-link { padding: 0; font: inherit; }",
    ".service-login-risk { display: block; margin-top: 6px; color: var(--status-warning-text); font-size: var(--type-hint); }",
    "@container " + SERVICE_LIST_CONTAINER + " (max-width: " + NARROW_LIST_WIDTH + ") { .service-row > .service-login { grid-row: 3; margin-left: 12px; } }",

    /* The highlight of a row a login line's link located: one keyframe animation of ROW_LOCATED_MS whatever the motion preference, so its end fires in each form
     * and the row locator takes the class off the row there. With motion the row's background fades from the highlight to its own; with reduced motion an outline
     * holds still for the same time, which the state layer's guard spares, inside the row's box at the offset the focus ring takes inside a clipped edge, so the
     * list's clip cuts it on neither its first row nor its last.
     */
    "@keyframes service-row-located-fade { from { background-color: var(--status-info-bg); } }",
    "@keyframes service-row-located-hold { from, to { outline: 2px solid var(--interactive-primary); outline-offset: -2px; } }",
    "@media (prefers-reduced-motion: no-preference) { ." + ROW_LOCATED_CLASS + " { animation: service-row-located-fade " + String(ROW_LOCATED_MS) + "ms ease-out; } }",
    "@media (prefers-reduced-motion: reduce) { ." + ROW_LOCATED_CLASS + " { animation: service-row-located-hold " + String(ROW_LOCATED_MS) + "ms; } }",

    // Set Your Service Order: what saving the list leaves out, in a band of the warning family beneath the list, since the prompt's foot saves it.
    "." + DIALOG_CONTENT_CLASS + " .service-leave-notice { margin: 0; padding: 12px 14px; border-radius: var(--radius-card); background: var(--status-warning-bg); " +
      "color: var(--status-warning-text); font-size: var(--type-row); }",

    /* Custom Profiles' toolbar stands in the Channels tab's subtab row, set against the row's end, on its own subtab alone, and wraps beneath the tab list from the
     * row's start at a phone's width. Its table is the channel table's, drawn by that table's rules, on its card beneath the description as the empty state's
     * card is, with the service's name in the heading color.
     */
    ".profile-toolbar { display: none; flex-wrap: wrap; align-items: center; gap: 10px; margin-left: auto; }",
    ":root" + selectsTab(CHANNELS_SUBTAB_GROUP, "custom-profiles") + " .profile-toolbar { display: flex; }",
    MEDIA.phone + " { .profile-toolbar { margin-left: 0; } }",
    ".profiles-table, .profiles-empty { margin-top: 16px; }",
    ".profile-service { color: var(--text-heading); font-weight: 600; }",

    /* The profile wizard's fields: a label in the heading color at the control step over its field, which takes its row's width, and a hint beneath it. A field
     * whose value takes no edit, a profile's name as Edit Service Profile shows it, reads in the secondary text, quieter than a value a person types and never
     * lighter than a placeholder, because it is a value a person must read. A selector's field reads in the mono stack.
     */
    "." + DIALOG_CONTENT_CLASS + " .field-group { margin-bottom: 14px; }",
    "." + DIALOG_CONTENT_CLASS + " .wizard-label { display: block; margin-bottom: 6px; color: var(--text-heading); font-size: var(--type-control); font-weight: 600; }",
    ".wizard-label-note { color: var(--text-muted); font-weight: 400; }",
    "." + DIALOG_CONTENT_CLASS + " .field-group > .form-input { display: block; box-sizing: border-box; width: 100%; }",
    "." + DIALOG_CONTENT_CLASS + " .form-input[readonly] { color: var(--text-secondary); cursor: not-allowed; }",
    "." + DIALOG_CONTENT_CLASS + " :is(input[type=\"text\"][data-field], .wizard-field-input) { font-family: var(--font-mono); font-size: var(--type-hint); }",
    "." + DIALOG_CONTENT_CLASS + " .field-hint { margin-top: 4px; color: var(--text-secondary); font-size: var(--type-hint); }",
    "." + DIALOG_CONTENT_CLASS + " > .field-hint { margin: -2px 0 12px; }",
    ".wizard-divider { margin: 16px 0; border: none; border-top: 1px solid var(--border-hairline); }",

    // A step's choices: the base profiles under their categories' headings, and the strategies, each a row of one group.
    ".wizard-profile-category { margin-bottom: 16px; }",
    ".wizard-profile-category h4 { margin: 0 0 2px; color: var(--text-muted); font-size: var(--type-hint); font-weight: 600; }",
    ".wizard-category-desc { margin-bottom: 8px; color: var(--text-secondary); font-size: var(--type-hint); }",

    /* A choice row: its box or radio on the first line of what it says, ringed by the hairline with its neighbors so a run of them reads as one group rounded at
     * its ends, and washed under the pointer.
     */
    CHOICE_ROW + " { display: flex; align-items: flex-start; gap: 10px; margin: 0; padding: 9px 12px; border: 1px solid var(--border-hairline); cursor: pointer; }",
    CHOICE_ROW + " + " + CHOICE_ROW + " { margin-top: -1px; }",
    CHOICE_ROW + ":first-child, :not(" + CHOICE_ROW + ") + " + CHOICE_ROW + " { border-top-left-radius: var(--radius-xl); border-top-right-radius: var(--radius-xl); }",
    CHOICE_ROW + ":not(:has(+ " + CHOICE_ROW + ")) { border-bottom-left-radius: var(--radius-xl); border-bottom-right-radius: var(--radius-xl); }",
    CHOICE_ROW + ":hover { background: var(--surface-quiet); }",
    CHOICE_ROW + " > input { margin-top: 1px; }",
    ".profile-option-name, .wizard-strategy-label, .export-profile-name { color: var(--text-heading); font-size: var(--type-row); font-weight: 600; }",
    ".profile-option-summary { color: var(--text-muted); font-size: var(--type-hint); font-weight: 400; }",
    ".profile-option-desc, .wizard-strategy-desc, .export-profile-meta { margin-top: 2px; color: var(--text-secondary); font-size: var(--type-hint); }",
    ".export-profile-info { min-width: 0; }",

    // A flag: its box on the first line of its label, with what it does beneath.
    ".wizard-flag { display: flex; align-items: flex-start; gap: 10px; padding: 8px 0; }",
    ".wizard-flag > input { margin-top: 1px; }",
    ".wizard-flag-label { color: var(--text-primary); font-size: var(--type-row); }",
    ".wizard-flag-desc { margin-top: 2px; color: var(--text-secondary); font-size: var(--type-hint); }",
    "." + DIALOG_CONTENT_CLASS + " .field-group.wizard-flag-field { margin-top: 12px; }",

    // The review: each part of the profile on a line of the hairline, its name in the secondary text, then the description's field.
    ".wizard-review-table { width: 100%; margin: 0; border-collapse: collapse; font-size: var(--type-row); }",
    ".wizard-review-table td { padding: 8px 0; border: none; border-top: 1px solid var(--border-hairline); }",
    ".wizard-review-table tr:first-child td { border-top: none; }",
    ".wizard-review-table td:first-child { width: 120px; padding-right: 12px; color: var(--text-secondary); white-space: nowrap; }",
    "." + DIALOG_CONTENT_CLASS + " .field-group.wizard-review-field { margin-top: 16px; }",

    // A domain the profile maps, its fields in a group ringed by the hairline, and the link that adds another.
    ".wizard-domain-row { margin-bottom: 8px; padding: 12px 14px; border-radius: var(--radius-xl); box-shadow: 0 0 0 1px var(--border-hairline); }",
    ".wizard-domain-row .field-group:last-child { margin-bottom: 0; }",
    ".wizard-add-domain { padding: 4px 0; font: inherit; font-size: var(--type-control); }",

    /* A table of a label and its value on each line, a group ringed by the hairline: the label in the secondary text on one line, so a long value such as a
     * pack's name wraps beside it rather than breaking the label, and the value set against the line's end, Profile Test's a status chip saying what the check
     * read. The sentence saying a check failed reads in the error text, over any rule the dialog gives its paragraphs.
     */
    PAIR_TABLE + " { width: 100%; margin: 12px 0 0; border-collapse: separate; border-spacing: 0; border-radius: var(--radius-xl); " +
      "box-shadow: 0 0 0 1px var(--border-hairline); font-size: var(--type-row); }",
    PAIR_TABLE + " td { padding: 10px 16px; border: none; }",
    PAIR_TABLE + " tr + tr td { border-top: 1px solid var(--border-hairline); }",
    PAIR_TABLE + " td:first-child { color: var(--text-secondary); white-space: nowrap; }",
    PAIR_TABLE + " td + td { text-align: right; }",
    ".selector-check-error { color: var(--status-error-text); }",

    // The pack dialogs: Select all over the profiles, and below them a box and its words with the hint under the words.
    ".export-section-header { margin-bottom: 10px; }",
    ".export-divider { margin-top: 14px; }",
    ".export-hint { margin: 4px 0 0 28px; color: var(--text-secondary); font-size: var(--type-hint); }"
  ].join("\n");
}
