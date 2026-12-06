/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelForms.ts: The rules of the pages layer for the channel forms and the channel wizards: the rows, hints, grid and buttons every channel form shares, the
 * add form's card, the service and tag pills, the Profile Reference panel, Manage Tags' rows, Browse Channels and Service Setup.
 */

import { CHEVRON, CHEVRON_OPEN } from "../components/marks.ts";
import { FOCUS_RING, HOVER_WASH, SCREEN_READER_ONLY } from "../base.ts";
import { MEDIA } from "../widths.ts";
import { OPAQUE_FLOAT_SHADOW } from "../glass.ts";

/**
 * The widest the add form's card draws its content at, which the Profile Reference panel takes too.
 */
export const ADD_FORM_MEASURE = "880px";

/**
 * The padding the add form's card keeps inside each side, which draws the card that much wider than its measure on each side.
 */
export const ADD_FORM_SIDE_PADDING = "18px";

/**
 * The padding the Profile Reference panel keeps inside each side, which draws the panel that much wider than its measure on each side.
 */
export const PROFILE_REFERENCE_SIDE_PADDING = "16px";

/**
 * Generates the rules of the channel forms and the channel wizards in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateChannelFormStyles(): string {

  return [

    /* The rows every channel form shares, the add form's and the editor's alike: a field's label above it in the heading color, the field filling its line beside
     * its reset, and its hints beneath, a select taking the room its line leaves rather than its widest option's, which the zero min-width lets it shrink below. A
     * checkbox row sets its box beside its label, and its hint stands under the label, past the box. A field stands in the form's grid where a form sets its
     * fields side by side, a field across the grid's width where it asks for the room, and one column on a phone. The buttons wrap where the form is too narrow
     * for them on one line.
     */
    ".channel-form .form-row { display: flex; align-items: center; margin: 14px 0 0; }",
    ".channel-form .form-row:not(.form-row-checkbox) { flex-wrap: wrap; gap: 5px 8px; }",
    ".channel-form .form-row:not(.form-row-checkbox) > label { flex-basis: 100%; margin: 0; color: var(--text-heading); font-size: var(--type-control); " +
      "font-weight: 600; }",
    ".channel-form .form-input { width: 100%; box-sizing: border-box; }",
    ".channel-form .form-select { flex: 1 1 0; min-width: 0; }",
    ".channel-form .form-row-checkbox { gap: 9px; margin-top: 12px; }",
    ".channel-form .form-row-checkbox label { margin: 0; color: var(--text-primary); font-size: var(--type-row); font-weight: 400; cursor: pointer; }",
    ".hint { margin: 5px 0 0; color: var(--text-secondary); font-size: var(--type-hint); }",
    ".channel-form .form-row > .hint { flex-basis: 100%; margin: 0; }",
    ".channel-form .form-row-checkbox + .hint { margin-left: 27px; }",
    ".predefined-hint { padding: 8px 12px; border-radius: var(--radius-lg); background: var(--surface-quiet); color: var(--text-primary); }",
    ".form-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); column-gap: 16px; }",
    ".form-field-full { grid-column: 1 / -1; }",
    MEDIA.phone + " { .form-grid { grid-template-columns: minmax(0, 1fr); } }",
    ".form-buttons { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }",

    // The add form is a card at the drawn measure under its title, and its buttons stand at the card's end, the act last.
    ".channel-form.card { max-width: " + ADD_FORM_MEASURE + "; margin: 0 0 22px; padding: 16px " + ADD_FORM_SIDE_PADDING + " 18px; }",
    ".channel-form.card h3 { margin: 0; color: var(--text-heading); font-size: var(--type-body); font-weight: 650; }",
    ".channel-form.card .form-buttons { justify-content: flex-end; margin-top: 18px; }",

    /* Show Advanced Options is link text on a line of its own as wide as its label, so a press beside the label opens nothing, behind a chevron that turns down
     * while its section is open. A summary that is no list item draws no disclosure marker. It shows the label of its section's state, read from the open
     * attribute.
     */
    ".advanced-toggle { display: flex; align-items: center; gap: 8px; width: fit-content; margin: 18px 0 0; font-size: var(--type-control); font-weight: 600; }",
    ".advanced-toggle::before { content: \"\"; " + CHEVRON + " }",
    ".advanced-fields[open] > .advanced-toggle::before { " + CHEVRON_OPEN + " }",
    ".advanced-fields[open] > .advanced-toggle .advanced-label-closed, .advanced-fields:not([open]) > .advanced-toggle .advanced-label-open { display: none; }",

    /* A pill is a choice in a set: the add form's services, and a channel form's tags, whose box stays in the form and in the keys' reach, out of sight beneath the
     * tag's own pill. A pill reads on the quiet fill, washed again under the pointer, and a chosen one in the accent on its tint behind a tick, a box the keys
     * reach drawing its ring around its pill.
     */
    ".provider-pills, .tag-checkbox-grid { display: flex; flex-wrap: wrap; gap: 6px; }",
    ".provider-pill, .tag-checkbox-label .badge-tag { display: inline-flex; align-items: center; gap: 6px; margin: 0; padding: 4px 11px; border: none; " +
      "border-radius: var(--radius-pill); background: var(--surface-quiet); color: var(--text-secondary); font: inherit; font-size: var(--type-control); " +
      "font-weight: 400; cursor: pointer; transition: background-color 0.15s; }",
    ".provider-pill:hover, .tag-checkbox-label:hover .badge-tag { " + HOVER_WASH + " }",
    ".provider-pill.active, .tag-checkbox:checked + .badge-tag { background: var(--surface-accent); color: var(--text-accent); font-weight: 600; }",
    ".provider-pill.active::before, .tag-checkbox:checked + .badge-tag::before { content: \"\"; width: 8px; height: 4px; border: solid currentColor; " +
      "border-width: 0 0 2px 2px; transform: translateY(-2px) rotate(-45deg); }",
    ".tag-checkbox-label { position: relative; display: inline-flex; }",
    ".tag-checkbox { " + SCREEN_READER_ONLY + " }",
    ".tag-checkbox:focus-visible + .badge-tag { " + FOCUS_RING + " }",

    /* The Profile Reference panel shows while its expanded class stands, as a panel at the add form's measure: each category under its title and description,
     * each profile's name in the mono stack above what it does, and the guide to a channel selector set apart by a hairline. It draws on the floating surface
     * with the shadow the glass module gives an opaque floating surface, so it lifts as a menu drawn opaque does.
     */
    ".profile-reference { display: none; max-width: " + ADD_FORM_MEASURE + "; margin: 0 0 22px; padding: 14px " + PROFILE_REFERENCE_SIDE_PADDING + " 16px; " +
      "border-radius: var(--radius-xl); background: var(--surface-overlay); box-shadow: " + OPAQUE_FLOAT_SHADOW + "; }",
    ".profile-reference.profile-reference-expanded { display: block; }",
    ".profile-reference-header { display: flex; justify-content: space-between; align-items: center; gap: 12px; }",
    ".profile-reference h3 { margin: 0; color: var(--text-heading); font-size: var(--type-row); font-weight: 650; }",
    ".reference-intro { margin: 4px 0 16px; color: var(--text-secondary); font-size: var(--type-control); }",
    ".profile-category + .profile-category { margin-top: 18px; }",
    ".profile-category h4 { margin: 0 0 4px; color: var(--text-heading); font-size: var(--type-control); font-weight: 650; }",
    ".profile-category h4.selector-guide-heading { margin-top: 18px; padding-top: 16px; border-top: 1px solid var(--border-hairline); }",
    ".category-desc { margin: 0 0 8px; color: var(--text-muted); font-size: var(--type-hint); }",
    ".profile-list { margin: 0; }",
    ".profile-list dt { margin-top: 10px; color: var(--text-primary); font-family: var(--font-mono); font-size: var(--type-hint); font-weight: 600; }",
    ".profile-list dt:first-child { margin-top: 0; }",
    ".profile-list dd { margin: 3px 0 0; color: var(--text-secondary); font-size: var(--type-control); }",

    /* Manage Tags: the new tag's field and its Add, then the tags as rows of one group on the hairline, each tag's name the button that renames it, in the
     * accent under the pointer, its field taking the name's place while it is renamed, and its act at the row's end. A deleted predefined tag reads in the muted
     * text under its section's label.
     */
    ".tag-manager-add { display: flex; gap: 8px; }",
    ".tag-manager-list { margin-top: 14px; }",
    ".tag-manager-list:has(> .tag-manager-item) { overflow: hidden; border-radius: var(--radius-xl); box-shadow: 0 0 0 1px var(--border-hairline); }",
    ".tag-manager-item { display: flex; align-items: center; gap: 9px; min-height: 40px; padding: 4px 6px 4px 12px; box-sizing: border-box; " +
      "font-size: var(--type-row); }",
    ".tag-manager-item + .tag-manager-item { border-top: 1px solid var(--border-hairline); }",
    ".tag-manager-item .badge-tag { margin: 0; padding: 0; background: none; color: var(--text-primary); font: inherit; letter-spacing: normal; }",
    ".tag-editable { cursor: pointer; }",
    ".tag-editable:hover { color: var(--text-accent); }",
    ".tag-manager-item .btn-icon { margin-left: auto; }",
    ".tag-deleted, .tag-deleted .badge-tag { color: var(--text-muted); }",
    ".tag-rename-input { flex: 1; height: 28px; padding: 0 9px; font-size: var(--type-control); }",
    ".tag-manager-section-label { margin: 18px 0 0; color: var(--text-heading); font-size: var(--type-control); font-weight: 600; }",
    ".tag-manager-section-label + .tag-manager-list { margin-top: 6px; }",

    // A channel wizard's guidance at the head of a step, and its wait: a spinner over what it waits for, centered.
    ".wizard-hint { margin: 0 0 12px; color: var(--text-secondary); font-size: var(--type-control); }",
    ".wizard-spinner { display: flex; flex-direction: column; align-items: center; gap: 12px; padding: 40px 20px; color: var(--text-secondary); " +
      "font-size: var(--type-row); text-align: center; }",
    ".wizard-spinner::before { content: \"\"; width: 24px; height: 24px; box-sizing: border-box; border: 2px solid var(--surface-quiet); " +
      "border-top-color: var(--interactive-primary); border-radius: 50%; animation: spin 0.8s linear infinite; }",

    /* Browse Channels' first step: a tile for each service, its icon beside its name, ringed by the hairline and by the accent under the pointer, the tiles filling
     * as many columns as the window holds.
     */
    ".wizard-provider-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(160px, 1fr)); gap: 10px; }",
    ".wizard-provider-card { display: flex; align-items: center; gap: 10px; box-sizing: border-box; width: 100%; padding: 12px 14px; border: none; " +
      "border-radius: var(--radius-lg); background: var(--surface-card); box-shadow: inset 0 0 0 1px var(--border-hairline); color: var(--text-heading); " +
      "font: inherit; font-size: var(--type-row); font-weight: 600; text-align: left; cursor: pointer; transition: box-shadow 0.15s; }",
    ".wizard-provider-card:hover { box-shadow: inset 0 0 0 1.5px var(--interactive-primary); }",

    /* Browse Channels' second step: Select All and the filter on a line that wraps, the legend of what each box's state means, and the channels as rows of one
     * group that scrolls inside the window. A row's name wraps rather than being cut, and its state and tier stay at the end of the row's last line.
     */
    ".browse-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 10px 14px; }",
    ".browse-select-all { display: flex; align-items: center; gap: 9px; color: var(--text-primary); font-size: var(--type-row); white-space: nowrap; cursor: pointer; }",
    ".browse-search { flex: 1 1 200px; min-width: 0; height: 28px; padding: 0 9px; font-size: var(--type-control); }",
    ".browse-legend { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 16px; margin: 12px 0; color: var(--text-muted); font-size: var(--type-hint); }",
    ".browse-legend-item { display: inline-flex; align-items: center; gap: 6px; white-space: nowrap; }",
    ".browse-legend-item input[type=\"checkbox\"] { pointer-events: none; }",
    ".browse-channel-list { max-height: 50vh; overflow-y: auto; border-radius: var(--radius-xl); box-shadow: 0 0 0 1px var(--border-hairline); }",
    ".browse-channel-item { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 10px; padding: 8px 12px; color: var(--text-primary); " +
      "font-size: var(--type-row); cursor: pointer; transition: background-color 0.15s; }",
    ".browse-channel-item + .browse-channel-item { border-top: 1px solid var(--border-hairline); }",
    ".browse-channel-item:hover { background: var(--surface-quiet); }",
    ".browse-channel-name { display: flex; flex: 1 1 8em; align-items: center; gap: 8px; min-width: 0; color: var(--text-heading); font-weight: 600; " +
      "overflow-wrap: anywhere; }",
    ".browse-channel-logo { flex-shrink: 0; width: auto; max-width: 60px; height: 20px; }",
    ".browse-affiliate { color: var(--text-secondary); font-weight: 400; }",
    ".browse-channel-meta { display: flex; align-items: center; gap: 8px; margin-left: auto; }",
    ".browse-state-label { color: var(--text-muted); font-size: var(--type-hint); white-space: nowrap; }",

    /* Service Setup's login and last steps, and Browse Channels' login card: the service's name at the title step over its place among the services, then its
     * acts, centered, or the step's summary.
     */
    ".wizard-step-centered { padding: 18px 0 8px; text-align: center; }",
    ".wizard-step-centered-compact { padding: 12px 0 0; text-align: center; }",
    ".wizard-step-provider-name { margin: 0 0 4px; color: var(--text-heading); font-size: var(--type-title); font-weight: 650; }",
    ".wizard-step-provider-count { margin: 0 0 16px; color: var(--text-secondary); font-size: var(--type-hint); }",
    ".wizard-step-summary { margin: 0; color: var(--text-secondary); font-size: var(--type-row); }"
  ].join("\n");
}
