/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelTable.ts: The rules of the pages layer for the Channels tab's channel table: the tab's subtab panels, the summary and the toolbar row, the table in its
 * card with its header, cells and row states, which Custom Profiles' table shares, the Services link above it, the menus and panels its toolbar, header and rows
 * open, and the table at a phone's width.
 */
import { CHANNELS_SUBTAB_GROUP, MAIN_TAB_GROUP } from "../root/tabGroups.shared.ts";
import { LINE_HEIGHT, NO_TEXT_SELECTION } from "./base.ts";
import { MEDIA } from "./widths.ts";
import { OPTIONAL_COLUMNS } from "../config/index.ts";
import { selectedTabSelector } from "./frame.ts";

// The block padding of the heading row's cells and of a row's cells, which the rules below declare, and the size of a row's icon buttons, its tallest content.
const HEADING_PADDING = "11px";
const ROW_PADDING = "9px";
const ICON_BUTTON = "28px";

/* The width of the actions column's widest cell, a row's icon buttons and their gaps between the cell's padding. The column stands fixed against the card's end
 * on a wide window, so the card's scroll keeps this much clear at its end, and a control the focus scrolls to is never left beneath the fixed column.
 */
const ACTIONS_WIDTH = "calc(4 * " + ICON_BUTTON + " + 3 * 6px + 2 * 14px)";

/* The heading row's height, its padding about one line at the hint step, which the box keeps clear at its top as it scrolls a row the keyboard reaches into view,
 * so the row never stands beneath the heading row stuck there. A row's height is its padding about its icon buttons and the hairline above it.
 */
const HEADING_HEIGHT = "calc(2 * " + HEADING_PADDING + " + " + String(LINE_HEIGHT) + " * var(--type-hint))";
const ROW_HEIGHT = "calc(2 * " + ROW_PADDING + " + " + ICON_BUTTON + " + 1px)";

// The rows the box keeps in view at its least beneath its heading row, wherever the room the page leaves it is less.
const FLOOR_ROWS = 5;

/**
 * Generates the channel table's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateChannelTableStyles(): string {

  // The summary and the toolbar stand for the Channels subtab alone, so each steps aside while the group's root attribute selects another subtab.
  const onChannels = (selector: string): string => ":root[" + CHANNELS_SUBTAB_GROUP.attribute + "=\"channels\"] " + selector;
  const offChannels = (selector: string): string => ":root:not([" + CHANNELS_SUBTAB_GROUP.attribute + "=\"channels\"]) " + selector;

  // The channel table's box fills the window only while the root selects the Channels tab and its Channels subtab.
  const onTable = (selector: string): string => ":root[" + MAIN_TAB_GROUP.attribute + "=\"channels\"][" + CHANNELS_SUBTAB_GROUP.attribute + "=\"channels\"] " + selector;

  return [

    // The Channels tab's subtab panels, the selected subtab's panel following the group's root attribute.
    ".channels-subtab-panel { display: none; }",
    selectedTabSelector(CHANNELS_SUBTAB_GROUP, (id) => "#" + CHANNELS_SUBTAB_GROUP.panelPrefix + id) + " { display: block; }",

    // The channel summary stands beneath the tab's title, in the secondary text at the body step, and the title gives up the room it leaves beneath itself for it.
    ".channel-summary { margin: 0 4px 20px; color: var(--text-secondary); font-size: var(--type-body); }",
    offChannels(".channel-summary") + " { display: none; }",
    onChannels(".tab-title:has(+ .channel-summary)") + " { margin-bottom: 6px; }",

    /* The toolbar row holds the subtab bar, then the Channels subtab's toolbar set against the row's end, the primary menu last. A toolbar too wide for the row's
     * room wraps beneath the bar, starting at the row's start at a phone's width, and its buttons wrap among themselves there.
     */
    ".channels-subtab-row { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin: 0 4px 16px; }",
    ".channels-subtab-row .channel-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin: 0 0 0 auto; }",
    offChannels(".channels-subtab-row .channel-toolbar") + " { display: none; }",

    // The Services link above the table: the link and its note on one line that wraps the note beneath it, in the secondary text at the control step.
    ".services-link-row { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 12px; margin: 0 4px 14px; }",
    ".services-link-note { color: var(--text-secondary); font-size: var(--type-control); }",

    // A run of service icons, the Services link's and a Sources cell's after its first source, its gap smaller than its container's so the run reads as one
    // group. Inside the link alone the icons draw at the size of the link's own icon, and a generic icon there takes the link's text color.
    ".services-link-icons, .sources-cell-icons { display: inline-flex; align-items: center; gap: 4px; }",
    ".services-link-icons .provider-icon-tile, .services-link-icons .provider-icon { height: 14px; width: 14px; }",
    ".btn .provider-generic-icon { color: inherit; }",

    /* The table stands in the card, which scrolls it sideways when its columns are wider than the page and keeps the fixed actions column's width clear at its
     * end. Its rows take the card's surface, with no stripe, and run on the hairline. Every cell holds its content on one line, so no cell cuts what it holds,
     * and the table grows past the card rather than squeezing a column. Its heading cells stick to the card's top on the card's surface, so the headings and
     * their sort marks stay in view wherever the card scrolls the table down. Custom Profiles' table stands in a card of this class too, so the one look draws
     * each.
     */
    ".channel-table-wrapper { margin: 0 0 20px; overflow-x: auto; scroll-padding-inline-end: " + ACTIONS_WIDTH + "; }",
    ".channel-table-wrapper .channel-table { width: 100%; margin: 0; border-collapse: separate; border-spacing: 0; font-size: var(--type-control); }",
    ".channel-table-wrapper .channel-table th, .channel-table-wrapper .channel-table td { padding: " + ROW_PADDING + " 14px; border: none; text-align: left; " +
      "white-space: nowrap; vertical-align: middle; }",
    ".channel-table-wrapper .channel-table th { position: sticky; top: 0; z-index: 2; padding-block: " + HEADING_PADDING + "; " +
      "background-color: var(--surface-card); color: var(--text-muted); font-size: var(--type-hint); font-weight: 600; }",

    /* While the root selects the Channels tab and its Channels subtab, the table's card is a box that fills the window beneath what stands above it. The body is a
     * column at least the window's height, and the tab's panel, the subtab's panel and its section each lay out as a column whose child holding the box takes
     * the height the rest leave, so the bar, the panel's title, summary and toolbar row, the lede, a channels file error, the Add New Channel card, the Profile
     * Reference panel, the Services link and the footer each keep their own height first, however tall the bar grows. The box scrolls the table down and
     * sideways and keeps the heading row clear at its top. It keeps a floor of its heading row and its least rows, so where what stands above leaves it less, the column
     * grows past the window and the page scrolls to the box, clipping nothing.
     */
    onTable("body") + " { display: flex; flex-direction: column; min-height: 100dvh; }",
    onTable("#panel-channels") + " { display: flex; flex: 1 0 auto; flex-direction: column; width: 100%; }",
    onTable("#channels-subtab-channels") + ", " + onTable("#channels-subtab-channels > .section") + " { display: flex; flex: 1 0 auto; flex-direction: column; }",
    onTable("#channels-subtab-channels > .section > .channel-table-wrapper") + " { flex: 1 1 0; min-height: calc(" + HEADING_HEIGHT + " + " + String(FLOOR_ROWS) +
      " * " + ROW_HEIGHT + "); overflow: auto; scroll-padding-top: " + HEADING_HEIGHT + "; }",
    ".channel-table-wrapper .channel-table td { border-top: 1px solid var(--border-hairline); }",

    // Each optional column's least width and its alignment, from the columns' one list.
    ...OPTIONAL_COLUMNS.map((col) => ".channel-table-wrapper .channel-table ." + col.cssClass + " { min-width: " + col.width + "; text-align: " + col.align + "; }"),

    /* A row takes no fill of its own, no rule striping the table, but a channel of the user's own its tint, and each takes its hover under the pointer. The fixed
     * actions column must stay opaque over the headings and cells that scroll beneath it, so its heading and each of its cells take the card's surface, a cell
     * laying its row's fill over it, and the column stands set apart by the hairline, against the card's end on a wide window. The actions column holds its
     * content's width whatever columns show, its width no more than the least its cells take, so the table's spare width goes to the other columns and the column
     * stays the width the card's scroll keeps clear.
     */
    ".channel-table-wrapper tbody tr:hover { background-color: var(--table-row-hover); }",
    ".channel-table-wrapper tr.user-channel { background-color: var(--user-channel-tint); }",
    ".channel-table-wrapper tr.user-channel:hover { background-color: var(--user-channel-tint-hover); }",
    ".channel-table-wrapper .col-actions { position: sticky; right: 0; z-index: 1; width: 0; background-color: var(--surface-card); " +
      "box-shadow: inset 1px 0 0 var(--border-hairline); }",
    ".channel-table-wrapper tbody tr:hover > .col-actions { background-image: linear-gradient(var(--table-row-hover), var(--table-row-hover)); }",
    ".channel-table-wrapper tr.user-channel > .col-actions { background-image: linear-gradient(var(--user-channel-tint), var(--user-channel-tint)); }",
    ".channel-table-wrapper tr.user-channel:hover > .col-actions { background-image: linear-gradient(var(--user-channel-tint-hover), " +
      "var(--user-channel-tint-hover)); }",
    ".channel-table td.col-actions .btn-group { justify-content: flex-end; }",
    ".channel-table th.col-actions .column-picker { margin-left: 8px; }",

    // A predefined channel the user customized carries the accent bar on its row's first cell, the name's, which always shows.
    ".channel-table tr.channel-override > td:first-child { box-shadow: inset 3px 0 0 var(--interactive-primary); }",

    /* The dimmed rows, each told apart: a disabled channel dims, a channel the list leaves out dims further and sets its text in italic, and a channel with every
     * source off dims less, because it is the user's own choice to undo and stays in view until they do. A row disabled and left out alike reads at the disabled
     * level. The actions stay undimmed, so each act still reads as one a press can take. Show disabled off hides a disabled row and one the list leaves out, and the
     * Tags filter hides a row it leaves out.
     */
    ".channel-table tr.channel-disabled > td:not(.col-actions) { opacity: 0.45; }",
    ".channel-table tr.channel-unavailable > td:not(.col-actions) { opacity: 0.4; font-style: italic; }",
    ".channel-table tr.channel-unavailable.channel-disabled > td:not(.col-actions) { opacity: 0.45; }",
    ".channel-table tr.channel-sources-off > td:not(.col-actions) { opacity: 0.6; }",
    ".channel-table tr.channel-sources-off.channel-disabled > td:not(.col-actions) { opacity: 0.45; }",
    ".channel-table.hide-disabled tr.channel-disabled, .channel-table.hide-disabled tr.channel-unavailable, .channel-table tr.tag-filtered { display: none; }",

    // An optional column the person turned off in Table options is not drawn, its header and its cells alike.
    OPTIONAL_COLUMNS.map((col) => ".channel-table.hide-" + col.cssClass + " ." + col.cssClass).join(", ") + " { display: none; }",

    // A sortable header's label is a button drawn as the label it holds, with its header's pointer, the sorted one in the primary text with its mark in the accent.
    ".channel-table th.sortable { cursor: pointer; " + NO_TEXT_SELECTION + " }",
    ".channel-table .sort-label { padding: 0; border: none; background: none; color: inherit; font: inherit; cursor: pointer; }",
    ".channel-table th.sortable:hover, .channel-table th[aria-sort] { color: var(--text-primary); }",
    ".channel-table .sort-arrow { color: var(--interactive-primary); }",

    // The header's icon buttons, the Tags filter's, the playlist address's and Table options, sit inside the header's line at a size of their own.
    ".channel-table th .btn-icon { width: 22px; height: 22px; margin: -4px 0 -4px 4px; vertical-align: middle; }",
    ".channel-table th .btn-icon svg { width: 14px; height: 14px; }",
    ".btn-playlist-hint { color: var(--interactive-primary); }",

    // The name, in the heading color beside its logo, and the key in the mono stack in the secondary text, a channel's and a custom profile's, whose table this is too.
    ".channel-name-cell { display: inline-flex; align-items: center; gap: 10px; color: var(--text-heading); font-weight: 600; }",
    ".channel-table-logo { height: 18px; width: auto; max-width: 60px; flex-shrink: 0; }",
    ".ch-key, .profile-key strong { color: var(--text-secondary); font-family: var(--font-mono); font-size: var(--type-hint); font-weight: 400; }",

    // The Sources cell, one button that reads as the row's text until pointed at, its sources on one line with their marks, its padding laid over the cell's.
    ".sources-cell { display: inline-flex; align-items: center; gap: 8px; min-height: 32px; margin: -4px -8px; padding: 0 8px; border: none; " +
      "border-radius: var(--radius-md); background: none; color: inherit; font: inherit; text-align: left; white-space: nowrap; cursor: pointer; }",
    ".sources-cell:hover { background: var(--surface-quiet); }",
    ".sources-cell-more { color: var(--text-secondary); font-size: var(--type-hint); }",
    ".no-provider-label { color: var(--text-muted); }",

    /* A number, station ID or tags cell is pressed anywhere in it, and its button, the keyboard's way to its editor, is drawn as what it holds, with the cell's
     * pointer. The tags cell's button opens the tag menu every row shares, so its press covers the whole cell, the cell being the box it stretches over. A cell
     * editing in place holds a field drawn as the page's fields are, laid over the cell's padding.
     */
    ".editable-cell { cursor: pointer; }",
    ".editable-cell-button { padding: 0; border: none; background: none; color: inherit; font: inherit; cursor: pointer; }",
    ".channel-table td.col-tags { position: relative; }",
    ".col-tags .editable-cell-button::after { content: \"\"; position: absolute; inset: 0; }",
    ".editable-cell input.inline-edit { box-sizing: border-box; width: 100%; min-width: 74px; height: 28px; margin: -4px 0; padding: 0 9px; border: none; " +
      "border-radius: var(--radius-lg); background-color: var(--surface-sunken); box-shadow: inset 0 0 0 1px var(--border-hairline); color: var(--text-primary); " +
      "font: inherit; }",

    // A row of a menu that holds a box: the box and its label, and a count set against the row's end, laid out as a menu's item and washed under the pointer.
    ".provider-option { display: flex; align-items: center; gap: 10px; padding: 7px 10px; border-radius: var(--radius-md); color: var(--text-primary); " +
      "cursor: pointer; }",
    ".provider-option:hover { background: var(--surface-quiet); }",
    ".provider-option input[type=\"checkbox\"] { margin: 0; }",
    ".quick-action-count { margin-left: auto; padding-left: 20px; color: var(--text-muted); font-size: var(--type-hint); font-variant-numeric: tabular-nums; }",
    ".quick-action-section-label { margin: 8px 10px 3px; color: var(--text-muted); font-size: var(--type-hint); font-weight: 600; }",

    // Quick Actions' auto-number row: its label, its field drawn as the page's fields are, and its Apply.
    ".quick-action-row { display: flex; align-items: center; gap: 8px; padding: 7px 10px; }",
    ".auto-number-input { box-sizing: border-box; width: 72px; height: 28px; padding: 0 9px; border: none; border-radius: var(--radius-md); " +
      "background-color: var(--surface-sunken); box-shadow: inset 0 0 0 1px var(--border-hairline); color: var(--text-primary); font: inherit; text-align: center; }",

    // The playlist address's panel: its sentence, then the address whole, wrapping onto as many lines as it takes, then its Copy.
    ".playlist-hint-content { display: flex; flex-direction: column; align-items: flex-start; gap: 10px; max-width: 360px; padding: 8px 10px; }",
    ".playlist-hint-content p { margin: 0; color: var(--text-secondary); font-size: var(--type-control); }",
    ".playlist-hint-url { display: flex; flex-direction: column; align-items: flex-start; gap: 10px; align-self: stretch; }",
    ".playlist-hint-url code { align-self: stretch; padding: 8px 11px; border-radius: var(--radius-lg); background: var(--surface-sunken); color: var(--text-primary); " +
      "font-family: var(--font-mono); font-size: var(--type-hint); overflow-wrap: anywhere; }",

    /* The Log in and Last tune panels: one panel under a row icon, wide enough for a source row, with the row itself the login alert row; the login panel's heading
     * over its rows, or the last tune's sentence over its act.
     */
    ".source-panel { min-width: 300px; max-width: calc(100vw - 40px); padding: 8px 6px; }",
    ".source-panel-heading { padding: 6px 10px 8px; color: var(--text-heading); font-size: var(--type-row); font-weight: 600; }",

    // A source's login state reads in its meaning's color, so the source that needs a login stands apart at a glance: Verified in the success color and Needs
    // login in the failed state's.
    ".login-alert-words.health-success { color: var(--interactive-success); }",
    ".login-alert-words.health-failed { color: var(--interactive-danger); }",
    ".source-panel-health { display: flex; flex-direction: column; align-items: flex-start; gap: 10px; padding: 6px 10px; }",
    ".source-panel-sentence { margin: 0; color: var(--text-primary); font-size: var(--type-control); }",

    /* At a phone's width every column Table options has on shows and the table scrolls sideways in its card, the Key column alone stepping aside by its own class,
     * and the actions scroll with the row rather than standing fixed, their heading staying stuck to the card's top with the rest of the heading row, so Table
     * options and the Tags filter are reached by scrolling the table. The toolbar wraps beneath the subtab bar from the row's start, and a source row in a panel
     * wraps.
     */
    MEDIA.phone + " { .channel-table .col-key, .channel-table .ch-key { display: none; } " +
      ".channel-table-wrapper .col-actions { position: static; box-shadow: none; } .channel-table-wrapper th.col-actions { right: auto; } " +
      ".channel-table-wrapper { scroll-padding-inline-end: 0; } " +
      ".channels-subtab-row .channel-toolbar { margin-left: 0; } .source-panel .login-alert-row { flex-wrap: wrap; white-space: normal; } }"
  ].join("\n");
}
