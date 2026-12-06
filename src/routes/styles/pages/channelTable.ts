/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelTable.ts: The rules of the pages layer for the Channels tab's channel table: the tab's subtab panels, the summary and the toolbar row, the table in its
 * card with its header, cells and row states, which Custom Profiles' table shares, the Services link above it, the page that pans a table wider than the window
 * with its headings under the bar, the menus and panels its toolbar, header and rows open, and the table at a phone's width.
 */

import { ADD_FORM_MEASURE, ADD_FORM_SIDE_PADDING, PROFILE_REFERENCE_SIDE_PADDING } from "./channelForms.ts";
import { BAR_ONE_LINE_HEIGHT, BAR_SCROLL_ROOM } from "./bar.ts";
import { CHANNELS_SUBTAB_GROUP, MAIN_TAB_GROUP, panelIdOf } from "../../root/tabGroups.shared.ts";
import { LEDE_WIDTH, PANEL_BLOCK_INSET, PANEL_GUTTER, PHONE_PANEL_GUTTER, selectedPanelSelector, selectsTab } from "../frame.ts";
import { LINE_HEIGHT, NO_TEXT_SELECTION } from "../base.ts";
import { SERVICE_ICON_CLASSES, SERVICE_ICON_TILE_CLASS } from "../../kit/components.shared.ts";
import { BAR_HEIGHT_PROPERTY } from "../../config/vocabulary.shared.ts";
import { CHANNEL_NAME_CLASSES } from "../../config/channels/table.shared.ts";
import { ICON_BUTTON_SIZE } from "../components/buttons.ts";
import { MEDIA } from "../widths.ts";
import { OPTIONAL_COLUMNS } from "../../config/index.ts";
import { PAGE_BACKGROUND_TOKEN } from "../../kit/theme.ts";
import { SHOW_DISABLED } from "../../config/channels/menus.shared.ts";

// The block padding of the heading row's cells and of a row's cells, which the rules below declare.
const HEADING_PADDING = "11px";
const ROW_PADDING = "9px";

/* The width of the actions column's widest cell, a row's icon buttons and their gaps between the cell's padding. The column stands fixed against the end of the
 * table's view on a wide window, so the scroll that moves the table sideways keeps this much clear at its end, Custom Profiles' card's at all times and the
 * page's while a control in one of the channel table's other cells holds the focus, and a control the focus scrolls to is never left beneath the column.
 */
const ACTIONS_WIDTH = "calc(4 * " + ICON_BUTTON_SIZE + " + 3 * 6px + 2 * 14px)";

/* The heading row's height, its padding about one line at the hint step, which the page keeps clear beneath the bar's room as it scrolls a row the keys reach
 * into view, so the row never stands beneath the heading row stuck under the bar.
 */
const HEADING_HEIGHT = "calc(2 * " + HEADING_PADDING + " + " + String(LINE_HEIGHT) + " * var(--type-hint))";

// The hairline beside the actions column, which sets it apart from the columns that pass beneath it, and the hairline beneath the heading row stuck under the bar.
const ACTIONS_LINE = "inset 1px 0 0 var(--border-hairline)";
const HEADING_LINE = "0 1px 0 var(--border-hairline)";

// The root while it selects the Channels tab and its Channels subtab, the one view that shows the channel table, then the tab's panel and the subtab's section,
// each named through its group's prefix, and the table's card and the cap before it, which stand in the section.
const TABLE_ROOT = ":root" + selectsTab(MAIN_TAB_GROUP, "channels") + selectsTab(CHANNELS_SUBTAB_GROUP, "channels");
const TAB_PANEL = "#" + panelIdOf(MAIN_TAB_GROUP, "channels");
const TABLE_SECTION = "#" + panelIdOf(CHANNELS_SUBTAB_GROUP, "channels") + " > .section";
const TABLE_CARD = TABLE_SECTION + " > .channel-table-wrapper";
const TABLE_CAP = TABLE_SECTION + " > .channel-table-cap";

/* The blocks of the Channels tab that stand above the table and below it, named one by one and grouped by where each sticks and the width it is held to: whether
 * it keeps the panel's block inset inside the gutter, and the widest its own rule draws it, where its rule holds it to a measure. Beside the table each block's width
 * counts its padding, so a padded block's widest is its measure and its own side padding. The list holds every block the tab draws beside the card and the
 * cap, since a block left off it is as wide as the table and pans away with it.
 */
const BLOCKS_BESIDE_TABLE: readonly { readonly blocks: readonly string[]; readonly inset: boolean; readonly measure?: string }[] = [

  { blocks: [ TAB_PANEL + " > .tab-title", TAB_PANEL + " > .channel-summary", TAB_PANEL + " > .channels-subtab-row", TABLE_SECTION + " > .services-link-row" ],
    inset: true },
  { blocks: [TABLE_SECTION + " > .settings-panel-description"], inset: true, measure: LEDE_WIDTH },
  { blocks: [ TABLE_SECTION + " > .error", TAB_PANEL + " > .page-footer" ], inset: false },
  { blocks: [TABLE_SECTION + " > .channel-form"], inset: false, measure: "calc(" + ADD_FORM_MEASURE + " + 2 * " + ADD_FORM_SIDE_PADDING + ")" },
  { blocks: [TABLE_SECTION + " > .profile-reference"], inset: false, measure: "calc(" + ADD_FORM_MEASURE + " + 2 * " + PROFILE_REFERENCE_SIDE_PADDING + ")" }
];

// Every block beside the table, as one selector.
const EVERY_BLOCK_BESIDE_TABLE = ":is(" + BLOCKS_BESIDE_TABLE.flatMap(({ blocks }) => blocks).join(", ") + ")";

/**
 * The selector of an element while the root shows the channel table.
 * @param selector - The element's selector.
 * @returns The selector.
 */
function onTable(selector: string): string {

  return TABLE_ROOT + " " + selector;
}

/**
 * The rules of the channel table's view that read the panel's gutter, at one width's gutter: each block beside the table sticking at the gutter as the page pans,
 * a block that keeps the panel's block inset at the gutter and the inset, no wider than the window leaves it there, and the cap's corners reaching across the
 * gutter.
 * @param gutter - The panel's gutter at the width the rules hold at.
 * @returns The rules.
 */
function gutterRules(gutter: string): string[] {

  const cap = onTable(TABLE_CAP);

  return [

    ...BLOCKS_BESIDE_TABLE.map(({ blocks, inset, measure }) => {

      // A sticky block is held by its border edge, so a block whose side margin is the inset sticks at the gutter and the inset, where it stands before a pan.
      const edge = inset ? "calc(" + gutter + " + " + PANEL_BLOCK_INSET + ")" : gutter;
      const room = "calc(100vw - 2 * " + edge + ")";
      const width = (measure === undefined) ? room : "min(" + measure + ", " + room + ")";

      return onTable(":is(" + blocks.join(", ") + ")") + " { left: " + edge + "; max-width: " + width + "; }";
    }),
    cap + "::before, " + cap + "::after { width: calc(" + gutter + " + var(--radius-card)); " +
      "background-size: calc(var(--radius-card) + 1px) calc(var(--radius-card) + 1px), calc(" + gutter + " - 1px) 100%; }",
    cap + "::before { left: calc(-1 * " + gutter + "); }",
    cap + "::after { right: calc(-1 * " + gutter + "); }"
  ];
}

/**
 * Generates the channel table's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateChannelTableStyles(): string {

  // The summary and the toolbar stand for the Channels subtab alone, so each steps aside while the group's root attribute selects another subtab.
  const onChannels = (selector: string): string => ":root" + selectsTab(CHANNELS_SUBTAB_GROUP, "channels") + " " + selector;
  const offChannels = (selector: string): string => ":root:not(" + selectsTab(CHANNELS_SUBTAB_GROUP, "channels") + ") " + selector;

  // The channel table's card, the cap before it, and the top its heading row and the cap stick at, the bar's measured height, its one line before the measure.
  const card = onTable(TABLE_CARD);
  const cap = onTable(TABLE_CAP);
  const underBar = "var(" + BAR_HEIGHT_PROPERTY + ", " + BAR_ONE_LINE_HEIGHT + ")";

  // The room the page keeps clear at the window's top while it shows the table: the bar's room at a width, and the heading row beneath it.
  const keysRoom = (barRoom: string): string => "calc(" + barRoom + " + " + HEADING_HEIGHT + ")";

  // Each top corner the cap draws: the card's curve with its ring around it over the page's background, then the page's background fading out downward beside it.
  const page = "var(" + PAGE_BACKGROUND_TOKEN + ")";
  const corner = (at: string): string => "radial-gradient(circle at " + at + ", transparent calc(var(--radius-card) - 0.5px), var(--border-hairline) " +
    "calc(var(--radius-card) + 0.5px), " + page + " calc(var(--radius-card) + 1.5px)), linear-gradient(to bottom, " + page + " 30%, transparent)";

  return [

    // The Channels tab's subtab panels, the selected subtab's panel following the group's root attribute.
    "." + CHANNELS_SUBTAB_GROUP.panelClass + " { display: none; }",
    selectedPanelSelector(CHANNELS_SUBTAB_GROUP) + " { display: block; }",

    // The channel summary stands beneath the tab's title, in the secondary text at the body step, and the title gives up the room it leaves beneath itself for it.
    ".channel-summary { margin: 0 " + PANEL_BLOCK_INSET + " 20px; color: var(--text-secondary); font-size: var(--type-body); }",
    offChannels(".channel-summary") + " { display: none; }",
    onChannels(".tab-title:has(+ .channel-summary)") + " { margin-bottom: 6px; }",

    /* The toolbar row holds the subtab bar, then the Channels subtab's toolbar set against the row's end, the primary menu last. A toolbar too wide for the row's
     * room wraps beneath the bar, starting at the row's start at a phone's width, and its buttons wrap among themselves there.
     */
    ".channels-subtab-row { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin: 0 " + PANEL_BLOCK_INSET + " 16px; }",
    ".channels-subtab-row .channel-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin: 0 0 0 auto; }",
    offChannels(".channels-subtab-row .channel-toolbar") + " { display: none; }",

    // The Services link above the table: the link and its note on one line that wraps the note beneath it, in the secondary text at the control step.
    ".services-link-row { display: flex; flex-wrap: wrap; align-items: center; gap: 6px 12px; margin: 0 " + PANEL_BLOCK_INSET + " 14px; }",
    ".services-link-note { color: var(--text-secondary); font-size: var(--type-control); }",

    // A run of service icons, the Services link's and a Sources cell's after its first source, its gap smaller than its container's so the run reads as one
    // group. Inside the link alone the icons draw at the size of the link's own icon, and a generic icon there takes the link's text color.
    ".services-link-icons, .sources-cell-icons { display: inline-flex; align-items: center; gap: 4px; }",
    ".services-link-icons ." + SERVICE_ICON_TILE_CLASS + ", .services-link-icons ." + SERVICE_ICON_CLASSES.regular.icon + " { height: 14px; width: 14px; }",
    ".btn .provider-generic-icon { color: inherit; }",

    /* A table stands in its card, its rows on the card's surface with no stripe, running on the hairline. Every cell holds its content on one line, so no cell
     * cuts what it holds, and the table grows past the card rather than squeezing a column. The card scrolls a table wider than the page sideways and keeps the
     * fixed actions column's width clear at its end, which Custom Profiles' card does. The channel table's card scrolls nothing, so the room it keeps there is
     * inert, and the page pans that table and keeps the room clear itself while a control in a cell outside the column holds the focus. The heading cells draw
     * on the card's surface and stand above the cells that pass beneath them, so the one look draws each table.
     */
    ".channel-table-wrapper { margin: 0 0 20px; overflow-x: auto; scroll-padding-inline-end: " + ACTIONS_WIDTH + "; }",
    ".channel-table-wrapper .channel-table { width: 100%; margin: 0; border-collapse: separate; border-spacing: 0; font-size: var(--type-control); }",
    ".channel-table-wrapper .channel-table th, .channel-table-wrapper .channel-table td { padding: " + ROW_PADDING + " 14px; border: none; text-align: left; " +
      "white-space: nowrap; vertical-align: middle; }",
    ".channel-table-wrapper .channel-table th { z-index: 2; padding-block: " + HEADING_PADDING + "; " +
      "background-color: var(--surface-card); color: var(--text-muted); font-size: var(--type-hint); font-weight: 600; }",
    ".channel-table-wrapper .channel-table td { border-top: 1px solid var(--border-hairline); }",

    /* While the root shows the channel table, its card scrolls nothing and clips the table to its corners, so the heading cells stick to the page under the bar,
     * at the bar's measured height, and stay in view with their sort marks and menus wherever the page scrolls the table down. A hairline beneath the stuck
     * row sets it apart from the rows passing under it, and at the card's top it lies on the first row's own top line. The Actions heading keeps the line beside
     * it too, past a phone's width, where its column stands fixed. The body and the tab's panel are as wide as the table at the least, so a table wider than the
     * window widens the page, which pans it with the card whole around it and the fixed Actions column against the window's edge.
     */
    card + " { overflow: clip; }",
    card + " .channel-table th { position: sticky; top: " + underBar + "; box-shadow: " + HEADING_LINE + "; }",
    card + " .channel-table th.col-actions { box-shadow: " + ACTIONS_LINE + ", " + HEADING_LINE + "; }",
    onTable("body") + ", " + onTable(TAB_PANEL) + " { min-width: min-content; }",

    /* As the page pans, the bar and the tab's other blocks hold their place in the window: the bar at its start, no wider than the window, its gutters inside
     * it, and each block named above at the panel's gutter, a block that keeps the block inset at the gutter and the inset, no wider than the window leaves it
     * there and its own padding inside that width. Where each block stands and how wide it may be follow the gutter at each width, so those rules stand with the
     * cap's in gutterRules.
     */
    onTable(".header") + " { box-sizing: border-box; left: 0; max-width: 100vw; }",
    onTable(EVERY_BLOCK_BESIDE_TABLE) + " { position: sticky; box-sizing: border-box; }",

    /* The cap stands before the card, sticks under the bar with the heading row and takes no pointer. It draws each of the card's top corners whole over the
     * row's own square corners, one pixel past the card's edge where nothing the card holds can draw: the curve with the card's ring around it over the page's
     * surface, and beside it, across the gutter, the page's surface over the card's shadow, fading out downward so no edge shows. At the card's top it lies on
     * the card's own corners, changing nothing there. It is as wide as the card, as a block before it in the same section.
     */
    cap + " { position: sticky; top: " + underBar + "; z-index: 3; height: 0; pointer-events: none; }",
    cap + "::before, " + cap + "::after { content: \"\"; position: absolute; top: -1px; height: calc(2 * var(--radius-card) + 1px); background-repeat: no-repeat; }",
    cap + "::before { background-position: right top, left top; background-image: " + corner("100% 100%") + "; }",
    cap + "::after { background-position: left top, right top; background-image: " + corner("0% 100%") + "; }",
    ...gutterRules(PANEL_GUTTER),
    MEDIA.phone + " { " + gutterRules(PHONE_PANEL_GUTTER).join(" ") + " }",

    /* As it scrolls a control the keys reach into view, the page keeps clear the heading row stuck under the bar, beneath the room each width keeps for the
     * bar, so the control stands clear of the heading row. Past a phone's width it keeps the fixed Actions column's width clear at the window's end too, while
     * a control in one of the table's cells outside that column holds the focus, so the scroll that brings the control into view leaves it clear of the column.
     * The page keeps no such room while the focus stands anywhere else, so a Tab among the blocks beside the table leaves the page's pan where it stands.
     */
    TABLE_ROOT + " { scroll-padding-top: " + keysRoom(BAR_SCROLL_ROOM.wide) + "; }",
    MEDIA.narrowWindow + " { " + TABLE_ROOT + " { scroll-padding-top: " + keysRoom(BAR_SCROLL_ROOM.narrowWindow) + "; } }",
    MEDIA.phone + " { " + TABLE_ROOT + " { scroll-padding-top: " + keysRoom(BAR_SCROLL_ROOM.phone) + "; } }",
    MEDIA.pastPhone + " { " + TABLE_ROOT + ":has(" + TABLE_CARD + " .channel-table :is(th, td):not(.col-actions) :focus) { scroll-padding-inline-end: " +
      ACTIONS_WIDTH + "; } }",

    // Each optional column's least width and its alignment, from the columns' one list.
    ...OPTIONAL_COLUMNS.map((col) => ".channel-table-wrapper .channel-table ." + col.cssClass + " { min-width: " + col.width + "; text-align: " + col.align + "; }"),

    /* A row takes no fill of its own, no rule striping the table, but a channel of the user's own its tint, and each takes its hover under the pointer. The fixed
     * actions column must stay opaque over the headings and cells that scroll beneath it, so its heading and each of its cells take the card's surface, a cell
     * laying its row's fill over it, and the column stands set apart by the hairline, against the end of the table's view on a wide window: the card's for Custom
     * Profiles' table and the window's for the channel table, which the page pans. The actions column holds its content's width whatever columns show, its width
     * no more than the least its cells take, so the table's spare width goes to the other columns and the column stays the width the scroll keeps clear.
     */
    ".channel-table-wrapper tbody tr:hover { background-color: var(--table-row-hover); }",
    ".channel-table-wrapper tr.user-channel { background-color: var(--user-channel-tint); }",
    ".channel-table-wrapper tr.user-channel:hover { background-color: var(--user-channel-tint-hover); }",
    ".channel-table-wrapper .col-actions { position: sticky; right: 0; z-index: 1; width: 0; background-color: var(--surface-card); box-shadow: " + ACTIONS_LINE + "; }",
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
    ".channel-table." + SHOW_DISABLED.hidingClass + " tr.channel-disabled, .channel-table." + SHOW_DISABLED.hidingClass + " tr.channel-unavailable, " +
      ".channel-table tr.tag-filtered { display: none; }",

    // An optional column the person turned off in Table options is not drawn, its header and its cells alike.
    OPTIONAL_COLUMNS.map((col) => ".channel-table.hide-" + col.cssClass + " ." + col.cssClass).join(", ") + " { display: none; }",

    // A sortable header's label is a button drawn as the label it holds, with its header's pointer, the sorted one in the primary text with its mark in the accent.
    ".channel-table th.sortable { cursor: pointer; " + NO_TEXT_SELECTION + " }",
    ".channel-table .sort-label { padding: 0; border: none; background: none; color: inherit; font: inherit; cursor: pointer; }",
    ".channel-table th.sortable:hover, .channel-table th[aria-sort] { color: var(--text-primary); }",
    ".channel-table .sort-arrow { color: var(--text-accent); }",

    // The header's icon buttons, the Tags filter's, the playlist address's and Table options, sit inside the header's line at a size of their own.
    ".channel-table th .btn-icon { width: 22px; height: 22px; margin: -4px 0 -4px 4px; vertical-align: middle; }",
    ".channel-table th .btn-icon svg { width: 14px; height: 14px; }",
    ".btn-playlist-hint { color: var(--text-accent); }",

    // The name, in the heading color beside its logo, and the key in the mono stack in the secondary text, a channel's and a custom profile's, whose table this is too.
    "." + CHANNEL_NAME_CLASSES.cell + " { display: inline-flex; align-items: center; gap: 10px; color: var(--text-heading); font-weight: 600; }",
    "." + CHANNEL_NAME_CLASSES.logo + " { height: 18px; width: auto; max-width: 60px; flex-shrink: 0; }",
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

    // A source's login state reads in its meaning's status text color, so the source that needs a login stands apart at a glance: Verified in the success's and
    // Needs login in the error's.
    ".login-alert-words.health-success { color: var(--status-success-text); }",
    ".login-alert-words.health-failed { color: var(--status-error-text); }",
    ".source-panel-health { display: flex; flex-direction: column; align-items: flex-start; gap: 10px; padding: 6px 10px; }",
    ".source-panel-sentence { margin: 0; color: var(--text-primary); font-size: var(--type-control); }",

    /* At a phone's width every column Table options has on shows and the page pans the channel table, the Key column alone stepping aside by its own class, and
     * the actions scroll with the row rather than standing fixed, so Table options and the Tags filter are reached by panning the table, and a card that scrolls
     * its table keeps no room clear at its end, nor the page for a control in the channel table's cells, whose room stands past a phone's width alone. The
     * Actions heading stays stuck under the bar with the rest of the heading row, over its own column rather than at the window's end, with the hairline beneath
     * it alone. The toolbar wraps beneath the subtab bar from the row's start, and a source row in a panel wraps.
     */
    MEDIA.phone + " { .channel-table .col-key, .channel-table .ch-key { display: none; } " +
      ".channel-table-wrapper .col-actions { position: static; box-shadow: none; } .channel-table-wrapper th.col-actions { right: auto; } " +
      card + " .channel-table th.col-actions { box-shadow: " + HEADING_LINE + "; } .channel-table-wrapper { scroll-padding-inline-end: 0; } " +
      ".channels-subtab-row .channel-toolbar { margin-left: 0; } .source-panel .login-alert-row { flex-wrap: wrap; white-space: normal; } }"
  ].join("\n");
}
