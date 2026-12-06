/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview.ts: The rules of the pages layer for the Overview: its status line, its sections and their cards' rows, Get started, Needs attention with the login
 * lines it holds, the stream rows, Shortcuts, the System card with its check for updates, and Connect a player.
 */

import { HEALTH_ATTRIBUTE, STREAM_HEALTH_COLORS } from "../../kit/theme.shared.ts";
import { MAIN_TAB_GROUP, panelIdOf } from "../../root/tabGroups.shared.ts";
import { SERVICE_DISPLAY, SERVICE_ICON_CLASSES } from "../../kit/components.shared.ts";
import { MEDIA } from "../widths.ts";
import { PANEL_BLOCK_INSET } from "../frame.ts";
import { SCREEN_READER_ONLY } from "../base.ts";

// A stream row's chevron column and its Stop column at every width, and at a phone's width the gap between the row's parts and the row's inset from each edge of its
// card.
const CHEVRON_WIDTH = 14;
const STOP_WIDTH = 28;
const PHONE_COLUMN_GAP = 10;
const PHONE_ROW_INSET = 16;

// At a phone's width the line under the channel's name starts at the name, past the chevron and the gap beside it.
const SHOW_INDENT = CHEVRON_WIDTH + PHONE_COLUMN_GAP;

/**
 * Generates the Overview's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateOverviewStyles(): string {

  return [

    // The tab opens on its status line, so the panel's title, which names the tab, stays for a screen reader and is not drawn.
    "#" + panelIdOf(MAIN_TAB_GROUP, "overview") + " > .tab-title { " + SCREEN_READER_ONLY + " }",

    /* The status line leads the tab: its round glyph, a check in the success's text color on the success's disc while nothing needs attention and the
     * warning's mark while something does, beside the line's title at the page step and beneath it the streams, Chrome and the running time in the secondary
     * text. It takes the focus a Hide hands it without drawing a ring, since nothing in it acts.
     */
    "#overview-status:focus { outline: none; }",
    ".overview-status { display: flex; align-items: center; gap: 16px; margin: 4px " + PANEL_BLOCK_INSET + " 28px; }",
    ".overview-status > .overview-glyph { width: 46px; height: 46px; font-size: var(--type-title); }",
    ".overview-status-ok > .overview-glyph { background: var(--glyph-success); color: var(--status-success-text); }",
    ".overview-status-title { margin: 0; color: var(--text-heading); font-size: var(--type-page); font-weight: 700; letter-spacing: -0.022em; line-height: 1.15; }",
    ".overview-status-line { margin: 4px 0 0; color: var(--text-secondary); }",

    // A round glyph beside a row's words, in the accent's tint for news and the warning's colors for a fault, its character drawn bold.
    ".overview-glyph { display: grid; flex: none; place-items: center; width: 32px; height: 32px; border-radius: 50%; font-weight: 700; }",
    ".overview-glyph-accent { background: var(--surface-accent); color: var(--text-accent); }",
    ".overview-glyph-warning { background: var(--status-warning-bg); color: var(--status-warning-text); }",
    ".overview-glyph svg { width: 18px; height: 18px; }",

    // A section's head: its title at the title step and, at its end, what it counts or offers in the secondary text.
    ".overview-head { display: flex; align-items: baseline; gap: 12px; margin: 32px " + PANEL_BLOCK_INSET + " 12px; }",
    ".overview-head h2 { margin: 0; color: var(--text-heading); font-size: var(--type-title); }",
    ".overview-head > :not(h2) { margin-left: auto; color: var(--text-secondary); font-size: var(--type-control); }",

    /* A card's row: its glyph or step mark, its title above the line beneath it, and its acts at its end, rows set apart by the hairline. Needs attention holds
     * the login alert's lines ahead of its other rows, and shows while it holds any row.
     */
    ".overview-row { display: flex; align-items: center; gap: 14px; padding: 14px 18px; }",
    ".overview-row-text { flex: 1; min-width: 0; }",
    ".overview-row-title { display: block; color: var(--text-heading); font-weight: 600; }",
    ".overview-row-sub { display: block; color: var(--text-secondary); font-size: var(--type-control); }",
    ".overview-row-acts { display: flex; flex: none; align-items: center; gap: 8px; }",
    ".overview-row + .overview-row, .login-alert-row + .login-alert-row, #login-alert-lines:not(:empty) + #overview-attention-rows > .overview-row:first-child { " +
      "border-top: 1px solid var(--border-hairline); }",
    ".overview-attention:not(:has(.login-alert-row, .overview-row)) { display: none; }",
    "#overview-get-started:not(:empty) { margin-bottom: 28px; }",
    "#overview-get-started .overview-head { margin-top: 0; }",

    // Get started counts its steps beside a slim meter and its Hide, and marks each step by its number in a ring, then by a check on the healthy fill once it
    // holds, its title then quiet.
    ".overview-progress { display: inline-flex; align-items: center; gap: 10px; }",
    ".overview-meter { width: 84px; height: 5px; overflow: hidden; border: none; border-radius: var(--radius-pill); background: var(--surface-quiet); " +
      "appearance: none; }",
    ".overview-meter::-webkit-progress-bar { background: var(--surface-quiet); }",
    ".overview-meter::-webkit-progress-value { border-radius: var(--radius-pill); background: var(--stream-healthy); }",
    ".overview-step-mark { display: grid; flex: none; place-items: center; width: 26px; height: 26px; border-radius: 50%; " +
      "box-shadow: inset 0 0 0 1.5px var(--border-strong); color: var(--text-secondary); font-size: var(--type-control); font-weight: 700; }",
    ".overview-step-done .overview-step-mark { background: var(--stream-healthy); box-shadow: none; color: var(--text-inverse); }",
    ".overview-step-done .overview-row-title { color: var(--text-secondary); font-weight: 500; }",

    /* The login lines stand in Needs attention, a line for each service the alert names, each opening with an orange dot so a lapsed login reads apart from the
     * rest of the page and the Log in button is its one strong color. Above a phone's width a line keeps its service name whole and at its own width, so a long
     * reason wraps beside the name rather than squeezing it, and it sets the dot, the name, the reason's first line and the buttons on one baseline, so a reason
     * that wraps flows down from the line the rest of the row reads on. The name's own box takes its text's baseline, since its icon's would sit lower, and the
     * icon stays centered on the name as it is in every other place the name is drawn. At a phone's width the line wraps its buttons beneath its words. The dot
     * is drawn by the name's own box, on the name's baseline, so a name too long for the dot's line wraps beside the dot rather than leaving it alone on a line
     * above.
     */
    "#login-alert-lines .login-alert-row { gap: 10px; padding: 14px 18px; font-size: var(--type-row); white-space: normal; }",
    "#login-alert-lines .login-alert-service { display: flex; align-items: baseline; gap: 10px; color: var(--text-heading); }",
    "#login-alert-lines .login-alert-service::before { content: \"\\25CF\"; margin-right: 4px; color: var(--stream-recovering); font-weight: 400; }",
    MEDIA.pastPhone + " { #login-alert-lines .login-alert-row { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service { flex: none; white-space: nowrap; } " +
      "#login-alert-lines .login-alert-service ." + SERVICE_DISPLAY.className + " { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service ." + SERVICE_DISPLAY.className + " > :not(." + SERVICE_ICON_CLASSES.small.text + ") { align-self: center; } }",

    // Beneath them Streams and Shortcuts stand beside System and Connect a player, which a narrow window stacks in that order.
    ".overview-grid { display: grid; grid-template-columns: minmax(0, 1.7fr) minmax(320px, 1fr); gap: 0 28px; align-items: start; }",

    /* The streams card holds a row for each stream: its chevron, its channel with the badge of how it plays, the source it plays from and beneath them the
     * source it left, then its show, its running time, its clients and its health. Rows are set apart by the hairline, a stream's details continue its row with
     * none between them, and the card says when no stream plays in the shared empty state.
     */
    ".streams-table { width: 100%; margin: 0; border-collapse: collapse; font-size: var(--type-row); }",
    ".streams-table .stream-row > td { padding: 14px 8px; vertical-align: middle; }",
    ".streams-table .stream-row > td:first-child { padding-left: 18px; }",
    ".streams-table .stream-row > td:last-child { padding-right: 18px; }",
    ".streams-table .stream-row:not(:first-child) > td { border-top: 1px solid var(--border-hairline); }",
    ".streams-table .stream-row { cursor: pointer; }",

    // A stream's row takes the tint of its health state, every state but healthy, whose row draws clear. The hover's selector outranks the tint's, so a row still
    // shows the hover under the pointer.
    ...Object.keys(STREAM_HEALTH_COLORS).filter((health) => health !== "healthy").map((health) => ".stream-row[" + HEALTH_ATTRIBUTE + "=\"" + health + "\"] { " +
      "background-color: var(--stream-tint-" + health + "); }"),
    ".streams-table .stream-row:hover { background-color: var(--table-row-hover); }",

    // A row's chevron is a button drawn as the chevron it holds, in the quiet text, with the row's pointer.
    ".streams-table .chevron { width: " + String(CHEVRON_WIDTH) + "px; color: var(--text-tertiary); font-size: var(--type-mark); }",
    ".streams-table .stream-details-toggle { padding: 0; border: none; background: none; color: inherit; font: inherit; cursor: pointer; }",

    // The channel's name leads its cell in the heading's weight, its badge beside it on the line's middle and the source's icon after them, and the source it
    // left beneath in the secondary text, whole.
    ".streams-table .stream-info { width: 40%; color: var(--text-heading); font-weight: 600; overflow-wrap: anywhere; }",
    ".streams-table .channel-logo { width: auto; max-width: 100px; height: 24px; margin-right: 4px; vertical-align: middle; }",
    ".streams-table .channel-text { vertical-align: middle; }",
    ".streams-table .badge { vertical-align: middle; }",
    ".streams-table .stream-via { margin-left: 6px; }",
    ".streams-table .stream-fallback { margin-top: 2px; color: var(--text-secondary); font-size: var(--type-control); font-weight: 400; }",
    ".streams-table .stream-show { color: var(--text-primary); overflow-wrap: anywhere; }",

    // The running time and the clients read at the control step in the secondary text, and the health's label in the row's text beside its dot.
    ".streams-table :is(.stream-duration, .stream-clients) { color: var(--text-secondary); font-size: var(--type-control); font-variant-numeric: tabular-nums; " +
      "white-space: nowrap; }",
    ".streams-table .stream-health { font-size: var(--type-control); font-weight: 500; text-align: right; white-space: nowrap; }",

    /* Stop stream ends the row, a quiet round button in the tertiary text that takes the danger's color under the pointer. Its mark is a ring around a small
     * square, drawn by the stylesheet, since the page draws the row and the icon set is the server's.
     */
    ".streams-table .stream-stop { width: " + String(STOP_WIDTH) + "px; }",
    ".streams-table .btn-icon-stop { color: var(--text-tertiary); }",
    ".streams-table .btn-icon-stop::before { content: \"\"; width: 17px; height: 17px; box-sizing: border-box; border: 1.5px solid currentColor; border-radius: 50%; " +
      "background: linear-gradient(currentColor, currentColor) center / 6px 6px no-repeat; }",
    ".streams-table .btn-icon-stop:hover { color: var(--text-danger); }",

    // A stream's details stand under its channel, the facts in the secondary text at the control step, each group wrapping as the card narrows.
    ".streams-table .stream-details > td { padding: 0 18px 16px 48px; }",
    ".streams-table .details-content { color: var(--text-secondary); font-size: var(--type-control); }",
    ".streams-table .details-header { display: flex; align-items: flex-start; justify-content: space-between; gap: 20px; margin-bottom: 10px; }",
    ".streams-table .details-url { flex: 1; min-width: 0; overflow-wrap: anywhere; }",
    ".streams-table .details-metrics { display: flex; flex-wrap: wrap; align-items: baseline; gap: 6px 20px; }",
    ".streams-table .details-issue { flex: 1; min-width: 0; }",
    ".streams-table :is(.details-started, .details-recovery, .details-memory) { flex-shrink: 0; white-space: nowrap; }",
    ".streams-table .details-sources { margin-top: 10px; }",

    // Shortcuts stand side by side, each a card holding its glyph beside its words, so they hold their shape on a narrower window.
    ".overview-shortcuts { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; }",
    ".overview-shortcut { display: flex; align-items: center; gap: 14px; padding: 14px 16px; color: inherit; }",
    ".overview-shortcut:hover { text-decoration: none; }",
    ".overview-shortcut-title { display: block; color: var(--text-heading); font-size: var(--type-row); font-weight: 600; }",
    ".overview-shortcut-sub { display: block; color: var(--text-secondary); font-size: var(--type-hint); }",

    /* The System card is a list of facts, each its name on the left in the secondary text and what it says on the right, a note such as Chrome's last upgrade
     * on a line of its own beneath. A name keeps its own width, so a long note wraps under what the fact says rather than breaking the name across lines.
     * The check for updates is a small button whose words fade while a check is under way, then show its answer in a state's color for a moment.
     */
    ".overview-system { margin: 0; }",
    ".overview-fact { display: flex; align-items: baseline; gap: 12px; padding: 11px 18px; font-size: var(--type-row); }",
    ".overview-fact + .overview-fact { border-top: 1px solid var(--border-hairline); }",
    ".overview-fact dt { flex: none; color: var(--text-secondary); }",
    ".overview-fact dd { display: inline-flex; flex-wrap: wrap; align-items: center; justify-content: flex-end; gap: 4px 8px; margin: 0 0 0 auto; " +
      "text-align: right; }",
    ".overview-fact-note { flex-basis: 100%; color: var(--text-muted); font-size: var(--type-hint); }",
    ".version-check.checking { opacity: 0.7; pointer-events: none; }",
    ".version-check.up-to-date { color: var(--status-success-text); }",
    ".version-check.check-error { color: var(--status-error-text); }",

    // Connect a player: each player's name with its Copy, the address in the mono stack on the sunken fill, whole however long, and how to add it beneath.
    ".overview-connect { padding: 14px 18px; }",
    ".overview-connect + .overview-connect { border-top: 1px solid var(--border-hairline); }",
    ".overview-connect-head { display: flex; align-items: center; gap: 12px; color: var(--text-heading); font-size: var(--type-control); font-weight: 600; }",
    ".overview-connect-head > .btn { margin-left: auto; }",
    ".overview-address { display: block; margin: 8px 0 7px; padding: 8px 11px; border-radius: var(--radius-md); background: var(--surface-sunken); " +
      "color: var(--text-primary); overflow-wrap: anywhere; }",
    ".overview-connect-how { margin: 0; color: var(--text-secondary); font-size: var(--type-control); }",

    // A narrow window stacks the columns.
    MEDIA.narrowWindow + " { .overview-grid { grid-template-columns: minmax(0, 1fr); } }",

    /* At a phone's width the status line's title takes a phone's size and a section's head stands closer to what comes before it, a card's row wraps its acts
     * beneath its words, at the words' edge, and the shortcuts stand one to a line. A stream's row flows its parts in lines: the chevron, the channel's cell, the
     * health and Stop first, then, past a break the row draws, the show, the running time and the clients under the channel's name, the hairline drawn by the
     * row in place of its cells. The channel's cell asks for half the card's width, or its content's where that is less, so the health and Stop stay on the
     * first line while the channel keeps that room beside them, and otherwise start the line beneath, where they stand at the row's end. A long show takes a
     * line of its own and wraps there, the running time and the clients following it. A stream's details stand under the row at the name's edge, each fact on a
     * line of its own.
     */
    MEDIA.phone + " { .overview-status-title { font-size: 1.4375rem; } .overview-head { margin-top: 26px; } " +
      ".overview-row { flex-wrap: wrap; } .overview-row-text { flex: 1 1 calc(100% - 60px); } .overview-row-acts { margin-left: 46px; } " +
      "#login-alert-lines .login-alert-row { flex-wrap: wrap; } " +
      ".overview-shortcuts { grid-template-columns: minmax(0, 1fr); } " +
      ".streams-table, .streams-table > tbody { display: block; } " +
      ".streams-table .stream-row { display: flex; flex-wrap: wrap; align-items: center; gap: 4px " + String(PHONE_COLUMN_GAP) + "px; " +
      "padding: 14px " + String(PHONE_ROW_INSET) + "px; } " +
      ".streams-table .stream-row::after { content: \"\"; flex-basis: 100%; order: 2; } " +
      ".streams-table .stream-row:not(:first-child) { border-top: 1px solid var(--border-hairline); } " +
      ".streams-table .stream-row > td, .streams-table .stream-row > td:is(:first-child, :last-child), .streams-table .stream-row:not(:first-child) > td { " +
      "padding: 0; border-top: none; } " +
      ".streams-table .stream-info { flex: 1 1 calc(50% + " + String(PHONE_ROW_INSET) + "px); min-width: 0; max-width: max-content; width: auto; } " +
      ".streams-table .stream-health { order: 1; margin-left: auto; } .streams-table .stream-stop { order: 1; } " +
      ".streams-table .stream-show { order: 3; min-width: 0; margin-left: " + String(SHOW_INDENT) + "px; } " +
      ".streams-table .stream-show:empty { display: none; } " +
      ".streams-table .stream-show:empty + .stream-duration { margin-left: " + String(SHOW_INDENT) + "px; } " +
      ".streams-table :is(.stream-duration, .stream-clients) { order: 4; } " +
      ".streams-table :is(.stream-details, .stream-details > td, .empty-row, .empty-row > td) { display: block; } " +
      ".streams-table .stream-details > td { padding: 0 16px 16px 36px; } " +
      ".streams-table :is(.details-header, .details-metrics) { flex-direction: column; align-items: flex-start; gap: 4px; margin-bottom: 4px; } " +
      ".streams-table :is(.details-started, .details-recovery, .details-memory) { white-space: normal; } }"
  ].join("\n");
}
