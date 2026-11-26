/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview.ts: The rules of the pages layer for the Overview's live parts: its login lines and its stream rows.
 */
import { HEALTH_ATTRIBUTE, STREAM_HEALTH_COLORS } from "../theme.shared.ts";
import { MEDIA } from "./widths.ts";

// A stream row's chevron column at every width, and at a phone's width the gap between the row's parts and the row's inset from each edge of its card.
const CHEVRON_WIDTH = 14;
const PHONE_COLUMN_GAP = 10;
const PHONE_ROW_INSET = 16;

// At a phone's width the show's line starts at the channel's name, past the chevron and the gap beside it.
const SHOW_INDENT = CHEVRON_WIDTH + PHONE_COLUMN_GAP;

/**
 * Generates the Overview's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateOverviewStyles(): string {

  return [

    /* The login lines stand in one card above the streams, a line of the card for each service the alert names, each opening with an orange dot so a lapsed
     * login reads apart from the rest of the page and the Log in button is its one strong color. Above a phone's width a line keeps its service name whole and
     * at its own width, so a long reason wraps beside the name rather than squeezing it, and it sets the dot, the name, the reason's first line and the buttons
     * on one baseline, so a reason that wraps flows down from the line the rest of the row reads on. The name's own box takes its text's baseline, since its
     * icon's would sit lower, and the icon stays centered on the name as it is in every other place the name is drawn. At a phone's width the line wraps its
     * buttons beneath its words. The dot is drawn by the name's own box, on the name's baseline, so a name too long for the dot's line wraps beside the dot
     * rather than leaving it alone on a line above.
     */
    "#login-alert-lines:not(:empty) { margin-bottom: 24px; }",
    "#login-alert-lines .login-alert-row { gap: 10px; padding: 14px 18px; font-size: var(--type-row); white-space: normal; }",
    "#login-alert-lines .login-alert-row + .login-alert-row { border-top: 1px solid var(--border-hairline); }",
    "#login-alert-lines .login-alert-service { display: flex; align-items: baseline; gap: 10px; color: var(--text-heading); }",
    "#login-alert-lines .login-alert-service::before { content: \"\\25CF\"; margin-right: 4px; color: var(--stream-recovering); font-weight: 400; }",
    MEDIA.pastPhone + " { #login-alert-lines .login-alert-row { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service { flex: none; white-space: nowrap; } " +
      "#login-alert-lines .login-alert-service .provider-display { align-items: baseline; } " +
      "#login-alert-lines .login-alert-service .provider-display > :not(.provider-icon-text-sm) { align-self: center; } }",
    MEDIA.phone + " { #login-alert-lines .login-alert-row { flex-wrap: wrap; } }",

    /* The streams card holds a row for each stream: its chevron, its channel with the badge of how it plays, its running time, the source it plays from and
     * beneath them the source it left, then its show, then its clients and its health. Rows are set apart by the hairline, a stream's details continue its row
     * with none between them, and the card says when no stream plays in the shared empty state.
     */
    "#streams-container { margin-bottom: 32px; }",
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

    // The channel's name leads its cell in the heading's weight, its badge beside it on the line's middle, the running time and the source's icon after them, and
    // the source it left beneath in the secondary text, whole.
    ".streams-table .stream-info { width: 45%; color: var(--text-heading); font-weight: 600; overflow-wrap: anywhere; }",
    ".streams-table .channel-logo { width: auto; max-width: 100px; height: 24px; margin-right: 4px; vertical-align: middle; }",
    ".streams-table .channel-text { vertical-align: middle; }",
    ".streams-table .badge { vertical-align: middle; }",
    ".streams-table .stream-duration { color: var(--text-secondary); font-size: var(--type-control); font-variant-numeric: tabular-nums; font-weight: 400; " +
      "white-space: nowrap; }",
    ".streams-table .stream-via { margin-left: 6px; }",
    ".streams-table .stream-fallback { margin-top: 2px; color: var(--text-secondary); font-size: var(--type-control); font-weight: 400; }",
    ".streams-table .stream-show { color: var(--text-primary); overflow-wrap: anywhere; }",

    // The clients and the health read at the control step, the clients in the secondary text, the health's label in the row's text beside its dot.
    ".streams-table .stream-health { font-size: var(--type-control); font-weight: 500; text-align: right; white-space: nowrap; }",
    ".streams-table .client-count { margin-right: 12px; color: var(--text-secondary); font-variant-numeric: tabular-nums; font-weight: 400; }",

    // A stream's details stand under its channel, the facts in the secondary text at the control step, each group wrapping as the card narrows.
    ".streams-table .stream-details > td { padding: 0 18px 16px 48px; }",
    ".streams-table .details-content { color: var(--text-secondary); font-size: var(--type-control); }",
    ".streams-table .details-header { display: flex; align-items: flex-start; justify-content: space-between; gap: 20px; margin-bottom: 10px; }",
    ".streams-table .details-url { flex: 1; min-width: 0; overflow-wrap: anywhere; }",
    ".streams-table .details-metrics { display: flex; flex-wrap: wrap; align-items: baseline; gap: 6px 20px; }",
    ".streams-table .details-issue { flex: 1; min-width: 0; }",
    ".streams-table :is(.details-started, .details-recovery, .details-memory) { flex-shrink: 0; white-space: nowrap; }",
    ".streams-table .details-sources { margin-top: 10px; }",

    /* At a phone's width a row's parts flow in lines: the chevron, the channel's cell and the health on its first line, and the show on a line of its own under
     * the channel's name, the hairline drawn by the row in place of its cells. The channel's cell asks for half the card's width, or its content's where that is
     * less, so the health stays on the first line while the channel keeps that room beside it, and otherwise starts the line beneath, where it stands at the
     * row's end as it does on the first. So a long name takes the room beside the chevron rather than narrowing to a few words a line. A stream's details stand
     * under the row at the name's edge, each fact on a line of its own.
     */
    MEDIA.phone + " { .streams-table, .streams-table > tbody { display: block; } " +
      ".streams-table .stream-row { display: flex; flex-wrap: wrap; align-items: center; gap: 4px " + String(PHONE_COLUMN_GAP) + "px; " +
      "padding: 14px " + String(PHONE_ROW_INSET) + "px; } " +
      ".streams-table .stream-row:not(:first-child) { border-top: 1px solid var(--border-hairline); } " +
      ".streams-table .stream-row > td, .streams-table .stream-row > td:is(:first-child, :last-child), .streams-table .stream-row:not(:first-child) > td { " +
      "padding: 0; border-top: none; } " +
      ".streams-table .stream-info { flex: 1 1 calc(50% + " + String(PHONE_ROW_INSET) + "px); min-width: 0; max-width: max-content; } " +
      ".streams-table .stream-health { order: 1; margin-left: auto; } " +
      ".streams-table .stream-show { order: 2; width: calc(100% - " + String(SHOW_INDENT) + "px); margin-left: " + String(SHOW_INDENT) + "px; } " +
      ".streams-table .stream-show:empty { display: none; } " +
      ".streams-table :is(.stream-details, .stream-details > td, .empty-row, .empty-row > td) { display: block; } " +
      ".streams-table .stream-details > td { padding: 0 16px 16px 36px; } " +
      ".streams-table :is(.details-header, .details-metrics) { flex-direction: column; align-items: flex-start; gap: 4px; margin-bottom: 4px; } " +
      ".streams-table :is(.details-started, .details-recovery, .details-memory) { white-space: normal; } }"
  ].join("\n");
}
