/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * rankedRows.ts: The rules of the components layer for the ranked row, the one row each surface that ranks draws: the service list the Services tab, Service
 * Setup and Set Your Service Order hold, its rows and how a held row lifts and its neighbors slide, and the grip, the rank and the anchor toggle a channel's
 * source rows share with it.
 */
import { ROW_LIFT_SHADOW, ROW_SLIDE_EASING, ROW_SLIDE_MS } from "../root/rowLanding.shared.ts";
import { MEDIA } from "./widths.ts";
import { NO_TEXT_SELECTION } from "./base.ts";

/**
 * The name of the container a service list is, whose width its rows lay out for.
 */
export const SERVICE_LIST_CONTAINER = "service-list";

/**
 * The widest a service list stands while its rows lay out for a narrow box, each row's channel count standing under the service's name: a phone's list, and the
 * list of a dialog at its default width on any window.
 */
export const NARROW_LIST_WIDTH = "560px";

/**
 * The room a row's name stands in from the start of its label: the logo's width and the gap after it, which a line beneath the name keeps so it starts where the
 * name does.
 */
export const NAME_INSET = "44px";

/**
 * Generates the ranked row's rules.
 * @returns CSS rules as a string.
 */
export function generateRankedRowStyles(): string {

  return [

    /* A service list is one group ringed by the hairline: the ranked rows, then Other Services under its heading and hint, a row moving between them as its box
     * changes. The list is the container its rows read, so a row lays out for the list's own width whatever the window's, and a list in a narrow dialog stacks its
     * rows on a wide window too.
     */
    ".service-list { container: " + SERVICE_LIST_CONTAINER + " / inline-size; overflow: hidden; border-radius: var(--radius-xl); " +
      "box-shadow: 0 0 0 1px var(--border-hairline); }",
    ".service-list-ranked, .service-list-other { margin: 0; padding: 0; list-style: none; }",
    ".service-row + .service-row, .service-list-other-section { border-top: 1px solid var(--border-hairline); }",
    ".service-list-other-section > h3 { margin: 0; padding: 14px 16px 2px; color: var(--text-heading); font-size: var(--type-control); font-weight: 650; " +
      "letter-spacing: normal; }",
    ".service-list-other-section > .service-list-hint { padding: 0 16px 10px; }",

    /* A row is a grid: its grip, its rank, its box, its logo and name with what it says beneath the name, then its channel count and its acts, the login button
     * and the anchor toggle. Each part holds a track of its own, so a row that lacks a part, Service Setup's with no acts or a row in Other Services with no grip
     * or rank, leaves that track empty, and each part sets itself apart by its own margin rather than by the grid's gap, which would stand beside an empty track
     * too. The box alone stands apart by the rank's margin before it, since the box rule sets every box's own. A ranked row's grip draws its glyph at the row's
     * edge inside the room it leaves for a press.
     */
    ".service-row { position: relative; display: grid; grid-template-columns: repeat(3, auto) minmax(0, 1fr) repeat(3, auto); align-items: center; " +
      "row-gap: 2px; padding-block: 11px; padding-right: 16px; }",
    ".service-list-ranked .service-row { padding-left: 10px; }",
    ".service-list-other .service-row { padding-left: 16px; }",
    ".service-row > .service-grip { grid-column: 1; }",
    ".service-row > .service-rank { grid-column: 2; margin: 0 12px 0 4px; }",
    ".service-row > .service-box { grid-column: 3; }",
    ".service-row > .service-label { grid-column: 4; margin-left: 12px; }",
    ".service-row > .service-count { grid-column: 5; margin-left: 12px; }",
    ".service-row > .service-login-icon { grid-column: 6; display: flex; margin-left: 8px; }",
    ".service-row > .anchor-toggle { grid-column: 7; margin-left: 2px; }",

    // A row in Other Services shows what a row out of the list can act on, its box, its name, its count and its login, and holds the rest out of sight for its
    // return to the list, its box taking the row's first place.
    ".service-list-other :is(.service-grip, .service-rank, .anchor-toggle, .service-login) { display: none; }",

    /* The service's name in the heading color at the row step, after its logo drawn as a tile, which a name with no logo leaves room for so every name starts in
     * one column, a logo the image fallback hid after every address failed counting as none, and what the row says beneath the name, Channel Website's note among
     * them, starts where the name does.
     */
    ".service-label { display: flex; flex-direction: column; min-width: 0; color: var(--text-heading); font-size: var(--type-row); font-weight: 600; " +
      "line-height: 1.3; cursor: pointer; }",
    ".service-name, .service-name .provider-display { display: flex; align-items: center; gap: 12px; min-width: 0; }",
    ".service-name:not(:has(:is(.provider-icon, .provider-icon-tile, .provider-generic-icon):not([hidden]))) { padding-left: " + NAME_INSET + "; }",
    ".service-name :is(.provider-icon, .provider-icon-tile, .provider-generic-icon) { flex: none; box-sizing: border-box; width: 32px; height: 32px; " +
      "border: none; border-radius: var(--radius-lg); background-color: var(--surface-sunken); }",
    ".service-name .provider-icon { object-fit: contain; }",
    ".service-name :is(.provider-icon-tile, .provider-generic-icon) { display: grid; place-items: center; color: var(--text-secondary); font-size: var(--type-mark); }",
    ".service-note { color: var(--text-secondary); font-size: var(--type-control); font-weight: 400; }",
    ".service-label > .service-note { margin-top: 2px; padding-left: " + NAME_INSET + "; }",
    ".service-count { color: var(--text-secondary); font-size: var(--type-control); white-space: nowrap; }",

    /* The grip a row is held by, on a service row and on a source row: a glyph in the tertiary text inside the room a press takes, washed under the pointer. It
     * alone takes touch-action: none, so a touch on the rest of a row still scrolls the page. The rank beside it reads in the muted text, its figures one width.
     */
    ".service-grip { display: flex; flex: none; align-items: center; justify-content: center; width: 28px; height: 28px; padding: 0; border: none; " +
      "border-radius: var(--radius-sm); background: none; color: var(--text-tertiary); cursor: grab; touch-action: none; " + NO_TEXT_SELECTION + " }",
    ".service-grip:hover { background: var(--surface-quiet); }",
    ".service-row-lifted .service-grip { cursor: grabbing; }",
    ".service-rank { flex: none; min-width: 16px; color: var(--text-muted); font-size: var(--type-control); font-weight: 600; font-variant-numeric: tabular-nums; " +
      "text-align: center; }",

    /* The anchor toggle, on a service row and on a source row, round as the icon buttons beside it and drawn on the accent's tint while it anchors. Its box lies
     * over the icon, so the box takes the press and the focus while the icon shows the state. Each label is out of sight but in the accessibility tree, and the
     * box's state hides the label that does not hold, so the toggle's name is the one its state reads.
     */
    ".anchor-toggle { position: relative; display: flex; flex: none; align-items: center; justify-content: center; width: 28px; height: 28px; " +
      "border-radius: 50%; color: var(--text-secondary); cursor: pointer; }",
    ".anchor-toggle:hover { background-image: linear-gradient(var(--surface-quiet), var(--surface-quiet)); }",
    ".anchor-toggle:has(> .anchor-box:checked) { background-color: var(--surface-accent); color: var(--interactive-primary); }",
    ".anchor-box { position: absolute; inset: 0; width: 100%; height: 100%; margin: 0; border-radius: inherit; appearance: none; cursor: inherit; }",
    ".anchor-label { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }",
    ".anchor-label-anchored, .anchor-box:checked ~ .anchor-label-released { display: none; }",
    ".anchor-box:checked ~ .anchor-label-anchored { display: inline; }",

    // At a phone's width a grip and an anchor toggle grow to what a finger can hold.
    MEDIA.phone + " { .service-grip, .anchor-toggle { width: 40px; height: 40px; } }",

    /* A ranked row washes under the pointer, and a held row lifts above the rows it passes: opaque, because they slide beneath it, its selector tying the hover's
     * and following it, so a held row keeps its lift under the pointer. A glide reads the lift back for the row that moved. The rows beside a held row slide aside
     * while the list holds its class for the hold, which a reduced-motion preference takes away, the rows still taking their places.
     */
    ".service-list-ranked .service-row:hover { background: var(--surface-hover); }",
    ".service-list-ranked .service-row.service-row-lifted { background: var(--surface-elevated); box-shadow: " + ROW_LIFT_SHADOW + "; z-index: 1; }",
    "@media (prefers-reduced-motion: no-preference) { .service-list-ranked.service-list-sliding > :not(.service-row-lifted) { transition: transform " +
      String(ROW_SLIDE_MS) + "ms " + ROW_SLIDE_EASING + "; } }",

    // In a narrow list a row's channel count stands under the service's name, where the name starts, and the row keeps less room at its end.
    "@container " + SERVICE_LIST_CONTAINER + " (max-width: " + NARROW_LIST_WIDTH + ") { .service-row { padding-right: 12px; } .service-row > .service-count " +
      "{ grid-area: 2 / 4 / auto / -1; margin-left: calc(12px + " + NAME_INSET + "); } }",

    // The live region a screen reader hears a move through, out of sight but not out of the accessibility tree.
    ".service-list-status { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); white-space: nowrap; }"
  ].join("\n");
}
