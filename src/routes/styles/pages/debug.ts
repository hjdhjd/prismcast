/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.ts: The rules of the pages layer for the debug page: its header, the filter it holds, its acts, the pattern's field and the cards of category boxes.
 */

import { ACTIONS_CLASS, PANE_CLASS } from "../../endpoints/debug.shared.ts";
import { BOX_SIZE } from "../components/boxes.ts";
import { MEDIA } from "../widths.ts";

/**
 * Generates the debug page's rules in the pages layer. A category card is a grid whose named column tracks every row of the card takes through a subgrid, so the
 * column geometry stands in one rule and each row's cells fall into the same columns: a group's box at the card's edge, a category's box in a column the box's own
 * width, the label, then the description. The buttons, the field, the boxes and the cards are the shared components'.
 * @returns CSS rules as a string.
 */
export function generateDebugPageStyles(): string {

  return [

    // The page sits at a reading width on the sunken frame, the column tracks' sizes held on its container so the cards and their rows read one set.
    ".debug-container { box-sizing: border-box; max-width: 800px; margin: 0 auto; padding: 36px 28px 56px; --debug-indent-col: 28px; --debug-checkbox-col: " +
      BOX_SIZE + "; --debug-label-col: 11rem; --debug-col-gap: 10px; --debug-row-gap: 8px; }",
    ".debug-header { margin-bottom: 24px; }",
    ".debug-header h1 { margin: 0 0 8px; }",
    ".debug-header p { margin: 0; color: var(--text-secondary); font-size: var(--type-row); }",

    // The filter in force, a card holding its label above the pattern in the mono stack, or the muted words that no category is on.
    ".debug-status { margin-bottom: 24px; padding: 14px 18px; color: var(--text-primary); font-family: var(--font-mono); font-size: var(--type-control); " +
      "overflow-wrap: anywhere; }",
    ".debug-status-label { margin-bottom: 4px; color: var(--text-muted); font-family: inherit; font-size: var(--type-hint); font-weight: 600; letter-spacing: 0.05em; " +
      "text-transform: uppercase; }",
    ".debug-status-empty { color: var(--text-muted); }",

    // A note that the environment's pattern is in force stands as a warning band above the acts.
    ".debug-env-warning { margin-bottom: 24px; }",

    // The acts on one line, wrapping as the page narrows.
    "." + ACTIONS_CLASS + " { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-bottom: 24px; }",

    // The pattern's field, its label above it and its hint beneath, the pattern in the mono stack across the page's width.
    ".debug-raw { margin-bottom: 24px; }",
    ".debug-raw label { display: block; margin-bottom: 6px; color: var(--text-secondary); font-size: var(--type-control); font-weight: 600; }",
    ".debug-raw .form-input { box-sizing: border-box; width: 100%; font-family: var(--font-mono); }",
    ".debug-raw-hint { margin-top: 4px; color: var(--text-muted); font-size: var(--type-hint); }",

    // The category cards, one under the next, each a grid of named column tracks.
    "." + PANE_CLASS + " { display: flex; flex-direction: column; gap: 16px; margin-bottom: 24px; }",
    ".debug-section { display: grid; grid-template-columns: [indent] var(--debug-indent-col) [checkbox] var(--debug-checkbox-col) [label] var(--debug-label-col) " +
      "[desc] minmax(0, 1fr); gap: var(--debug-row-gap) var(--debug-col-gap); padding: 16px 18px; }",

    // A row spans the card's tracks and takes them through a subgrid, its box on its first line and its words on one baseline.
    ".debug-row { display: grid; grid-column: 1 / -1; grid-template-columns: subgrid; align-items: baseline; }",
    ".debug-row > input[type=\"checkbox\"] { grid-column: checkbox; align-self: start; }",
    ".debug-row > label { grid-column: label; color: var(--text-primary); font-size: var(--type-control); cursor: pointer; }",
    ".debug-row > .debug-row__desc { grid-column: desc; color: var(--text-muted); font-size: var(--type-hint); }",

    // A group's row and a category with no group set the box at the card's edge, and the label, in the heading's weight, across the box's column and the label's.
    ".debug-row--header > input[type=\"checkbox\"], .debug-row--standalone > input[type=\"checkbox\"] { grid-column: indent; }",
    ".debug-row--header > label, .debug-row--standalone > label { grid-column: checkbox / desc; color: var(--text-heading); font-size: var(--type-row); " +
      "font-weight: 600; }",

    /* At a phone's width the gutters narrow and the label's column, which the description shares, takes the card's remaining width, so a description stands
     * beneath its label on the next line the grid places it on, the label holding that column on the first.
     */
    MEDIA.phone + " { .debug-container { padding: 22px 16px 40px; } " +
      ".debug-section { grid-template-columns: [indent] var(--debug-indent-col) [checkbox] var(--debug-checkbox-col) [label desc] minmax(0, 1fr); } " +
      ".debug-row--header > label, .debug-row--standalone > :is(label, .debug-row__desc) { grid-column: checkbox / -1; } }"
  ].join("\n");
}
