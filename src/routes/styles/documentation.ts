/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * documentation.ts: The rules of the pages layer for Help: its list beside the view it shows, its home, a piece's title, steps, note, Related line and Previous
 * and Next, the reference tables in their scroll box, and the API Reference's index.
 */
import { PANEL_BLOCK_INSET, selectedTabSelector } from "./frame.ts";
import { HELP_HOME } from "../root/help/outline.shared.ts";
import { HELP_PIECE_GROUP } from "../root/tabGroups.shared.ts";
import { MEDIA } from "./widths.ts";

/**
 * Generates the documentation's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateDocumentationStyles(): string {

  // The root element's record of the view Help shows, read as its home or as any piece.
  const onHome = ":root[" + HELP_PIECE_GROUP.attribute + "=\"" + HELP_HOME + "\"]";
  const onPiece = ":root:not([" + HELP_PIECE_GROUP.attribute + "=\"" + HELP_HOME + "\"])";

  return [

    /* Help's list stands beside the view it shows. The list holds the search, then each section as a disclosure whose summary carries its glyph and a chevron
     * that turns as it opens, its groups' titles muted and each piece a quiet row, the one the view shows tinted. A search that finds nothing says so.
     */
    ".help { display: grid; grid-template-columns: 256px minmax(0, 1fr); gap: 44px; align-items: start; }",
    ".help-search { box-sizing: border-box; width: 100%; margin-bottom: 14px; }",
    ".help-section > summary { display: flex; align-items: center; gap: 10px; padding: 8px 10px; border-radius: var(--radius-md); color: var(--text-primary); " +
      "font-weight: 600; list-style: none; cursor: pointer; }",
    ".help-section > summary::-webkit-details-marker { display: none; }",
    ".help-section > summary::after { content: \"\"; width: 7px; height: 7px; margin-left: auto; border-right: 1.5px solid var(--text-muted); " +
      "border-bottom: 1.5px solid var(--text-muted); transform: rotate(-45deg); transition: transform 0.2s; }",
    ".help-section[open] > summary::after { transform: rotate(45deg); }",
    ".help-section > summary:hover { background: var(--surface-quiet); }",
    ".help-section-icon { display: inline-flex; color: var(--text-secondary); }",
    ".help-group { padding: 2px 0 8px 30px; }",
    ".help-group-title { margin: 10px 10px 2px; color: var(--text-muted); font-size: var(--type-mark); font-weight: 600; }",
    ".help-topic { display: block; padding: 5px 10px; border-radius: var(--radius-md); color: var(--text-secondary); font-size: var(--type-control); }",
    ".help-topic:hover { color: var(--text-primary); text-decoration: none; }",
    ".help-topic[aria-current=\"page\"] { background: var(--surface-accent); color: var(--interactive-primary); font-weight: 600; }",
    ".help-no-match { margin: 8px 10px; color: var(--text-muted); font-size: var(--type-control); }",

    // The view is Help's home or a piece, shown while the root element selects it. A piece keeps a reading width, and the home spreads its lists across the view.
    ".help-piece { display: none; max-width: 700px; }",
    selectedTabSelector(HELP_PIECE_GROUP, (id) => "#" + HELP_PIECE_GROUP.panelPrefix + id) + " { display: block; }",
    ".help-home { max-width: none; }",
    ".help-lead { margin: 0 " + PANEL_BLOCK_INSET + "; color: var(--text-secondary); font-size: var(--type-row); }",
    ".help-home-cols { display: grid; grid-template-columns: 1fr 1fr; gap: 28px; }",
    ".help-home-title { margin: 24px " + PANEL_BLOCK_INSET + " 12px; color: var(--text-heading); font-size: var(--type-title); }",
    ".help-path, .help-troubles { margin: 0; padding: 0; list-style: none; }",
    ".help-path li + li, .help-troubles li + li { border-top: 1px solid var(--border-hairline); }",
    ".help-path a, .help-home-link { display: flex; align-items: center; gap: 14px; box-sizing: border-box; width: 100%; padding: 13px 18px; border: none; " +
      "background: none; color: var(--text-primary); font: inherit; text-align: left; cursor: pointer; }",
    ".help-path a:hover, .help-home-link:hover { color: var(--interactive-primary); text-decoration: none; }",
    ".help-path-step { display: grid; flex: none; place-items: center; width: 26px; height: 26px; border-radius: 50%; background: var(--surface-accent); " +
      "color: var(--interactive-primary); font-size: var(--type-mark); font-weight: 700; }",

    /* A piece opens with its crumb and its title, then what it says, its steps numbered in tinted circles, then its note in a card, its Related line under a
     * hairline, and the pieces before and after it in its sequence, each named under its word. The way back to the home shows at every width, above the crumb.
     */
    ".help-back { display: inline-flex; margin-bottom: 14px; font-weight: 500; }",
    ".help-back::before { content: \"\\2039\"; margin-right: 6px; }",
    ".help-crumb { margin: 0 0 8px; color: var(--text-muted); font-size: var(--type-control); }",
    ".help-title { margin: 0; color: var(--text-heading); font-size: var(--type-page); line-height: 1.15; }",
    ".help-body { margin-top: 14px; font-size: var(--type-row); }",
    ".help-body p { margin: 0 0 14px; }",
    ".help-body ul { margin: 0 0 14px; padding-left: 22px; }",
    ".help-body li + li { margin-top: 6px; }",
    ".help-steps { margin: 20px 0 6px; padding: 0; list-style: none; counter-reset: help-step; }",
    ".help-steps > li { position: relative; margin: 0; padding: 0 0 16px 44px; counter-increment: help-step; }",
    ".help-steps > li::before { content: counter(help-step); position: absolute; top: -2px; left: 0; display: grid; place-items: center; width: 28px; " +
      "height: 28px; border-radius: 50%; background: var(--surface-accent); color: var(--interactive-primary); font-size: var(--type-control); font-weight: 700; }",
    ".help-note { margin-top: 20px; padding: 14px 16px; font-size: var(--type-control); }",
    ".help-note p { margin: 0; }",
    ".help-related { margin: 28px 0 0; padding-top: 18px; border-top: 1px solid var(--border-hairline); color: var(--text-secondary); " +
      "font-size: var(--type-control); }",
    ".help-related-label { display: block; margin-bottom: 4px; }",
    ".help-related-link { display: inline-block; margin-right: 18px; font-weight: 500; }",
    ".help-pager { display: flex; justify-content: space-between; gap: 18px; margin-top: 26px; font-size: var(--type-control); font-weight: 500; }",
    ".help-next { margin-left: auto; text-align: right; }",
    ".help-pager-label { display: block; color: var(--text-muted); font-size: var(--type-mark); font-weight: 400; }",

    // At a phone's width Help's home is its list, and a piece stands alone with its way back in place of its crumb.
    MEDIA.phone + " { .help { display: block; } .help-home-cols { grid-template-columns: 1fr; gap: 0; } " + onPiece + " .help-list, " + onHome +
      " .help-pane { display: none; } .help-crumb { display: none; } }",

    // A section of the documentation, set apart from the next by the room a section's head takes. Its titles, paragraphs, lists, code and links are the base's.
    ".section { margin-bottom: 32px; }",

    /* A reference table stands in the shared scroll box, which the card's look draws and which scrolls the table sideways where it runs past the box, so a wide
     * table never widens the page. The table fills the box, its heading row at the hint step in the muted text and each row set apart by the hairline, as the
     * channel table's are, and an API Reference table's endpoint column takes a fixed share of its table, its code at the control step.
     */
    ".table-scroll { margin: 16px 0; overflow-x: auto; }",
    ".table-scroll table { width: 100%; margin: 0; border-collapse: collapse; font-size: var(--type-control); }",
    ".table-scroll :is(th, td) { padding: 10px 14px; text-align: left; vertical-align: top; }",
    ".table-scroll th { color: var(--text-muted); font-size: var(--type-hint); font-weight: 600; }",
    ".table-scroll tr + tr > td { border-top: 1px solid var(--border-hairline); }",
    ".table-scroll th.endpoint { width: 35%; }",
    ".table-scroll .endpoint code { font-size: var(--type-control); }",

    // The API Reference's index: a grid of its groups, each a heading, a line saying what it holds and a link to each of its endpoints.
    ".api-index { display: grid; grid-template-columns: repeat(auto-fill, minmax(200px, 1fr)); gap: 12px 24px; margin-top: 12px; }",
    ".api-index-group { display: flex; flex-direction: column; gap: 2px; }",
    ".api-index a { color: var(--text-secondary); font-size: var(--type-hint); line-height: 1.5; }",
    ".api-index a:hover { color: var(--interactive-primary); }",
    ".api-index a code { font-size: var(--type-mark); }",
    ".api-index .api-index-heading { margin-bottom: 1px; color: var(--text-primary); font-size: var(--type-control); font-weight: 600; }",
    ".api-index-desc { margin-bottom: 3px; color: var(--text-muted); font-size: var(--type-mark); }"
  ].join("\n");
}
