/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * documentation.ts: The rules of the pages layer for the documentation the Overview, Help and the API Reference hold: their sections, the reference tables in
 * their scroll box, the API Reference's index, and the inline Copy beside the playlist's address.
 */

/**
 * Generates the documentation's rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateDocumentationStyles(): string {

  return [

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
    ".api-index-desc { margin-bottom: 3px; color: var(--text-muted); font-size: var(--type-mark); }",

    // The Copy beside the playlist's address is the tinted small button, set a space from the address and on its middle.
    ".btn-copy-inline { margin-left: 6px; vertical-align: middle; }"
  ].join("\n");
}
