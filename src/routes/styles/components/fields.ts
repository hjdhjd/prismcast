/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fields.ts: The rules of the components layer for fields: the text field and the field of several lines, the select, and the unit that stands inside its
 * field.
 */

/**
 * Generates the rules of the fields, the selects and a field's unit.
 * @returns CSS rules as a string.
 */
export function generateFieldStyles(): string {

  return [

    // A field and a select draw as one sunken box ringed by the hairline, with no border of their own, in the page's font at the row step. A field fills the room
    // its row leaves, and a select keeps the width of its widest choice.
    ".form-input, .form-select { height: 34px; padding: 0 11px; border: none; border-radius: var(--radius-lg); background-color: var(--surface-sunken); " +
      "box-shadow: inset 0 0 0 1px var(--border-hairline); color: var(--text-primary); font: inherit; font-size: var(--type-row); }",
    ".form-input { flex: 1; }",
    ".form-input::placeholder { color: var(--text-muted); }",

    // A field of several lines stands at a least height, its text set in from its edges on every side, and takes a drag of its height.
    "textarea.form-input { height: auto; min-height: 60px; padding-block: 8px; resize: vertical; }",

    /* A select draws its own chevron in place of the browser's, so the chevron takes its color from the theme in each mode: a stroke for each arm, each a band
     * across a small square's diagonal, meeting at the foot of the V the squares make side by side at the select's end, which its padding keeps clear of the
     * choice's text.
     */
    ".form-select { flex: 0 0 auto; padding-right: 30px; appearance: none; background-image: linear-gradient(45deg, transparent 40%, var(--select-chevron) 40% 60%, " +
      "transparent 60%), linear-gradient(-45deg, transparent 40%, var(--select-chevron) 40% 60%, transparent 60%); background-position: right 17px center, " +
      "right 11px center; background-repeat: no-repeat; background-size: 6px 6px; cursor: pointer; }",

    // A field whose value takes no edit reads in the disabled text, and a field a check refused takes the error band's colors.
    ".form-input:disabled, .form-select:disabled { color: var(--text-disabled); cursor: not-allowed; }",
    ".form-input.error, .form-select.error { background-color: var(--status-error-bg); box-shadow: inset 0 0 0 1px var(--status-error-border); }",

    /* A unit stands inside its field: the field and its unit share one wrapper, which draws the field's box around the field and the unit, so the unit takes its
     * own width whatever its word, and the field inside draws no box of its own and fills the room the unit leaves it, down to none. The wrapper takes the
     * refused field's colors from the field it holds, and the unit reads in the muted color and takes no press, which reaches the field beside it.
     */
    ".form-affix { display: inline-flex; flex: none; align-items: center; border-radius: var(--radius-lg); background-color: var(--surface-sunken); " +
      "box-shadow: inset 0 0 0 1px var(--border-hairline); }",
    ".form-affix:has(> .error) { background-color: var(--status-error-bg); box-shadow: inset 0 0 0 1px var(--status-error-border); }",
    ".form-affix > .form-input, .form-affix > .form-select { min-width: 0; background-color: transparent; box-shadow: none; }",
    ".form-unit { padding-right: 11px; color: var(--text-muted); font-size: var(--type-control); pointer-events: none; }"
  ].join("\n");
}
