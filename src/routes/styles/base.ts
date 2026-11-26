/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * base.ts: The rules of the base layer: the page's type and frame, its titles, its muted text, links and code, the field a copy writes through, the one focus
 * ring, and the one turn a spinner runs, with the declarations every layer's rule takes to turn text selection off.
 */
import { MEDIA } from "./widths.ts";

/**
 * The declarations that turn text selection off, for a rule whose text a double-click or a drag would otherwise select: the prefixed form, the one Safari reads,
 * then the plain one.
 */
export const NO_TEXT_SELECTION = "-webkit-user-select: none; user-select: none;";

/**
 * Generates the base layer's rules, which every page draws with ahead of its components and its surfaces.
 * @returns CSS rules as a string.
 */
export function generateBaseLayer(): string {

  return [

    // The page's frame and its type: the window's whole width on the sunken surface, which each page's own rules set its content inside. The root keeps the
    // browser's own size, so the body's size, a step of the type scale as every size after it is, follows the size a person sets.
    "body { margin: 0; background: var(--surface-sunken); color: var(--text-primary); " +
      "font-family: -apple-system, BlinkMacSystemFont, \"SF Pro Text\", \"Segoe UI\", Roboto, sans-serif; font-size: var(--type-body); line-height: 1.45; " +
      "-webkit-font-smoothing: antialiased; }",

    // Titles: a page's at the scale's largest step, and a section's or a dialog's at the title step.
    "h1 { color: var(--text-heading); font-size: var(--type-page); font-weight: 700; letter-spacing: -0.022em; line-height: 1.15; }",
    "h2, h3 { color: var(--text-heading-secondary); font-size: var(--type-title); font-weight: 650; letter-spacing: -0.01em; }",
    "h3 { margin-top: 25px; margin-bottom: 15px; }",

    // Text in the muted color, as a table cell's placeholder for a value it lacks reads.
    ".text-muted { color: var(--text-muted); }",

    // Links take the accent and underline on hover.
    "a { color: var(--interactive-primary); text-decoration: none; }",
    "a:hover { text-decoration: underline; }",

    // Code in the one mono stack: a span on the quiet fill at the mono text's step, and a block in its own scrolling box.
    "code { padding: 2px 7px; border-radius: var(--radius-sm); background: var(--surface-quiet); font-family: var(--font-mono); font-size: var(--type-hint); }",
    "pre { margin: 15px 0; padding: 15px; overflow-x: auto; border: 1px solid var(--border-default); border-radius: var(--radius-lg); background: var(--surface-pre); " +
      "font-family: var(--font-mono); font-size: var(--type-control); }",

    // The field a copy writes its text into where the Clipboard API is absent, held out of sight and out of the page's flow while the copy command reads it.
    ".clipboard-buffer { position: fixed; opacity: 0; }",

    // At a phone's width a long code span in running text breaks wherever it must to fit the screen, while code in a table cell stays whole, its table scrolling
    // inside its own box, because a path broken mid-segment reads worse than a table that scrolls.
    MEDIA.phone + " { code { overflow-wrap: anywhere; } td code { overflow-wrap: normal; } }",

    /* The one focus ring, which every control draws when the keyboard reaches it, outside its edge. A control whose container clips its overflow draws it inside
     * its edge, where the clip cannot cut it: a menu's item, which a tall menu scrolls and clips, a control in the channel table's header, a sortable header's
     * label among them, which the header or the table's scrolling box clips over a thin padding, an Advanced section's header, which its section clips, and the
     * editor's tabs, a grip and an anchor box, each set close among its neighbors.
     */
    ":focus-visible { outline: 2px solid var(--focus-ring); outline-offset: 2px; }",
    ":is(.dropdown-item, .section-header, .channel-editor-tab, .service-grip, .anchor-box):focus-visible, .channel-table th :focus-visible { outline-offset: -2px; }",

    // The one turn every spinner runs: the check for updates while a check is under way, a wizard's spinner and a toast's for work in progress.
    "@keyframes spin { from { transform: rotate(0deg); } to { transform: rotate(360deg); } }"
  ].join("\n");
}
