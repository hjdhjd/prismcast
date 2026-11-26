/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cards.ts: The rules of the components layer for the card, the login row, the notes a status box draws as, a hint beneath a paragraph, and the empty states.
 */

// The status boxes, each a note band named for the theme's status family it draws in.
const NOTE_KINDS = [ "error", "success", "warning" ] as const;

/**
 * The selector of a status box of one kind. A status box shares its class with a toast of its kind and with a field a check refused, so the selector names the
 * box's own element, a div, and steps past a toast, and no rule of a note reaches a toast or a refused field.
 * @param kind - The box's kind.
 * @returns The selector.
 */
function noteOf(kind: string): string {

  return "div." + kind + ":not(.toast)";
}

/**
 * Generates the rules of the card, the login row, the notes, a hint beneath a paragraph and the empty states.
 * @returns CSS rules as a string.
 */
export function generateCardStyles(): string {

  return [

    /* A card is the card surface ringed by the hairline over a near shade and a far one, at the card radius, which clips what the card holds. A surface joins it
     * by the card class wherever its own rule would otherwise restate the look, or by its own name here where its markup is held whole: the channel table's
     * scroll box and a reference table's, which each scroll what they hold rather than clipping it, the log viewer, which scrolls its lines too and takes the
     * card's corners and ring on the dark surface its own rule gives it, and the Overview's login lines while they hold a line.
     */
    ".card { overflow: hidden; }",
    ".card, .channel-table-wrapper, .table-scroll, .log-viewer, #login-alert-lines:not(:empty) { border-radius: var(--radius-card); " +
      "box-shadow: 0 0 0 1px var(--border-hairline), 0 1px 2px var(--shadow-card-near), 0 6px 20px var(--shadow-card-far); }",
    ".card, .channel-table-wrapper, .table-scroll, #login-alert-lines:not(:empty) { background: var(--surface-card); }",

    // A login row, which the bar's login menu, the Overview's lines and a source panel each draw: the service, its words and its buttons on one line.
    ".login-alert-row { display: flex; align-items: center; gap: 12px; padding: 6px 12px; font-size: var(--type-control); white-space: nowrap; }",
    ".login-alert-service { color: var(--text-primary); font-weight: 600; }",
    ".login-alert-actions { display: inline-flex; gap: 6px; margin-left: auto; }",
    ".login-alert-words { color: var(--text-secondary); }",

    // A note is a band in its status family's fill and text, at the card radius, its title bold above what it says.
    NOTE_KINDS.map((kind) => noteOf(kind)).join(", ") + " { margin: 0 0 16px; padding: 14px 16px; border-radius: var(--radius-card); font-size: var(--type-row); }",
    ...NOTE_KINDS.map((kind) => noteOf(kind) + " { background: var(--status-" + kind + "-bg); color: var(--status-" + kind + "-text); }"),
    ".error-title, .warning-title { margin-bottom: 4px; font-weight: 600; }",

    // A hint beneath a paragraph, the Tip of a subtab's lede among them, in the secondary text at the control step.
    ".description-hint { margin-top: 4px; color: var(--text-secondary); font-size: var(--type-control); }",

    // An empty state says in the secondary text at the body step what is missing, and beneath it in the muted text at the control step what fills it, centered.
    ".empty-state, .wizard-empty { padding: 34px 20px; color: var(--text-muted); font-size: var(--type-control); text-align: center; }",
    ".empty-state-title, .wizard-empty-title { margin: 0 0 4px; color: var(--text-secondary); font-size: var(--type-body); }",
    ".empty-state-text { max-width: 500px; margin: 0 auto; color: var(--text-muted); font-size: var(--type-control); }"
  ].join("\n");
}
