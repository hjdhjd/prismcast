/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.shared.ts: The badge builder and its styles, which the server's markup and the page's stream table draw a badge through, the status chip builder
 * and its kinds, which the server's markup and the page's Profile Test draw a chip through and the stylesheet colors each kind from, the status dot builder,
 * which the server's health indicator, the status display and the log viewer draw a dot through, the attribute that names a dialog's Escape control, which the
 * server's markup writes and the page's dialog stack reads, the class that marks a dialog's entrance, which the page's dialog stack writes and the stylesheet
 * reads, the sizes a dialog names, which the server's dialog shell writes and the stylesheet reads, and the classes a toast carries for work under way, for its
 * leave and for a move of the toast host that carried it, which the page's toast writes and the stylesheet reads.
 */
import { escapeHtml, html, serializeAttrs } from "../utils/markup.shared.ts";
import { HEALTH_ATTRIBUTE } from "./theme.shared.ts";
import type { Markup } from "../utils/markup.shared.ts";

/**
 * The class the dialog stack gives a dialog it shows as an entrance, one that was not showing, so the stylesheet fades it in. A dialog the stack closes and shows
 * again only to keep its order goes without, since it never left the screen.
 */
export const DIALOG_ENTRANCE_CLASS = "dialog-entrance";

/**
 * The attribute that marks the control a dialog's Escape presses: the shell's X, or the button of a dialog with no X that says what Escape means. A dialog that
 * marks none keeps Escape to itself.
 */
export const DIALOG_ESCAPE_ATTRIBUTE = "data-dialog-escape";

/**
 * The attribute that names a dialog's size, written after the dialog's class.
 */
export const DIALOG_SIZE_ATTRIBUTE = "data-dialog-size";

/**
 * The sizes a dialog may name, each with the width the stylesheet gives the dialog's box in place of the width a dialog naming no size takes: small for a
 * question, which reads as one sentence, and wide for a dialog holding a table of rows or a form laid out in columns. The sheet's max-width on the box still caps each
 * against the window.
 */
export const DIALOG_SIZES = {

  small: "400px",
  wide: "700px"
} as const;

/**
 * A dialog's size, one of DIALOG_SIZES.
 */
export type DialogSize = keyof typeof DIALOG_SIZES;

/**
 * The class a toast standing for work under way carries beside its kind's, so the stylesheet draws the spinner in place of its kind's glyph.
 */
export const TOAST_BUSY_CLASS = "toast-busy";

/**
 * The class a dismissed toast carries while it leaves, so the stylesheet slides it out, and a second dismissal or an Undo's second press reads it as leaving.
 */
export const TOAST_EXIT_CLASS = "toast-exit";

/**
 * The class a toast standing as the toast host moves takes, so the stylesheet keeps it in place with no second entrance.
 */
export const TOAST_SHOWN_CLASS = "toast-shown";

/**
 * The badge styles. Every badge the page draws takes one of these styles, and each variant's stylesheet rule and its color tokens derive from this tuple, so a
 * variant added here is styled by the rule the stylesheet maps from it and owes its tokens in the theme.
 */
export const BADGE_VARIANTS = [ "env", "flag", "next-stream", "restart", "tag" ] as const;

/**
 * Badge variant for styling, derived from BADGE_VARIANTS.
 */
export type BadgeVariant = typeof BADGE_VARIANTS[number];

/**
 * Options for badge generation.
 */
export interface BadgeOptions {

  // The click action dispatched via the project-wide action dispatcher, emitted as a data-click-action attribute. Omit when the badge has no click behavior.
  action?: string;

  // Additional CSS classes, emitted after the badge's own classes.
  className?: string;

  // Per-badge data-* attributes, keyed by attribute names without the "data-" prefix and emitted as given, as WizardModalOptions.dataAttributes is. A click
  // handler reads them through the element's dataset.
  dataAttributes?: Readonly<Record<string, string>>;

  // The tooltip text.
  title?: string;

  // The badge style.
  variant: BadgeVariant;
}

/**
 * Generates a badge HTML element. The attribute set is serialized through serializeAttrs, so escaping and the omission of an absent attribute live in one place,
 * and the status display's stream table draws its badges through this same builder.
 *
 * A badge carrying a click action is a button of type button, so the keyboard reaches it and a press runs its action, and one without is a span. The element
 * follows from the action alone.
 * @param label - The badge label text.
 * @param options - Badge configuration options.
 * @returns HTML string for the badge.
 */
export function generateBadge(label: string, options: BadgeOptions): Markup {

  const { action, className, dataAttributes = {}, title, variant } = options;
  const element = action ? "button" : "span";
  const attributes: Record<string, string | undefined> = {

    "class": "badge badge-" + variant + (className ? (" " + className) : ""),
    "data-click-action": action,
    title: title,
    type: action ? "button" : undefined
  };

  for(const [ name, value ] of Object.entries(dataAttributes)) {

    attributes["data-" + name] = value;
  }

  return html("<", element, serializeAttrs(attributes), ">", escapeHtml(label), "</", element, ">");
}

/**
 * The status chip's colored kinds, each named for the theme's status family whose fill and text it draws in. The stylesheet's rule for each kind maps from this
 * tuple, and a chip of none of them is the neutral kind, on the quiet fill.
 */
export const STATUS_CHIP_KINDS = [ "error", "success", "warning" ] as const;

/**
 * A status chip's colored kind, one of STATUS_CHIP_KINDS.
 */
export type StatusChipKind = typeof STATUS_CHIP_KINDS[number];

/**
 * A status chip: the state it says and the kind it is colored by what that state says, absent for the neutral kind.
 */
export interface StatusChip {

  // The chip's colored kind, absent for the neutral kind.
  readonly kind?: StatusChipKind;

  // The chip's words.
  readonly label: string;
}

/**
 * Generates a status chip, a pill that says a state in the colors of its kind.
 * @param chip - The chip.
 * @returns HTML string for the chip.
 */
export function generateStatusChip({ kind, label }: StatusChip): Markup {

  return html("<span", serializeAttrs({ "class": "status-chip" + (kind ? " status-chip-" + kind : "") }), ">", escapeHtml(label), "</span>");
}

/**
 * Generates a status dot: the dot's character in a span that names the health state it shows, from which the stylesheet colors it. A state the stylesheet holds
 * no color for, the page's own Connecting among them, draws in the dot's muted color, so a state the status stream adds still draws a dot.
 * @param health - The state the dot shows.
 * @returns HTML string for the dot.
 */
export function generateStatusDot(health: string): Markup {

  return html("<span class=\"status-dot\"", serializeAttrs({ [HEALTH_ATTRIBUTE]: health }), ">&#9679;</span>");
}
