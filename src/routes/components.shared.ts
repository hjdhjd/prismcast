/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.shared.ts: The badge builder and its styles, which the server's markup and the page's stream table draw a badge through, and the attribute that
 * names a dialog's Escape control, which the server's markup writes and the page's dialog stack reads.
 */
import { escapeHtml, serializeAttrs } from "../utils/markup.shared.ts";

/**
 * The attribute that marks the control a dialog's Escape presses: the shell's X, or the button of a dialog with no X that says what Escape means. A dialog that
 * marks none keeps Escape to itself.
 */
export const DIALOG_ESCAPE_ATTRIBUTE = "data-dialog-escape";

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

  // The click action dispatched via the project-wide action dispatcher, emitted as a data-click-action attribute as ButtonOptions.action is. Omit when the badge
  // has no click behavior.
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
 * Generates a badge HTML element. The attribute set is serialized through serializeAttrs, as generateButton's is, so escaping and the omission of an absent
 * attribute live in one place, and the status display's stream table draws its badges through this same builder.
 *
 * A badge carrying a click action is a button of type button, so the keyboard reaches it and a press runs its action, and one without is a span. The element
 * follows from the action alone.
 * @param label - The badge label text.
 * @param options - Badge configuration options.
 * @returns HTML string for the badge.
 */
export function generateBadge(label: string, options: BadgeOptions): string {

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

  return "<" + element + serializeAttrs(attributes) + ">" + escapeHtml(label) + "</" + element + ">";
}
