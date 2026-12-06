/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.shared.ts: The badge builder and its styles, which the server's markup and the page's stream table draw a badge through, the status chip builder
 * and its kinds, which the server's markup and the page's Profile Test draw a chip through and the stylesheet colors each kind from, the status dot builder,
 * which the server's health indicator, the status display and the log viewer draw a dot through, the button looks and the classes a button takes from its look,
 * which the server's dialog shell and the page's question and toast buttons write, the dialog shell's names, its close and content classes and a wizard's
 * steps, roles and step markers, which the server's dialog shell writes, the page's dialog stack, question and wizard controller read and the stylesheet styles,
 * the attribute that names a dialog's Escape control, which the server's markup writes and the page's dialog stack reads, the class that marks a dialog's
 * entrance, which the page's dialog stack writes and the stylesheet reads, the sizes a dialog names, which the server's dialog shell writes and the stylesheet
 * reads, the kinds of a toast, which the page's toasts and the server's login check view name, the toast host's id, which the server renders the host by and
 * the page's toasts find it by, and the class of a toast's action button and the classes a toast carries for work under way, for its leave and for a move of the
 * toast host that carried it, which the page's toast writes and the stylesheet reads, and the service display span's class and attributes, which the server's
 * markup writes and the page's renderer reads, with the classes the renderer draws a service's icon, its name and the tile standing in for its icon with, which the
 * stylesheet sizes. The channel display stands beside them, the builder of a channel's logo and name, which the channel table's name cell, drawn by the server's rows and
 * the page's late logos, and the page's status display and Browse list draw through, with its image writer, its name span writer and the fallback's marker, which the
 * page's service icons and its image fallback read as well. It also holds the tri-state rule a box counting its members is drawn by, which the server's bulk toggles and
 * debug groups and the page's kit read, the attribute that marks a box to start indeterminate, which the server's debug page and the page's Browse list write and the
 * page's kit reads, and the classes of a changed field's dot and reset button, which the server's settings and channel forms and the page's settings fields and channel
 * editor write or read and the stylesheet styles. It names the class of the tooltip a touch screen shows under an icon button too, which the page's kit gives the
 * one tooltip it appends and the stylesheet places and draws.
 */

import { escapeHtml, html, serializeAttrs } from "../../utils/rules/markup.shared.ts";
import { ACTION_ATTRIBUTES } from "./clientActions.shared.ts";
import { HEALTH_ATTRIBUTE } from "./theme.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import { safeUrl } from "../../utils/rules/webUrl.shared.ts";

/**
 * The service display span's names: its class and the attributes serviceDisplaySpan writes on the server, the service's domain and configured icon its icon is
 * drawn from and the flags for the small size and for the icon alone, which the page's renderer reads as it draws each span, and by whose class the stylesheet
 * lays the span out.
 */
export const SERVICE_DISPLAY = {

  attributes: { domain: "data-domain", iconUrl: "data-icon-url", logoOnly: "data-logo-only", small: "data-sm" },
  className: "provider-display"
} as const;

/**
 * The classes the page's renderer draws a service's icon and its name with, at the standard size and at the small one, which the stylesheet sizes.
 */
export const SERVICE_ICON_CLASSES = {

  regular: { icon: "provider-icon", text: "provider-icon-text" },
  small: { icon: "provider-icon-sm", text: "provider-icon-text-sm" }
} as const;

/**
 * The class of the tile the page's renderer draws a service's initial in where no icon can show, which the stylesheet draws in an icon's box.
 */
export const SERVICE_ICON_TILE_CLASS = "provider-icon-tile";

/* The channel display and the writers it draws through, its image and its name span, which the page's service icons draw through as well. Each renderer escapes
 * the name once, through the shared escaper, and reuses it for the text and the title and alt attributes, so a caller passes the raw name and this is the one
 * escape of a channel's or a service's name wherever these writers draw it: the server's channel rows, the status display and the Browse wizard among them. A
 * URL written into an attribute that loads it is vetted for its scheme first and escaped after, escapeHtml(safeUrl(url)). A channel's classes are markup each
 * caller builds once from its class words, so they join as they stand and a draw escapes nothing more for them.
 *
 * Every image these writers draw carries the fallback's marker, which the page's image fallback reads, so the markup holds no handler of its own and an image
 * the server draws into a row runs through the same fallback as one the page draws.
 */

/**
 * How a channel or service is drawn: its image with its name hidden as the image's fallback, its image and its name side by side, or its name alone.
 */
export type DisplayMode = "both" | "logo" | "text";

/**
 * The channel channelDisplayHtml draws, and how.
 */
export interface ChannelDisplayOptions {

  // The image's class.
  readonly logoClass: Markup;

  // The logo's URL, or empty for none.
  readonly logoUrl: string;

  // How the channel is drawn, logo when absent.
  readonly mode?: DisplayMode;

  // The channel's name.
  readonly name: string;

  // The name's class.
  readonly textClass: Markup;
}

/**
 * What markedImage writes on the image.
 */
export interface MarkedImageOptions {

  // The image's alternative text, empty for an image a visible name stands beside.
  readonly alt: Markup;

  // The addresses the fallback tries after the source, pipe-separated, absent for none.
  readonly fallbacks?: Markup;

  // The image's class.
  readonly imageClass: Markup;

  // Loads the image when it nears the view rather than at once.
  readonly lazy?: boolean;

  // The image's source.
  readonly src: Markup;

  // The image's title.
  readonly title: Markup;
}

/**
 * The attribute marking an image the page's fallback runs when it fails to load.
 */
export const IMAGE_FALLBACK_ATTRIBUTE = "data-img-fallback";

/**
 * Writes the image a renderer draws, marked for the fallback, so a failed load runs through it.
 * @param options - What the image carries.
 * @returns The image's markup.
 */
export function markedImage({ alt, fallbacks, imageClass, lazy = false, src, title }: MarkedImageOptions): Markup {

  return html("<img ", lazy ? "loading=\"lazy\" " : "", "src=\"", src, "\" class=\"", imageClass, "\" alt=\"", alt, "\" title=\"", title, "\"",
    (fallbacks === undefined) ? "" : html(" data-fallbacks=\"", fallbacks, "\""), " ", IMAGE_FALLBACK_ATTRIBUTE, ">");
}

/**
 * Writes a drawn name, hidden for the name logo mode keeps as its image's fallback, which the fallback reveals once the image fails.
 * @param textClass - The name's class.
 * @param safeName - The name, escaped.
 * @param hidden - Whether the name starts hidden, false when absent.
 * @returns The name's markup.
 */
export function displayNameSpan(textClass: Markup, safeName: Markup, hidden = false): Markup {

  return html("<span class=\"", textClass, "\"", hidden ? " hidden" : "", ">", safeName, "</span>");
}

/**
 * Draws a channel's logo and name. Logo mode, the default, shows the logo with the name hidden as the image's fallback; both shows the logo and the name side by
 * side, the image hidden when it fails; and text, or no logo, shows the name alone.
 * @param options - The channel and how it is drawn.
 * @returns The markup.
 */
export function channelDisplayHtml({ logoClass, logoUrl, mode = "logo", name, textClass }: ChannelDisplayOptions): Markup {

  const safeName = escapeHtml(name);

  if((mode === "text") || !logoUrl) {

    return displayNameSpan(textClass, safeName);
  }

  const safeLogo = escapeHtml(safeUrl(logoUrl));

  if(mode === "both") {

    return html(markedImage({ alt: html(), imageClass: logoClass, src: safeLogo, title: safeName }), displayNameSpan(textClass, safeName));
  }

  return html(markedImage({ alt: safeName, imageClass: logoClass, src: safeLogo, title: safeName }), displayNameSpan(textClass, safeName, true));
}

/**
 * Button variant for styling: the look the button draws in, the secondary variant drawing as the plain look and the success variant as the primary look.
 */
export type ButtonVariant = "danger" | "primary" | "quiet" | "secondary" | "success" | "tinted";

/**
 * Button size for styling.
 */
export type ButtonSize = "md" | "sm";

/**
 * Reads the classes a button takes from its look and its size, which the stylesheet draws it by.
 * @param variant - The button's look.
 * @param size - The button's size, md when absent.
 * @returns The button's classes.
 */
export function buttonClass(variant: ButtonVariant, size: ButtonSize = "md"): string {

  return "btn btn-" + variant + ((size === "sm") ? " btn-sm" : "");
}

/**
 * The class of the dialog shell's X, which the dialog's Escape presses, and which a wizard's controller wires to its close and a question asked over the dialog
 * gives the focus back to.
 */
export const DIALOG_CLOSE_CLASS = "wizard-close";

/**
 * The class of the dialog shell's content area, where the dialog stack looks first for a shown dialog's first focus.
 */
export const DIALOG_CONTENT_CLASS = "wizard-content";

/**
 * A wizard's navigation role, which a footer button of its shell carries in WIZARD_ROLE_ATTRIBUTE and its controller runs on a press.
 */
export type WizardRole = "back" | "close" | "next";

/**
 * The attribute a wizard shell's footer button names its navigation role in.
 */
export const WIZARD_ROLE_ATTRIBUTE = "data-wizard-role";

/**
 * The class of a wizard shell's step marker, which the controller finds the wizard's steps by.
 */
export const WIZARD_STEP_CLASS = "wizard-step";

/**
 * The attribute a wizard shell's step marker names its step's number in, counting from one.
 */
export const WIZARD_STEP_ATTRIBUTE = "data-step";

/**
 * Reads the id of a wizard shell's steps container for a wizard that names none of its own.
 * @param modalId - The wizard's dialog id.
 * @returns The steps container's id.
 */
export function wizardStepsId(modalId: string): string {

  return modalId + "-steps";
}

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
 * The kind of a toast, which its class, its announcement's priority and its dismissal follow.
 */
export type ToastType = "error" | "info" | "success" | "warning";

/**
 * The id of the toast host, the one container every toast on the page shows in.
 */
export const TOAST_HOST_ID = "toast-container";

/**
 * The class of the inline button a toast offers between its message and its close button.
 */
export const TOAST_ACTION_CLASS = "toast-action";

/**
 * The class a toast standing for work under way carries beside its kind's, so the stylesheet draws the spinner in place of its kind's glyph.
 */
export const TOAST_BUSY_CLASS = "toast-busy";

/**
 * The class a dismissed toast carries while it leaves, so the stylesheet slides it out, and a second dismissal or a press on its action reads it as leaving.
 */
export const TOAST_EXIT_CLASS = "toast-exit";

/**
 * The class a toast standing as the toast host moves takes, so the stylesheet keeps it in place with no second entrance.
 */
export const TOAST_SHOWN_CLASS = "toast-shown";

/**
 * A tri-state box's count: how many of the members it stands for count, and how many it counts out of.
 */
export interface CheckboxCount {

  readonly enabled: number;
  readonly total: number;
}

/**
 * A tri-state box's state, as its checked and indeterminate properties hold it.
 */
export interface CheckboxState {

  readonly checked: boolean;
  readonly indeterminate: boolean;
}

/**
 * Reads a tri-state box's state from its count: checked when every member of a nonzero total counts, and indeterminate when some but not all do, so a box that
 * counts out of nothing reads neither.
 * @param count - The box's count.
 * @returns The box's state.
 */
export function checkboxState({ enabled, total }: CheckboxCount): CheckboxState {

  return { checked: (total > 0) && (enabled === total), indeterminate: (enabled > 0) && (enabled < total) };
}

/**
 * The attribute that marks a box to start indeterminate. A box's indeterminate state is a property that no HTML attribute sets, so markup drawing a box partly
 * checked marks it, and the page sets the state on each marked box once the markup stands.
 */
export const INDETERMINATE_ATTRIBUTE = "data-indeterminate";

/**
 * The class of the dot before a field's label that marks the field changed from its default.
 */
export const MODIFIED_DOT_CLASS = "modified-dot";

/**
 * The class of the button ahead of a changed field's control that puts the field back to its default.
 */
export const RESET_BUTTON_CLASS = "btn-reset";

/**
 * The class of the tooltip a touch screen shows under an icon button, naming it, which the page's kit gives the one tooltip it appends to the body and the
 * stylesheet places and draws.
 */
export const TOUCH_TOOLTIP_CLASS = "btn-icon-tooltip";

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
    [ACTION_ATTRIBUTES.click]: action,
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
