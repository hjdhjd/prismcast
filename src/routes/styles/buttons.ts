/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * buttons.ts: The rules of the components layer for buttons: the button looks, a button holding an icon beside its label, the round icon button in each of
 * its kinds, a row of icon buttons with the tooltip a touch screen shows over one, and the button drawn as link text.
 */
import { DIALOG_CLOSE_CLASS, RESET_BUTTON_CLASS } from "../components.shared.ts";

/* A button draws in one of a few looks, each a class beside btn: the primary look a solid accent fill, the plain look the quiet fill, the danger look a solid red,
 * the tinted look the accent's tint and the quiet look its accent text alone. The secondary class draws as the plain look and the success class as the primary
 * look, so the classes the markup carries stand while the looks narrow to the drawn set. A solid fill's label takes the inverse text, which reads on it in each
 * mode, and a look without a solid fill darkens under the pointer by a wash of the quiet fill laid over its own background, so one rule serves each of them.
 */

// Every kind of round icon button: a row's icon buttons, a field's reset, a dialog's X and the Profile Reference panel's, a toast's close and the theme control.
const ROUND_BUTTONS = [ ".btn-icon", "." + RESET_BUTTON_CLASS, "." + DIALOG_CLOSE_CLASS, ".profile-reference-close", ".toast-close", ".theme-toggle" ];

/**
 * The size of a row's icon button, and of the space one holds in a row of them, which the channel table's figures for its rows read too.
 */
export const ICON_BUTTON_SIZE = "28px";

/**
 * Generates the rules of the buttons, the icon buttons and the button drawn as link text.
 * @returns CSS rules as a string.
 */
export function generateButtonStyles(): string {

  return [

    // A button takes the page's font at the control step and its line on one line, its corners the button radius.
    ".btn { padding: 7px 14px; border: none; border-radius: var(--radius-md); font: inherit; font-size: var(--type-control); font-weight: 600; white-space: nowrap; " +
      "cursor: pointer; transition: background-color 0.2s; }",
    ".btn-sm { padding: 4px 10px; font-size: var(--type-hint); }",
    ".btn-primary, .btn-success { background: var(--interactive-primary); color: var(--text-inverse); }",
    ".btn-primary:hover, .btn-success:hover { background: var(--interactive-primary-hover); }",
    ".btn-danger { background: var(--interactive-danger); color: var(--text-inverse); }",
    ".btn-danger:hover { background: var(--interactive-danger-hover); }",
    ".btn-secondary { background: var(--surface-quiet); color: var(--text-primary); }",
    ".btn-tinted { background: var(--surface-accent); color: var(--interactive-primary); }",
    ".btn-quiet { padding-inline: 8px; background: none; color: var(--interactive-primary); }",
    ".btn-secondary:hover, .btn-tinted:hover, .btn-quiet:hover { background-image: linear-gradient(var(--surface-quiet), var(--surface-quiet)); }",
    ".btn:disabled { opacity: 0.45; cursor: not-allowed; }",

    // A link drawn as a button reads as a button, so it never underlines on hover. The rule outranks the base layer's link hover because its layer comes later.
    "a.btn:hover { text-decoration: none; }",

    // A button holding an icon beside its label, a toolbar's and the Services link's, keeps the two on one line, the icon at its own size.
    ".toolbar-icon-btn { display: inline-flex; align-items: center; gap: 6px; }",
    ".toolbar-icon-btn svg { flex-shrink: 0; }",

    // A button whose act is under way takes no second press and trails an ellipsis.
    ".btn.loading { opacity: 0.7; pointer-events: none; }",
    ".btn.loading::after { content: \"...\"; }",

    /* The round icon button is a circle around its icon or its glyph, centered in it, in the secondary text color and washed by the quiet fill under the pointer.
     * Each kind takes it at a size of its own. A kind holding a glyph, the reset's arrow or an X, sets it at the body step on one line and keeps its size in a row
     * that runs short of room, an X in the page's font, and a row's icon buttons, the reset and the theme control ease their wash under the pointer.
     */
    ROUND_BUTTONS.join(", ") + " { display: inline-grid; place-items: center; padding: 0; border: none; border-radius: 50%; background: none; " +
      "color: var(--text-secondary); cursor: pointer; }",
    ROUND_BUTTONS.map((kind) => kind + ":hover").join(", ") + " { background: var(--surface-quiet); }",
    "." + DIALOG_CLOSE_CLASS + ", .profile-reference-close, .toast-close { font-family: inherit; font-weight: inherit; }",
    "." + RESET_BUTTON_CLASS + ", ." + DIALOG_CLOSE_CLASS + ", .profile-reference-close, .toast-close { flex: none; font-size: var(--type-body); line-height: 1; }",
    ".btn-icon, .theme-toggle { transition: color 0.15s, background-color 0.15s; }",
    "." + RESET_BUTTON_CLASS + " { transition: background-color 0.15s; }",
    ".toast-close { width: 26px; height: 26px; }",
    ".btn-icon { width: " + ICON_BUTTON_SIZE + "; height: " + ICON_BUTTON_SIZE + "; }",
    "." + RESET_BUTTON_CLASS + " { width: 30px; height: 30px; margin: 0; }",
    "." + DIALOG_CLOSE_CLASS + ", .profile-reference-close, .theme-toggle { width: 32px; height: 32px; }",
    "." + DIALOG_CLOSE_CLASS + ":hover, .profile-reference-close:hover, .toast-close:hover, .theme-toggle:hover { color: var(--text-primary); }",
    "." + RESET_BUTTON_CLASS + ":hover { color: var(--interactive-primary); }",

    // A row of icon buttons, a channel's acts or a service's, set close together on one line.
    ".btn-group { display: flex; gap: 6px; }",

    /* A login or last tune icon takes the color of its state, healthy or needing attention, and each kind of icon button takes the color of its act under the
     * pointer, a needing-attention login icon keeping its own there.
     */
    ".btn-icon.health-success { color: var(--stream-healthy); }",
    ".btn-icon.health-failed { color: var(--stream-recovering); }",
    ".btn-icon-edit:hover, .btn-icon-login:hover, .btn-icon-more:hover { color: var(--interactive-primary); }",
    ".btn-icon-delete:hover { color: var(--interactive-danger); }",
    ".btn-icon-login.health-failed:hover { color: var(--stream-recovering); }",

    /* An icon button's name shows over it on a touch screen, whose browser draws no hover text, as a manual popover the page appends to the body and shows in the
     * top layer at each hover, so it stands above a dialog or a menu opened since, placed by the page at the button's center, which its own translation centers it
     * on. The browser's own popover inset, margin and border are set aside, so it keeps that place and its look, and it fades in quickly and out slowly.
     */
    ".btn-icon-tooltip { position: absolute; inset: auto; margin: 0; border: none; padding: 4px 8px; border-radius: var(--radius-sm); " +
      "background: var(--surface-overlay); color: var(--text-primary); font-size: var(--type-hint); white-space: nowrap; pointer-events: none; opacity: 0; " +
      "transform: translateX(-50%); transition: opacity 0.5s; box-shadow: 0 2px 6px var(--shadow-raised); }",
    ".btn-icon-tooltip.visible { opacity: 1; transition: opacity 0.1s; }",

    // The space an icon button holds in a row of them where the row has no such act, so the acts after it keep their columns.
    ".btn-icon-placeholder { display: inline-block; width: " + ICON_BUTTON_SIZE + "; height: " + ICON_BUTTON_SIZE + "; }",

    // A button drawn as link text, for an act that reads as a link in the line around it. It carries the look alone, so each place that takes it states its own
    // size and spacing in a rule of its own.
    ".btn-link { background: none; border: none; color: var(--interactive-primary); cursor: pointer; }",
    ".btn-link:hover { text-decoration: underline; }"
  ].join("\n");
}
