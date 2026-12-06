/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * buttons.ts: The rules of the components layer for buttons: the button looks, a button holding an icon beside its label, the round icon button in each of
 * its kinds, a row of icon buttons with the tooltip a touch screen shows under one, placed against its button at the menus' distance, and the button drawn as
 * link text.
 */

import { DIALOG_CLOSE_CLASS, RESET_BUTTON_CLASS, TOUCH_TOOLTIP_CLASS } from "../../kit/components.shared.ts";
import { HOVER_WASH } from "../base.ts";
import { MENU_GAP } from "./menus.ts";

/* A button draws in one of a few looks, each a class beside btn: the primary look a solid accent fill, the plain look the quiet fill, the danger look a solid red,
 * the tinted look the accent's tint and the quiet look its accent text alone. The secondary class draws as the plain look and the success class as the primary
 * look, so the classes the markup carries stand while the looks narrow to the drawn set. A solid fill's label takes the inverse text, which reads on it in each
 * mode, and a look without a solid fill darkens under the pointer by the hover wash, so one rule serves each of them. A look takes its hover on an enabled
 * button alone, so a disabled one draws under the pointer as it does with the pointer away, and a link drawn as a button, which is never disabled, keeps its
 * hover.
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

  const tooltip = "." + TOUCH_TOOLTIP_CLASS;

  return [

    // A button takes the page's font at the control step and its line on one line, its corners the button radius.
    ".btn { padding: 7px 14px; border: none; border-radius: var(--radius-md); font: inherit; font-size: var(--type-control); font-weight: 600; white-space: nowrap; " +
      "cursor: pointer; transition: background-color 0.2s; }",
    ".btn-sm { padding: 4px 10px; font-size: var(--type-hint); }",
    ".btn-primary, .btn-success { background: var(--interactive-primary); color: var(--text-inverse); }",
    ".btn-primary:not(:disabled):hover, .btn-success:not(:disabled):hover { background: var(--interactive-primary-hover); }",
    ".btn-danger { background: var(--interactive-danger); color: var(--text-inverse); }",
    ".btn-danger:not(:disabled):hover { background: var(--interactive-danger-hover); }",
    ".btn-secondary { background: var(--surface-quiet); color: var(--text-primary); }",
    ".btn-tinted { background: var(--surface-accent); color: var(--text-accent); }",
    ".btn-quiet { padding-inline: 8px; background: none; color: var(--text-accent); }",
    ".btn-secondary:not(:disabled):hover, .btn-tinted:not(:disabled):hover, .btn-quiet:not(:disabled):hover { " + HOVER_WASH + " }",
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
    "." + RESET_BUTTON_CLASS + ":hover { color: var(--text-accent); }",

    // A row of icon buttons, a channel's acts or a service's, set close together on one line.
    ".btn-group { display: flex; gap: 6px; }",

    /* A login or last tune icon takes the icon color of its state, healthy or needing attention, and each kind of icon button takes the text color of its act
     * under the pointer, a needing-attention login icon keeping its own there.
     */
    ".btn-icon.health-success { color: var(--icon-healthy); }",
    ".btn-icon.health-failed { color: var(--icon-attention); }",
    ".btn-icon-edit:hover, .btn-icon-login:hover, .btn-icon-more:hover { color: var(--text-accent); }",
    ".btn-icon-delete:hover { color: var(--text-danger); }",
    ".btn-icon-login.health-failed:hover { color: var(--icon-attention); }",

    /* An icon button's name shows under it on a touch screen, whose browser draws no hover text, as the manual popover the kit appends to the body and shows in
     * the top layer at each hover, above a dialog or a menu opened since. It keeps the browser's fixed positioning for a popover and stands against the button the
     * kit shows it from, placed through position-area, since a popover takes that button as its anchor only while position-area is set: under the button and
     * centered on it at the menus' distance, so it stands off its button as a menu does, flipped above where the room below is short, held inside the window's
     * edges, and drawn nowhere while its button is gone or hidden. Placed against the window, it adds nothing to the page's scrollable size. It takes no pointer,
     * so a press meant for the control under it reaches that control. The browser's own popover inset, margin and border are set aside, and its open state alone
     * decides whether it shows: it fades in quickly from its starting style, and out slowly where the browser keeps it in the top layer as it fades, while a
     * browser without overlay hides it at once rather than fade it outside the top layer.
     */
    tooltip + " { inset: auto; margin: " + String(MENU_GAP) + "px 0 0; position-area: bottom; position-try-fallbacks: flip-block; " +
      "position-visibility: anchor-valid anchor-visible; border: none; padding: 4px 8px; border-radius: var(--radius-sm); background: var(--surface-overlay); " +
      "color: var(--text-primary); font-size: var(--type-hint); white-space: nowrap; pointer-events: none; box-shadow: 0 2px 6px var(--shadow-raised); opacity: 0; }",
    tooltip + ":popover-open { opacity: 1; transition: opacity 0.1s; }",
    "@starting-style { " + tooltip + ":popover-open { opacity: 0; } }",
    "@supports (overlay: auto) { " + tooltip + " { transition: opacity 0.5s, display 0.5s allow-discrete, overlay 0.5s allow-discrete; } }",

    // The space an icon button holds in a row of them where the row has no such act, so the acts after it keep their columns.
    ".btn-icon-placeholder { display: inline-block; width: " + ICON_BUTTON_SIZE + "; height: " + ICON_BUTTON_SIZE + "; }",

    // A button drawn as link text, for an act that reads as a link in the line around it. It carries the look alone, so each place that takes it states its own
    // size and spacing in a rule of its own.
    ".btn-link { background: none; border: none; color: var(--text-accent); cursor: pointer; }",
    ".btn-link:hover { text-decoration: underline; }"
  ].join("\n");
}
