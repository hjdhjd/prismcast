/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dialogs.ts: The rules of the components layer for the one shell every dialog of the page is drawn in: its box and its entrance, its head with the title and the
 * X, its content, its error and its foot.
 */

import { DIALOG_CONTENT_CLASS, DIALOG_ENTRANCE_CLASS, DIALOG_SIZES, DIALOG_SIZE_ATTRIBUTE } from "../../kit/components.shared.ts";
import { ROW_SLIDE_EASING, ROW_SLIDE_MS } from "./rankedRows.shared.ts";
import { MEDIA } from "../widths.ts";

/* A dialog element is its own box on the floating surface at the dialog radius, ringed by the hairline over the lift's shadow, and its backdrop dims and softens
 * the page, which does not scroll under an open modal dialog. A closed dialog keeps the browser's hidden display, so the shell's column is an open dialog's alone.
 * The shell takes the default width, or the width of the size it names, never wider nor taller than the window less its gutters, and holds its head and its foot
 * while its content scrolls.
 *
 * The shell is a container its foot reads, so the foot follows the dialog's own width rather than the window's: in a dialog narrower than a wizard's default, as
 * every dialog is at a phone's width, a leading act such as Back takes a line of its own and the closing pair stays together beneath it on the right, and the
 * channel editor's own foot, which its form carries, wraps the same way.
 */

// The width of a dialog that names no size.
const DEFAULT_WIDTH = "520px";

/**
 * The dialog's gutter, in pixels: the room its head, its content and its error keep at each side, which a foot its content holds, the channel editor's, reaches
 * across to the dialog's edges.
 */
export const DIALOG_GUTTER = 22;

/**
 * The room the dialog's content keeps beneath what it holds, in pixels, which a foot its content holds reaches across to stand at the content's end.
 */
export const DIALOG_CONTENT_END = 20;

/**
 * The widest a dialog stands while it lays its pieces out for a narrow box: its foot wraps a leading act onto a line of its own, under the default width so a
 * wizard's foot holds one line on a wide window, and a surface's piece that stands beside another in a wider dialog stacks.
 */
export const NARROW_DIALOG_WIDTH = "480px";

/**
 * How long a dialog's entrance fade lasts, in milliseconds: the row slide's length, so the page keeps one short motion length.
 */
export const DIALOG_FADE_MS = ROW_SLIDE_MS;

/**
 * Generates the rules of the dialog shell.
 * @returns CSS rules as a string.
 */
export function generateDialogStyles(): string {

  return [

    "dialog { padding: 0; border: none; border-radius: var(--radius-dialog); background: var(--surface-overlay); color: inherit; " +
      "box-shadow: 0 0 0 1px var(--border-hairline), 0 24px 80px var(--shadow-lift); }",
    "dialog::backdrop { background: var(--surface-backdrop); backdrop-filter: blur(2px); }",
    ":root:has(dialog:modal) { overflow: hidden; }",

    /* A dialog the stack shows as an entrance fades in on its opacity alone, its backdrop with it, from a starting style the open dialog takes as it enters the
     * top layer, over the row slide's length and along its curve, a strong ease-out that shows most of the dialog within the first third of that time. Nothing
     * rises or scales, and no leave is drawn, since Safari takes a closing dialog off the screen at once. The fade adds no time to what a person does, because
     * the dialog takes its first focus and its first press as it opens, and a dialog the stack shows again only to keep its order carries no mark and stays
     * still. The guard for reduced motion leaves the fade standing, since it moves nothing.
     */
    "dialog." + DIALOG_ENTRANCE_CLASS + " { transition: opacity " + String(DIALOG_FADE_MS) + "ms " + ROW_SLIDE_EASING + "; }",
    "dialog." + DIALOG_ENTRANCE_CLASS + "::backdrop { transition: opacity " + String(DIALOG_FADE_MS) + "ms " + ROW_SLIDE_EASING + "; }",
    "@starting-style { dialog." + DIALOG_ENTRANCE_CLASS + "[open] { opacity: 0; } dialog." + DIALOG_ENTRANCE_CLASS + "[open]::backdrop { opacity: 0; } }",
    ".wizard-modal { box-sizing: border-box; width: " + DEFAULT_WIDTH + "; max-width: calc(100vw - 48px); max-height: calc(100dvh - 48px); " +
      "flex-direction: column; overflow: hidden; container-type: inline-size; }",
    ...Object.entries(DIALOG_SIZES).map(([ size, width ]) => ".wizard-modal[" + DIALOG_SIZE_ATTRIBUTE + "=\"" + size + "\"] { width: " + width + "; }"),
    ".wizard-modal[open] { display: flex; }",
    MEDIA.phone + " { .wizard-modal { max-width: calc(100vw - 20px); max-height: calc(100dvh - 20px); } }",

    // The head: the title at the title step, and the X at its end, which the buttons' rules draw as the round icon button. A head with a description wraps it
    // beneath the title across the head's width.
    ".wizard-header { display: flex; align-items: center; gap: 4px 12px; padding: 16px 14px 6px " + String(DIALOG_GUTTER) + "px; }",
    ".wizard-header-wrap { flex-wrap: wrap; }",
    ".wizard-header h3 { flex: 1; margin: 0; color: var(--text-heading); font-size: var(--type-title); font-weight: 650; letter-spacing: -0.01em; }",
    ".wizard-description { flex-basis: 100%; padding: 0 8px 4px 0; color: var(--text-secondary); font-size: var(--type-control); }",

    // The content scrolls between the head and the foot. A wizard's content keeps one height across its steps, and a dialog of one step takes its content's.
    "." + DIALOG_CONTENT_CLASS + " { flex: 1; min-height: 300px; overflow-y: auto; padding: 6px " + String(DIALOG_GUTTER) + "px " + String(DIALOG_CONTENT_END) + "px; " +
      "font-size: var(--type-row); }",
    ".wizard-content-compact { min-height: 0; }",
    "." + DIALOG_CONTENT_CLASS + " > :first-child { margin-top: 0; }",
    ".wizard-error { padding: 0 " + String(DIALOG_GUTTER) + "px 12px; color: var(--status-error-text); font-size: var(--type-control); }",

    // The foot: its leading acts, then the closing pair on the right, under a hairline.
    ".wizard-buttons { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 8px; padding: 12px 16px; border-top: 1px solid var(--border-hairline); }",
    ".wizard-buttons-right { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 8px; margin-left: auto; }",

    // A small dialog, as a question is, reads as one sentence under its title: its content in the secondary text and its foot with no hairline.
    ".wizard-modal[" + DIALOG_SIZE_ATTRIBUTE + "=\"small\"] .wizard-header { padding: 20px " + String(DIALOG_GUTTER) + "px 4px; }",
    ".wizard-modal[" + DIALOG_SIZE_ATTRIBUTE + "=\"small\"] ." + DIALOG_CONTENT_CLASS + " { padding-bottom: 8px; color: var(--text-secondary); }",
    ".wizard-modal[" + DIALOG_SIZE_ATTRIBUTE + "=\"small\"] .wizard-buttons { padding: 12px 16px 16px; border-top: none; }",

    // In a narrow dialog the closing pair takes a line of its own on the right, beneath a leading act where the foot shows one, and the editor's foot does the same.
    "@container (max-width: " + NARROW_DIALOG_WIDTH + ") { .wizard-buttons-right, .form-buttons-end { flex-basis: 100%; justify-content: flex-end; } }"
  ].join("\n");
}
