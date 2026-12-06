/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * toasts.ts: The rules of the components layer for the toast host and its toasts: the one surface every kind draws on, the glyph that tells a toast's kind,
 * the spinner a toast standing for work under way draws in the glyph's place, the action and the close, and a toast's entrance and exit.
 */

import { TOAST_ACTION_CLASS, TOAST_BUSY_CLASS, TOAST_EXIT_CLASS, TOAST_SHOWN_CLASS } from "../../kit/components.shared.ts";
import { MEDIA } from "../widths.ts";
import { ON_LOGS } from "../pages/logs.ts";
import { glassRules } from "../glass.ts";

/* Every kind of toast draws on the dense glass a menu draws on, and tells its kind by the glyph at its start alone. The sheet draws the glyph from the kind's
 * class, so the message stays the toast's first node: the toast's ::before is the glyph's disc, in the kind's tint, and its ::after is the mark, centered over
 * the disc in the kind's text color, drawn by its own border or backgrounds. A success draws a tick, an error a cross, a warning an exclamation mark and an info
 * a neutral i on the quiet fill.
 */

// The toast's padding before its glyph, and the glyph's disc, whose center the mark stands on.
const GLYPH_START = 12;
const GLYPH_DISC = 24;

// The spinner a toast standing for work under way draws in the disc's place, centered in the room the disc would take.
const SPINNER = 15;

/**
 * How long a toast takes to slide in from the window's edge, and to slide out, in milliseconds.
 */
export const TOAST_SLIDE_MS = 300;

// The slide's length as the transitions write it.
const SLIDE = String(TOAST_SLIDE_MS) + "ms";

/**
 * A stroke across a mark's box at an angle, through the box's center and out to its corners.
 * @param angle - The angle of the gradient line the stroke crosses.
 * @returns The background layer.
 */
function stroke(angle: string): string {

  return "linear-gradient(" + angle + ", transparent calc(50% - 1px), currentColor calc(50% - 1px) calc(50% + 1px), transparent calc(50% + 1px))";
}

/**
 * A bar as wide as a mark's box, at its top or its bottom.
 * @param edge - The edge the bar stands at.
 * @param height - The bar's height, in pixels.
 * @returns The background layer.
 */
function bar(edge: "bottom" | "top", height: number): string {

  return "linear-gradient(currentColor, currentColor) " + edge + " / 100% " + String(height) + "px no-repeat";
}

// Each kind's glyph: the tint its disc takes, the color its mark takes, and the mark's box and how it is drawn.
const GLYPHS = {

  error: { disc: "var(--glyph-danger)", mark: "var(--status-error-text)", shape: "width: 10px; height: 10px; background: " + stroke("45deg") + ", " +
    stroke("-45deg") + ";" },
  info: { disc: "var(--surface-quiet)", mark: "var(--text-secondary)", shape: "width: 2px; height: 10px; background: " + bar("top", 2) + ", " + bar("bottom", 6) + ";" },

  // The tick is a box's left and lower borders turned a quarter back, raised a pixel so its weight sits on the disc's center, as a finished wizard step's is.
  success: { disc: "var(--glyph-success)", mark: "var(--status-success-text)", shape: "width: 8px; height: 4px; border: solid; border-width: 0 0 2px 2px; " +
    "translate: -50% calc(-50% - 1px); rotate: -45deg;" },
  warning: { disc: "var(--status-warning-bg)", mark: "var(--status-warning-text)", shape: "width: 2px; height: 10px; background: " + bar("top", 6) + ", " +
    bar("bottom", 2) + ";" }
} as const;

/**
 * Generates the rules of the toast host and its toasts.
 * @returns CSS rules as a string.
 */
export function generateToastStyles(): string {

  return [

    /* The host is a manual popover, so it stands in the browser's top layer, and the page moves it into the dialog it serves so its toasts stand above that dialog.
     * The browser's own popover box, its inset, margin, border, padding, background and scroll, is set aside so the host keeps its place under the bar at the
     * window's upper right, its toasts set against its right edge, and its text keeps its own alignment inside a dialog that centers its own. A closed popover
     * keeps the browser's hidden display, so the column is the open host's alone. The host takes no press, so the page around a toast stays live, and each toast
     * takes its own.
     */
    ".toast-container { position: fixed; inset: 72px 20px auto auto; margin: 0; border: none; padding: 0; background: none; overflow: visible; text-align: left; " +
      "flex-direction: column; align-items: flex-end; gap: 8px; pointer-events: none; }",
    ".toast-container:popover-open { display: flex; }",

    /* A toast is a row on the dense glass at the dialog radius: its glyph, its message, then its action and its close together at its end, the first of the two
     * taking the room the message leaves. While Logs shows a toast draws opaque, since the log viewer, dark in every mode, scrolls under it. A message keeps the
     * line breaks its caller writes. At a phone's width the host keeps the same gutter on its left, and a toast takes no least width, so no toast runs past the
     * window.
     */
    ".toast { position: relative; display: flex; align-items: center; gap: 10px; box-sizing: border-box; min-width: 280px; max-width: 440px; " +
      "padding: 9px 9px 9px " + String(GLYPH_START) + "px; border-radius: var(--radius-dialog); color: var(--text-primary); font-size: var(--type-control); " +
      "line-height: 1.4; white-space: pre-line; pointer-events: auto; transition: transform " + SLIDE + " ease-out, opacity " + SLIDE + " ease-out; }",
    glassRules({ fill: "dense", opaqueFor: ON_LOGS + " .toast", selector: ".toast", shape: "floating" }),
    MEDIA.phone + " { .toast-container { left: 20px; } .toast { min-width: 0; } }",
    ".toast > button:first-of-type { margin-left: auto; }",
    "." + TOAST_ACTION_CLASS + " { flex: none; }",

    // The glyph: the disc, then the mark centered over it, each kind drawing its own from its class.
    ".toast::before { content: \"\"; flex: none; width: " + String(GLYPH_DISC) + "px; height: " + String(GLYPH_DISC) + "px; border-radius: 50%; }",
    ".toast::after { content: \"\"; position: absolute; top: 50%; left: " + String(GLYPH_START + (GLYPH_DISC / 2)) + "px; translate: -50% -50%; }",
    ...Object.entries(GLYPHS).flatMap(([ kind, { disc, mark, shape } ]) => [ ".toast." + kind + "::before { background: " + disc + "; }",
      ".toast." + kind + "::after { color: " + mark + "; " + shape + " }" ]),

    // A toast standing for work under way draws the spinner in the disc's place, a ring of the quiet fill whose top arc turns in the accent, and no mark. The rules
    // follow the kinds' at the same specificity, so the spinner stands whatever the toast's kind.
    ".toast." + TOAST_BUSY_CLASS + "::before { box-sizing: border-box; width: " + String(SPINNER) + "px; height: " + String(SPINNER) + "px; " +
      "margin-inline: " + String((GLYPH_DISC - SPINNER) / 2) + "px; border: 2px solid var(--surface-quiet); border-top-color: var(--interactive-primary); " +
      "background: none; animation: spin 0.8s linear infinite; }",
    ".toast." + TOAST_BUSY_CLASS + "::after { content: none; }",

    /* A toast slides in from the window's edge with its fade, from a starting style it takes as it first draws, and a dismissed one slides out the same way, its
     * leaving mark setting that form with transitions easing in. A toast the host's move carried keeps its place with no second entrance, since the move draws it
     * anew from its starting style, and the leaving rule follows that rule, so a carried toast still slides out. The page removes a dismissed toast once its own
     * motion settles, and at once when it runs none, as under the state layer's guard for reduced motion, so no toast waits on a motion that never runs.
     */
    "@starting-style { .toast { transform: translateX(120%); opacity: 0; } }",
    ".toast." + TOAST_SHOWN_CLASS + " { transition: none; }",
    ".toast." + TOAST_EXIT_CLASS + " { transform: translateX(120%); opacity: 0; transition: transform " + SLIDE + " ease-in, opacity " + SLIDE + " ease-in; }"
  ].join("\n");
}
