/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * boxes.ts: The rules of the components layer for the boxes every checkbox and radio draws, and the switch.
 */

/* Every checkbox and radio draws the page's own box in place of the browser's, so it takes the theme's colors in each mode: a card-colored square or circle ringed
 * in the strong border, filled with the accent once chosen, and a checkbox's mark drawn by the sheet, a tick while checked and a dash while some of what it stands
 * for is chosen, which the browser's indeterminate state names. A radio never reads the indeterminate state, which the browser gives every radio of a group none of
 * whose radios is chosen. The switch, below, the anchor toggle's box, which lies unseen over the anchor icon that shows its state, and the log level's radio,
 * which lies unseen over the segment that shows its choice, each draw a look of their own and take none of this.
 */

/**
 * The width and height of a box, which a surface that sets a box in a column of its own sizes that column by.
 */
export const BOX_SIZE = "18px";

// The checkboxes and the radios that draw the box, each written as one compound so a state can follow it.
const CHECKBOX = "input[type=\"checkbox\"]:not(.form-switch):not(.anchor-box)";
const RADIO = "input[type=\"radio\"]:not(.log-level-radio)";

/**
 * The selector of every box in a state.
 * @param state - The state's pseudo-classes, or nothing for every box.
 * @returns The selector.
 */
function boxesIn(state = ""): string {

  return CHECKBOX + state + ", " + RADIO + state;
}

/**
 * Generates the rules of the boxes and the switch.
 * @returns CSS rules as a string.
 */
export function generateBoxStyles(): string {

  return [

    boxesIn() + " { display: inline-grid; flex: none; place-items: center; width: " + BOX_SIZE + "; height: " + BOX_SIZE + "; margin: 0; appearance: none; " +
      "background-color: var(--surface-card); box-shadow: inset 0 0 0 1.5px var(--border-strong); vertical-align: -4px; cursor: pointer; }",
    CHECKBOX + " { border-radius: var(--radius-sm); }",
    RADIO + " { border-radius: 50%; }",

    // A box that takes a press rings in the accent under the pointer, a ring a chosen box's accent fill hides.
    boxesIn(":enabled:hover") + " { box-shadow: inset 0 0 0 1.5px var(--interactive-primary); }",
    CHECKBOX + ":checked, " + CHECKBOX + ":indeterminate, " + RADIO + ":checked { background-color: var(--interactive-primary); box-shadow: none; }",

    // The tick, then the dash, which takes the tick's place on a box that is checked and indeterminate at once, and a radio's dot.
    CHECKBOX + ":checked::after { content: \"\"; width: 10px; height: 5.5px; border: solid var(--text-inverse); border-width: 0 0 2px 2px; " +
      "transform: translateY(-1.5px) rotate(-45deg); }",
    CHECKBOX + ":indeterminate::after { content: \"\"; width: 9px; height: 2px; border: none; background: var(--text-inverse); transform: none; }",
    RADIO + ":checked::after { content: \"\"; width: 7px; height: 7px; border-radius: 50%; background: var(--text-inverse); }",
    boxesIn(":disabled") + " { opacity: 0.45; cursor: not-allowed; }",

    /* A switch is a checkbox whose act takes effect at once: a pill-shaped track, the strong border's color while off and the accent while on, with a round knob
     * that stands at the start of the track while off and at its end while on.
     */
    ".form-switch { position: relative; flex: none; width: 38px; height: 23px; margin: 0; appearance: none; border-radius: var(--radius-pill); " +
      "background-color: var(--border-strong); cursor: pointer; }",
    ".form-switch::after { content: \"\"; position: absolute; top: 2px; left: 2px; width: 19px; height: 19px; border-radius: 50%; background: var(--switch-knob); " +
      "box-shadow: 0 1px 2.5px var(--shadow-knob); }",
    ".form-switch:checked { background-color: var(--interactive-primary); }",
    ".form-switch:checked::after { left: 17px; }",
    ".form-switch:disabled { opacity: 0.45; cursor: not-allowed; }"
  ].join("\n");
}
