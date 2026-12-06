/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * steps.ts: The rules of the components layer for a wizard's steps.
 */

import { MEDIA } from "../widths.ts";
import { WIZARD_STEP_CLASS } from "../../kit/components.shared.ts";

/* A wizard's steps stand in a row under its head, each marker a button drawn as a numbered circle with its label beside it, a short hairline between each step and
 * the next. The step that shows reads in the heading color on a solid accent circle, a finished step in the secondary color on the accent's tint with a tick in
 * place of its number, which the sheet draws so the marker's text keeps the number, and a step ahead of it in the muted color inside a ringed circle. At a
 * phone's width the steps wrap and the hairlines go.
 */

/**
 * Generates the rules of a wizard's steps.
 * @returns CSS rules as a string.
 */
export function generateStepStyles(): string {

  return [

    ".wizard-steps { display: flex; align-items: center; gap: 8px; padding: 2px 22px 12px; color: var(--text-muted); font-size: var(--type-control); }",
    "." + WIZARD_STEP_CLASS + " { display: flex; align-items: center; gap: 7px; padding: 0; border: none; background: none; color: inherit; font: inherit; " +
      "font-weight: 500; white-space: nowrap; }",
    "." + WIZARD_STEP_CLASS + ".clickable { cursor: pointer; }",
    ".step-circle { position: relative; display: grid; place-items: center; width: 20px; height: 20px; border-radius: 50%; " +
      "box-shadow: inset 0 0 0 1.5px var(--border-strong); font-size: var(--type-mark); font-weight: 700; }",
    "." + WIZARD_STEP_CLASS + ".active { color: var(--text-heading); font-weight: 600; }",
    "." + WIZARD_STEP_CLASS + ".active .step-circle { background: var(--interactive-primary); box-shadow: none; color: var(--text-inverse); }",
    "." + WIZARD_STEP_CLASS + ".completed { color: var(--text-secondary); }",
    "." + WIZARD_STEP_CLASS + ".completed .step-circle { background: var(--surface-accent); box-shadow: none; color: transparent; }",
    "." + WIZARD_STEP_CLASS + ".completed .step-circle::after { content: \"\"; position: absolute; inset: 0; width: 8px; height: 4px; margin: auto; " +
      "border: solid var(--text-accent); border-width: 0 0 2px 2px; transform: translateY(-1px) rotate(-45deg); }",

    // A step the wizard can go back to rings in the accent under the pointer, its number in the accent's text color, as a finished one's tick reads in it.
    "." + WIZARD_STEP_CLASS + ".clickable:not(.active):not(.completed):hover .step-circle { box-shadow: inset 0 0 0 1.5px var(--interactive-primary); " +
      "color: var(--text-accent); }",
    ".wizard-step-line { flex: 1 1 8px; min-width: 6px; max-width: 26px; height: 1px; background: var(--border-strong); }",
    MEDIA.phone + " { .wizard-steps { flex-wrap: wrap; gap: 6px 14px; } .wizard-step-line { display: none; } }"
  ].join("\n");
}
