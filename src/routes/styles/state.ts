/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * state.ts: The rules of the state layer, the last of the stylesheet's layers.
 */

import { LOAD_NOTICE_CLASS, LOAD_PENDING_ATTRIBUTE } from "../root/loadNotice.shared.ts";
import { DIALOG_ENTRANCE_CLASS } from "../kit/components.shared.ts";
import { MAIN_TAB_GROUP } from "../root/tabGroups.shared.ts";
import { ROW_LOCATED_CLASS } from "./components/rankedRows.shared.ts";

/* The state layer comes after every other layer, so each rule here outranks every rule of the layers before it whatever their selectors, with no !important: an
 * element carrying the hidden attribute stays hidden whatever display its own rules give it, and the guard for reduced motion holds over every animation and
 * transition the layers before it declare. A rule that shows an element carrying the hidden attribute follows the attribute's rule here, which it must outrank.
 */

/**
 * Generates the state layer's rules for a page: the hidden attribute's rule, the load notice's showing rule on a page that holds the notice, and the one guard for
 * reduced motion.
 * @param options - What the page holds.
 * @param options.loadNotice - Whether the page holds the load notice. Defaults to false.
 * @returns CSS rules as a string.
 */
export function generateStateLayer({ loadNotice = false }: { readonly loadNotice?: boolean } = {}): string {

  return [

    // The browser's own rule for the hidden attribute, which every author rule outranks, so a display a rule gives an element would otherwise show it.
    "[hidden] { display: none; }",

    // The load notice shows while the root element carries neither the main tab selection nor the load guard's pending attribute, which is the page whose module
    // files did not run, once the guard has spent its one reload. The notice carries the hidden attribute, so its rule follows the attribute's.
    ...(loadNotice ? [":root:not([" + MAIN_TAB_GROUP.attribute + "]):not([" + LOAD_PENDING_ATTRIBUTE + "]) ." + LOAD_NOTICE_CLASS +
      " { display: block; padding: 25px; }"] : []),

    /* Under a reduced-motion preference every animation runs once and at once and every transition jumps to its end, so what the page ends on an animation's end
     * still ends. A located row keeps its highlight's own length, because the highlight under this preference is an outline held still, which moves nothing, and
     * the row locator takes it off at its end. The row's exemption keeps to its animation, so in a list whose rows slide aside for a held row it jumps with the
     * rows around it. A dialog's entrance keeps its fade for every person, because a fade moves nothing, so the transition line passes over the dialog carrying
     * the entrance mark alone, and its backdrop, which no selector of the guard reaches, fades with it.
     */
    "@media (prefers-reduced-motion: reduce) { :not(." + ROW_LOCATED_CLASS + "), ::before, ::after { animation-duration: 0.01ms; animation-iteration-count: 1; } " +
      ":not(dialog." + DIALOG_ENTRANCE_CLASS + "), ::before, ::after { transition-duration: 0s; } }"
  ].join("\n");
}
