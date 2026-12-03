/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * focus.ts: The one reading of the controls Tab reaches inside a container, which the modal dialogs, the menus and the channel table's focus carry share, and the
 * one rule for the control that stands in a rewritten control's place, which a dialog's close and the Overview's cards share.
 */
import type { Nullable } from "../../types/common.shared.ts";

/**
 * Every element that can take a place in the tab order, which tabStops narrows to the ones Tab reaches.
 */
export const FOCUSABLE = "a[href], button, input, select, textarea, [tabindex]";

/**
 * Lists the controls Tab reaches inside a container, in document order: enabled, not taken out of the tab order, and shown, which a stylesheet can decide as well
 * as the markup.
 * @param container - The container.
 * @returns The controls.
 */
export function tabStops(container: Element): HTMLElement[] {

  return Array.from(container.querySelectorAll<HTMLElement>(FOCUSABLE)).filter((control) => {

    if((("disabled" in control) && (control.disabled === true)) || ((control instanceof HTMLInputElement) && (control.type === "hidden")) ||
      (control.getAttribute("tabindex") === "-1")) {

      return false;
    }

    for(let node: Nullable<Element> = control; node && (node !== container); node = node.parentElement) {

      if(window.getComputedStyle(node).display === "none") {

        return false;
      }
    }

    return true;
  });
}

/**
 * Where a control's counterpart is looked for, and whether its action alone finds one.
 */
export interface CounterpartOptions {

  // Whether a control running the same action counts where none carries every data- attribute the rewritten control carried as well, for a card written again
  // for another subject of the same act. False when absent, so a stream's Stop never finds another stream's.
  readonly actionAlone?: boolean;

  // The places looked in, in order.
  readonly within: readonly ParentNode[];
}

// The attributes a counterpart matches the rewritten control on, each set in the order it is tried: for a control running an action, every data- attribute it
// carries, the action among them, then the action alone where the caller asks; for a link its address; and for any other control its id.
function counterpartKeys(control: Element, actionAlone: boolean): (readonly string[])[] {

  if(control.hasAttribute("data-click-action")) {

    const data = control.getAttributeNames().filter((name) => name.startsWith("data-"));

    return actionAlone ? [ data, ["data-click-action"] ] : [data];
  }

  if(control.hasAttribute("href")) {

    return [["href"]];
  }

  return control.id ? [["id"]] : [];
}

/**
 * Finds the control that stands in a control's place once a rewrite took it off the page: one running the same action and carrying every other data- attribute
 * it carried with the same value, so a stream's Stop finds the Stop of the same stream, else, where the caller asks, one running the same action alone; for a
 * link, the link to the same address; and for any other control, the element of the same id. Each set of attributes is looked for in every place in turn before
 * the next set is tried, and the first counterpart the page shows answers, so a copy inside a closed menu is passed over.
 * @param control - The control the rewrite took off the page.
 * @param options - Where the counterpart is looked for, and whether the action alone finds one.
 * @returns The counterpart, or null where the page shows none.
 */
export function findCounterpart(control: Element, { actionAlone = false, within }: CounterpartOptions): Nullable<HTMLElement> {

  for(const names of counterpartKeys(control, actionAlone)) {

    const selector = names.map((name) => "[" + name + "]").join("");

    for(const place of within) {

      const found = Array.from(place.querySelectorAll<HTMLElement>(selector)).find((candidate) => names.every((name) => candidate.getAttribute(name) ===
        control.getAttribute(name)) && candidate.checkVisibility());

      if(found) {

        return found;
      }
    }
  }

  return null;
}
