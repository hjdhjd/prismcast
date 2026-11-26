/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * focus.ts: The one reading of the controls Tab reaches inside a container, which the modal dialogs, the menus and the channel table's focus carry share.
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
