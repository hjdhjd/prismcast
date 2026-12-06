/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * focus.ts: The one reading of the controls Tab reaches inside a container, which the modal dialogs, the menus, the channel table's focus carry and the add
 * form share, the one reading of a disabled control, which those stops and the Services panel's placed focus share, the one rule for the control that stands in a
 * rewritten control's place, which a dialog's close, the Overview's cards, the streams table, the Services panel and the Tag Manager share, the one reading of a
 * focus that stands on nothing, the one reading of a key held for a shortcut, which the tab bars and the menus share, and the one reading of a click a key made,
 * which the menus and the add form share. A caller that finds no counterpart falls back by its own rule, which is the caller's alone: the Tag Manager's place
 * among its action's controls, and the Services panel's row box.
 */

import { ACTION_ATTRIBUTES } from "../../routes/kit/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";

/**
 * Every element that can take a place in the tab order, which tabStops narrows to the ones Tab reaches.
 */
export const FOCUSABLE = "a[href], button, input, select, textarea, [tabindex]";

/**
 * Reads whether the focus stands on nothing: on no element, or on the page's body, where a Safari press on a button leaves it, since that press focuses nothing.
 * A caller that reads such a focus as the pressed control's reads it here, and a press inside a dialog, which leaves the focus on the dialog itself, is the
 * caller's to read with the dialogs it counts.
 * @returns Whether the focus stands on nothing.
 */
export function focusOnNothing(): boolean {

  const focus = document.activeElement;

  return !focus || (focus === document.body);
}

/**
 * Reads whether a key is held with Alt, Control or Meta, which makes it a shortcut the browser and the system keep, so a tab bar or a menu that steps by the key
 * leaves it to them.
 * @param event - The key's event.
 * @returns Whether the key is held with a shortcut's modifier.
 */
export function isShortcutKey(event: KeyboardEvent): boolean {

  return event.altKey || event.ctrlKey || event.metaKey;
}

/**
 * Reads whether a click came from a key: a key's press on a button is a click whose detail reads 0, which a pointer's never does.
 * @param event - The click's event.
 * @returns Whether a key made the click.
 */
export function pressedByKey(event: Event): boolean {

  return ("detail" in event) && (event.detail === 0);
}

/**
 * Reads whether a control is disabled, as its disabled property reads, an element that has no such property reading as enabled.
 * @param control - The control.
 * @returns Whether it is disabled.
 */
export function isDisabled(control: Element): boolean {

  return ("disabled" in control) && (control.disabled === true);
}

/**
 * Lists the controls Tab reaches inside a container, in document order: enabled, not taken out of the tab order, and shown, which a stylesheet can decide as well
 * as the markup.
 * @param container - The container.
 * @returns The controls.
 */
export function tabStops(container: Element): HTMLElement[] {

  return Array.from(container.querySelectorAll<HTMLElement>(FOCUSABLE)).filter((control) => {

    if(isDisabled(control) || ((control instanceof HTMLInputElement) && (control.type === "hidden")) || (control.getAttribute("tabindex") === "-1")) {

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
 * Where a control's counterpart is looked for, whether its action alone finds one, and the mark a counterpart shares.
 */
export interface CounterpartOptions {

  // Whether a control running the same action counts where none carries every data- attribute the rewritten control carried as well, for a card written again
  // for another subject of the same act. False when absent, so a stream's Stop never finds another stream's.
  readonly actionAlone?: boolean;

  // An attribute whose value names a control's part in its place, which the caller's markup writes on its controls, so a control that carries no action, link or
  // id still finds its counterpart. It is read only after the other keys find none. None when absent.
  readonly mark?: string;

  // The places looked in, in order.
  readonly within: readonly ParentNode[];
}

// The attributes a counterpart matches the rewritten control on, each set in the order it is tried: for a control running an action, every data- attribute it
// carries, the action among them, then the action alone where the caller asks; for a link its address; and for any other control its id.
function counterpartKeys(control: Element, actionAlone: boolean): (readonly string[])[] {

  if(control.hasAttribute(ACTION_ATTRIBUTES.click)) {

    const data = control.getAttributeNames().filter((name) => name.startsWith("data-"));

    return actionAlone ? [ data, [ACTION_ATTRIBUTES.click] ] : [data];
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
 * the next set is tried, and the first counterpart the page shows answers, so a copy inside a closed menu is passed over. Where those find none and the caller
 * names a mark, the first control in the same places carrying the mark with the rewritten control's value answers, read with no visibility pass, so the caller
 * decides whether a hidden counterpart serves: the Services panel passes over one for its own fallback.
 * @param control - The control the rewrite took off the page.
 * @param options - Where the counterpart is looked for, whether the action alone finds one, and the mark a counterpart shares.
 * @returns The counterpart, or null where none answers.
 */
export function findCounterpart(control: Element, { actionAlone = false, mark, within }: CounterpartOptions): Nullable<HTMLElement> {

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

  const value = mark ? control.getAttribute(mark) : null;

  if(!mark || (value === null)) {

    return null;
  }

  for(const place of within) {

    const found = Array.from(place.querySelectorAll<HTMLElement>("[" + mark + "]")).find((candidate) => candidate.getAttribute(mark) === value);

    if(found) {

      return found;
    }
  }

  return null;
}
