/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * controls.ts: The page's writes of a control's state: a form control's value, written by its type, a form control put back to its default as a person's edit
 * would, which the settings form and the channel editor share, a tri-state box drawn from its count, which the channel table's bulk toggles and the debug page's
 * groups share, the indeterminate state each marked box takes once its markup stands, which the debug page and Browse share, and a disclosure opened or closed.
 */

import { CHECKBOX_LIST_ATTRIBUTE, CHECKBOX_LIST_GRID_CLASS, DEFAULT_VALUE_ATTRIBUTE, readCheckboxList } from "../../routes/config/vocabulary.shared.ts";
import { INDETERMINATE_ATTRIBUTE, checkboxState } from "../../routes/kit/components.shared.ts";
import type { CheckboxCount } from "../../routes/kit/components.shared.ts";
import { ancestorOf } from "./dom.ts";

/**
 * A form control a value is written into.
 */
export type FormControl = HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement;

/**
 * What a disclosure's open or close writes.
 */
export interface DisclosureOptions {

  // The button that opens the disclosure, which says whether it is open.
  readonly button: Element;

  // Whether the disclosure is open.
  readonly open: boolean;

  // The class that marks the disclosure's container open.
  readonly openClass: string;
}

/**
 * Sets a form control's value from its string form, a checkbox reading "true" as checked and every other control taking the text. A checkbox list's hidden input
 * also checks each box of its grid whose value the list holds, so the grid shows what the input will submit.
 * @param input - The control.
 * @param value - The value in its string form.
 */
export function setInputValue(input: FormControl, value: string): void {

  if((input instanceof HTMLInputElement) && (input.type === "checkbox")) {

    input.checked = value === "true";
  } else {

    input.value = value;
  }

  if(!input.hasAttribute(CHECKBOX_LIST_ATTRIBUTE)) {

    return;
  }

  const values = readCheckboxList(value);
  const grid = ancestorOf(input, ".form-group", HTMLElement).querySelector("." + CHECKBOX_LIST_GRID_CLASS);

  if(!grid) {

    return;
  }

  for(const box of grid.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]")) {

    box.checked = values.includes(box.value);
  }
}

/**
 * Puts a form control back to the default its data-default attribute carries, as a person's edit would: the default is written as setInputValue writes a value,
 * then a bubbling input and a bubbling change go out, so the control's marks follow from the input and what follows its value from the change. A control that
 * carries no default is left as it stands and hears nothing.
 * @param control - The control.
 * @returns Whether the control carried a default, which the reset wrote.
 */
export function resetToDefault(control: FormControl): boolean {

  const defaultValue = control.getAttribute(DEFAULT_VALUE_ATTRIBUTE);

  if(defaultValue === null) {

    return false;
  }

  setInputValue(control, defaultValue);
  control.dispatchEvent(new Event("input", { bubbles: true }));
  control.dispatchEvent(new Event("change", { bubbles: true }));

  return true;
}

/**
 * Draws a tri-state box from its count by the rule the server's markup draws one by: checked when every member of a nonzero total counts, and indeterminate when
 * some but not all do.
 * @param box - The box.
 * @param count - How many of its members count, and how many it counts out of.
 */
export function drawCheckboxState(box: HTMLInputElement, count: CheckboxCount): void {

  const { checked, indeterminate } = checkboxState(count);

  box.checked = checked;
  box.indeterminate = indeterminate;
}

/**
 * Sets each box below a root that its markup marks to start indeterminate, because the state is a property that no HTML attribute can set. The page calls this
 * once the markup stands.
 * @param root - Where the marked boxes stand.
 */
export function applyIndeterminate(root: ParentNode): void {

  for(const box of root.querySelectorAll<HTMLInputElement>("[" + INDETERMINATE_ATTRIBUTE + "]")) {

    box.indeterminate = true;
  }
}

/**
 * Opens or closes a disclosure: its container takes the class that marks it open, and the button that opens it says whether it is. Each disclosure keeps a class of
 * its own, because the stylesheet and the page's readers know each one by it.
 * @param container - The disclosure's container.
 * @param options - What the open or close writes.
 */
export function setDisclosure(container: Element, { button, open, openClass }: DisclosureOptions): void {

  container.classList.toggle(openClass, open);
  button.setAttribute("aria-expanded", String(open));
}
