/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * controls.ts: The page's writes of a control's state: a form control's value, written by its type, and a disclosure opened or closed.
 */
import { ancestorOf } from "./dom.ts";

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
export function setInputValue(input: HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement, value: string): void {

  if((input instanceof HTMLInputElement) && (input.type === "checkbox")) {

    input.checked = value === "true";
  } else {

    input.value = value;
  }

  if(!input.hasAttribute("data-checkbox-list")) {

    return;
  }

  // A checkbox list's hidden input holds the JSON array of the values its grid checks, which the server writes and the grid's boxes keep, so it is read as that list.
  const values = JSON.parse(value || "[]") as readonly string[];
  const grid = ancestorOf(input, ".form-group", HTMLElement).querySelector(".checkbox-list-grid");

  if(!grid) {

    return;
  }

  for(const box of grid.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]")) {

    box.checked = values.includes(box.value);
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
