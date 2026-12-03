/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fields.ts: The settings form's fields: each field's check of its value, its mark when it differs from its default and the reset that puts the default back, the
 * fields that grey out with the checkbox they depend on, and the checkbox lists whose hidden input carries the boxes checked.
 */
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { dismissToast, showToast } from "../kit/toast.ts";
import { offerUndo, undoMayFocus } from "../kit/undo.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CONFIG_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import { SAVE_SETTINGS_LABEL } from "../../routes/config/vocabulary.shared.ts";
import { html } from "../../utils/markup.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { setInputValue } from "../kit/controls.ts";

/**
 * A settings field's control.
 */
type FieldControl = HTMLInputElement | HTMLSelectElement;

// The toasts offering the Undo of a reset, each until a settings save lands, which dismisses them, since the form they would restore then differs from what is
// stored.
const resetUndos = new Set<HTMLElement>();

// Reads a control's value as a string, a checkbox reading whether it is checked.
function valueOf(control: FieldControl): string {

  return ((control instanceof HTMLInputElement) && (control.type === "checkbox")) ? String(control.checked) : control.value;
}

/**
 * Greys out the fields that depend on a checkbox while it is unchecked and takes them out of the tab order, and brings them back once it is checked.
 * @param checkboxId - The checkbox's id.
 */
export function updateDependentFields(checkboxId: string): void {

  const checkbox = document.getElementById(checkboxId);

  if(!(checkbox instanceof HTMLInputElement)) {

    return;
  }

  for(const dependent of document.querySelectorAll("[data-depends-on=\"" + checkboxId + "\"]")) {

    dependent.classList.toggle("depends-disabled", !checkbox.checked);

    for(const control of dependent.querySelectorAll<HTMLElement>("input:not([type=\"hidden\"]), select")) {

      control.tabIndex = checkbox.checked ? 0 : -1;
    }
  }
}

// Reads whether a checkbox list holds the same members as another. A list's hidden input holds its members in grid order once a box changes and in their kept
// order before, so the order carries no meaning: the lists are equal when their sorted members are, the reading the server gives a list setting.
function listMembersEqual(left: string, right: string): boolean {

  // A checkbox list holds the JSON array of the values its grid checks, which the server writes and the grid's boxes keep, so each is read as that list.
  const leftMembers = (JSON.parse(left || "[]") as readonly string[]).toSorted();
  const rightMembers = (JSON.parse(right || "[]") as readonly string[]).toSorted();

  return (leftMembers.length === rightMembers.length) && leftMembers.every((member, index) => member === rightMembers[index]);
}

/**
 * Marks a field that differs from its default, with a dot before its label and a reset button ahead of its control, the places the server renders each in, and
 * clears them from a field that does not. A checkbox list compares its members with its default's in any order, and every other control compares its value with
 * its default as a string.
 * @param control - The field's control.
 */
export function updateModifiedIndicator(control: FieldControl): void {

  const defaultValue = control.getAttribute("data-default");
  const value = valueOf(control);
  const group = control.closest(".form-group");

  if(!group) {

    return;
  }

  const modified = control.hasAttribute("data-checkbox-list") ? !listMembersEqual(value, defaultValue ?? "") : (value !== defaultValue);
  const dot = group.querySelector(".modified-dot");
  const resetButton = group.querySelector(".btn-reset");

  if(!modified) {

    dot?.remove();
    resetButton?.remove();

    return;
  }

  const label = dot ? null : group.querySelector(".form-label");

  if(label) {

    const newDot = document.createElement("span");

    newDot.className = "modified-dot";
    newDot.title = "Modified from default";
    label.insertBefore(newDot, label.firstChild);
  }

  const column = resetButton ? null : group.querySelector(".form-control");

  if(column) {

    // The button mirrors the reset button the server renders for a modified field, leading the control's column, its press reaching resetSetting through the
    // action dispatcher.
    const button = document.createElement("button");

    button.type = "button";
    button.className = "btn-reset";
    button.title = "Reset to default";
    button.setAttribute("aria-label", "Reset to default");
    placeMarkup(button, html("&#8635;"));
    button.setAttribute("data-click-action", ACTIONS.resetSetting);
    button.setAttribute("data-setting-path", attributeOf(control, "name"));
    column.prepend(button);
  }
}

// Checks a number field's value against its bounds, marking a value that is no number or lies outside them, and clears the mark from every other field.
function validateInput(control: FieldControl): void {

  let valid = true;

  if((control instanceof HTMLInputElement) && (control.type === "number")) {

    const value = Number(control.value);
    const below = (control.min !== "") && (value < Number(control.min));
    const above = (control.max !== "") && (value > Number(control.max));

    valid = !Number.isNaN(value) && !below && !above;
  }

  control.classList.toggle("error", !valid);
}

/**
 * Puts a field back to its default in the form alone, until the form is saved. The field hears an input and a change, as a person's edit makes, so its mark
 * follows from the input and what follows its value, a quality preset's fill among them, from the change.
 * @param path - The setting's dot-separated path, which names its field.
 */
export function resetSetting(path: string): void {

  const control = document.getElementById(path.replaceAll(".", "-"));

  if(!((control instanceof HTMLInputElement) || (control instanceof HTMLSelectElement))) {

    return;
  }

  const defaultValue = control.getAttribute("data-default");

  if(defaultValue !== null) {

    setInputValue(control, defaultValue);
    control.dispatchEvent(new Event("input", { bubbles: true }));
    control.dispatchEvent(new Event("change", { bubbles: true }));
  }
}

// Writes each field's value as a reset writes one, with its mark, then each field that depends on a checkbox among them follows the checkbox. No event goes out, so
// nothing a person's edit sets off runs.
function writeFields(values: ReadonlyMap<FieldControl, string>): void {

  for(const [ control, value ] of values) {

    setInputValue(control, value);
    updateModifiedIndicator(control);
  }

  for(const control of values.keys()) {

    if((control instanceof HTMLInputElement) && (control.type === "checkbox")) {

      updateDependentFields(control.id);
    }
  }
}

// Puts every enabled field under a container back to its default with its mark, then each field that depends on a checkbox there follows the checkbox, answering
// the value each field held before.
function resetFieldsIn(container: ParentNode): Map<FieldControl, string> {

  const kept = new Map(Array.from(container.querySelectorAll<FieldControl>("input[data-default], select[data-default]"))
    .filter((control) => !control.disabled).map((control) => [ control, valueOf(control) ]));

  writeFields(new Map(Array.from(kept.keys(), (control) => [ control, attributeOf(control, "data-default") ])));

  return kept;
}

// Resets the fields under a container at once, its toast offering Undo, which writes each field back to what it held before the reset, a later edit included.
function resetWithUndo(container: ParentNode, message: string, action: string): void {

  const focus = undoMayFocus((element) => element.getAttribute("data-click-action") === action);
  const kept = resetFieldsIn(container);
  const toast = offerUndo(message, { focus, restore: (): void => {

    writeFields(kept);
    showToast("Settings restored.", { type: "info" });
  }, type: "info" });

  if(toast) {

    resetUndos.add(toast);
  }
}

/**
 * Dismisses the toast of every reset's Undo still standing, as a settings save lands.
 */
export function dismissResetUndos(): void {

  for(const toast of resetUndos) {

    dismissToast(toast);
  }

  resetUndos.clear();
}

/**
 * Puts every field of a settings subtab back to its default in the form alone at once, until the form is saved, its toast offering Undo.
 * @param tabId - The subtab's id.
 */
export function resetTabToDefaults(tabId: string): void {

  const panel = document.getElementById("subtab-" + tabId);

  if(!panel) {

    return;
  }

  resetWithUndo(panel, "Settings reset to defaults. Click " + SAVE_SETTINGS_LABEL + " to apply changes.", ACTIONS.resetTabToDefaults);
}

/**
 * Puts every field of the settings form back to its default in the form alone at once, until the form is saved, its toast offering Undo.
 */
export function resetAllToDefaults(): void {

  resetWithUndo(pageElement("#settings-form", HTMLFormElement), "All settings reset to defaults. Click " + SAVE_SETTINGS_LABEL + " to apply changes.",
    ACTIONS.resetAllToDefaults);
}

/**
 * Writes the values a checkbox list's grid checks into the list's hidden input, as a JSON array the form submits, and marks the list as its members read.
 * @param checkbox - The box that changed.
 */
export function updateCheckboxList(checkbox: HTMLInputElement): void {

  const group = checkbox.closest(".form-group");
  const hidden = group?.querySelector("[data-checkbox-list]");
  const grid = group?.querySelector(".checkbox-list-grid");

  if(!(hidden instanceof HTMLInputElement) || !grid) {

    return;
  }

  hidden.value = JSON.stringify(Array.from(grid.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]")).filter((box) => box.checked).map((box) => box.value));
  updateModifiedIndicator(hidden);
}

/**
 * Starts the settings form's fields. Each field checks its value and updates its mark as it is edited, a checkbox at its change and every other control at its
 * input, and each checkbox greys out the fields that depend on it. The listeners stand on the fields themselves, because a text field's edits arrive as input,
 * which the action dispatcher does not carry, and the form keeps one wiring. The actions of each field's reset, the subtab row's Reset to Defaults, the form's
 * Reset All to Defaults and each checkbox list's boxes are registered here.
 * @param signal - The page's signal, which owns the fields' listeners.
 */
export function startSettingsFields(signal: AbortSignal): void {

  const form = pageElement("#settings-form", HTMLFormElement);

  for(const control of form.querySelectorAll<FieldControl>("input, select")) {

    // A checkbox list's grid boxes are no fields of their own: each carries neither a name nor a default, and its action marks the list's hidden input, which
    // carries the list's name and its default.
    if(control.closest(".checkbox-list-grid")) {

      continue;
    }

    control.addEventListener((control.type === "checkbox") ? "change" : "input", () => {

      validateInput(control);
      updateModifiedIndicator(control);
    }, { signal });
  }

  for(const checkbox of form.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]")) {

    checkbox.addEventListener("change", () => {

      updateDependentFields(checkbox.id);
    }, { signal });
  }

  registerAction(ACTIONS.resetAllToDefaults, () => {

    resetAllToDefaults();
  });

  registerAction(ACTIONS.resetSetting, (target) => {

    resetSetting(attributeOf(target, "data-setting-path"));
  });

  // The one Reset to Defaults resets the subtab that shows, which the root element's attribute for the subtab group records.
  registerAction(ACTIONS.resetTabToDefaults, () => {

    resetTabToDefaults(attributeOf(document.documentElement, CONFIG_SUBTAB_GROUP.attribute));
  });

  registerAction(ACTIONS.updateCheckboxList, (target) => {

    if(target instanceof HTMLInputElement) {

      updateCheckboxList(target);
    }
  });
}
