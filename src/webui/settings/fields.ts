/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fields.ts: The settings form's fields: each field's check of its value, its mark when it differs from its default and the reset that puts the default back, what
 * a refused save leaves on it, the fields that grey out with the checkbox they depend on, the checkbox lists whose hidden input carries the boxes checked, and the
 * edits not yet saved, which the save bar counts and Discard Changes drops and which the tab keeps across a reload.
 */
import { PENDING_KIND_ATTRIBUTE, SAVE_BAR_HEIGHT_PROPERTY, SAVE_SETTINGS_LABEL, formatSettingCount } from "../../routes/config/vocabulary.shared.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { dismissToast, showToast } from "../kit/toast.ts";
import { offerUndo, undoMayFocus } from "../kit/undo.ts";
import { safeStorageGet, safeStorageRemove, safeStorageSet } from "../kit/storage.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CONFIG_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { StorageOptions } from "../kit/storage.ts";
import { html } from "../../utils/markup.shared.ts";
import { keepHeightProperty } from "../kit/heightProperty.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { setInputValue } from "../kit/controls.ts";

/**
 * A settings field's control.
 */
type FieldControl = HTMLInputElement | HTMLSelectElement;

// The toasts offering the Undo of a reset or of Discard Changes, each until a settings save lands, which dismisses them, since the form they would restore then
// differs from what is stored.
const formUndos = new Set<HTMLElement>();

// The tab's session storage, where the form's unsaved edits are kept, and their key, under which each edit stands by its setting's path.
const UNSAVED_STORAGE: StorageOptions = { area: "session" };
const UNSAVED_KEY = "unsavedSettings";

/* Each field's saved value, by its setting's path: the value the server rendered, read as the form starts and before a kept edit is written over it, then the value
 * each landed save posted. A field holding any other value is unsaved. The form is rendered once and lives as long as the page, and a save is the one write
 * that changes what is stored, so a landed save is the one change to this record: a reset, Discard Changes and every Undo change the form alone.
 */
const savedValues = new Map<string, string>();

// Reads a control's value as a string, a checkbox reading whether it is checked.
function valueOf(control: FieldControl): string {

  return ((control instanceof HTMLInputElement) && (control.type === "checkbox")) ? String(control.checked) : control.value;
}

// Reads the value the server rendered in a control, as valueOf reads a value: a checkbox's default check, the option the markup marks selected or else the first,
// as a select shows before any choice, and an input's value attribute. A value the browser restored into a field as it loaded the page is not the rendered one,
// so it reads as an edit.
function renderedValueOf(control: FieldControl): string {

  if(control instanceof HTMLSelectElement) {

    return (Array.from(control.options).find((option) => option.hasAttribute("selected")) ?? control.options[0])?.value ?? "";
  }

  return (control.type === "checkbox") ? String(control.defaultChecked) : control.defaultValue;
}

// The fields under a container that take an edit: each control carrying a default, which every field the server renders does and neither a checkbox's hidden
// partner nor a list's grid box does, less each field the server renders disabled, an environment variable's lock or a lockout's.
function settingFields(container: ParentNode): FieldControl[] {

  return Array.from(container.querySelectorAll<FieldControl>("input[data-default], select[data-default]")).filter((control) => !control.disabled);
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

// Reads whether a field holds a value, a checkbox list comparing its members in any order and every other control comparing its value as a string. A missing value
// is one no field holds.
function holdsValue(control: FieldControl, value: Nullable<string>): boolean {

  if(value === null) {

    return false;
  }

  return control.hasAttribute("data-checkbox-list") ? listMembersEqual(valueOf(control), value) : (valueOf(control) === value);
}

// Reads each field of the form that holds a value other than its saved one, with that saved value.
function unsavedFields(): Map<FieldControl, string> {

  const unsaved = new Map<FieldControl, string>();

  for(const control of settingFields(pageElement("#settings-form", HTMLFormElement))) {

    const saved = savedValues.get(control.name);

    if((saved !== undefined) && !holdsValue(control, saved)) {

      unsaved.set(control, saved);
    }
  }

  return unsaved;
}

/**
 * Reads the settings the form holds unsaved, each by its setting's path, with the value its field holds.
 * @returns The unsaved settings.
 */
export function unsavedSettings(): Map<string, string> {

  return new Map(Array.from(unsavedFields().keys(), (control) => [ control.name, valueOf(control) ]));
}

// Shows how many settings are unsaved on the save bar, with Discard Changes while any is, and lets Save take a press only where it would do something: while a
// setting is unsaved, or while a marker says a saved value is not applied yet, which a save of nothing retries.
function showUnsavedCount(count: number): void {

  const counter = document.getElementById("unsaved-count");
  const unapplied = document.querySelector("[" + PENDING_KIND_ATTRIBUTE + "=\"unrealized\"]") !== null;

  if(counter) {

    counter.textContent = formatSettingCount(count) + " not saved";
    counter.hidden = count === 0;
  }

  document.getElementById("discard-btn")?.toggleAttribute("hidden", count === 0);
  document.getElementById("save-btn")?.toggleAttribute("disabled", (count === 0) && !unapplied);
}

// Keeps the form's unsaved edits in the tab's session storage, each by its setting's path, none kept once every field holds its saved value, and shows their
// count. Every change to a field's value ends here, so what is kept mirrors the form.
function recordUnsavedEdits(): void {

  const unsaved = unsavedSettings();

  if(unsaved.size === 0) {

    safeStorageRemove(UNSAVED_KEY, UNSAVED_STORAGE);
  } else {

    safeStorageSet(UNSAVED_KEY, JSON.stringify(Object.fromEntries(unsaved)), UNSAVED_STORAGE);
  }

  showUnsavedCount(unsaved.size);
}

/**
 * Makes the values a save posted the saved ones, as the save lands, so a field holding its posted value is saved and one edited while the save was out stays
 * unsaved.
 * @param posted - The settings the save posted, each by its setting's path.
 */
export function markSettingsSaved(posted: ReadonlyMap<string, string>): void {

  for(const [ path, value ] of posted) {

    savedValues.set(path, value);
  }

  recordUnsavedEdits();
}

/**
 * Drops the form's kept edits, as an import lands, since the reload it brings shows the imported settings, which a kept edit would otherwise cover.
 */
export function forgetUnsavedEdits(): void {

  safeStorageRemove(UNSAVED_KEY, UNSAVED_STORAGE);
}

/**
 * Marks a field that differs from its default, with a dot before its label and a reset button ahead of its control, the places the server renders each in, and
 * clears them from a field that does not. A checkbox list compares its members with its default's in any order, and every other control compares its value with
 * its default as a string.
 * @param control - The field's control.
 */
export function updateModifiedIndicator(control: FieldControl): void {

  const group = control.closest(".form-group");

  if(!group) {

    return;
  }

  const modified = !holdsValue(control, control.getAttribute("data-default"));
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

/**
 * Writes a field's error mark: the class that draws it and the aria-invalid a screen reader reads, so what the eye sees and what a screen reader hears agree. A
 * refusal and a number outside its bounds each mark a field through it, and a refusal's clear takes the mark off through it.
 * @param field - The field's control.
 * @param marked - Whether the field is marked.
 */
export function markFieldError(field: Element, marked: boolean): void {

  field.classList.toggle("error", marked);

  if(marked) {

    field.setAttribute("aria-invalid", "true");

    return;
  }

  field.removeAttribute("aria-invalid");
}

// Checks a number field's value against its bounds, marking a value that is no number or lies outside them, and clears the mark from every other field. The mark
// carries no description, because no sentence is shown under a field for its bounds.
function validateInput(control: FieldControl): void {

  let valid = true;

  if((control instanceof HTMLInputElement) && (control.type === "number")) {

    const value = Number(control.value);
    const below = (control.min !== "") && (value < Number(control.min));
    const above = (control.max !== "") && (value > Number(control.max));

    valid = !Number.isNaN(value) && !below && !above;
  }

  markFieldError(control, !valid);
}

/**
 * Clears what a refused save left on a field: its error mark, the sentence the refusal placed in its group and the description naming that sentence. This is the
 * one reading of a refusal's marks, which the save's clear of every field reads as a save goes out, a refusal reads before it places its own sentence, and every
 * change of a field's value reads before it marks the field as its new value reads.
 * @param field - The field's control.
 */
export function clearFieldRefusal(field: Element): void {

  markFieldError(field, false);
  field.removeAttribute("aria-describedby");

  for(const sentence of field.closest(".form-group")?.querySelectorAll(".form-error.dynamic") ?? []) {

    sentence.remove();
  }
}

// Marks a field whose value changed: what a refusal left on it goes, since the refusal named a value the field does not hold, and its mark then reads the new
// value as a person's typing marks it, so a number outside its bounds stays marked.
function markChangedValue(control: FieldControl): void {

  clearFieldRefusal(control);
  validateInput(control);
}

/**
 * Puts a field back to its default in the form alone, until the form is saved. The field hears an input and a change, as a person's edit makes, so its marks,
 * what a refusal left on it among them, follow from the input and what follows its value, a quality preset's fill among them, from the change.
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

// Writes each field's value as a reset writes one, with its modified mark, and marks each field whose value the write changes as a person's edit of it would, a
// field written to the value it holds keeping what a refusal left on it, then each field that depends on a checkbox among them follows the checkbox, and keeps
// the form's unsaved edits as they then stand. No event goes out, so nothing a person's edit sets off runs.
function writeFields(values: ReadonlyMap<FieldControl, string>): void {

  for(const [ control, value ] of values) {

    const changes = !holdsValue(control, value);

    setInputValue(control, value);

    if(changes) {

      markChangedValue(control);
    }

    updateModifiedIndicator(control);
  }

  for(const control of values.keys()) {

    if((control instanceof HTMLInputElement) && (control.type === "checkbox")) {

      updateDependentFields(control.id);
    }
  }

  recordUnsavedEdits();
}

// Writes values into fields at once, its toast offering Undo, which writes each field back to what it held before, a later edit included.
function writeWithUndo(values: ReadonlyMap<FieldControl, string>, message: string, action: string): void {

  const focus = undoMayFocus((element) => element.getAttribute("data-click-action") === action);
  const kept = new Map(Array.from(values.keys(), (control) => [ control, valueOf(control) ]));

  writeFields(values);

  const toast = offerUndo(message, { focus, restore: (): void => {

    writeFields(kept);
    showToast("Settings restored.", { type: "info" });
  }, type: "info" });

  if(toast) {

    formUndos.add(toast);
  }
}

// Puts every field under a container back to its default at once, its toast offering Undo.
function resetWithUndo(container: ParentNode, message: string, action: string): void {

  writeWithUndo(new Map(settingFields(container).map((control) => [ control, attributeOf(control, "data-default") ])), message, action);
}

/**
 * Dismisses the toast of every Undo of a reset or of Discard Changes still standing, as a settings save lands.
 */
export function dismissFormUndos(): void {

  for(const toast of formUndos) {

    dismissToast(toast);
  }

  formUndos.clear();
}

/**
 * Puts every field of a settings subtab back to its default in the form alone at once, until the form is saved, its toast offering Undo.
 * @param tabId - The subtab's id.
 */
export function resetTabToDefaults(tabId: string): void {

  const panel = document.getElementById(CONFIG_SUBTAB_GROUP.panelPrefix + tabId);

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
 * Puts every unsaved field back to its saved value at once, asking nothing, its toast offering Undo, which writes back the edits Discard Changes found.
 */
export function discardSettingsChanges(): void {

  writeWithUndo(unsavedFields(), "Changes discarded.", ACTIONS.discardSettingsChanges);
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
  markChangedValue(hidden);
  updateModifiedIndicator(hidden);
  recordUnsavedEdits();
}

// Writes the edits the tab kept before a reload over the rendered form, each into the field its path names, so the form shows them as unsaved again. An edit whose
// field the form does not hold or renders disabled is dropped, and so is one the field already holds, as the kept edits are written again from the form. Kept
// edits that do not parse write nothing.
function restoreUnsavedEdits(form: HTMLFormElement): void {

  const stored = safeStorageGet(UNSAVED_KEY, UNSAVED_STORAGE);
  let kept: Readonly<Record<string, string>> = {};

  try {

    // The page keeps its edits itself, as values by path, so what it reads back is read as that shape.
    kept = JSON.parse(stored ?? "{}") as Record<string, string>;
  } catch(error) {

    // eslint-disable-next-line no-console -- The form shows what the server rendered, so the console alone says the kept edits could not be read.
    console.warn("Unsaved settings failed to parse.", error);
  }

  const fields = new Map(settingFields(form).map((control) => [ control.name, control ]));

  writeFields(new Map(Object.entries(kept).flatMap(([ path, value ]) => {

    const control = fields.get(path);

    return control ? [[ control, value ] as const] : [];
  })));
}

/**
 * Starts the settings form's fields. Each field's saved value is read as the server rendered it, then the edits the tab kept before a reload are written over the
 * form. Each field drops what a refusal left on it, checks its value, updates its mark and keeps the form's unsaved edits as it is edited, a checkbox at its change
 * and every other control at its input, and each checkbox greys out the fields that depend on it. The listeners stand on the fields themselves, because a text
 * field's edits arrive as input, which the action dispatcher does not carry, and the form keeps one wiring. The save bar's height is measured onto the root for
 * the room the page keeps clear at the window's foot, since the bar's count wraps it. The actions of each field's reset, the subtab row's Reset to Defaults, the
 * form's Reset All to Defaults, Discard Changes and each checkbox list's boxes are registered here.
 * @param signal - The page's signal, which owns the fields' listeners and the save bar's measure.
 */
export function startSettingsFields(signal: AbortSignal): void {

  const form = pageElement("#settings-form", HTMLFormElement);

  keepHeightProperty(pageElement("#settings-buttons", HTMLElement), { holder: document.documentElement, property: SAVE_BAR_HEIGHT_PROPERTY, signal });

  for(const control of settingFields(form)) {

    savedValues.set(control.name, renderedValueOf(control));
  }

  for(const control of form.querySelectorAll<FieldControl>("input, select")) {

    // A checkbox list's grid boxes are no fields of their own: each carries neither a name nor a default, and its action marks the list's hidden input, which
    // carries the list's name and its default.
    if(control.closest(".checkbox-list-grid")) {

      continue;
    }

    control.addEventListener((control.type === "checkbox") ? "change" : "input", () => {

      markChangedValue(control);
      updateModifiedIndicator(control);
      recordUnsavedEdits();
    }, { signal });
  }

  for(const checkbox of form.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]")) {

    checkbox.addEventListener("change", () => {

      updateDependentFields(checkbox.id);
    }, { signal });
  }

  registerAction(ACTIONS.discardSettingsChanges, () => {

    discardSettingsChanges();
  });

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

  restoreUnsavedEdits(form);
}
