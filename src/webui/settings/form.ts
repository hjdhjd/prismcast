/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * form.ts: The settings form's save: the settings it posts, the field errors a refusal names, and the pending markers, the saved values and the restart a landed
 * save brings.
 */

import { PENDING_KIND_ATTRIBUTE, PENDING_PATH_ATTRIBUTE, SETTINGS_IDS } from "../../routes/config/vocabulary.shared.ts";
import type { PendingMarker, SettingsSave } from "../../routes/config/settings/settings.shared.ts";
import { ancestorOf, attributeOf } from "../kit/dom.ts";
import { clearFieldRefusal, dismissFormUndos, markFieldError, markSettingsSaved, settingsForm, unsavedSettings } from "./fields.ts";
import { failureOutcomes, fieldSentencesOf, postJson, requestAnswer } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { ConfigurationOutcome } from "../system/outcome.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { applyConfigurationOutcome } from "../system/outcome.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { setNestedValue } from "../../config/settings/userConfig.shared.ts";
import { settingFieldId } from "../../routes/config/settings/settings.shared.ts";
import { settleInPlace } from "../system/restart.ts";
import { showToast } from "../kit/toast.ts";

/* A save posts only the settings this tab changed, so a save in another tab, which this tab's form does not show, is never written back over, and tabs each
 * saving what they changed leave each other's settings standing. The server keeps every setting a body leaves out as it stands. With nothing changed the body is
 * empty, which the server takes as a save of nothing and which retries a saved value it could not apply.
 *
 * The server composes every pending marker's sentence and the page only places it. An answer carries the whole pending view after the save, so every slot is
 * rewritten from it: a marker the save cleared is emptied and hidden, and nothing the page showed before survives. A save settles in place, because the form
 * already holds what it posted.
 */

/**
 * The settings the form posts, nested by their dot-separated paths.
 */
interface SettingsTree {

  [key: string]: string | SettingsTree;
}

// Clears what a refusal left on every field of the form, its mark and its sentence, as a save goes out.
function clearFieldErrors(): void {

  for(const field of settingsForm().querySelectorAll("input, select")) {

    clearFieldRefusal(field);
  }
}

/* Marks each field a refusal names and places its sentence under it, in place of a sentence an earlier refusal left there, so the answers of saves sent close
 * together leave one. A screen reader hears the sentence with its field, which names it as its description by an id taken from the field's own. A path names
 * its field by the id the server renders it under, and a path that names no field on the page places nothing.
 */
function displayFieldErrors(errors: Readonly<Record<string, string>>): void {

  for(const [ path, sentence ] of Object.entries(errors)) {

    const control = document.getElementById(settingFieldId(path));

    if(control) {

      const message = document.createElement("div");

      clearFieldRefusal(control);
      markFieldError(control, true);
      message.className = "form-error dynamic";
      message.id = control.id + "-error";
      message.textContent = sentence;
      control.setAttribute("aria-describedby", message.id);
      ancestorOf(control, ".form-group", HTMLElement).append(message);
    }
  }
}

// Rewrites every pending marker's slot from a save's answer: its sentence, and its kind while it shows one.
function renderPendingSettings(pending: readonly PendingMarker[]): void {

  const markers = new Map(pending.map((marker) => [ marker.path, marker ]));

  for(const slot of document.querySelectorAll<HTMLElement>("[" + PENDING_PATH_ATTRIBUTE + "]")) {

    const marker = markers.get(attributeOf(slot, PENDING_PATH_ATTRIBUTE));

    slot.textContent = marker?.text ?? "";
    slot.hidden = !marker;

    if(marker) {

      slot.setAttribute(PENDING_KIND_ATTRIBUTE, marker.kind);
    } else {

      slot.removeAttribute(PENDING_KIND_ATTRIBUTE);
    }
  }
}

// Nests settings by their dot-separated paths, through the store's own nesting, so the body has the shape the server reads.
function nestSettings(settings: ReadonlyMap<string, string>): SettingsTree {

  const tree: SettingsTree = {};

  for(const [ path, value ] of settings) {

    setNestedValue(tree, path, value);
  }

  return tree;
}

// Posts the settings and reads the save's answer, with the Save button showing its spinner while the request is out. A refusal that names fields marks each one,
// and any other refusal or a request that fails says why in a toast.
async function postSettings(settings: SettingsTree): Promise<Nullable<ConfigurationOutcome>> {

  const failure = "Failed to save settings";
  const saveButton = document.getElementById(SETTINGS_IDS.save);

  saveButton?.classList.add("loading");

  const answer = await requestAnswer<SettingsSave>(async () => postJson<SettingsSave>("/config", settings), { failure, refuse: (refusal) => {

    const errors = fieldSentencesOf(refusal);

    if(!errors) {

      failureOutcomes(failure).refuse(refusal);

      return;
    }

    displayFieldErrors(errors);
    showToast("Please correct the errors below.", { type: "error" });
  } });

  saveButton?.classList.remove("loading");

  return answer;
}

/**
 * Saves the settings the form holds unsaved. A save that lands dismisses each form Undo still standing, rewrites the pending markers, makes the values it posted
 * the saved ones and settles as its outcome reads, outside the request's catch, so a save that landed never shows its failure sentence.
 * @param event - The form's submit, whose default the save prevents.
 */
export async function submitSettingsForm(event: Event): Promise<void> {

  event.preventDefault();
  clearFieldErrors();

  const posted = unsavedSettings();
  const saved = await postSettings(nestSettings(posted));

  if(!saved) {

    return;
  }

  dismissFormUndos();
  renderPendingSettings(saved.pending);
  markSettingsSaved(posted);
  applyConfigurationOutcome(saved, { fallbackMessage: "Settings saved.", settle: settleInPlace });
}

/**
 * Starts the settings form: the action of its submit.
 */
export function startSettingsForm(): void {

  registerAction(ACTIONS.submitSettingsForm, (_target, event) => {

    void submitSettingsForm(event);
  });
}
