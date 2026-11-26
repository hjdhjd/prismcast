/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * form.ts: The settings form's save: the settings it posts, the field errors a refusal names, and the pending markers and the restart a landed save brings.
 */
import type { PendingMarker, SettingsSave } from "../../routes/config/settings.shared.ts";
import { ancestorOf, attributeOf, pageElement } from "../kit/dom.ts";
import { extractErrorMessage, readAnswer, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ConfigurationOutcome } from "../system/outcome.ts";
import type { FailureSentences } from "../kit/answers.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { PENDING_PATH_ATTRIBUTE } from "../../routes/config/vocabulary.shared.ts";
import { applyConfigurationOutcome } from "../system/outcome.ts";
import { dismissResetUndos } from "./fields.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { settleInPlace } from "../system/restart.ts";
import { showToast } from "../kit/toast.ts";

/* The server composes every pending marker's sentence and the page only places it. An answer carries the whole pending view after the save, so every slot is
 * rewritten from it: a marker the save cleared is emptied and hidden, and nothing the page showed before survives. A save settles in place, because the form
 * already holds what it posted.
 */

/**
 * The settings the form posts, nested by their dot-separated paths.
 */
interface SettingsTree {

  [key: string]: FormDataEntryValue | SettingsTree;
}

// Clears every field's error mark and every error message a refusal placed.
function clearFieldErrors(): void {

  for(const control of document.querySelectorAll(".form-input.error, .form-select.error")) {

    control.classList.remove("error");
  }

  for(const message of document.querySelectorAll(".form-error.dynamic")) {

    message.remove();
  }
}

// Marks each field a refusal names and places its sentence under it. A path names its field by its id, the path's dots written as hyphens, and a path that names
// no field on the page places nothing.
function displayFieldErrors(errors: Readonly<Record<string, string>>): void {

  for(const [ path, sentence ] of Object.entries(errors)) {

    const control = document.getElementById(path.replaceAll(".", "-"));

    if(control) {

      const message = document.createElement("div");

      control.classList.add("error");
      message.className = "form-error dynamic";
      message.textContent = sentence;
      ancestorOf(control, ".form-group", HTMLElement).appendChild(message);
    }
  }
}

// Rewrites every pending marker's slot from a save's answer.
function renderPendingSettings(pending: readonly PendingMarker[]): void {

  const texts = new Map(pending.map((marker) => [ marker.path, marker.text ]));

  for(const slot of document.querySelectorAll<HTMLElement>("[" + PENDING_PATH_ATTRIBUTE + "]")) {

    const text = texts.get(attributeOf(slot, PENDING_PATH_ATTRIBUTE)) ?? "";

    slot.textContent = text;
    slot.hidden = text === "";
  }
}

// Reads the settings the form holds, each nested by its dot-separated path, as the server reads them.
function readSettings(form: HTMLFormElement): SettingsTree {

  const settings: SettingsTree = {};

  for(const [ path, value ] of new FormData(form)) {

    const parts = path.split(".");
    const leaf = parts.pop() ?? path;
    let branch = settings;

    for(const part of parts) {

      const next = branch[part];

      branch = ((typeof next === "object") && !(next instanceof File)) ? next : (branch[part] = {});
    }

    branch[leaf] = value;
  }

  return settings;
}

// Posts the settings and reads the save's answer, with the Save button showing its spinner while the request is out. A refusal that names fields marks each one,
// and any other refusal or a request that fails says why in a toast.
async function postSettings(settings: SettingsTree): Promise<Nullable<ConfigurationOutcome>> {

  const saveButton = document.getElementById("save-btn");

  saveButton?.classList.add("loading");

  try {

    const response = await fetch("/config", { body: JSON.stringify(settings), headers: { "Accept": "application/json", "Content-Type": "application/json" },
      method: "POST" });
    const answer = await readAnswer<SettingsSave>(response);

    saveButton?.classList.remove("loading");

    if(response.ok && answer.success) {

      return answer;
    }

    const failure: FailureSentences = answer;

    if(failure.errors) {

      displayFieldErrors(failure.errors);
      showToast("Please correct the errors below.", { type: "error" });
    } else {

      showToast(extractErrorMessage(answer, "Failed to save configuration."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the save failed, so the console alone carries what failed.
    console.error("Settings save request failed.", error);
    saveButton?.classList.remove("loading");
    showToast("Failed to save configuration: " + thrownMessage(error), { type: "error" });
  }

  return null;
}

/**
 * Saves the settings form. A save that lands dismisses a reset's Undo still standing, rewrites the pending markers and settles as its outcome reads, outside the
 * request's catch, so a save that landed never shows its failure sentence.
 * @param event - The form's submit, whose default the save prevents.
 */
export async function submitSettingsForm(event: Event): Promise<void> {

  event.preventDefault();
  clearFieldErrors();

  const saved = await postSettings(readSettings(pageElement("#settings-form", HTMLFormElement)));

  if(!saved) {

    return;
  }

  dismissResetUndos();
  renderPendingSettings(saved.pending);
  applyConfigurationOutcome(saved, { fallbackMessage: "Configuration saved.", settle: settleInPlace });
}

/**
 * Starts the settings form: the action of its submit.
 */
export function startSettingsForm(): void {

  registerAction(ACTIONS.submitSettingsForm, (_target, event) => {

    void submitSettingsForm(event);
  });
}
