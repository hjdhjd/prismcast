/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * backup.ts: The exports and imports of the settings and the channels, and the import of an M3U playlist's channels, each import read from the file its picker
 * chose.
 */

import { ACTIONS, ACTION_ATTRIBUTES } from "../../routes/kit/clientActions.shared.ts";
import type { M3uImport, M3uImportBody } from "../../routes/config/channels/endpoints/importExport.shared.ts";
import { failureOutcomes, landedMessage, postJson, readBareAnswer, requestAnswer } from "../kit/answers.ts";
import type { BareAnswer } from "../kit/answers.ts";
import { CHANNELS_EXPORT_FILE_NAME } from "../../routes/config/channels/endpoints/importExport.shared.ts";
import type { ConfigurationOutcome } from "../system/outcome.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { PLAYLIST_HINT } from "../../routes/config/channels/http/playlistHint.shared.ts";
import { SETTINGS_EXPORT_FILE_NAME } from "../../routes/config/settings/settings.shared.ts";
import { SETTINGS_IDS } from "../../routes/config/vocabulary.shared.ts";
import type { SettingsSave } from "../../routes/config/settings/settings.shared.ts";
import type { UndoableAnswer } from "../../routes/config/http/envelope.shared.ts";
import { applyConfigurationOutcome } from "../system/outcome.ts";
import { askQuestion } from "../kit/dialogs/question.ts";
import { channelTable } from "../kit/channelTable/channelTable.ts";
import { forgetUnsavedEdits } from "./fields.ts";
import { landChannelsUndo } from "../channels/tags.ts";
import { pageElement } from "../kit/dom.ts";
import { plural } from "../../utils/rules/words.shared.ts";
import { readPickedFile } from "../kit/pickedFile.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { settingsData } from "./data.ts";
import { showToast } from "../kit/toast.ts";
import { showToastAfterReload } from "../system/pendingToast.ts";

/* Each import reads its file through the kit's picked-file reader, which hands the file's text to the import, says why with the import's words when the file
 * cannot be read, and clears the picker however the read and the import end, so choosing the same file again starts another import. A configuration import
 * settles by a reload carrying its toast, because it can change every field, the grey-outs and the channel table at once, and a form left showing the values
 * from before the import would post them back at the next save. For the same reason a landed import drops the edits the tab keeps, which the reload would
 * otherwise write back over the imported settings.
 */

// How many of an M3U import's errors its toast lists before it counts the rest.
const M3U_ERRORS_LISTED = 5;

// Downloads what a route answers as a file of the name given. A refusal and a request that fails each say why with the export's words, and nothing downloads. The
// file answers with no envelope, so it reads through readBareAnswer.
async function download(url: string, filename: string, failure: string): Promise<void> {

  const outcomes = failureOutcomes(failure);
  let read: BareAnswer<Blob>;

  try {

    read = await readBareAnswer(await fetch(url), async (response) => response.blob());
  } catch(error) {

    outcomes.fail(error);

    return;
  }

  if("refusal" in read) {

    outcomes.refuse(read.refusal);

    return;
  }

  const address = window.URL.createObjectURL(read.body);
  const anchor = document.createElement("a");

  anchor.href = address;
  anchor.download = filename;
  document.body.appendChild(anchor);
  anchor.click();
  document.body.removeChild(anchor);
  window.URL.revokeObjectURL(address);
}

/**
 * Downloads the configuration as a JSON file.
 */
export async function exportConfig(): Promise<void> {

  await download("/config/export", SETTINGS_EXPORT_FILE_NAME, "Failed to download settings");
}

/**
 * Downloads the channels as a JSON file.
 */
export async function exportChannels(): Promise<void> {

  await download("/config/channels/export", CHANNELS_EXPORT_FILE_NAME, "Failed to download channels");
}

// Reads an import's file as JSON, the value held in a box because a file can hold null, and a file that is no JSON says why in a toast with the import's words, as
// a failed request does.
function parseImportFile(text: string, failure: string): Nullable<{ readonly parsed: unknown }> {

  try {

    const parsed: unknown = JSON.parse(text);

    return { parsed };
  } catch(error) {

    failureOutcomes(failure).fail(error);

    return null;
  }
}

// Sends a configuration file's text to the import once the user agrees in the page's question dialog, since an import cannot be undone, and reads the import's
// answer, null unless it landed. A file that is no JSON, a refusal or a request that fails says why in a toast with the import's words.
async function postConfiguration(text: string, failure: string): Promise<Nullable<ConfigurationOutcome>> {

  const file = parseImportFile(text, failure);

  if(!file || !(await askQuestion({ act: "Import", sentence: "This replaces the current settings. " + settingsData().restartSentence, title: "Import Settings?",
    variant: "danger", wayOut: "Cancel" }).answer)) {

    return null;
  }

  return requestAnswer<SettingsSave>(async () => postJson<SettingsSave>("/config/import", file.parsed), { failure });
}

/**
 * Imports a configuration from the JSON file a picker chose, once the user agrees, drops the form's kept edits once it lands, and settles by a reload as its outcome
 * reads, outside the request's catch, so an import that landed never shows its failure sentence.
 * @param picker - The file picker.
 */
export async function importConfig(picker: HTMLInputElement): Promise<void> {

  const failure = "Failed to import settings";

  await readPickedFile(picker, {

    failure,
    importText: async (text) => {

      const imported = await postConfiguration(text, failure);

      if(imported) {

        forgetUnsavedEdits();
        applyConfigurationOutcome(imported, { fallbackMessage: "Settings imported.", settle: showToastAfterReload });
      }
    }
  });
}

/**
 * Imports the channels of the JSON file a picker chose, once the user agrees in the page's question dialog, since an import cannot be undone, replacing every
 * channel the user added, and places the channel table's patch.
 * @param picker - The file picker.
 */
export async function importChannels(picker: HTMLInputElement): Promise<void> {

  const failure = "Failed to import channels";

  await readPickedFile(picker, {

    failure,
    importText: async (text) => {

      const file = parseImportFile(text, failure);

      if(!file || !(await askQuestion({ act: "Import", sentence: "This will replace all existing user channels.", title: "Import Channels?", variant: "danger",
        wayOut: "Cancel" }).answer)) {

        return;
      }

      const answer = await requestAnswer(async () => postJson("/config/channels/import", file.parsed), { failure });

      if(!answer) {

        return;
      }

      showToast(landedMessage(answer, "Channels imported successfully.") + PLAYLIST_HINT, { type: "success" });

      if(answer.patch) {

        channelTable.applyPatch(answer.patch);
      }
    }
  });
}

// Writes an M3U import's toast: what it did with the playlist's channels, then the first of its errors with a count of the rest.
function describeM3uImport(outcome: M3uImport): string {

  let message = "M3U Import Complete\n\n✓ " + plural(outcome.imported, "channel") + " imported\n";

  if(outcome.replaced > 0) {

    message += "↻ " + plural(outcome.replaced, "channel") + " replaced\n";
  }

  if(outcome.skipped > 0) {

    message += "○ " + plural(outcome.skipped, "duplicate") + " skipped\n";
  }

  if(outcome.errors.length > 0) {

    message += "\n! " + plural(outcome.errors.length, "error") + ":\n";

    for(const error of outcome.errors.slice(0, M3U_ERRORS_LISTED)) {

      message += "  - " + error + "\n";
    }

    if(outcome.errors.length > M3U_ERRORS_LISTED) {

      message += "  ... and " + String(outcome.errors.length - M3U_ERRORS_LISTED) + " more\n";
    }
  }

  return message;
}

// Whether an element is the control an M3U import was pressed from: a control in the menu holding Import M3U Playlist, or the button that opens that menu, which
// takes the focus back as the menu closes. The menu is found from the import's own control, so the page copies no menu id of the server's.
function inM3uImportMenu(element: Element): boolean {

  const menu = document.querySelector("[" + ACTION_ATTRIBUTES.click + "=\"" + ACTIONS.triggerM3uImport + "\"]")?.closest("[popover]");

  if(!menu) {

    return false;
  }

  return menu.contains(element) || (element.getAttribute("popovertarget") === menu.id);
}

/**
 * Imports the channels of the M3U playlist a picker chose, replacing or passing over the channels the store already holds as the replace-duplicates box reads,
 * places the channel table's patch, and offers Undo on its toast while the import changed a channel, which takes each added channel away and returns each channel
 * the import wrote over to how it stood.
 * @param picker - The file picker.
 */
export async function importM3U(picker: HTMLInputElement): Promise<void> {

  const failure = "Failed to import M3U";
  const replaceBox = document.getElementById(SETTINGS_IDS.backup.m3uReplaceDuplicates);
  const conflictMode = ((replaceBox instanceof HTMLInputElement) && replaceBox.checked) ? "replace" : "skip";

  await readPickedFile(picker, {

    failure,
    importText: async (content) => {

      const answer = await requestAnswer<M3uImport & UndoableAnswer>(async () => postJson("/config/channels/import-m3u",
        { conflictMode, content } satisfies M3uImportBody), { failure });

      if(!answer) {

        return;
      }

      landChannelsUndo(answer, { message: () => describeM3uImport(answer) + (((answer.imported > 0) || (answer.replaced > 0)) ? PLAYLIST_HINT : ""),
        pressed: inM3uImportMenu, type: "success", words: "M3U playlist import undone." });
    }
  });
}

/**
 * Starts the backup: the actions of the exports, of each import's picker, and of the buttons that open each picker.
 */
export function startBackup(): void {

  registerAction(ACTIONS.exportChannels, () => {

    void exportChannels();
  });

  registerAction(ACTIONS.exportConfig, () => {

    void exportConfig();
  });

  registerAction(ACTIONS.importChannels, (target) => {

    if(target instanceof HTMLInputElement) {

      void importChannels(target);
    }
  });

  registerAction(ACTIONS.importConfig, (target) => {

    if(target instanceof HTMLInputElement) {

      void importConfig(target);
    }
  });

  registerAction(ACTIONS.importM3u, (target) => {

    if(target instanceof HTMLInputElement) {

      void importM3U(target);
    }
  });

  registerAction(ACTIONS.triggerChannelsImport, () => {

    pageElement("#" + SETTINGS_IDS.backup.channelsPicker, HTMLInputElement).click();
  });

  registerAction(ACTIONS.triggerM3uImport, () => {

    pageElement("#" + SETTINGS_IDS.backup.m3uPicker, HTMLInputElement).click();
  });

  registerAction(ACTIONS.triggerSettingsImport, () => {

    pageElement("#" + SETTINGS_IDS.backup.settingsPicker, HTMLInputElement).click();
  });
}
