/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * backup.ts: The exports and imports of the settings and the channels, and the import of an M3U playlist's channels, each import read from the file its picker
 * chose.
 */
import { extractErrorMessage, postJson, readAnswer, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ConfigurationOutcome } from "../system/outcome.ts";
import type { M3uImport } from "../../routes/config/channels/endpoints/importExport.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { PLAYLIST_HINT } from "../../routes/config/channels/http/playlistHint.shared.ts";
import type { SettingsSave } from "../../routes/config/settings.shared.ts";
import { applyConfigurationOutcome } from "../system/outcome.ts";
import { askQuestion } from "../kit/question.ts";
import { channelTable } from "../kit/channelTable.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { settingsData } from "./data.ts";
import { showToast } from "../kit/toast.ts";
import { showToastAfterReload } from "../system/pendingToast.ts";

/* Each import reads its file through the platform's file reader, whose load hands the file's text to the import, and clears its picker once the import has run,
 * so choosing the same file again starts another import. A configuration import settles by a reload carrying its toast, because it can change every field, the
 * grey-outs and the channel table at once, and a form left showing the values from before the import would post them back at the next save.
 */

// How many of an M3U import's errors its toast lists before it counts the rest.
const M3U_ERRORS_LISTED = 5;

// Downloads what a route answers as a file of the name given.
async function download(url: string, filename: string): Promise<void> {

  const response = await fetch(url);
  const address = window.URL.createObjectURL(await response.blob());
  const anchor = document.createElement("a");

  anchor.href = address;
  anchor.download = filename;
  document.body.appendChild(anchor);
  anchor.click();
  document.body.removeChild(anchor);
  window.URL.revokeObjectURL(address);
}

// Reads the file a picker chose and hands its text to an import, then clears the picker once the import has run, whether it settled or threw. A picker that chose
// no file starts nothing.
function readPickedFile(picker: HTMLInputElement, importText: (text: string) => Promise<void>): void {

  const file = picker.files?.[0];

  if(!file) {

    return;
  }

  const reader = new FileReader();

  reader.onload = (): void => {

    void importText((typeof reader.result === "string") ? reader.result : "").finally(() => {

      picker.value = "";
    });
  };

  reader.readAsText(file);
}

/**
 * Downloads the configuration as a JSON file.
 */
export async function exportConfig(): Promise<void> {

  try {

    await download("/config/export", "prismcast-config.json");
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the export failed, so the console alone carries what failed.
    console.error("Configuration export failed.", error);
    showToast("Failed to export configuration: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Downloads the channels as a JSON file.
 */
export async function exportChannels(): Promise<void> {

  try {

    await download("/config/channels/export", "prismcast-channels.json");
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the export failed, so the console alone carries what failed.
    console.error("Channel export failed.", error);
    showToast("Failed to export channels: " + thrownMessage(error), { type: "error" });
  }
}

// Sends a configuration file's text to the import once the user agrees in the page's question dialog, since an import cannot be undone, and reads the import's
// answer, null unless it landed. A file that is no JSON, a refusal or a request that fails says why in a toast.
async function postConfiguration(text: string): Promise<Nullable<ConfigurationOutcome>> {

  try {

    const config: unknown = JSON.parse(text);

    if(!(await askQuestion({ act: "Import", sentence: "This replaces the current settings. " + settingsData().restartSentence, title: "Import Settings?",
      variant: "danger", wayOut: "Cancel" }).answer)) {

      return null;
    }

    const response = await fetch("/config/import", { body: JSON.stringify(config), headers: { "Content-Type": "application/json" }, method: "POST" });
    const answer = await readAnswer<SettingsSave>(response);

    if(!response.ok || !answer.success) {

      throw new Error(extractErrorMessage(answer, "Import failed"));
    }

    return answer;
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the import failed, so the console alone carries what failed.
    console.error("Configuration import failed.", error);
    showToast("Failed to import configuration: " + thrownMessage(error), { type: "error" });
  }

  return null;
}

/**
 * Imports a configuration from the JSON file a picker chose, once the user agrees, and settles by a reload as its outcome reads, outside the request's catch, so an
 * import that landed never shows its failure sentence.
 * @param picker - The file picker.
 */
export function importConfig(picker: HTMLInputElement): void {

  readPickedFile(picker, async (text) => {

    const imported = await postConfiguration(text);

    if(imported) {

      applyConfigurationOutcome(imported, { fallbackMessage: "Configuration imported.", settle: showToastAfterReload });
    }
  });
}

/**
 * Imports the channels of the JSON file a picker chose, once the user agrees in the page's question dialog, since an import cannot be undone, replacing every
 * channel the user added, and places the channel table's patch.
 * @param picker - The file picker.
 */
export function importChannels(picker: HTMLInputElement): void {

  readPickedFile(picker, async (text) => {

    try {

      const channels: unknown = JSON.parse(text);

      if(await askQuestion({ act: "Import", sentence: "This will replace all existing user channels.", title: "Import Channels?", variant: "danger",
        wayOut: "Cancel" }).answer) {

        const answer = await postJson("/config/channels/import", channels);

        if(answer.success) {

          // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message is no message, so it falls through as an absent one does.
          showToast((answer.message || "Channels imported successfully.") + PLAYLIST_HINT, { type: "success" });

          if(answer.patch) {

            channelTable.applyPatch(answer.patch);
          }
        } else {

          showToast("Failed to import channels: " + extractErrorMessage(answer, "Unknown error."), { type: "error" });
        }
      }
    } catch(error) {

      // eslint-disable-next-line no-console -- The toast says the import failed, so the console alone carries what failed.
      console.error("Channel import failed.", error);
      showToast("Failed to import channels: " + thrownMessage(error), { type: "error" });
    }
  });
}

// Writes an M3U import's toast: what it did with the playlist's channels, then the first of its errors with a count of the rest.
function describeM3uImport(outcome: M3uImport): string {

  let message = "M3U Import Complete\n\n✓ " + String(outcome.imported) + " channel(s) imported\n";

  if(outcome.replaced > 0) {

    message += "↻ " + String(outcome.replaced) + " channel(s) replaced\n";
  }

  if(outcome.skipped > 0) {

    message += "○ " + String(outcome.skipped) + " duplicate(s) skipped\n";
  }

  if(outcome.errors.length > 0) {

    message += "\n! " + String(outcome.errors.length) + " error(s):\n";

    for(const error of outcome.errors.slice(0, M3U_ERRORS_LISTED)) {

      message += "  - " + error + "\n";
    }

    if(outcome.errors.length > M3U_ERRORS_LISTED) {

      message += "  ... and " + String(outcome.errors.length - M3U_ERRORS_LISTED) + " more\n";
    }
  }

  return message;
}

/**
 * Imports the channels of the M3U playlist a picker chose, replacing or passing over the channels the store already holds as the replace-duplicates box reads, and
 * places the channel table's patch.
 * @param picker - The file picker.
 */
export function importM3U(picker: HTMLInputElement): void {

  const replaceBox = document.getElementById("m3u-replace-duplicates");
  const conflictMode = ((replaceBox instanceof HTMLInputElement) && replaceBox.checked) ? "replace" : "skip";

  readPickedFile(picker, async (content) => {

    try {

      const answer = await postJson<M3uImport>("/config/channels/import-m3u", { conflictMode, content });

      if(answer.success) {

        if(answer.patch) {

          channelTable.applyPatch(answer.patch);
        }

        showToast(describeM3uImport(answer) + (((answer.imported > 0) || (answer.replaced > 0)) ? PLAYLIST_HINT : ""), { type: "success" });
      } else {

        showToast("M3U import failed: " + extractErrorMessage(answer, "Unknown error"), { type: "error" });
      }
    } catch(error) {

      // eslint-disable-next-line no-console -- The toast says the import failed, so the console alone carries what failed.
      console.error("M3U channel import failed.", error);
      showToast("Failed to import M3U: " + thrownMessage(error), { type: "error" });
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

      importChannels(target);
    }
  });

  registerAction(ACTIONS.importConfig, (target) => {

    if(target instanceof HTMLInputElement) {

      importConfig(target);
    }
  });

  registerAction(ACTIONS.importM3u, (target) => {

    if(target instanceof HTMLInputElement) {

      importM3U(target);
    }
  });

  registerAction(ACTIONS.triggerChannelsImport, () => {

    pageElement("#import-channels-file", HTMLInputElement).click();
  });

  registerAction(ACTIONS.triggerM3uImport, () => {

    pageElement("#import-m3u-file", HTMLInputElement).click();
  });

  registerAction(ACTIONS.triggerSettingsImport, () => {

    pageElement("#import-settings-file", HTMLInputElement).click();
  });
}
