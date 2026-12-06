/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * packs.ts: Service packs: a pack's import from a file, previewed before it is sent, and the export of chosen custom profiles as a pack.
 */

import { ACTIONS, ACTION_ATTRIBUTES } from "../../routes/kit/clientActions.shared.ts";
import { PROFILE_DIALOG_IDS, PROFILE_EXPORT_DIALOG_ID, PROFILE_IMPORT_PICKER_ID } from "../../routes/config/profiles.shared.ts";
import { applyProfilePanel, readProfileListing } from "./panel.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/rules/markup.shared.ts";
import { failureOutcomes, postJson } from "../kit/answers.ts";
import { pageElement, placeMarkup } from "../kit/dom.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { PackImport } from "../../routes/config/profiles.shared.ts";
import type { ServicePackFields } from "../../types/profiles.shared.ts";
import { isPlainObject } from "../../utils/rules/plainObject.shared.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { plural } from "../../utils/rules/words.shared.ts";
import { queueServicesSave } from "../services/saveQueue.ts";
import { readPickedFile } from "../kit/pickedFile.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

// The pack import's words, which a file that cannot be read and an import that does not go through each open their sentence with.
const IMPORT_FAILURE = "Import failed";

// The pack the import's preview shows, which its Import sends whole, or null while no preview is open.
let pendingImport: Nullable<ServicePackFields> = null;

/**
 * Reads a pack file's text as a pack, refusing a file whose JSON is no object.
 * @param text - The file's text.
 * @returns The pack.
 * @throws A SyntaxError when the text is no JSON, and an Error when its JSON is no object.
 */
function readPackFile(text: string): ServicePackFields {

  // A pack file is the JSON object a pack export writes, so a parsed value that is no plain object, null among them, is refused here, the one place a file's text
  // becomes a pack, and an object is taken as a pack here alone, without its fields checked.
  const parsed: unknown = JSON.parse(text);

  if(!isPlainObject(parsed)) {

    throw new Error("A service pack file must hold a JSON object.");
  }

  return parsed;
}

/**
 * Counts the entries a pack field holds, none when the pack carries no such field.
 * @param field - The field.
 * @returns The count.
 */
function countOf(field: unknown): number {

  return field ? Object.keys(field).length : 0;
}

/**
 * Previews a pack file's text in the import dialog: the pack's name and counts, with the choice of its channels when it holds any. Only the read of the text as a
 * pack is tried, so a file that is no JSON, or whose JSON is no object, says so, and a throw in the preview reaches the console as itself.
 * @param text - The file's text.
 * @param opener - The control the preview's close gives the focus back to.
 */
function previewPack(text: string, opener: Nullable<HTMLElement>): void {

  let pack: ServicePackFields;

  try {

    pack = readPackFile(text);
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the file is no pack, so the console alone carries why.
    console.error("Service pack JSON failed to parse.", error);
    showToast("Invalid JSON file.", { type: "error" });

    return;
  }

  pendingImport = pack;

  const profileCount = countOf(pack.profiles);
  const domainCount = countOf(pack.domains);
  const channelCount = countOf(pack.channels);
  const markup: Markup[] = [html("<table class=\"import-summary-table\">")];

  markup.push(html("<tr><td class=\"import-summary-label\">Pack name</td>"));
  // An empty name, or one that is not text, names nothing, so the pack reads as unnamed as it does with none; the import refuses such a pack in any case.
  markup.push(html("<td>", escapeHtml(((typeof pack.name === "string") && pack.name) ? pack.name : "Unnamed"), "</td></tr>"));
  markup.push(html("<tr><td class=\"import-summary-label\">Profiles</td>"));
  markup.push(html("<td>", escapeHtml(plural(profileCount, "profile")), "</td></tr>"));
  markup.push(html("<tr><td class=\"import-summary-label\">Domains</td>"));
  markup.push(html("<td>", escapeHtml(plural(domainCount, "domain")), "</td></tr>"));
  markup.push(html("<tr><td class=\"import-summary-label\">Channels</td>"));
  markup.push(html("<td>", escapeHtml(plural(channelCount, "channel")), "</td></tr>"));
  markup.push(html("</table>"));

  if(channelCount > 0) {

    markup.push(html("<div class=\"export-divider\"></div>"));
    markup.push(html("<label class=\"export-option-label\">"));
    markup.push(html("<input type=\"checkbox\" id=\"import-include-channels\" checked> Include ", escapeHtml(plural(channelCount, "channel")), "</label>"));
    markup.push(html("<div class=\"export-hint\">Import the channel definitions from this pack. Uncheck to import only the service profiles and domains.</div>"));
  }

  placeMarkup(pageElement("#" + PROFILE_DIALOG_IDS.import.body, HTMLElement), joinMarkup(markup));
  modalDialog.open(pageElement("#" + PROFILE_DIALOG_IDS.import.dialog, HTMLDialogElement), { opener });
}

/**
 * Previews the service pack the toolbar's picker chose, read through the kit's picked-file reader, which clears the picker however the read ends, so choosing the
 * same file again previews it again: the pack's name and counts show in the import dialog, with the choice of its channels when it holds any, and nothing is sent
 * until the preview's Import. The preview's close gives the focus back to the toolbar's Import beside the picker, read from the served toolbar as the pick lands,
 * so nothing is held between the press and the pick. A file that cannot be read says so with the import's words, and a file that is no JSON, or whose JSON is
 * no object, says so.
 * @param picker - The toolbar's pack picker.
 */
export async function previewServicePack(picker: HTMLInputElement): Promise<void> {

  const importButton = picker.parentElement?.querySelector<HTMLElement>("[" + ACTION_ATTRIBUTES.click + "=\"" + ACTIONS.startServiceImport + "\"]") ?? null;

  await readPickedFile(picker, {

    failure: IMPORT_FAILURE,
    importText: (text) => {

      previewPack(text, importButton);
    }
  });
}

/**
 * Closes the import's preview and forgets the pack it showed.
 */
export function closeImportModal(): void {

  modalDialog.close(pageElement("#" + PROFILE_DIALOG_IDS.import.dialog, HTMLDialogElement));
  pendingImport = null;
}

/**
 * Sends the previewed pack through the Services tab's save queue, because the answer places the Services panel, without its channels when the preview's choice
 * leaves them out.
 */
export async function executeImport(): Promise<void> {

  if(!pendingImport) {

    return;
  }

  // The preview offers the choice only for a pack that holds channels.
  const includeChannels = document.getElementById("import-include-channels");
  const body = { ...pendingImport, ...(((includeChannels instanceof HTMLInputElement) && !includeChannels.checked) ? { skipChannels: true } : {}) };

  const failed = failureOutcomes(IMPORT_FAILURE);

  await queueServicesSave<PackImport>({

    fail: (error) => {

      closeImportModal();
      failed.fail(error);
    },
    land: (answer) => {

      closeImportModal();

      let message = "Imported " + plural(answer.summary.profilesAdded, "profile") + ", " + plural(answer.summary.domainsAdded, "domain") + ", " +
        plural(answer.summary.channelsAdded, "channel") + ".";

      if(answer.warnings.length > 0) {

        message += " Warnings: " + answer.warnings.join("; ");
      }

      showToast(message, { type: "success" });
      applyProfilePanel(answer);
    },
    post: async (options) => postJson<PackImport>("/config/profiles/import", body, options),
    refuse: (answer) => {

      closeImportModal();
      failed.refuse(answer);
    }
  });
}

/**
 * Opens the export dialog over the custom profiles: each profile checked, named with its service and its domain and channel counts, Select all shown only for more
 * than one, and the channels left out.
 * @param opener - The control the dialog's close gives the focus back to.
 */
export async function startServiceExport(opener?: HTMLElement): Promise<void> {

  const answer = await readProfileListing();

  if(!answer) {

    return;
  }

  const { profiles } = answer;

  if(profiles.length === 0) {

    showToast("No user profiles to export.", { type: "error" });

    return;
  }

  const markup: Markup[] = [];

  for(const profile of profiles) {

    const serviceName = profile.domains.find((domain) => domain.service)?.service ?? "";
    const meta = [ ...(serviceName ? [escapeHtml(serviceName)] : []), escapeHtml(plural(profile.domains.length, "domain")),
      escapeHtml(plural(profile.channelCount, "channel")) ];

    markup.push(html("<label class=\"export-profile-item\">"));
    markup.push(html("<input type=\"checkbox\" class=\"export-profile-cb\" value=\"", escapeHtml(profile.key), "\" checked>"));
    markup.push(html("<div class=\"export-profile-info\">"));
    markup.push(html("<div class=\"export-profile-name\">", escapeHtml(profile.key), "</div>"));
    markup.push(html("<div class=\"export-profile-meta\">", joinMarkup(meta, " &middot; "), "</div>"));
    markup.push(html("</div></label>"));
  }

  placeMarkup(pageElement("#" + PROFILE_DIALOG_IDS.export.profileList, HTMLElement), joinMarkup(markup));
  pageElement("#" + PROFILE_DIALOG_IDS.export.selectAll, HTMLInputElement).checked = true;
  pageElement("#" + PROFILE_DIALOG_IDS.export.selectAllRow, HTMLElement).hidden = profiles.length <= 1;
  pageElement("#" + PROFILE_DIALOG_IDS.export.includeChannels, HTMLInputElement).checked = false;
  modalDialog.open(pageElement("#" + PROFILE_EXPORT_DIALOG_ID, HTMLDialogElement), { opener });
}

/**
 * Sets every profile's box of the export dialog as Select all stands.
 * @param master - Select all.
 */
export function toggleExportAll(master: HTMLInputElement): void {

  for(const box of document.querySelectorAll<HTMLInputElement>(".export-profile-cb")) {

    box.checked = master.checked;
  }
}

/**
 * Closes the export dialog.
 */
export function closeExportModal(): void {

  modalDialog.close(pageElement("#" + PROFILE_EXPORT_DIALOG_ID, HTMLDialogElement));
}

/**
 * Downloads the checked profiles as a pack, with their domains and, when the dialog's choice asks, their channels. With none checked, the dialog says one is needed.
 */
export function executeExport(): void {

  const keys = Array.from(document.querySelectorAll<HTMLInputElement>(".export-profile-cb:checked"), (box) => box.value);

  if(keys.length === 0) {

    showToast("Select at least one profile.", { type: "error" });

    return;
  }

  const query = new URLSearchParams([ [ "profile", keys.join(",") ], [ "domains", "1" ] ]);

  if(pageElement("#" + PROFILE_DIALOG_IDS.export.includeChannels, HTMLInputElement).checked) {

    query.append("channels", "1");
  }

  closeExportModal();
  window.location.href = "/config/profiles/export?" + query.toString();
}

/**
 * Starts the service packs: the actions of the Import and Export controls, of the pack's picker, whose pick Import's press asks for by clicking it, and of their
 * dialogs.
 */
export function startServicePacks(): void {

  registerAction(ACTIONS.closeExportModal, () => {

    closeExportModal();
  });

  registerAction(ACTIONS.closeImportModal, () => {

    closeImportModal();
  });

  registerAction(ACTIONS.executeExport, () => {

    executeExport();
  });

  registerAction(ACTIONS.executeImport, () => {

    void executeImport();
  });

  registerAction(ACTIONS.previewServicePack, (target) => {

    if(target instanceof HTMLInputElement) {

      void previewServicePack(target);
    }
  });

  registerAction(ACTIONS.startServiceExport, (target) => {

    void startServiceExport(target);
  });

  registerAction(ACTIONS.startServiceImport, () => {

    pageElement("#" + PROFILE_IMPORT_PICKER_ID, HTMLInputElement).click();
  });

  registerAction(ACTIONS.toggleExportAll, (target) => {

    if(target instanceof HTMLInputElement) {

      toggleExportAll(target);
    }
  });
}
